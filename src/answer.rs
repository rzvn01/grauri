//! Sends large answers. The text is made part by part while the client reads it, and the
//! answer counts as used memory until its end, however slow the client is.
use crate::limits::Held;
use axum::body::{Body, Bytes};
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use serde_json::{map, Value};
use std::io::{Error, ErrorKind};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

const PART: usize = 128 << 10;
/// Answers up to this size are sent in one piece.
const LARGE: usize = 256 << 10;
/// A client that reads nothing for this long loses its answer.
const IDLE: Duration = Duration::from_secs(30);
const WHOLE: Duration = Duration::from_secs(600);

tokio::task_local! {
    /// Memory of the answers that a gRPC request has made.
    pub static MADE: std::cell::RefCell<Vec<Held>>;
}

/// A list or object of which a part is written.
enum Open {
    List(std::vec::IntoIter<Value>, bool),
    Object(map::IntoIter, bool),
}

/// The text of a value. What is written is freed.
struct Text {
    open: Vec<Open>,
    next: Option<Value>,
}

impl Text {
    fn write(&mut self, v: Value, out: &mut Vec<u8>) {
        match v {
            // Deeper values are small enough.
            Value::Array(a) if self.open.len() < 4 => {
                out.push(b'[');
                self.open.push(Open::List(a.into_iter(), true));
            }
            Value::Object(o) if self.open.len() < 4 => {
                out.push(b'{');
                self.open.push(Open::Object(o.into_iter(), true));
            }
            v => serde_json::to_writer(out, &v).expect("a value is valid JSON"),
        }
    }

    fn part(&mut self) -> Option<Bytes> {
        let mut out = Vec::with_capacity(PART + PART / 4);
        if let Some(v) = self.next.take() {
            self.write(v, &mut out);
        }
        while out.len() < PART {
            let (value, end) = match self.open.last_mut() {
                None => break,
                Some(Open::List(rest, first)) => {
                    let v = rest.next();
                    if v.is_some() && !std::mem::replace(first, false) {
                        out.push(b',');
                    }
                    (v, b']')
                }
                Some(Open::Object(rest, first)) => {
                    let v = rest.next().map(|(k, v)| {
                        if !std::mem::replace(first, false) {
                            out.push(b',');
                        }
                        serde_json::to_writer(&mut out, &k).expect("a key is valid JSON");
                        out.push(b':');
                        v
                    });
                    (v, b'}')
                }
            };
            match value {
                Some(v) => self.write(v, &mut out),
                None => {
                    out.push(end);
                    self.open.pop();
                }
            }
        }
        (!out.is_empty()).then(|| out.into())
    }
}

impl HttpBody for Text {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        Poll::Ready(self.part().map(|b| Ok(Frame::data(b))))
    }
}

struct Kept {
    body: Body,
    /// The rest of a piece that was too large for one part.
    rest: Bytes,
    _held: Vec<Held>,
    /// When the client took the last part.
    moved: Instant,
}

impl Drop for Kept {
    fn drop(&mut self) {
        // The system gets the memory of large answers back.
        crate::collection::FREED.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Empty once the client was too slow.
struct Sending(Arc<Mutex<Option<Kept>>>);

impl HttpBody for Sending {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        c: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let mut kept = self.0.lock().unwrap();
        let Some(k) = kept.as_mut() else {
            return Poll::Ready(Some(Err(axum::Error::new(Error::from(ErrorKind::TimedOut)))));
        };
        k.moved = Instant::now();
        if k.rest.is_empty() {
            match Pin::new(&mut k.body).poll_frame(c) {
                Poll::Ready(Some(Ok(f))) => match f.into_data() {
                    Ok(b) => k.rest = b,
                    Err(other) => return Poll::Ready(Some(Ok(other))),
                },
                other => return other,
            }
        }
        // A copy, because a slice would keep the whole piece in memory.
        let n = k.rest.len().min(PART);
        let part = match k.rest.len() {
            0..=PART => std::mem::take(&mut k.rest),
            _ => Bytes::copy_from_slice(&k.rest.split_to(n)),
        };
        Poll::Ready(Some(Ok(Frame::data(part))))
    }

    /// Errors of gRPC have no body, and clients insist on being told so at once.
    fn is_end_stream(&self) -> bool {
        self.0.lock().unwrap().as_ref().is_some_and(|k| k.rest.is_empty() && k.body.is_end_stream())
    }

    fn size_hint(&self) -> SizeHint {
        let kept = self.0.lock().unwrap();
        kept.as_ref().filter(|k| k.rest.is_empty()).map_or_else(SizeHint::default, |k| k.body.size_hint())
    }
}

/// Keeps `held` until the body is sent, or until the client has stopped reading.
pub fn keep(body: Body, held: Vec<Held>) -> Body {
    let kept =
        Arc::new(Mutex::new(Some(Kept { body, rest: Bytes::new(), _held: held, moved: Instant::now() })));
    let watched = Arc::downgrade(&kept);
    tokio::spawn(async move {
        let start = Instant::now();
        loop {
            tokio::time::sleep(IDLE / 6).await;
            let Some(kept) = watched.upgrade() else { return };
            let mut kept = kept.lock().unwrap();
            if kept.as_ref().is_none_or(|k| k.moved.elapsed() > IDLE) || start.elapsed() > WHOLE {
                *kept = None;
                return;
            }
        }
    });
    Body::new(Sending(kept))
}

/// The body for an answer of a request, or why there is no room for it.
pub fn body(v: Value, mut held: Held) -> Result<Body, String> {
    if held.size() < LARGE {
        return Ok(v.to_string().into());
    }
    held.whole()?;
    Ok(keep(Body::new(Text { open: Vec::new(), next: Some(v) }), vec![held]))
}

/// The same for gRPC, where the answer is one message that exists already.
pub fn message(
    answer: axum::response::Response,
    mut held: Vec<Held>,
) -> Result<axum::response::Response, String> {
    held.retain(|h| h.size() >= LARGE);
    if held.is_empty() {
        return Ok(answer);
    }
    held.iter_mut().try_for_each(Held::whole)?;
    Ok(answer.map(|b| keep(b, held)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_parts_are_the_same_text() {
        let point =
            json!({"id": 1, "payload": {"a\"b": [1, {"c": null, "d": ["ü", [], {}]}]}, "vector": [0.5, 1.0]});
        let long = json!({"result": {"points": vec![point.clone(); 5000], "next": null}, "time": 0.5});
        for v in [json!([]), json!({}), json!(null), json!("x"), json!([[[[[[1, 2]]]]], {}]), point, long] {
            let mut text = Text { open: Vec::new(), next: Some(v.clone()) };
            let parts: Vec<Bytes> = std::iter::from_fn(|| text.part()).collect();
            assert_eq!(parts.concat(), v.to_string().into_bytes());
            assert!(parts.iter().all(|p| p.len() < PART + 4096));
        }
    }
}
