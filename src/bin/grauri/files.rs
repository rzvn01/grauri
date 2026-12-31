//! Snapshots are sent and received as files instead of JSON.
use super::*;

/// Files that are being downloaded.
pub(super) static DOWNLOADS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(16);

/// A file, read piece by piece while it is sent. Nothing waits for slow clients.
pub(super) struct FileBody {
    pub(super) file: tokio::fs::File,
    pub(super) part: Vec<u8>,
    /// Taken away from clients that do not read.
    pub(super) slot: Arc<std::sync::Mutex<Slot>>,
}

pub(super) struct Slot {
    pub(super) permit: Option<tokio::sync::SemaphorePermit<'static>>,
    pub(super) moved: bool,
}

impl hyper::body::Body for FileBody {
    type Data = axum::body::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        c: &mut std::task::Context,
    ) -> std::task::Poll<Option<std::io::Result<hyper::body::Frame<Self::Data>>>> {
        use std::task::Poll;
        let me = &mut *self;
        me.slot.lock().unwrap().moved = true;
        me.part.resize(128 << 10, 0);
        let mut space = tokio::io::ReadBuf::new(&mut me.part);
        match tokio::io::AsyncRead::poll_read(std::pin::Pin::new(&mut me.file), c, &mut space) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
            Poll::Ready(Ok(())) if space.filled().is_empty() => Poll::Ready(None),
            Poll::Ready(Ok(())) => {
                let part = axum::body::Bytes::copy_from_slice(space.filled());
                Poll::Ready(Some(Ok(hyper::body::Frame::data(part))))
            }
        }
    }
}

/// Snapshots are sent and received as files instead of JSON.
pub(super) async fn snapshot_file(
    app: Arc<App>,
    req: Request<Body>,
    path: &str,
    who: &Access,
    start: Instant,
) -> Response {
    let error = |code: StatusCode, m: String| reply(code, &json!({"status": {"error": m}}));
    let parts: Vec<String> = path.trim_matches('/').split('/').map(decode).collect();
    let (collection, file) = match &parts[..] {
        [a, c, b, file] if a == "collections" && b == "snapshots" => (Some(c.clone()), file),
        [a, file] if a == "snapshots" => (None, file),
        _ => return error(StatusCode::NOT_FOUND, "unknown path".into()),
    };
    if req.method() == "GET" {
        let found = snapshot::path(&app.db, collection.as_deref(), file).ok();
        let Some(found) = found else {
            return error(StatusCode::NOT_FOUND, format!("Not found: Snapshot {file} not found"));
        };
        let Ok(slot) = DOWNLOADS.try_acquire() else {
            return error(
                StatusCode::TOO_MANY_REQUESTS,
                "too many downloads at once; try again later".into(),
            );
        };
        let opened = async {
            let file = tokio::fs::File::open(&found).await?;
            let size = file.metadata().await?.len();
            Ok::<_, std::io::Error>((file, size))
        };
        let Ok((file, size)) = opened.await else {
            return error(StatusCode::NOT_FOUND, format!("Not found: Snapshot {file} not found"));
        };
        let slot = Arc::new(std::sync::Mutex::new(Slot { permit: Some(slot), moved: true }));
        let watched = Arc::downgrade(&slot);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                let Some(slot) = watched.upgrade() else { return };
                let mut slot = slot.lock().unwrap();
                if !std::mem::take(&mut slot.moved) {
                    slot.permit = None;
                    return;
                }
            }
        });
        let data = FileBody { file, part: Vec::new(), slot };
        let head = [
            (header::CONTENT_TYPE, "application/octet-stream".into()),
            (header::CONTENT_LENGTH, size.to_string()),
        ];
        return (head, Body::new(data)).into_response();
    }
    let replace = req.uri().query().is_some_and(|q| q.split('&').any(|p| p == "replace=true"));
    let Ok(mut form) = Multipart::from_request(req, &()).await else {
        return error(StatusCode::BAD_REQUEST, "a multipart form is required".into());
    };
    while let Ok(Some(mut field)) = form.next_field().await {
        if field.name() != Some("snapshot") {
            continue;
        }
        // Large files must not fill the memory.
        let Ok(dir) = app.db.scratch("upload") else {
            return error(StatusCode::INSUFFICIENT_STORAGE, "the upload cannot be stored".into());
        };
        let to = dir.path().join("snapshot");
        let Ok(mut out) = tokio::fs::File::create(&to).await else { break };
        let mut size = 0usize;
        loop {
            match field.chunk().await {
                Ok(Some(part)) => {
                    // Looked at every 32 MB.
                    if size == 0 || (size >> 25) != ((size + part.len()) >> 25) {
                        if let Some(free) = app.db.tight() {
                            return error(StatusCode::INSUFFICIENT_STORAGE, Error::Full(free).to_string());
                        }
                    }
                    size += part.len();
                    if let Err(e) = out.write_all(&part).await {
                        return error(StatusCode::INSUFFICIENT_STORAGE, format!("storing the upload: {e}"));
                    }
                }
                Ok(None) => break,
                Err(_) => return error(StatusCode::BAD_REQUEST, "the upload is incomplete".into()),
            }
        }
        if let Err(e) = out.flush().await {
            return error(StatusCode::INSUFFICIENT_STORAGE, format!("storing the upload: {e}"));
        }
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        who.note(&app.db, "POST", &parts, &Value::Null);
        let work = app.clone();
        let read = move || {
            let done = snapshot::read(&work.db, collection.as_deref(), &to, replace);
            drop(dir);
            done
        };
        return match tokio::task::spawn_blocking(read).await {
            Ok(Ok(v)) => {
                let time = start.elapsed().as_secs_f64();
                reply(StatusCode::OK, &json!({"result": v, "status": "ok", "time": time}))
            }
            Ok(Err(ApiError::Standby)) => not_the_leader("no"),
            Ok(Err(ApiError::Storage(Error::Fenced))) if app.db.ha.is_some() => not_the_leader("maybe"),
            Ok(Err(ApiError::Storage(e))) if app.db.ha.is_none() && app.db.found_damage() => {
                error(StatusCode::INSUFFICIENT_STORAGE, format!("{e}. {}", app.db.what_now()))
            }
            Ok(Err(ApiError::Storage(e))) => error(StatusCode::INSUFFICIENT_STORAGE, e.to_string()),
            Ok(Err(ApiError::Conflict(m))) => error(StatusCode::CONFLICT, m),
            Ok(Err(ApiError::Outside(m))) => error(StatusCode::BAD_GATEWAY, m),
            Ok(Err(
                ApiError::BadRequest(m)
                | ApiError::NotFound(m)
                | ApiError::Unauthorized(m)
                | ApiError::Forbidden(m)
                | ApiError::Busy(m)
                | ApiError::Late(m)
                | ApiError::Query(Fault { message: m, .. }),
            )) => error(StatusCode::BAD_REQUEST, m),
            Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal error, see the server log".into()),
        };
    }
    error(StatusCode::BAD_REQUEST, "the form has no complete field `snapshot`".into())
}
