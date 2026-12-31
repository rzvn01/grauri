use crate::engine;
use serde_json::{json, Value};
use std::borrow::Cow;
use uuid::Uuid;

#[derive(Debug)]
pub enum ApiError {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    Unauthorized(String),
    Forbidden(String),
    Storage(engine::Error),
    /// Something a query refers to is missing or does not suit it. In a batch, only
    /// this query fails if the client wants that.
    Query(Fault),
    /// This instance does not lead.
    Standby,
    /// A server that Grauri depends on, such as the backup storage, failed.
    Outside(String),
    /// Too much goes on at this moment. The same request can succeed a moment later.
    Busy(String),
    /// The request needed more time than it has.
    Late(String),
}

#[derive(Debug)]
pub struct Fault {
    pub code: &'static str,
    pub message: String,
    pub point: Option<PointId>,
}

impl Fault {
    /// The error for a point that does not exist.
    pub fn no_point(id: PointId) -> ApiError {
        let message = format!("No point with id {} found", id.json());
        ApiError::Query(Fault { code: "point_not_found", message, point: Some(id) })
    }

    /// The error for something else that does not exist.
    pub fn missing(message: String) -> ApiError {
        ApiError::Query(Fault { code: "not_found", message, point: None })
    }

    /// The error for a query that makes no sense.
    pub fn unfit(message: String) -> ApiError {
        ApiError::Query(Fault { code: "bad_request", message, point: None })
    }
}

impl ApiError {
    /// The message alone.
    pub fn text(&self) -> String {
        match self {
            ApiError::BadRequest(m)
            | ApiError::NotFound(m)
            | ApiError::Conflict(m)
            | ApiError::Unauthorized(m)
            | ApiError::Forbidden(m)
            | ApiError::Outside(m)
            | ApiError::Busy(m)
            | ApiError::Late(m)
            | ApiError::Query(Fault { message: m, .. }) => m.clone(),
            ApiError::Storage(e) => e.to_string(),
            ApiError::Standby => "another instance leads now".into(),
        }
    }
}

pub type ApiResult<T> = Result<T, ApiError>;

impl From<engine::Error> for ApiError {
    fn from(e: engine::Error) -> Self {
        ApiError::Storage(e)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PointId {
    Num(u64),
    Uuid(Uuid),
}

impl PointId {
    /// Reads an id: a number or a UUID.
    pub fn parse(v: &Value) -> ApiResult<PointId> {
        v.as_u64()
            .map(PointId::Num)
            .or_else(|| Uuid::parse_str(v.as_str()?).ok().map(PointId::Uuid))
            .ok_or_else(|| {
                ApiError::BadRequest(format!(
                    "{v} is not a valid point ID: use an unsigned integer or a UUID"
                ))
            })
    }

    /// The id as JSON.
    pub fn json(self) -> Value {
        match self {
            PointId::Num(n) => json!(n),
            PointId::Uuid(u) => json!(u.to_string()),
        }
    }

    /// Appends the id in a form that sorts like the ids.
    pub fn key(self, out: &mut Vec<u8>) {
        match self {
            PointId::Num(n) => {
                out.push(0);
                out.extend_from_slice(&n.to_be_bytes());
            }
            PointId::Uuid(u) => {
                out.push(1);
                out.extend_from_slice(u.as_bytes());
            }
        }
    }

    /// Reads what `key` made.
    pub fn from_key(b: &[u8]) -> Option<PointId> {
        match b.split_first()? {
            (0, n) => Some(PointId::Num(u64::from_be_bytes(n.try_into().ok()?))),
            (1, u) => Some(PointId::Uuid(Uuid::from_slice(u).ok()?)),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Vector {
    Dense(Vec<f32>),
    Sparse(Vec<u32>, Vec<f32>),
    /// Rows of equal length, stored one after the other.
    Multi(usize, Vec<f32>),
}

impl Vector {
    /// Reads a vector: a list of numbers, of lists, or indices with values.
    pub fn parse(v: &Value) -> ApiResult<Vector> {
        let bad = |m: &str| ApiError::BadRequest(m.into());
        let floats = |v: &Value| -> ApiResult<Vec<f32>> {
            let list = v.as_array().ok_or_else(|| bad("vector must be a list of numbers"))?;
            let read = |x: &Value| x.as_f64().map(|x| x as f32).filter(|x| x.is_finite());
            list.iter().map(|x| read(x).ok_or_else(|| bad("vector must contain finite numbers"))).collect()
        };
        if let Some(rows) = v.as_array().filter(|a| a.first().is_some_and(Value::is_array)) {
            let rows: Vec<Vec<f32>> = rows.iter().map(floats).collect::<ApiResult<_>>()?;
            let size = rows[0].len();
            if size == 0 || rows.iter().any(|r| r.len() != size) {
                return Err(bad("all rows of a multi-vector must have the same length"));
            }
            return Ok(Vector::Multi(size, rows.concat()));
        }
        if crate::text::is_document(v) {
            return crate::text::embed(v, false);
        }
        if v.is_array() {
            return Ok(Vector::Dense(floats(v)?));
        }
        let (Some(i), Some(x)) = (v.get("indices").and_then(Value::as_array), v.get("values")) else {
            return Err(bad("vector must be a list of numbers or have `indices` and `values`"));
        };
        let index = |x: &Value| x.as_u64().and_then(|x| u32::try_from(x).ok());
        let ids: Vec<u32> = i
            .iter()
            .map(|x| index(x).ok_or_else(|| bad("invalid sparse index")))
            .collect::<ApiResult<_>>()?;
        let values = floats(x)?;
        if ids.len() != values.len() {
            return Err(bad("sparse `indices` and `values` must have the same length"));
        }
        let mut pairs: Vec<(u32, f32)> = ids.into_iter().zip(values).collect();
        pairs.sort_unstable_by_key(|p| p.0);
        if pairs.windows(2).any(|w| w[0].0 == w[1].0) {
            return Err(bad("sparse `indices` must be unique"));
        }
        let (ids, values) = pairs.into_iter().unzip();
        Ok(Vector::Sparse(ids, values))
    }

    /// The vector as JSON.
    pub fn json(&self) -> Value {
        match self {
            Vector::Dense(v) => json!(v),
            Vector::Sparse(i, v) => json!({"indices": i, "values": v}),
            Vector::Multi(size, v) => json!(v.chunks(*size).collect::<Vec<_>>()),
        }
    }
}

/// Stored JSON has at most this many levels. The reader has its own limit, and
/// what cannot be read again must never be written.
const LEVELS: usize = 100;

/// Refuses JSON that is nested too deeply to be stored.
pub fn check_depth(values: &[&Value]) -> ApiResult<()> {
    let mut open: Vec<(&Value, usize)> = values.iter().map(|v| (*v, 1)).collect();
    while let Some((v, level)) = open.pop() {
        if level > LEVELS {
            return Err(ApiError::BadRequest(format!("JSON may have at most {LEVELS} levels")));
        }
        match v {
            Value::Array(a) => open.extend(a.iter().filter(|v| !v.is_number()).map(|v| (v, level + 1))),
            Value::Object(o) => open.extend(o.values().map(|v| (v, level + 1))),
            _ => {}
        }
    }
    Ok(())
}

/// Reads stored JSON. Older versions could write more levels than the usual limit.
pub fn read_json<T: serde::de::DeserializeOwned>(raw: &[u8]) -> Option<T> {
    if let Ok(v) = serde_json::from_slice(raw) {
        return Some(v);
    }
    let (mut level, mut deepest) = (0usize, 0);
    let (mut text, mut escaped) = (false, false);
    for b in raw {
        // Brackets in texts do not count, or they could hide the real ones.
        if text {
            text = *b != b'"' || escaped;
            escaped = *b == b'\\' && !escaped;
            continue;
        }
        match b {
            b'"' => text = true,
            b'[' | b'{' => level += 1,
            b']' | b'}' => level = level.saturating_sub(1),
            _ => {}
        }
        deepest = deepest.max(level);
    }
    if deepest > 2000 {
        return None;
    }
    let mut reader = serde_json::Deserializer::from_slice(raw);
    reader.disable_recursion_limit();
    serde::Deserialize::deserialize(&mut reader).ok()
}

#[derive(Debug, Clone)]
pub struct Point {
    pub id: PointId,
    pub payload: crate::filter::Payload,
    pub vectors: Vec<(String, Vector)>,
}

impl Vector {
    /// Bytes of its numbers.
    pub fn weight(&self) -> usize {
        match self {
            Vector::Dense(v) | Vector::Multi(_, v) => 4 * v.len(),
            Vector::Sparse(i, _) => 8 * i.len(),
        }
    }

    /// How many vectors it has: more than one only for a multi-vector.
    pub fn rows(&self) -> usize {
        match self {
            Vector::Multi(size, v) => v.len() / (*size).max(1),
            _ => 1,
        }
    }
}

impl Point {
    /// `payload len u32 | payload json | { kind u8 | name len u16 | name | count u32 | data }`
    pub fn encode(&self) -> Vec<u8> {
        self.encode_as(&|name| Cow::Borrowed(name))
    }

    /// Stores the vectors under other names.
    pub fn encode_as(&self, stored: &dyn for<'a> Fn(&'a str) -> Cow<'a, str>) -> Vec<u8> {
        let payload = serde_json::to_vec(&self.payload).expect("payload is valid json");
        let mut out = (payload.len() as u32).to_le_bytes().to_vec();
        out.extend(payload);
        for (name, v) in &self.vectors {
            let name = stored(name);
            let size;
            let (kind, ids, values): (u8, &[u32], &[f32]) = match v {
                Vector::Dense(v) => (0, &[], v),
                Vector::Sparse(i, v) => (1, i, v),
                Vector::Multi(n, v) => {
                    size = [*n as u32];
                    (2, &size, v)
                }
            };
            out.push(kind);
            out.extend_from_slice(&(name.len() as u16).to_le_bytes());
            out.extend_from_slice(name.as_bytes());
            out.extend_from_slice(&(values.len() as u32).to_le_bytes());
            ids.iter().for_each(|x| out.extend_from_slice(&x.to_le_bytes()));
            values.iter().for_each(|x| out.extend_from_slice(&x.to_le_bytes()));
        }
        out
    }

    /// A stored point with only those vectors whose stored name is accepted.
    pub fn only<'a>(raw: &'a [u8], accepted: &dyn Fn(&str) -> bool) -> Option<Cow<'a, [u8]>> {
        let word = |at: usize| Some(u32::from_le_bytes(raw.get(at..at + 4)?.try_into().ok()?) as usize);
        let mut at = 4 + word(0)?;
        let mut out = Cow::Borrowed(raw);
        while at < raw.len() {
            let start = at;
            let name = at + 3 + u16::from_le_bytes(raw.get(at + 1..at + 3)?.try_into().ok()?) as usize;
            let accepted = accepted(std::str::from_utf8(raw.get(at + 3..name)?).ok()?);
            let n = word(name)?;
            let words = match raw[at] {
                0 => n,
                1 => 2 * n,
                2 => 1 + n,
                _ => return None,
            };
            at = name + 4 + 4 * words;
            let whole = raw.get(start..at)?;
            match (&mut out, accepted) {
                (Cow::Owned(out), true) => out.extend_from_slice(whole),
                (Cow::Borrowed(_), false) => out = Cow::Owned(raw[..start].to_vec()),
                _ => {}
            }
        }
        Some(out)
    }

    /// Reads a stored point.
    pub fn decode(id: PointId, mut b: &[u8]) -> Option<Point> {
        fn take<'a>(b: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
            let (head, rest) = b.split_at_checked(n)?;
            *b = rest;
            Some(head)
        }
        fn words(b: &[u8]) -> impl Iterator<Item = [u8; 4]> + '_ {
            b.as_chunks::<4>().0.iter().copied()
        }
        let n = u32::from_le_bytes(take(&mut b, 4)?.try_into().ok()?) as usize;
        let payload = read_json(take(&mut b, n)?)?;
        let mut vectors = Vec::new();
        while !b.is_empty() {
            let kind = take(&mut b, 1)?[0];
            let n = u16::from_le_bytes(take(&mut b, 2)?.try_into().ok()?) as usize;
            let name = String::from_utf8(take(&mut b, n)?.to_vec()).ok()?;
            let n = u32::from_le_bytes(take(&mut b, 4)?.try_into().ok()?) as usize;
            let head = match kind {
                1 => n,
                2 => 1,
                _ => 0,
            };
            let ids: Vec<u32> = words(take(&mut b, head * 4)?).map(u32::from_le_bytes).collect();
            let values: Vec<f32> = words(take(&mut b, n * 4)?).map(f32::from_le_bytes).collect();
            let v = match kind {
                0 => Vector::Dense(values),
                1 => Vector::Sparse(ids, values),
                2 if ids[0] > 0 => Vector::Multi(ids[0] as usize, values),
                _ => return None,
            };
            vectors.push((name, v));
        }
        Some(Point { id, payload, vectors })
    }
}
