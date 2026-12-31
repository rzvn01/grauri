//! Signed tokens (JWT, HS256) that limit access to some collections.
use crate::access::only_reads;
use crate::accounts::Role;
use crate::db::Db;
use crate::filter::Filter;
use crate::limits;
use crate::rights::{self, Documents, Rules};
use crate::snapshot;
use crate::types::{ApiError, ApiResult};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Clocks may differ by this many seconds.
const LEEWAY: u64 = 30;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Right {
    Read,
    /// Read, and change points.
    Points,
    /// Also indexes, vector names and snapshots.
    Write,
}

#[derive(Debug)]
enum Scope {
    Manage,
    /// Everything except accounts, and what replaces all data.
    Edit,
    Read,
    Collections(BTreeMap<String, Right>),
}

#[derive(Debug)]
pub struct Token {
    scope: Scope,
    /// The token is only valid while a point like this exists.
    exists: Option<(String, Filter)>,
    /// Collections of which only some points are shown.
    rules: Option<Arc<Rules>>,
    /// Name of the key that has these rights, for the log. Empty for a signed token.
    name: String,
}

/// Base64 as in addresses and tokens, without `=` at the end.
pub fn encode(bytes: &[u8]) -> String {
    const LETTERS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len() * 4 / 3 + 3);
    for c in bytes.chunks(3) {
        let v = c.iter().fold(0u32, |v, b| v << 8 | *b as u32) << (8 * (3 - c.len()));
        (0..=c.len()).for_each(|i| out.push(LETTERS[(v >> (18 - 6 * i)) as usize & 63] as char));
    }
    out
}

/// Bytes from Base64, as in addresses.
pub fn decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let (mut bits, mut have) = (0u32, 0);
    for c in text.trim_end_matches('=').bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        bits = (bits << 6) | v as u32;
        have += 6;
        if have >= 8 {
            have -= 8;
            out.push((bits >> have) as u8);
        }
    }
    Some(out)
}

/// True if the text has the shape of a token.
pub fn looks_like(text: &str) -> bool {
    text.split('.').count() == 3
}

impl Token {
    /// The rights of a person or of a key.
    pub fn of(role: Role, collections: Option<&[String]>) -> Token {
        let right = if role == Role::Reader { Right::Read } else { Right::Write };
        let scope = match (role, collections) {
            (Role::Admin, _) => Scope::Manage,
            (_, Some(names)) => Scope::Collections(names.iter().map(|n| (n.clone(), right)).collect()),
            (Role::Editor, None) => Scope::Edit,
            (Role::Reader, None) => Scope::Read,
        };
        Token { scope, exists: None, rules: None, name: String::new() }
    }

    /// The same token with a name for the log.
    pub fn named(mut self, name: &str) -> Token {
        self.name = name.into();
        self
    }

    /// The name for the log.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Adds collections that are limited to some points. They can only be read. If a rule is
    /// not understood, nothing is allowed at all.
    pub fn with(mut self, documents: &Documents) -> Token {
        if documents.is_empty() {
            return self;
        }
        let mut names = match self.scope {
            Scope::Collections(names) => names,
            _ => BTreeMap::new(),
        };
        self.rules = Rules::new(documents, names.keys().cloned().collect()).map(Arc::new);
        match &self.rules {
            Some(_) => names.extend(documents.keys().map(|n| (n.clone(), Right::Read))),
            None => names.clear(),
        }
        self.scope = Scope::Collections(names);
        self
    }

    /// The rules that hide documents.
    pub fn rules(&self) -> Option<Arc<Rules>> {
        self.rules.clone()
    }

    /// The error is empty if the text is no usable token at all.
    pub fn read(text: &str, key: &str) -> Result<Token, String> {
        let damaged = String::new;
        let (signed, signature) = text.rsplit_once('.').ok_or_else(damaged)?;
        let (head, claims) = signed.split_once('.').ok_or_else(damaged)?;
        let json = |part: &str| serde_json::from_slice::<Value>(&decode(part)?).ok();
        let head = json(head).ok_or_else(damaged)?;
        if head["alg"] != "HS256" {
            return Err(damaged());
        }
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key.as_bytes());
        let signature = decode(signature).ok_or_else(damaged)?;
        ring::hmac::verify(&key, signed.as_bytes(), &signature)
            .map_err(|_| "the token was signed with another key".to_string())?;
        let claims = json(claims).ok_or_else(damaged)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(u64::MAX, |d| d.as_secs());
        match &claims["exp"] {
            Value::Null => {}
            exp if exp.as_f64().is_some_and(|e| e + LEEWAY as f64 > now as f64) => {}
            _ => return Err("the token has expired".into()),
        }
        match &claims["nbf"] {
            Value::Null => {}
            from if from.as_f64().is_some_and(|f| f <= now as f64 + LEEWAY as f64) => {}
            _ => return Err("the token is not valid yet".into()),
        }
        Token::from_claims(&claims).ok_or_else(damaged)
    }

    fn from_claims(claims: &Value) -> Option<Token> {
        // Without `access` everything is allowed, so it must not be missing because of
        // a typing error.
        let known = ["exp", "value_exists", "sub", "subject", "iat", "nbf", "iss", "aud", "jti"];
        let odd = |k: &String| !known.contains(&k.as_str());
        if claims.get("access").is_none() && claims.as_object()?.keys().any(odd) {
            return None;
        }
        let scope = match &claims["access"] {
            Value::Null => Scope::Manage,
            Value::String(s) if s == "m" => Scope::Manage,
            Value::String(s) if s == "r" => Scope::Read,
            Value::Array(list) => {
                let mut all = BTreeMap::new();
                for a in list {
                    if a.as_object()?.keys().any(|k| !["collection", "access"].contains(&k.as_str())) {
                        return None;
                    }
                    let right = match a["access"].as_str()? {
                        "r" => Right::Read,
                        "prw" => Right::Points,
                        "rw" => Right::Write,
                        _ => return None,
                    };
                    if all.insert(a["collection"].as_str()?.to_string(), right).is_some() {
                        return None;
                    }
                }
                Scope::Collections(all)
            }
            _ => return None,
        };
        let exists = match &claims["value_exists"] {
            Value::Null => None,
            v => {
                let one = |m: &Value| {
                    let value = m.get("value")?;
                    Some(json!({"key": m["key"].as_str()?, "match": {"value": value}}))
                };
                let all: Option<Vec<Value>> = v["matches"].as_array()?.iter().map(one).collect();
                let filter = Filter::parse(Some(&json!({"must": all?}))).ok()??;
                Some((v["collection"].as_str()?.to_string(), filter))
            }
        };
        let token = Token { scope, exists, rules: None, name: String::new() };
        let Some(rules) = claims.get(rights::CLAIM) else { return Some(token) };
        // Others ignore this claim. They must not find the collection in `access` then.
        let Scope::Collections(_) = token.scope else { return None };
        let rules: Documents = rules.as_object()?.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        Some(token.with(&rules)).filter(|t| t.rules.is_some())
    }

    /// Whether it may change anything at all.
    pub fn changes(&self) -> bool {
        match &self.scope {
            Scope::Manage | Scope::Edit => true,
            Scope::Read => false,
            Scope::Collections(names) => names.values().any(|r| !matches!(r, Right::Read)),
        }
    }

    /// Whether a check looks for a point, which can take as long as a search.
    pub fn searches(&self) -> bool {
        self.exists.is_some()
    }

    /// Checks a request. Lists of collections are cut to the names that are returned.
    pub fn allow(&self, db: &Db, method: &str, path: &[&str], body: &Value) -> ApiResult<Option<Vec<&str>>> {
        if let Some((collection, filter)) = &self.exists {
            let gone = |_| ApiError::Forbidden("the collection that this token depends on is missing".into());
            let c = db.get(collection).map_err(gone)?;
            if c.placed.is_some() && !crate::far::waits() {
                // Its points are in other cells. Whoever carries out the request asks them.
                if let ["collections", _, "snapshots", ..] | ["snapshots" | "deleted", ..] | ["metrics"] =
                    path
                {
                    let m = "a token that depends on a collection in several cells does not allow snapshots and metrics";
                    return Err(ApiError::Forbidden(m.into()));
                }
            } else if limits::run_for(limits::left().unwrap_or(limits::USUAL), || {
                Ok(c.read().scan(None, Some(&[filter]), 0, 1).is_empty())
            })
            .0?
            {
                return Err(ApiError::Unauthorized("the point that this token depends on is missing".into()));
            }
        }
        if let Some(rules) = &self.rules {
            rules.allow(db, method, path)?;
        }
        let refuse = |what: &str| Err(ApiError::Forbidden(format!("this token does not allow {what}")));
        let names = match &self.scope {
            Scope::Manage => return Ok(None),
            Scope::Edit => {
                return match (method, path) {
                    (_, ["users" | "keys", ..]) => refuse("managing accounts"),
                    ("POST" | "PUT", ["backups", "restore", ..] | ["snapshots", "recover" | "upload"]) => {
                        refuse("replacing all data")
                    }
                    _ => Ok(None),
                };
            }
            Scope::Read if matches!(path, ["users" | "keys", ..]) => return refuse("managing accounts"),
            Scope::Read if only_reads(method, path) => return Ok(None),
            Scope::Read => return refuse("changes"),
            Scope::Collections(names) => names,
        };
        let (name, need) = match (method, path) {
            ("GET", ["collections", c, "aliases"]) if names.contains_key(*c) => {
                return Ok(Some(names.keys().map(String::as_str).collect()));
            }
            // Version and names of models, for the dashboard.
            ("GET", ["info"]) => return Ok(None),
            // The same for every key.
            ("GET", ["cluster" | "issues"]) => return Ok(None),
            ("GET", ["collections" | "aliases" | "telemetry"]) => {
                return Ok(Some(names.keys().map(String::as_str).collect()));
            }
            ("GET", ["collections", c, "snapshots", ..]) => {
                if names.get(*c) == Some(&Right::Points) {
                    return refuse("access to snapshots");
                }
                (*c, Right::Read)
            }
            ("PUT", ["collections", _, "snapshots", "recover"]) => return refuse("replacing a collection"),
            ("POST", ["collections", _, "snapshots", "upload"]) => return refuse("replacing a collection"),
            (_, ["collections", c, "snapshots" | "index" | "vectors", ..]) => (*c, Right::Write),
            (_, ["collections", c, ..]) if only_reads(method, path) => (*c, Right::Read),
            (_, ["collections", c, "points", ..]) => (*c, Right::Points),
            _ => return refuse("this request"),
        };
        match names.get(name) {
            None => return refuse(&format!("access to the collection `{name}`")),
            Some(have) if (*have as u8) < need as u8 => {
                return refuse(&format!("this change of the collection `{name}`"))
            }
            _ => {}
        }
        if let Some(other) = others(body).into_iter().find(|n| !names.contains_key(*n)) {
            return refuse(&format!("access to the collection `{other}`"));
        }
        match path {
            ["collections", _, "snapshots"] if method == "GET" => {
                Ok(Some(names.keys().map(String::as_str).collect()))
            }
            ["collections", _, "snapshots", file]
                if snapshot::earlier(db, name)?.iter().any(|n| n == file) =>
            {
                Err(ApiError::NotFound(format!("Not found: Snapshot {file} not found")))
            }
            _ => Ok(None),
        }
    }
}

/// Other collections that a request reads.
fn others(body: &Value) -> Vec<&str> {
    match body {
        Value::Array(list) => list.iter().flat_map(others).collect(),
        Value::Object(o) => {
            let mut out = Vec::new();
            for (k, v) in o {
                match k.as_str() {
                    "lookup_from" | "with_lookup" => out.extend(v.as_str().or(v["collection"].as_str())),
                    "prefetch" | "searches" => out.extend(others(v)),
                    _ => {}
                }
            }
            out
        }
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The example of RFC 7515, appendix A.1, without its claims being understood.
    const SAMPLE: &str = "eyJ0eXAiOiJKV1QiLA0KICJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ.dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";

    #[test]
    fn bytes_become_text_and_come_back() {
        for (bytes, text) in [("", ""), ("f", "Zg"), ("fo", "Zm8"), ("foo", "Zm9v"), ("foob", "Zm9vYg")] {
            assert_eq!(encode(bytes.as_bytes()), text);
        }
        let all: Vec<u8> = (0..=255).collect();
        assert!((0..=256).all(|n| decode(&encode(&all[..n])).unwrap() == all[..n]));
    }

    #[test]
    fn signatures_are_checked() {
        let key = "AyM1SysPpbyDfgZld3umj1qzKObwVMkoqQ-EstJQLr_T-1qS0gZH75aKtMN3Yj0iPS4hcgUuTwjAzZr1Z9CAow";
        let key = decode(key).unwrap();
        let hmac = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &key);
        let (signed, signature) = SAMPLE.rsplit_once('.').unwrap();
        assert!(ring::hmac::verify(&hmac, signed.as_bytes(), &decode(signature).unwrap()).is_ok());
        assert!(Token::read(SAMPLE, "other").unwrap_err().contains("another key"));
        // Unsigned tokens.
        assert!(Token::read("eyJhbGciOiJub25lIn0.e30.", "other").is_err());
    }

    /// The check waits for the points of the collection, but not on the thread that answers
    /// requests.
    #[test]
    fn a_token_that_depends_on_a_point_is_checked_on_another_thread() {
        use crate::access::Access;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        db.create("c", json!({"vectors": {"v": {"size": 1, "distance": "Dot"}}})).unwrap();
        let point = json!({"points": [{"id": 1, "vector": {}, "payload": {"k": 1}}]});
        crate::api::handle(&db, &Access::Full, "PUT", &["collections", "c", "points"], &[], point).unwrap();
        let depends = |v: u64| {
            let exists = json!({"collection": "c", "matches": [{"key": "k", "value": v}]});
            let claims = json!({"access": "r", "value_exists": exists});
            Access::Token(Arc::new(Token::from_claims(&claims).unwrap()))
        };
        let path = ["collections".to_string(), "c".to_string()];
        let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        runtime.block_on(async {
            // A change holds the points for a while.
            let (c, (begun, begins)) = (db.find("c").unwrap(), std::sync::mpsc::channel());
            let change = std::thread::spawn(move || {
                let _held = c.parts[0].write();
                begun.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(1500));
            });
            begins.recv().unwrap();
            let who = depends(1);
            let check = who.admits(&db, "GET", &path, limits::USUAL);
            tokio::pin!(check);
            let early = tokio::time::timeout(Duration::from_millis(200), &mut check).await;
            assert!(early.is_err(), "the check kept the thread that answers requests");
            assert!(check.await.is_ok());
            change.join().unwrap();
            let missing = depends(2).admits(&db, "GET", &path, limits::USUAL).await;
            assert!(matches!(missing, Err(ApiError::Unauthorized(_))), "{missing:?}");
        });
    }

    #[test]
    fn claims_that_are_not_understood_give_no_access() {
        let rule = json!({"must": [{"key": "g", "match": {"value": "x"}}]});
        assert!(Token::from_claims(&json!({"access": [], "grauri_documents": {"a": rule}})).is_some());
        for bad in [
            json!({"access": "x"}),
            json!({"access": [{"collection": "a", "access": "m"}]}),
            json!({"access": [{"collection": "a", "access": "r", "payload": {"x": 1}}]}),
            json!({"access": [{"collection": "a", "access": "r"}, {"collection": "a", "access": "rw"}]}),
            json!({"acces": "r"}),
            json!([]),
            json!({"value_exists": {"collection": "a"}}),
            json!({"grauri_documents": {"a": rule}}),
            json!({"access": "r", "grauri_documents": {"a": rule}}),
            json!({"access": [], "grauri_documents": {}}),
            json!({"access": [], "grauri_documents": null}),
            json!({"access": [], "grauri_documents": [rule]}),
            json!({"access": [], "grauri_documents": {"a": rule, "b": {}}}),
            json!({"access": [{"collection": "a", "access": "r"}], "grauri_documents": {"a": rule}}),
        ] {
            assert!(Token::from_claims(&bad).is_none(), "{bad}");
        }
    }
}
