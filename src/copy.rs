//! `grauri copy`: moves collections from one server to another. Both can be Grauri
//! or Qdrant, because only their common REST interface is used.
use crate::s3::{roots, Connector};
use axum::body::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{json, Map, Value};
use std::time::{Duration, Instant};

pub const USAGE: &str = "\
usage: grauri copy <from> <to> [collection] ...

Copies collections with their settings, indexes, points and aliases, for example
  grauri copy http://qdrant:6333 http://grauri:6333
Without names, all collections are copied. Collections that exist at the target are
not touched, unless --continue is given: then their points are written again. Stop
changes at the source first, or run it a second time with --continue.

Environment: FROM_API_KEY, TO_API_KEY, and CA_FILE for certificates of a private
authority (PEM).";

const PAGE: usize = 256;

type Result<T> = std::result::Result<T, String>;

struct Server {
    url: String,
    key: Option<String>,
    client: Client<Connector, Full<Bytes>>,
}

/// Texts of a server, without characters that control a terminal.
fn plain_text(s: &str) -> String {
    s.chars().map(|c| if c.is_control() { '?' } else { c }).collect()
}

fn encode(name: &str) -> String {
    percent_encoding::utf8_percent_encode(name, percent_encoding::NON_ALPHANUMERIC).to_string()
}

impl Server {
    fn new(url: &str, key: &str, ca: Option<&str>) -> Result<Server> {
        if !url.starts_with("http://") && !url.starts_with("https://") {
            return Err(format!("{url}: addresses start with http:// or https://"));
        }
        let client = Client::builder(TokioExecutor::new()).build(Connector { tls: roots(ca)?, proxy: None });
        let key = std::env::var(key).ok().filter(|k| !k.is_empty());
        Ok(Server { url: url.trim_end_matches('/').to_string(), key, client })
    }

    async fn call(&self, method: &str, path: &str, body: Option<&Value>) -> Result<Value> {
        let raw = body.map_or_else(Bytes::new, |b| b.to_string().into());
        let at = format!("{method} {}{path}", self.url);
        let mut last = String::new();
        // Every request can be sent again without harm.
        for attempt in 0..6u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(250 << attempt)).await;
            }
            let mut r = hyper::Request::builder().method(method).uri(format!("{}{path}", self.url));
            if let Some(k) = &self.key {
                r = r.header("api-key", k);
            }
            let r = r.header("content-type", "application/json").body(Full::new(raw.clone()));
            let r = r.map_err(|e| format!("{at}: {e}"))?;
            let answer = tokio::time::timeout(Duration::from_secs(120), async {
                let r = self.client.request(r).await.map_err(|e| {
                    let cause = std::error::Error::source(&e).map(|s| format!(": {s}"));
                    format!("{e}{}", cause.unwrap_or_default())
                })?;
                let status = r.status();
                let body = http_body_util::Limited::new(r.into_body(), 1 << 30).collect().await;
                let body = body.map_err(|e| e.to_string())?.to_bytes();
                Ok::<_, String>((status, body))
            });
            match answer.await {
                Err(_) => last = "no answer in 120 seconds".into(),
                Ok(Err(e)) => last = e,
                Ok(Ok((status, body))) => {
                    let v: Value = serde_json::from_slice(&body).unwrap_or_default();
                    if status.is_success() {
                        return Ok(v["result"].clone());
                    }
                    let why = v["status"]["error"].as_str().map_or_else(|| status.to_string(), String::from);
                    if !status.is_server_error() && status.as_u16() != 429 {
                        return Err(format!("{at}: {why}"));
                    }
                    last = why;
                }
            }
        }
        Err(format!("{at}: {last}"))
    }

    async fn count(&self, name: &str) -> Result<u64> {
        let path = format!("/collections/{}/points/count", encode(name));
        let v = self.call("POST", &path, Some(&json!({"exact": true}))).await?;
        v["count"].as_u64().ok_or_else(|| "the answer has no count".into())
    }
}

fn names(v: &Value, list: &str, key: &str) -> Vec<String> {
    v[list].as_array().into_iter().flatten().filter_map(|x| Some(x[key].as_str()?.to_string())).collect()
}

/// Settings for the new collection, from the description of the old one.
fn settings(info: &Value) -> Value {
    let (config, params) = (&info["config"], &info["config"]["params"]);
    let mut out = Map::new();
    for (key, v) in [
        ("vectors", &params["vectors"]),
        ("sparse_vectors", &params["sparse_vectors"]),
        ("on_disk_payload", &params["on_disk_payload"]),
        ("payload", &params["payload"]),
        ("hnsw_config", &config["hnsw_config"]),
        ("quantization_config", &config["quantization_config"]),
        ("metadata", &config["metadata"]),
    ] {
        if !v.is_null() {
            out.insert(key.into(), v.clone());
        }
    }
    out.entry("vectors").or_insert_with(|| json!({}));
    Value::Object(out)
}

async fn copy(from: &Server, to: &Server, name: &str, again: bool) -> Result<bool> {
    let path = format!("/collections/{}", encode(name));
    let there = to.call("GET", &format!("{path}/exists"), None).await?["exists"] == json!(true);
    if there && !again {
        println!("{}: exists at the target, not copied (see --continue)", plain_text(name));
        return Ok(false);
    }
    let info = from.call("GET", &path, None).await?;
    if info["config"]["params"]["sharding_method"] == json!("custom") {
        return Err(format!("{name}: collections with shard keys cannot be copied"));
    }
    if !there {
        to.call("PUT", &path, Some(&settings(&info))).await?;
    }
    for (field, v) in info["payload_schema"].as_object().into_iter().flatten() {
        let kind = if v["params"].is_object() { &v["params"] } else { &v["data_type"] };
        let body = json!({"field_name": field, "field_schema": kind});
        to.call("PUT", &format!("{path}/index?wait=true"), Some(&body)).await?;
    }
    let total = from.count(name).await?;
    let (scroll, upsert) = (format!("{path}/points/scroll"), format!("{path}/points?wait=true"));
    let read = |offset: Value| {
        let body = json!({"limit": PAGE, "offset": offset, "with_payload": true, "with_vector": true});
        let scroll = &scroll;
        async move { from.call("POST", scroll, Some(&body)).await }
    };
    let (mut done, mut shown) = (0u64, Instant::now());
    let mut page = read(Value::Null).await?;
    loop {
        let points: Vec<Value> = page["points"]
            .as_array_mut()
            .into_iter()
            .flatten()
            .map(|p| {
                let vector = p["vector"].take();
                let vector = if vector.is_null() { json!({}) } else { vector };
                json!({"id": p["id"], "payload": p["payload"].take(), "vector": vector})
            })
            .collect();
        done += points.len() as u64;
        let next = page["next_page_offset"].take();
        let body = json!({"points": points});
        let write = async {
            if points.is_empty() {
                return Ok(Value::Null);
            }
            to.call("PUT", &upsert, Some(&body)).await
        };
        if next.is_null() {
            write.await?;
            break;
        }
        // The next page is fetched while this one is stored.
        let (stored, following) = tokio::join!(write, read(next));
        stored?;
        page = following?;
        if shown.elapsed() > Duration::from_secs(5) {
            shown = Instant::now();
            println!("{}: {done} of {total} points", plain_text(name));
        }
    }
    let (now, have) = (from.count(name).await?, to.count(name).await?);
    if now != have {
        return Err(format!(
            "{name}: the source has {now} points, the target {have}. Run it again with --continue"
        ));
    }
    println!("{}: {have} points copied", plain_text(name));
    Ok(true)
}

/// Copies collections between two servers, as the arguments of the command say.
pub async fn run(args: &[String]) -> Result<()> {
    let (options, plain): (Vec<&String>, Vec<&String>) = args.iter().partition(|a| a.starts_with("--"));
    let again = options.iter().any(|o| *o == "--continue");
    if options.iter().any(|o| *o != "--continue") || plain.len() < 2 {
        return Err(USAGE.into());
    }
    let ca = match std::env::var("CA_FILE") {
        Ok(f) => Some(std::fs::read_to_string(&f).map_err(|e| format!("{f}: {e}"))?),
        Err(_) => None,
    };
    let from = Server::new(plain[0], "FROM_API_KEY", ca.as_deref())?;
    let to = Server::new(plain[1], "TO_API_KEY", ca.as_deref())?;
    if from.url == to.url {
        return Err("source and target are the same".into());
    }
    let mut wanted: Vec<String> = plain[2..].iter().map(|s| s.to_string()).collect();
    if wanted.is_empty() {
        wanted = names(&from.call("GET", "/collections", None).await?, "collections", "name");
        wanted.sort();
    }
    let mut copied = Vec::new();
    for name in &wanted {
        if copy(&from, &to, name, again).await.map_err(|e| plain_text(&e))? {
            copied.push(name.clone());
        }
    }
    let aliases = from.call("GET", "/aliases", None).await?;
    let have = names(&to.call("GET", "/aliases", None).await?, "aliases", "alias_name");
    for a in aliases["aliases"].as_array().into_iter().flatten() {
        let (alias, name) =
            (a["alias_name"].as_str().unwrap_or_default(), a["collection_name"].as_str().unwrap_or_default());
        if copied.iter().any(|c| c == name) && !have.iter().any(|h| h == alias) {
            let new = json!({"actions": [{"create_alias": {"alias_name": alias, "collection_name": name}}]});
            to.call("POST", "/collections/aliases", Some(&new)).await?;
            println!("{}: alias {}", plain_text(name), plain_text(alias));
        }
    }
    println!("{} of {} collections copied", copied.len(), wanted.len());
    Ok(())
}
