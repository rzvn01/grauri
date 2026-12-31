//! The routes of the REST API. Clients for Qdrant can use them.
use crate::access::{only_reads, Access};
use crate::backup::Backup;
use crate::collection::{ignored_settings, FULL_SCAN_KB};
use crate::db::{payloads_on_disk, Collection, Db, Mode, Selector, Update};
use crate::explain;
use crate::filter::Filter;
use crate::query::{self, Shape};
use crate::rights;
use crate::snapshot;
use crate::types::{ApiError, ApiResult, Point, PointId, Vector};
use serde_json::{json, Map, Value};
use std::sync::LazyLock;

/// REST version this server follows. Clients compare it with their own.
pub const API_LEVEL: &str = "1.20.0";

/// Commit of the sources this program was built from, or "unknown".
pub const COMMIT: &str = env!("GRAURI_COMMIT");

/// A name for this process and when it began. The program looks at it first of all.
pub static BEGAN: LazyLock<(String, String)> = LazyLock::new(|| {
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    (uuid::Uuid::new_v4().to_string(), now)
});

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

fn vectors_of(v: &Value) -> ApiResult<Vec<(String, Vector)>> {
    match v {
        Value::Null => Ok(Vec::new()),
        Value::Object(o) if !o.contains_key("indices") && !crate::text::is_document(v) => {
            o.iter().map(|(n, v)| Ok((n.clone(), Vector::parse(v)?))).collect()
        }
        v => Ok(vec![(String::new(), Vector::parse(v)?)]),
    }
}

fn payload_of(v: &Value) -> ApiResult<Map<String, Value>> {
    match v {
        Value::Null => Ok(Map::new()),
        Value::Object(o) => Ok(o.clone()),
        _ => Err(bad("payload must be an object")),
    }
}

fn points_of(body: &Value) -> ApiResult<Vec<Point>> {
    if let Some(list) = body["points"].as_array() {
        let one = |p: &Value| {
            Ok(Point {
                id: PointId::parse(&p["id"])?,
                payload: payload_of(&p["payload"])?,
                vectors: vectors_of(&p["vector"])?,
            })
        };
        return list.iter().map(one).collect();
    }
    let b = &body["batch"];
    let ids = b["ids"].as_array().ok_or_else(|| bad("`points` or `batch` is required"))?;
    let row = |list: &Value, i: usize| match list.as_array() {
        Some(a) if a.len() == ids.len() => Ok(a[i].clone()),
        _ => Err(bad("batch lists must have the same length")),
    };
    let one = |(i, id): (usize, &Value)| {
        let vectors = match &b["vectors"] {
            Value::Object(named) => named
                .iter()
                .map(|(n, l)| Ok((n.clone(), Vector::parse(&row(l, i)?)?)))
                .collect::<ApiResult<_>>()?,
            list => vectors_of(&row(list, i)?)?,
        };
        let payload =
            if b["payloads"].is_null() { Map::new() } else { payload_of(&row(&b["payloads"], i)?)? };
        Ok(Point { id: PointId::parse(id)?, payload, vectors })
    };
    ids.iter().enumerate().map(one).collect()
}

fn names_of(v: &Value) -> ApiResult<Vec<String>> {
    let list = v.as_array().ok_or_else(|| bad("a list of names is required"))?;
    list.iter().map(|x| x.as_str().map(String::from).ok_or_else(|| bad("names must be text"))).collect()
}

/// What decides whether an update may be carried out twice, see `Update::repeats`.
pub struct Outline {
    /// It names its points.
    pub named: bool,
    /// It has the same result whatever is stored.
    pub plain: bool,
}

/// The same rule as `Update::all_repeat`.
pub fn all_repeat(all: &[Outline]) -> bool {
    match all {
        [one] => one.named,
        _ => all.iter().all(|u| u.plain),
    }
}

/// Whether a request may be carried out a second time if nobody knows about the first time. Its
/// points can be many, and can still have texts instead of vectors, so they are passed over.
pub fn repeats(method: &str, path: &[&str], body: &[u8]) -> bool {
    use serde::de::IgnoredAny;
    #[derive(serde::Deserialize, Default)]
    #[serde(default)]
    struct Fields {
        filter: Option<IgnoredAny>,
        update_filter: Option<IgnoredAny>,
        update_mode: Option<String>,
        operations: Vec<std::collections::BTreeMap<String, Fields>>,
    }
    let one = |kind: &str, f: &Fields| {
        let named = f.filter.is_none() && f.update_filter.is_none();
        let always = f.update_mode.as_deref().is_none_or(|m| m == "upsert");
        Outline { named, plain: named && (kind == "upsert" && always || kind == "delete") }
    };
    let ["collections", _, "points", rest @ ..] = path else { return true };
    if only_reads(method, path) {
        return true;
    }
    let Ok(f) = serde_json::from_slice::<Fields>(body) else { return false };
    match rest {
        ["batch"] => {
            let all = f.operations.iter().flatten();
            all_repeat(&all.map(|(kind, f)| one(kind, f)).collect::<Vec<_>>())
        }
        _ => one("", &f).named,
    }
}

fn update_of(kind: &str, v: &Value) -> ApiResult<Update> {
    let only = Filter::parse(v.get("update_filter"))?;
    let mode = match v["update_mode"].as_str() {
        None | Some("upsert") => Mode::Upsert,
        Some("insert_only") => Mode::InsertOnly,
        Some("update_only") => Mode::UpdateOnly,
        Some(m) => return Err(bad(format!("unknown update mode `{m}`"))),
    };
    Ok(match kind {
        "upsert" => Update::Upsert { points: points_of(v)?, mode, only },
        "delete" => Update::Delete(Selector::parse(v)?),
        "set_payload" | "overwrite_payload" => Update::SetPayload {
            payload: payload_of(&v["payload"])?,
            at: v["key"].as_str().map(String::from),
            replace: kind == "overwrite_payload",
            to: Selector::parse(v)?,
        },
        "delete_payload" => Update::DeletePayload(names_of(&v["keys"])?, Selector::parse(v)?),
        "clear_payload" => Update::ClearPayload(Selector::parse(v)?),
        "update_vectors" => {
            let list = v["points"].as_array().ok_or_else(|| bad("`points` is required"))?;
            let one = |p: &Value| Ok((PointId::parse(&p["id"])?, vectors_of(&p["vector"])?));
            Update::SetVectors(list.iter().map(one).collect::<ApiResult<_>>()?, only)
        }
        "delete_vectors" => Update::DeleteVectors(names_of(&v["vector"])?, Selector::parse(v)?),
        _ => return Err(bad(format!("unknown update operation `{kind}`"))),
    })
}

fn info(c: &Collection) -> Value {
    let parts = c.read();
    let (inner, total) = (parts.settings(), parts.count(None));
    let g = &*c.config.read();
    let or = |v: &Value, d: Value| if v.is_null() { d } else { v.clone() };
    let schema: Map<String, Value> = inner
        .schema()
        .iter()
        .map(|(k, f)| {
            let mut v = json!({"data_type": f.kind, "points": total});
            if f.spec.is_object() {
                v["params"] = f.spec.clone();
            }
            (k.clone(), v)
        })
        .collect();
    let mut params = json!({
        "vectors": or(&g["vectors"], json!({})), "shard_number": c.divided(), "replication_factor": 1,
        "write_consistency_factor": 1, "on_disk_payload": payloads_on_disk(g)});
    if g["payload"].is_object() {
        params["payload"] = g["payload"].clone();
    }
    if !g["sparse_vectors"].is_null() {
        params["sparse_vectors"] = g["sparse_vectors"].clone();
    }
    let state = parts.state();
    let failed = state.payloads_failed.then(|| {
        "on_disk_payload: the cache directory cannot be written, so payloads are in memory".to_string()
    });
    let warnings: Vec<_> = ignored_settings(g, c.small.load(std::sync::atomic::Ordering::Relaxed))
        .into_iter()
        .chain(failed)
        .map(|m| json!({"message": m}))
        .collect();
    json!({
        "status": "green", "optimizer_status": "ok", "warnings": warnings,
        "points_count": total, "indexed_vectors_count": state.indexed, "segments_count": 1,
        "config": {
            "params": params,
            "hnsw_config": {"m": or(&g["hnsw_config"]["m"], json!(16)),
                "ef_construct": or(&g["hnsw_config"]["ef_construct"], json!(100)), "full_scan_threshold": or(&g["hnsw_config"]["full_scan_threshold"], json!(FULL_SCAN_KB))},
            "optimizer_config": {"deleted_threshold": 0.5, "vacuum_min_vector_number": 5000,
                "default_segment_number": 1, "flush_interval_sec": 0},
            "wal_config": {"wal_capacity_mb": 64, "wal_segments_ahead": 0},
            "quantization_config": g["quantization_config"], "metadata": g["metadata"]},
        "payload_schema": schema})
}

fn backup(db: &Db) -> ApiResult<&Backup> {
    db.backup.get().map(|b| &**b).ok_or_else(|| bad("backups are not set up; see GRAURI_BACKUP_URL"))
}

/// Answers a request if `who` may send it.
pub fn handle(
    db: &Db,
    who: &Access,
    method: &str,
    path: &[&str],
    args: &[(String, String)],
    mut body: Value,
) -> ApiResult<Value> {
    let visible = who.allow(db, method, path, &body)?;
    // Users and keys of a backup give rights, so only the main API key brings them back.
    let people = path == ["backups", "restore"] && ![Value::Null, json!(false)].contains(&body["accounts"]);
    if people && !matches!(who, Access::Full) {
        return Err(ApiError::Forbidden("accounts are restored only with the main API key".into()));
    }
    // Keys with rules only change collections without one.
    let rules = who.rules().filter(|_| only_reads(method, path));
    let _view = rules.clone().map(rights::enter);
    let inside = body["operations"].as_array().into_iter().flatten();
    let inside = inside.filter_map(Value::as_object).flatten().any(|(_, o)| !o["shard_key"].is_null());
    if inside || !body["shard_key"].is_null() {
        return Err(bad("`shard_key` is not supported"));
    }
    if let ["collections", _, "points", ..] = path {
        // Reads compute queries, writes compute documents.
        crate::models::fill(&mut body, only_reads(method, path))?;
    }
    who.note(db, method, path, &body);
    let (username, name) = who.name();
    let mut answer = match (method, path) {
        ("GET", ["users"]) => db.accounts.read().list_users(),
        ("POST", ["users"]) => db.change_accounts(|a| a.change_user(&body, username))?,
        ("GET", ["keys"]) => db.accounts.read().list_keys(),
        ("POST", ["keys"]) => db.change_accounts(|a| a.create_key(&body, name))?,
        ("PATCH", ["keys", id]) => db.change_accounts(|a| a.change_key(id, &body))?,
        ("DELETE", ["keys", id]) => db.change_accounts(|a| {
            if !a.keys.contains_key(*id) {
                return Err(ApiError::NotFound(format!("Not found: there is no key `{id}`")));
            }
            Ok((json!(true), vec![(format!("key/{id}"), None)]))
        })?,
        _ => route(db, method, path, args, body)?,
    };
    if rules.is_some() {
        rights::trim(path, &mut answer);
    }
    if let Some(names) = visible {
        let known = |v: &Value| v.as_str().is_some_and(|n| names.contains(&n));
        if let Some(all) = answer.get_mut("collections").and_then(Value::as_array_mut) {
            all.retain(|c| known(&c["name"]));
        }
        // A key for some collections is not told how many others there are.
        if let Some(n) = answer.pointer_mut("/collections/number_of_collections") {
            *n = json!(db.names().iter().filter(|c| names.contains(&c.as_str())).count());
        }
        if let (["collections", c, "snapshots"], Some(all)) = (path, answer.as_array_mut()) {
            let hidden = snapshot::earlier(db, c)?;
            all.retain(|s| !hidden.iter().any(|n| s["name"] == **n));
        }
        if let Some(all) = answer.get_mut("aliases").and_then(Value::as_array_mut) {
            all.retain(|a| known(&a["alias_name"]) && known(&a["collection_name"]));
        }
    }
    Ok(answer)
}

fn route(db: &Db, method: &str, path: &[&str], args: &[(String, String)], body: Value) -> ApiResult<Value> {
    let arg = |k: &str| args.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let done = |n: u64| {
        let status = if arg("wait") == Some("true") { "completed" } else { "acknowledged" };
        json!({"operation_id": n, "status": status})
    };
    Ok(match (method, path) {
        ("GET", ["collections"]) => {
            json!({"collections": db.names().iter().map(|n| json!({"name": n})).collect::<Vec<_>>()})
        }
        ("GET", ["info"]) => {
            let pages = std::fs::read_to_string("/proc/self/statm").ok();
            let pages = pages.and_then(|s| s.split(' ').nth(1)?.parse::<u64>().ok());
            let last = db.backup.get().map(|b| b.last.load(std::sync::atomic::Ordering::Relaxed));
            json!({
                "version": env!("CARGO_PKG_VERSION"), "models": crate::models::list(),
                "backups": last.is_some(), "last_backup": last.filter(|t| *t > 0),
                "backup_hours": db.backup.get().map(|b| b.plan.every.as_secs() / 3600),
                "leader": db.ha.as_ref().map(|ha| ha.state().leading),
                "own_volumes": db.ha.as_ref().is_some_and(|ha| ha.group().is_some()), "memory": pages.map(|n| n * 4096),
                "instance": std::env::var("HOSTNAME").ok(), "now": crate::accounts::now(),
                "disk": db.room().map(|(free, size, reserve)| json!({"free": free, "size": size, "reserve": reserve}))})
        }
        ("GET", ["aliases"]) => aliases(db, None),
        ("POST", ["collections", "aliases"]) => {
            db.change_aliases(&body["actions"])?;
            json!(true)
        }
        ("GET", ["collections", c]) => info(&*db.get(c)?),
        ("PUT", ["collections", c]) => {
            no_strict_mode(&body)?;
            db.create(c, body)?;
            json!(true)
        }
        ("PATCH", ["collections", c]) => {
            no_strict_mode(&body)?;
            let sparse = body["sparse_vectors"].as_object().into_iter().flatten();
            if sparse.into_iter().any(|(_, v)| !v["modifier"].is_null()) {
                return Err(bad("changing the `modifier` of a sparse vector is not supported"));
            }
            let keep = ["hnsw_config", "quantization_config", "metadata", "vectors"];
            let mut new: Map<_, _> = keep.iter().map(|k| (k.to_string(), body[*k].clone())).collect();
            for k in ["on_disk_payload", "payload"] {
                new.insert(k.into(), body["params"][k].clone());
            }
            db.change_settings(c, &Value::Object(new))?;
            json!(true)
        }
        ("PUT", ["collections", c, "vectors", name]) => done(db.add_vector(c, name, &body)?),
        ("DELETE", ["collections", c, "vectors", name]) => done(db.remove_vector(c, name)?),
        ("DELETE", ["collections", c]) => json!(db.delete(c)?),
        ("GET", ["collections", c, "cluster"]) => db.cluster(c)?,
        ("POST", ["collections", c, "cluster"]) => {
            let order = &body["move_shard"];
            if !order.is_object() {
                return Err(bad("only `move_shard` with `shard_id`, `from_peer_id` and `to_peer_id` works"));
            }
            let number = |k: &str| {
                let n = order[k].as_u64().and_then(|n| usize::try_from(n).ok());
                n.ok_or_else(|| bad(format!("`{k}` must be a number")))
            };
            db.move_part(c, number("shard_id")?, number("from_peer_id")?, number("to_peer_id")?)?;
            json!(true)
        }
        ("GET", ["collections", c, "exists"]) => json!({"exists": db.get(c).is_ok()}),
        ("GET", ["collections", c, "aliases"]) => aliases(db, Some(c)),
        ("PUT", ["collections", c, "index"]) => {
            let field = body["field_name"].as_str().ok_or_else(|| bad("`field_name` is required"))?;
            // Clients shorten such a path to the address of the collection when they delete it.
            if matches!(field, "." | "..") {
                return Err(bad("`field_name` must not be only dots"));
            }
            let s = &body["field_schema"];
            let keyword = json!("keyword");
            done(db.set_schema(c, field, Some(if s.is_null() { &keyword } else { s }))?)
        }
        ("DELETE", ["collections", c, "index", field]) => done(db.set_schema(c, field, None)?),
        ("PUT", ["collections", c, "points"]) => {
            let update = update_of("upsert", &body)?;
            // It needs several times the memory of the points, and the rest can take a while.
            drop(body);
            done(db.update(c, update)?)
        }
        ("POST", ["collections", c, "points", "delete"]) => done(db.update(c, update_of("delete", &body)?)?),
        ("POST", ["collections", c, "points", "payload"]) => {
            done(db.update(c, update_of("set_payload", &body)?)?)
        }
        ("PUT", ["collections", c, "points", "payload"]) => {
            done(db.update(c, update_of("overwrite_payload", &body)?)?)
        }
        ("POST", ["collections", c, "points", "payload", "delete"]) => {
            done(db.update(c, update_of("delete_payload", &body)?)?)
        }
        ("POST", ["collections", c, "points", "payload", "clear"]) => {
            done(db.update(c, update_of("clear_payload", &body)?)?)
        }
        ("PUT", ["collections", c, "points", "vectors"]) => {
            let update = update_of("update_vectors", &body)?;
            drop(body);
            done(db.update(c, update)?)
        }
        ("POST", ["collections", c, "points", "vectors", "delete"]) => {
            done(db.update(c, update_of("delete_vectors", &body)?)?)
        }
        ("POST", ["collections", c, "points", "batch"]) => {
            let list = body["operations"].as_array().ok_or_else(|| bad("`operations` is required"))?;
            let parse = |o: &Value| {
                let (k, v) =
                    o.as_object().and_then(|o| o.iter().next()).ok_or_else(|| bad("empty operation"))?;
                update_of(k, v)
            };
            let updates: Vec<Update> = list.iter().map(parse).collect::<ApiResult<_>>()?;
            Value::Array(db.update_all(c, updates)?.into_iter().map(done).collect())
        }
        ("POST", ["collections", c, "points"]) => {
            let ids = body["ids"].as_array().ok_or_else(|| bad("`ids` is required"))?;
            let ids: Vec<PointId> = ids.iter().map(PointId::parse).collect::<ApiResult<_>>()?;
            let (c, shape) = (db.get(c)?, Shape::new(&body, true));
            let parts = c.read();
            let keys: Vec<_> = parts.find(&ids).into_iter().flatten().collect();
            let found = parts.points(&keys, &shape);
            Value::Array(found.into_iter().flatten().map(Value::Object).collect())
        }
        ("POST", ["collections", c, "points", "scroll"]) => query::scroll(&*db.get(c)?, &body)?,
        ("POST", ["collections", c, "points", "count"]) => query::count(&*db.get(c)?, &body)?,
        ("POST", ["collections", c, "facet"]) => query::facet(&*db.get(c)?, &body)?,
        ("POST", ["collections", c, "points", "query"]) => {
            json!({"points": query::query(db, c, &body)?})
        }
        ("POST", ["collections", c, "points", "explain"]) => explain::explain(db, c, &body)?,
        ("POST", ["collections", c, "points", "query", "batch"]) => query::batch(db, c, &body)?,
        ("POST", ["collections", c, "points", "query", "groups"]) => query::groups(db, c, &body)?,
        ("POST", ["collections", c, "points", "search", "matrix", kind @ ("pairs" | "offsets")]) => {
            query::matrix(db, c, &body, *kind == "offsets")?
        }
        ("POST", ["collections", c, "points", "search"]) => {
            Value::Array(query::query(db, c, &query::from_search(&body)?)?)
        }
        ("POST", ["collections", c, "points", "search", "batch"]) => {
            let list = body["searches"].as_array().ok_or_else(|| bad("`searches` is required"))?;
            let one = |b: &Value| Ok(Value::Array(query::query(db, c, &query::from_search(b)?)?));
            Value::Array(list.iter().map(one).collect::<ApiResult<_>>()?)
        }
        ("POST", ["collections", c, "points", "search", "groups"]) => {
            query::groups(db, c, &query::from_search(&body)?)?
        }
        ("POST", ["collections", c, "points", "recommend"]) => {
            Value::Array(query::query(db, c, &query::from_recommend(&body))?)
        }
        ("POST", ["collections", c, "points", "recommend", "batch"]) => {
            older(&body, |b| query::query(db, c, &query::from_recommend(b)))?
        }
        ("POST", ["collections", c, "points", "recommend", "groups"]) => {
            query::groups(db, c, &query::from_recommend(object(&body)?))?
        }
        ("POST", ["collections", c, "points", "discover"]) => {
            Value::Array(query::query(db, c, &query::from_discover(object(&body)?))?)
        }
        ("POST", ["collections", c, "points", "discover", "batch"]) => {
            older(&body, |b| query::query(db, c, &query::from_discover(b)))?
        }
        // A single node: no cluster, and nothing to report.
        ("GET", ["cluster"]) => json!({"status": "disabled"}),
        ("GET", ["telemetry"]) => {
            let (id, began) = &*BEGAN;
            let build = env!("CARGO_PKG_VERSION");
            json!({
                "id": id, "app": {"name": "grauri", "version": API_LEVEL, "build": build, "startup": began},
                "collections": {"number_of_collections": db.names().len()}, "cluster": {"enabled": false}})
        }
        ("GET", ["issues"]) => json!({"issues": []}),
        ("GET", ["backups"]) => backup(db)?.list()?,
        ("POST", ["backups"]) => backup(db)?.run(db)?,
        ("POST", ["backups", "check"]) => backup(db)?.check(db, &body)?,
        ("GET", ["backups", "running"]) => backup(db)?.activity(),
        ("POST", ["backups", "restore"]) => backup(db)?.restore(db, &body)?,
        ("POST", ["backups", "restore", "preview"]) => backup(db)?.preview(&body)?,
        ("GET", ["snapshots"]) => snapshot::list(db, None)?,
        ("GET", ["deleted", "snapshots"]) => snapshot::deleted(db)?,
        ("POST", ["snapshots"]) => snapshot::create(db, None)?,
        ("DELETE", ["snapshots", file]) => snapshot::delete(db, None, file)?,
        ("PUT", ["snapshots", "recover"]) => {
            let from = body["location"].as_str().ok_or_else(|| bad("`location` is required"))?;
            snapshot::recover(db, None, from, body["replace"] == json!(true))?
        }
        ("GET", ["collections", c, "snapshots"]) => snapshot::list(db, Some(c))?,
        ("POST", ["collections", c, "snapshots"]) => snapshot::create(db, Some(c))?,
        ("DELETE", ["collections", c, "snapshots", file]) => snapshot::delete(db, Some(c), file)?,
        ("PUT", ["collections", c, "snapshots", "recover"]) => {
            let from = body["location"].as_str().ok_or_else(|| bad("`location` is required"))?;
            snapshot::recover(db, Some(c), from, true)?
        }
        ("GET", ["collections", c, "points", id]) => {
            let v = id.parse::<u64>().map_or_else(|_| json!(id), |n| json!(n));
            let (c, id) = (db.get(c)?, PointId::parse(&v)?);
            let shape = Shape::new(&json!({"with_vector": true}), true);
            let parts = c.read();
            let found = parts.find(&[id]).pop().flatten().and_then(|k| parts.points(&[k], &shape).pop()?);
            Value::Object(found.ok_or_else(|| {
                ApiError::NotFound(format!("Not found: Point with id {v} does not exists!"))
            })?)
        }
        _ => return Err(ApiError::NotFound(format!("{method} /{} is not supported", path.join("/")))),
    })
}

/// Nothing enforces strict mode, so no collection may look as if it had it.
fn no_strict_mode(body: &Value) -> ApiResult<()> {
    match &body["strict_mode_config"]["enabled"] {
        Value::Null | Value::Bool(false) => Ok(()),
        _ => Err(bad("strict mode is not supported: `enabled` in `strict_mode_config` must be false")),
    }
}

/// The older requests are objects, and so is each one in a batch.
fn object(body: &Value) -> ApiResult<&Value> {
    if body.is_object() || body.is_null() {
        return Ok(body);
    }
    Err(bad("the request must be an object"))
}

/// A batch of older requests: the points of each one in `searches`.
fn older(body: &Value, one: impl Fn(&Value) -> ApiResult<Vec<Value>>) -> ApiResult<Value> {
    let list = body["searches"].as_array().ok_or_else(|| bad("`searches` is required"))?;
    let all = list.iter().map(|b| Ok(Value::Array(one(object(b)?)?)));
    Ok(Value::Array(all.collect::<ApiResult<_>>()?))
}

fn aliases(db: &Db, only: Option<&str>) -> Value {
    let all = db.aliases();
    let list = all.iter().filter(|(_, to)| only.is_none_or(|c| c == *to));
    json!({"aliases": list.map(|(a, c)| json!({"alias_name": a, "collection_name": c})).collect::<Vec<_>>()})
}

/// A request as tests send it: within the limits of a reader, and with a path in one piece.
#[cfg(test)]
pub fn ask(db: &Db, who: &Access, method: &str, path: &str, body: Value) -> ApiResult<Value> {
    let path: Vec<&str> = path.split('/').collect();
    crate::limits::run(only_reads(method, &path), || handle(db, who, method, &path, &[], body)).0
}
