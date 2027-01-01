//! gRPC interface. Every call is translated into the request the REST interface
//! would receive, so both share one implementation.
#![allow(deprecated)]
use crate::access::{only_reads, only_reads_grpc, Access, Keys, MEANT, READ_LIMIT, STRICT, WHO};
use crate::answer::{self, MADE};
use crate::api;
use crate::db::Db;
use crate::engine::Error;
use crate::limits;
use crate::memory;
use crate::relay::{refused_grpc, Relay};
use crate::types::ApiError;
use serde_json::{json, Map, Value as Json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tonic::{Request, Response, Status};

#[allow(clippy::all)]
pub mod pb {
    tonic::include_proto!("qdrant");
}
use pb::*;

type Reply<T> = Result<Response<T>, Status>;

#[derive(Clone)]
pub struct Service {
    pub db: Arc<Db>,
}

fn bad(m: &str) -> Status {
    Status::invalid_argument(m)
}

/// Tells the relay to try the leader.
fn elsewhere(tried: &'static str) -> Status {
    let mut s = Status::unavailable("this instance does not lead");
    s.metadata_mut().insert(crate::relay::RETRY, tonic::metadata::MetadataValue::from_static(tried));
    s
}

/// Too much goes on at this moment. Clients know the name of the header from HTTP.
fn busy(why: String) -> Status {
    let mut s = Status::resource_exhausted(why);
    s.metadata_mut().insert("retry-after", tonic::metadata::MetadataValue::from_static(answer::RETRY));
    s
}

/// The status if there is no memory for an answer that is ready.
fn no_room(e: ApiError) -> Status {
    match e {
        ApiError::Busy(why) => busy(why),
        ApiError::BadRequest(why) => Status::invalid_argument(why),
        e => Status::internal(format!("{e:?}")),
    }
}

/// Whether a request may be carried out a second time if nobody knows about the first time: it
/// has to name its points. See `Update::repeats`.
pub fn repeats(path: &str, body: &[u8]) -> bool {
    use prost::Message;
    fn read<T: Message + Default>(body: &[u8]) -> Option<T> {
        // A flag for compressed messages and the length come first.
        T::decode(body.strip_prefix(&[0])?.get(4..)?).ok()
    }
    let named = |s: Option<PointsSelector>| {
        matches!(
            s.and_then(|s| s.points_selector_one_of),
            Some(points_selector::PointsSelectorOneOf::Points(_))
        )
    };
    let Some(kind) = path.strip_prefix("/qdrant.Points/") else { return true };
    let found = match kind {
        "Upsert" => read::<UpsertPoints>(body).map(|r| r.update_filter.is_none()),
        "UpdateVectors" => read::<UpdatePointVectors>(body).map(|r| r.update_filter.is_none()),
        "Delete" => read::<DeletePoints>(body).map(|r| named(r.points)),
        "ClearPayload" => read::<ClearPayloadPoints>(body).map(|r| named(r.points)),
        "SetPayload" | "OverwritePayload" => read::<SetPayloadPoints>(body).map(|r| named(r.points_selector)),
        "DeletePayload" => read::<DeletePayloadPoints>(body).map(|r| named(r.points_selector)),
        "DeleteVectors" => read::<DeletePointVectors>(body).map(|r| named(r.points_selector)),
        "UpdateBatch" => read::<UpdateBatchPoints>(body).and_then(|r| {
            use points_update_operation::Operation as O;
            let one = |o: PointsUpdateOperation| {
                let only = |named| api::Outline { named, plain: false };
                let delete = |to| {
                    let named = named(to);
                    api::Outline { named, plain: named }
                };
                Some(match o.operation? {
                    O::Upsert(x) => {
                        let named = x.update_filter.is_none();
                        api::Outline { named, plain: named && x.update_mode.unwrap_or(0) == 0 }
                    }
                    O::DeletePoints(x) => delete(x.points),
                    O::DeleteDeprecated(to) => delete(Some(to)),
                    O::SetPayload(x) => only(named(x.points_selector)),
                    O::OverwritePayload(x) => only(named(x.points_selector)),
                    O::DeletePayload(x) => only(named(x.points_selector)),
                    O::ClearPayload(x) => only(named(x.points)),
                    O::ClearPayloadDeprecated(to) => only(named(Some(to))),
                    O::UpdateVectors(x) => only(x.update_filter.is_none()),
                    O::DeleteVectors(x) => only(named(x.points_selector)),
                })
            };
            Some(api::all_repeat(&r.operations.into_iter().map(one).collect::<Option<Vec<_>>>()?))
        }),
        _ => Some(true),
    };
    found.unwrap_or(false)
}

fn unsupported<T>(what: &str) -> Result<T, Status> {
    Err(Status::invalid_argument(format!("{what} is not supported")))
}

tokio::task_local! {
    /// Estimated memory of the upload in work.
    static NEED: usize;
}

/// Points would end up in the wrong place if this was ignored.
fn no_shard_key(key: &Option<ShardKeySelector>) -> Result<(), Status> {
    match key {
        Some(k) if !k.shard_keys.is_empty() => unsupported("`shard_key_selector`"),
        _ => Ok(()),
    }
}

impl Service {
    async fn call(
        &self,
        method: &'static str,
        path: &[&str],
        wait: Option<bool>,
        body: Json,
    ) -> Result<(Json, f64), Status> {
        let args = vec![("wait".to_string(), wait.unwrap_or(false).to_string())];
        self.send(method, path, args, body).await
    }

    /// A search or another request that reads points. It can have a `timeout`, in seconds.
    async fn read(&self, path: &[&str], timeout: Option<u64>, body: Json) -> Result<(Json, f64), Status> {
        let args = timeout.map(|t| ("timeout".to_string(), t.to_string()));
        self.send("POST", path, args.into_iter().collect(), body).await
    }

    async fn send(
        &self,
        method: &'static str,
        path: &[&str],
        args: Vec<(String, String)>,
        body: Json,
    ) -> Result<(Json, f64), Status> {
        let start = Instant::now();
        let (db, reads) = (self.db.clone(), only_reads(method, path));
        let time = if reads { limits::asked(&args).map_err(|why| bad(&why))? } else { None };
        let path: Vec<String> = path.iter().map(|p| p.to_string()).collect();
        let who = WHO.try_with(Access::clone).unwrap_or(Access::Denied);
        let need = NEED.try_with(|n| *n).unwrap_or(0);
        let strict = STRICT.try_with(|s| *s).unwrap_or(false);
        let meant = MEANT.try_with(|m| *m).unwrap_or(None);
        let turn = (who.turn().await, limits::change(reads).await);
        let work = move || {
            let _turn = turn;
            let _meant = crate::db::meant_for(meant);
            let _strict = crate::far::strict(strict);
            let path: Vec<&str> = path.iter().map(String::as_str).collect();
            // Large requests may have to begin again, so what they ask for is kept.
            let mut body = Some(body);
            let mut ask = || if reads { body.clone() } else { body.take() }.unwrap_or_default();
            let done =
                limits::run_patiently(reads, time, || api::handle(&db, &who, method, &path, &args, ask()));
            memory::done(need);
            done
        };
        let (result, held) =
            tokio::task::spawn_blocking(work).await.map_err(|_| Status::internal("internal error"))?;
        // Kept until the answer is sent.
        let _ = MADE.try_with(|m| m.borrow_mut().push(held));
        match result {
            Ok(v) => Ok((v, start.elapsed().as_secs_f64())),
            Err(e) => Err(self.refuse(e)),
        }
    }

    /// The status for a request that failed.
    fn refuse(&self, e: ApiError) -> Status {
        match e {
            ApiError::BadRequest(m) => Status::invalid_argument(m),
            ApiError::NotFound(m) => Status::not_found(m),
            ApiError::Query(f) if f.code == "bad_request" => Status::invalid_argument(f.message),
            ApiError::Query(f) => Status::not_found(f.message),
            ApiError::Conflict(m) => Status::already_exists(m),
            ApiError::Unauthorized(m) => Status::unauthenticated(m),
            ApiError::Forbidden(m) => Status::permission_denied(m),
            ApiError::Outside(m) => Status::unavailable(m),
            // Limits of the server, no mistakes of the request: clients try again after the first.
            ApiError::Busy(m) => busy(m),
            ApiError::Late(m) => Status::deadline_exceeded(m),
            ApiError::Standby => elsewhere("no"),
            ApiError::Storage(Error::Fenced | Error::Stopped(_)) if self.db.ha.is_some() => {
                elsewhere("maybe")
            }
            ApiError::Storage(Error::Fenced) => {
                eprintln!("{}; stopping", Error::Fenced);
                std::process::exit(4);
            }
            ApiError::Storage(e @ (Error::Full(_) | Error::Memory(..))) => {
                Status::resource_exhausted(e.to_string())
            }
            ApiError::Storage(e) => {
                eprintln!("write failed: {e}");
                let mut said = e.to_string();
                // Nobody else has the contents, so the client learns how to keep them.
                if self.db.ha.is_none() && self.db.found_damage() {
                    said += &format!(". {}", crate::engine::AFTER_DAMAGE);
                }
                Status::resource_exhausted(said)
            }
        }
    }

    async fn points(
        &self,
        method: &'static str,
        collection: &str,
        path: &[&str],
        wait: Option<bool>,
        body: Json,
    ) -> Reply<PointsOperationResponse> {
        let path = [&["collections", collection], path].concat();
        let (v, time) = self.call(method, &path, wait, body).await?;
        Ok(Response::new(PointsOperationResponse { result: Some(update_result(&v)), time, usage: None }))
    }

    async fn query(
        &self,
        collection: &str,
        timeout: Option<u64>,
        body: Json,
    ) -> Result<(Vec<ScoredPoint>, f64), Status> {
        let (v, time) = self.read(&["collections", collection, "points", "query"], timeout, body).await?;
        Ok((list(&v["points"]).iter().map(scored).collect(), time))
    }

    async fn batch(
        &self,
        collection: &str,
        timeout: Option<u64>,
        bodies: Vec<Json>,
    ) -> Result<(Vec<BatchResult>, f64), Status> {
        self.batch_with(collection, timeout, bodies, false).await
    }

    /// `alone` lets a query fail without the others.
    async fn batch_with(
        &self,
        collection: &str,
        timeout: Option<u64>,
        bodies: Vec<Json>,
        alone: bool,
    ) -> Result<(Vec<BatchResult>, f64), Status> {
        let path = ["collections", collection, "points", "query", "batch"];
        let body = json!({"searches": bodies, "on_error": if alone { "fail_query" } else { "fail_batch" }});
        let (v, time) = self.read(&path, timeout, body).await?;
        let error = |e: &Json| {
            let code = match e["code"].as_str() {
                Some("point_not_found") => QueryBatchErrorCode::PointNotFound,
                Some("not_found") => QueryBatchErrorCode::NotFound,
                Some("bad_request") => QueryBatchErrorCode::BadRequest,
                _ => QueryBatchErrorCode::Other,
            };
            QueryBatchError {
                code: code as i32,
                message: text(&e["message"]),
                point_id: to_id(&e["point_id"]),
            }
        };
        let one = |r: &Json| BatchResult {
            result: list(&r["points"]).iter().map(scored).collect(),
            error: r.get("error").map(error),
        };
        Ok((list(&v).iter().map(one).collect(), time))
    }

    /// A standby may be slightly behind, so requests for the newest state go to the
    /// leader. The relay repeats them there with a header.
    fn newest(&self, head: &tonic::metadata::MetadataMap, wanted: bool) -> Result<(), Status> {
        let asked = head.contains_key(crate::relay::NEWEST);
        if wanted && !asked && self.db.ha.is_some() {
            return Err(elsewhere("no"));
        }
        Ok(())
    }

    async fn matrix(&self, r: SearchMatrixPoints, kind: &str) -> Result<(Json, f64), Status> {
        no_shard_key(&r.shard_key_selector)?;
        let path = ["collections", &r.collection_name, "points", "search", "matrix", kind];
        let body =
            json!({"filter": filter(r.filter)?, "sample": r.sample, "limit": r.limit, "using": r.using});
        self.read(&path, r.timeout, body).await
    }

    async fn groups(
        &self,
        collection: &str,
        timeout: Option<u64>,
        body: Json,
    ) -> Result<(GroupsResult, f64), Status> {
        let path = ["collections", collection, "points", "query", "groups"];
        let (v, time) = self.read(&path, timeout, body).await?;
        let group = |g: &Json| {
            let kind = match &g["id"] {
                Json::String(s) => group_id::Kind::StringValue(s.clone()),
                n => match n.as_u64() {
                    Some(n) => group_id::Kind::UnsignedValue(n),
                    None => group_id::Kind::IntegerValue(n.as_i64().unwrap_or_default()),
                },
            };
            let hits = list(&g["hits"]).iter().map(scored).collect();
            PointGroup {
                id: Some(GroupId { kind: Some(kind) }),
                hits,
                lookup: g.get("lookup").map(retrieved),
            }
        };
        Ok((GroupsResult { groups: list(&v["groups"]).iter().map(group).collect() }, time))
    }
}

// ---------- values ----------

fn list(v: &Json) -> &[Json] {
    v.as_array().map_or(&[], |a| a)
}

fn text(v: &Json) -> String {
    v.as_str().unwrap_or_default().to_string()
}

fn from_value(v: Value) -> Json {
    use value::Kind::*;
    match v.kind {
        None | Some(NullValue(_)) => Json::Null,
        Some(DoubleValue(x)) => json!(x),
        Some(IntegerValue(x)) => json!(x),
        Some(StringValue(x)) => json!(x),
        Some(BoolValue(x)) => json!(x),
        Some(StructValue(x)) => from_map(x.fields),
        Some(ListValue(x)) => x.values.into_iter().map(from_value).collect(),
    }
}

fn from_map(m: HashMap<String, Value>) -> Json {
    Json::Object(m.into_iter().map(|(k, v)| (k, from_value(v))).collect())
}

fn to_value(v: &Json) -> Value {
    use value::Kind::*;
    let kind = match v {
        Json::Null => NullValue(0),
        Json::Bool(x) => BoolValue(*x),
        Json::Number(n) => {
            n.as_i64().map_or_else(|| DoubleValue(n.as_f64().unwrap_or_default()), IntegerValue)
        }
        Json::String(x) => StringValue(x.clone()),
        Json::Array(a) => ListValue(pb::ListValue { values: a.iter().map(to_value).collect() }),
        Json::Object(o) => StructValue(Struct { fields: to_map(o) }),
    };
    Value { kind: Some(kind) }
}

fn to_map(o: &Map<String, Json>) -> HashMap<String, Value> {
    o.iter().map(|(k, v)| (k.clone(), to_value(v))).collect()
}

fn payload(v: &Json) -> HashMap<String, Value> {
    v.as_object().map(to_map).unwrap_or_default()
}

fn from_id(id: PointId) -> Result<Json, Status> {
    match id.point_id_options {
        Some(point_id::PointIdOptions::Num(n)) => Ok(json!(n)),
        Some(point_id::PointIdOptions::Uuid(u)) => Ok(json!(u)),
        None => Err(bad("point id is empty")),
    }
}

fn need_id(id: Option<PointId>) -> Result<Json, Status> {
    from_id(id.ok_or_else(|| bad("point id is required"))?)
}

fn ids(list: Vec<PointId>) -> Result<Vec<Json>, Status> {
    list.into_iter().map(from_id).collect()
}

fn to_id(v: &Json) -> Option<PointId> {
    let id = match v {
        Json::Null => return None,
        Json::String(s) => point_id::PointIdOptions::Uuid(s.clone()),
        n => point_id::PointIdOptions::Num(n.as_u64().unwrap_or_default()),
    };
    Some(PointId { point_id_options: Some(id) })
}

// ---------- vectors ----------

fn document(d: Document) -> Json {
    json!({"text": d.text, "model": d.model, "options": from_map(d.options)})
}

fn picture(i: Image) -> Json {
    json!({"image": i.image.map(from_value).unwrap_or_default(), "model": i.model, "options": from_map(i.options)})
}

fn multi(m: MultiDenseVector) -> Json {
    json!(m.vectors.into_iter().map(|v| v.data).collect::<Vec<_>>())
}

fn from_vector(v: Vector) -> Result<Json, Status> {
    use vector::Vector::*;
    Ok(match v.vector {
        Some(Dense(d)) => json!(d.data),
        Some(Sparse(s)) => json!({"indices": s.indices, "values": s.values}),
        Some(MultiDense(m)) => multi(m),
        Some(Document(d)) => document(d),
        Some(Image(i)) => picture(i),
        Some(_) => return unsupported("inference for objects"),
        // Older clients.
        None => match (v.indices, v.vectors_count) {
            (Some(i), _) => json!({"indices": i.data, "values": v.data}),
            (None, Some(n)) if n > 0 && !v.data.is_empty() && v.data.len().is_multiple_of(n as usize) => {
                json!(v.data.chunks(v.data.len() / n as usize).collect::<Vec<_>>())
            }
            _ => json!(v.data),
        },
    })
}

fn from_vectors(v: Option<Vectors>) -> Result<Json, Status> {
    match v.and_then(|v| v.vectors_options) {
        None => Ok(Json::Null),
        Some(vectors::VectorsOptions::Vector(v)) => from_vector(v),
        Some(vectors::VectorsOptions::Vectors(n)) => {
            let all: Result<Map<_, _>, Status> =
                n.vectors.into_iter().map(|(k, v)| Ok((k, from_vector(v)?))).collect();
            Ok(Json::Object(all?))
        }
    }
}

fn floats(v: &Json) -> Vec<f32> {
    list(v).iter().map(|x| x.as_f64().unwrap_or_default() as f32).collect()
}

fn to_vector(v: &Json) -> VectorOutput {
    use vector_output::Vector::*;
    let vector = if v.is_object() {
        let indices = list(&v["indices"]).iter().map(|x| x.as_u64().unwrap_or_default() as u32).collect();
        Sparse(SparseVector { values: floats(&v["values"]), indices })
    } else if list(v).first().is_some_and(Json::is_array) {
        MultiDense(MultiDenseVector {
            vectors: list(v).iter().map(|r| DenseVector { data: floats(r) }).collect(),
        })
    } else {
        Dense(DenseVector { data: floats(v) })
    };
    VectorOutput { vector: Some(vector), ..VectorOutput::default() }
}

fn to_vectors(v: &Json) -> Option<VectorsOutput> {
    use vectors_output::VectorsOptions::*;
    let all = match v {
        Json::Null => return None,
        Json::Object(o) => Vectors(NamedVectorsOutput {
            vectors: o.iter().map(|(k, v)| (k.clone(), to_vector(v))).collect(),
        }),
        one => Vector(to_vector(one)),
    };
    Some(VectorsOutput { vectors_options: Some(all) })
}

fn from_input(v: Option<VectorInput>) -> Result<Json, Status> {
    use vector_input::Variant::*;
    match v.and_then(|v| v.variant).ok_or_else(|| bad("vector is empty"))? {
        Id(i) => from_id(i),
        Dense(d) => Ok(json!(d.data)),
        Sparse(s) => Ok(json!({"indices": s.indices, "values": s.values})),
        MultiDense(m) => Ok(multi(m)),
        Document(d) => Ok(document(d)),
        Image(i) => Ok(picture(i)),
        _ => unsupported("inference for objects"),
    }
}

// ---------- filters ----------

fn point(p: Option<GeoPoint>) -> Json {
    p.map_or(Json::Null, |p| json!({"lat": p.lat, "lon": p.lon}))
}

fn ring(r: GeoLineString) -> Json {
    json!({"points": r.points.into_iter().map(|p| point(Some(p))).collect::<Vec<_>>()})
}

fn time(t: Option<prost_types::Timestamp>) -> Json {
    let at = t.and_then(|t| chrono::DateTime::from_timestamp(t.seconds, t.nanos.max(0) as u32));
    at.map_or(Json::Null, |t| json!(t.to_rfc3339()))
}

fn conditions(list: Vec<Condition>) -> Result<Vec<Json>, Status> {
    use condition::ConditionOneOf::*;
    let one = |c: Condition| {
        Ok(match c.condition_one_of.ok_or_else(|| bad("condition is empty"))? {
            Field(f) => return field(f),
            IsEmpty(k) => json!({"is_empty": {"key": k.key}}),
            IsNull(k) => json!({"is_null": {"key": k.key}}),
            HasId(h) => json!({"has_id": ids(h.has_id)?}),
            Filter(f) => filter(Some(f))?,
            Nested(n) => json!({"nested": {"key": n.key, "filter": filter(n.filter)?}}),
            HasVector(h) => json!({"has_vector": h.has_vector}),
            Slice(s) => json!({"slice": {"total": s.total, "index": s.index}}),
        })
    };
    list.into_iter().map(one).collect()
}

fn field(f: FieldCondition) -> Result<Json, Status> {
    if f.is_empty == Some(true) {
        return Ok(json!({"is_empty": {"key": f.key}}));
    }
    if f.is_null == Some(true) {
        return Ok(json!({"is_null": {"key": f.key}}));
    }
    let mut out = json!({"key": f.key});
    if f.is_empty == Some(false) || f.is_null == Some(false) {
        let kind = if f.is_empty.is_some() { "is_empty" } else { "is_null" };
        return Ok(json!({"must_not": [{kind: out}]}));
    }
    if let Some(m) = f.r#match {
        use r#match::MatchValue::*;
        out["match"] = match m.match_value.ok_or_else(|| bad("match is empty"))? {
            Keyword(x) => json!({"value": x}),
            Integer(x) => json!({"value": x}),
            Boolean(x) => json!({"value": x}),
            Text(x) => json!({"text": x}),
            TextAny(x) => json!({"text_any": x}),
            Phrase(x) => json!({"phrase": x}),
            Prefix(x) => json!({"prefix": x}),
            Substring(x) => json!({"substring": x}),
            Keywords(x) => json!({"any": x.strings}),
            Integers(x) => json!({"any": x.integers}),
            ExceptKeywords(x) => json!({"except": x.strings}),
            ExceptIntegers(x) => json!({"except": x.integers}),
        };
    }
    if let Some(r) = f.range {
        out["range"] = json!({"lt": r.lt, "gt": r.gt, "gte": r.gte, "lte": r.lte});
    }
    if let Some(r) = f.datetime_range {
        out["range"] = json!({"lt": time(r.lt), "gt": time(r.gt), "gte": time(r.gte), "lte": time(r.lte)});
    }
    if let Some(r) = f.values_count {
        out["values_count"] = json!({"lt": r.lt, "gt": r.gt, "gte": r.gte, "lte": r.lte});
    }
    if let Some(b) = f.geo_bounding_box {
        out["geo_bounding_box"] =
            json!({"top_left": point(b.top_left), "bottom_right": point(b.bottom_right)});
    }
    if let Some(r) = f.geo_radius {
        out["geo_radius"] = json!({"center": point(r.center), "radius": r.radius});
    }
    if let Some(p) = f.geo_polygon {
        let inner: Vec<Json> = p.interiors.into_iter().map(ring).collect();
        out["geo_polygon"] = json!({"exterior": p.exterior.map(ring), "interiors": inner});
    }
    Ok(out)
}

fn filter(f: Option<Filter>) -> Result<Json, Status> {
    let Some(f) = f else { return Ok(Json::Null) };
    let mut out = json!({
        "must": conditions(f.must)?, "should": conditions(f.should)?, "must_not": conditions(f.must_not)?});
    if let Some(m) = f.min_should {
        out["min_should"] = json!({"conditions": conditions(m.conditions)?, "min_count": m.min_count});
    }
    Ok(out)
}

fn selector(s: Option<PointsSelector>) -> Result<Json, Status> {
    use points_selector::PointsSelectorOneOf::*;
    match s.and_then(|s| s.points_selector_one_of).ok_or_else(|| bad("points selector is required"))? {
        Points(p) => Ok(json!({"points": ids(p.ids)?})),
        Filter(f) => Ok(json!({"filter": filter(Some(f))?})),
    }
}

fn with(mut base: Json, more: Json) -> Json {
    if let (Some(b), Json::Object(m)) = (base.as_object_mut(), more) {
        b.extend(m);
    }
    base
}

// ---------- queries ----------

fn with_payload(s: Option<WithPayloadSelector>) -> Json {
    use with_payload_selector::SelectorOptions::*;
    match s.and_then(|s| s.selector_options) {
        None => Json::Null,
        Some(Enable(b)) => json!(b),
        Some(Include(i)) => json!({"include": i.fields}),
        Some(Exclude(e)) => json!({"exclude": e.fields}),
    }
}

fn with_vector(s: Option<WithVectorsSelector>) -> Json {
    use with_vectors_selector::SelectorOptions::*;
    match s.and_then(|s| s.selector_options) {
        None => Json::Null,
        Some(Enable(b)) => json!(b),
        Some(Include(i)) => json!(i.names),
    }
}

fn params(p: Option<SearchParams>) -> Result<Json, Status> {
    let Some(p) = p else { return Ok(Json::Null) };
    let idf = p.idf.map(|i| Ok::<_, Status>(json!({"corpus": filter(i.corpus)?}))).transpose()?;
    let q = p.quantization.map(|q| json!({"rescore": q.rescore, "oversampling": q.oversampling}));
    Ok(json!({"hnsw_ef": p.hnsw_ef, "exact": p.exact, "indexed_only": p.indexed_only, "quantization": q,
        "idf": idf}))
}

fn order(o: OrderBy) -> Json {
    let direction = if o.direction == Some(Direction::Desc as i32) { "desc" } else { "asc" };
    let from = o.start_from.and_then(|s| s.value).map_or(Json::Null, |v| match v {
        start_from::Value::Float(x) => json!(x),
        start_from::Value::Integer(x) => json!(x),
        start_from::Value::Timestamp(t) => time(Some(t)),
        start_from::Value::Datetime(s) => json!(s),
    });
    json!({"key": o.key, "direction": direction, "start_from": from})
}

fn strategy(s: Option<i32>) -> Json {
    match s.map(RecommendStrategy::try_from) {
        Some(Ok(RecommendStrategy::BestScore)) => json!("best_score"),
        Some(Ok(RecommendStrategy::SumScores)) => json!("sum_scores"),
        _ => Json::Null,
    }
}

fn pairs(c: Option<ContextInput>) -> Result<Vec<Json>, Status> {
    let one = |p: ContextInputPair| {
        Ok(json!({"positive": from_input(p.positive)?, "negative": from_input(p.negative)?}))
    };
    c.map(|c| c.pairs).unwrap_or_default().into_iter().map(one).collect()
}

fn from_query(q: Option<Query>) -> Result<Json, Status> {
    use query::Variant::*;
    let Some(q) = q else { return Ok(Json::Null) };
    let inputs =
        |l: Vec<VectorInput>| l.into_iter().map(|v| from_input(Some(v))).collect::<Result<Vec<_>, _>>();
    Ok(match q.variant.ok_or_else(|| bad("query is empty"))? {
        Nearest(v) => json!({"nearest": from_input(Some(v))?}),
        Recommend(r) => json!({"recommend": {
            "positive": inputs(r.positive)?, "negative": inputs(r.negative)?, "strategy": strategy(r.strategy)}}),
        Discover(d) => json!({"discover": {"target": from_input(d.target)?, "context": pairs(d.context)?}}),
        Context(c) => json!({"context": pairs(Some(c))?}),
        OrderBy(o) => json!({"order_by": order(o)}),
        Fusion(f) => json!({"fusion": if f == pb::Fusion::Dbsf as i32 { "dbsf" } else { "rrf" }}),
        Sample(_) => json!({"sample": "random"}),
        NearestWithMmr(n) => {
            let m = n.mmr.unwrap_or_default();
            json!({"nearest": from_input(n.nearest)?,
                "mmr": {"diversity": m.diversity, "candidates_limit": m.candidates_limit}})
        }
        Rrf(r) => json!({"rrf": {"k": r.k, "weights": r.weights}}),
        Dbsf(d) if d.weights.is_empty() => json!({"fusion": "dbsf"}),
        Dbsf(d) => json!({"dbsf": {"weights": d.weights}}),
        Formula(f) => {
            json!({"formula": expression(f.expression.map(Box::new))?, "defaults": from_map(f.defaults)})
        }
        RelevanceFeedback(r) => {
            let one = |f: FeedbackItem| Ok(json!({"example": from_input(f.example)?, "score": f.score}));
            let feedback = r.feedback.into_iter().map(one).collect::<Result<Vec<_>, Status>>()?;
            let Some(feedback_strategy::Variant::Naive(n)) = r.strategy.and_then(|s| s.variant) else {
                return Err(bad("`strategy` is required"));
            };
            json!({"relevance_feedback": {"target": from_input(r.target)?, "feedback": feedback,
                "strategy": {"naive": {"a": n.a, "b": n.b, "c": n.c}}}})
        }
        Text(t) => {
            let text_query::Scoring::Bm25(p) =
                t.scoring.unwrap_or(text_query::Scoring::Bm25(Bm25Params::default()));
            json!({"text": {"query": t.query, "scoring": {"bm25": {"k": p.k, "b": p.b}}}})
        }
    })
}

fn expression(e: Option<Box<Expression>>) -> Result<Json, Status> {
    use expression::Variant::*;
    let one = |e: Option<Box<Expression>>| expression(e);
    let many = |l: Vec<Expression>| {
        l.into_iter().map(|e| expression(Some(Box::new(e)))).collect::<Result<Vec<_>, _>>()
    };
    let decay = |d: Box<DecayParamsExpression>| {
        let target = d.target.map(|t| expression(Some(t))).transpose()?;
        Ok::<_, Status>(
            json!({"x": expression(d.x)?, "target": target, "scale": d.scale, "midpoint": d.midpoint}),
        )
    };
    Ok(match e.and_then(|e| e.variant).ok_or_else(|| bad("expression is empty"))? {
        Constant(x) => json!(x),
        Variable(x) => json!(x),
        Condition(c) => conditions(vec![c])?.remove(0),
        GeoDistance(g) => json!({"geo_distance": {"origin": point(g.origin), "to": g.to}}),
        Datetime(x) => json!({"datetime": x}),
        DatetimeKey(x) => json!({"datetime_key": x}),
        Mult(m) => json!({"mult": many(m.mult)?}),
        Sum(m) => json!({"sum": many(m.sum)?}),
        Max(m) => json!({"max": many(m.max)?}),
        Min(m) => json!({"min": many(m.min)?}),
        Div(d) => {
            json!({"div": {"left": one(d.left)?, "right": one(d.right)?, "by_zero_default": d.by_zero_default}})
        }
        Pow(p) => json!({"pow": {"base": one(p.base)?, "exponent": one(p.exponent)?}}),
        Neg(x) => json!({"neg": one(Some(x))?}),
        Abs(x) => json!({"abs": one(Some(x))?}),
        Sqrt(x) => json!({"sqrt": one(Some(x))?}),
        Exp(x) => json!({"exp": one(Some(x))?}),
        Log10(x) => json!({"log10": one(Some(x))?}),
        Ln(x) => json!({"ln": one(Some(x))?}),
        Acosh(x) => json!({"acosh": one(Some(x))?}),
        ExpDecay(d) => json!({"exp_decay": decay(d)?}),
        GaussDecay(d) => json!({"gauss_decay": decay(d)?}),
        LinDecay(d) => json!({"lin_decay": decay(d)?}),
    })
}

fn text_index(p: TextIndexParams) -> Json {
    let names = ["word", "prefix", "whitespace", "word", "multilingual", "code"];
    let mut out = json!({"type": "text", "tokenizer": names.get(p.tokenizer as usize).unwrap_or(&"word")});
    let mut set = |k: &str, v: Json| {
        if !v.is_null() {
            out[k] = v;
        }
    };
    set("lowercase", json!(p.lowercase));
    set("min_token_len", json!(p.min_token_len));
    set("max_token_len", json!(p.max_token_len));
    set("ascii_folding", json!(p.ascii_folding));
    set("phrase_matching", json!(p.phrase_matching));
    set("stopwords", json!(p.stopwords.map(|s| json!({"languages": s.languages, "custom": s.custom}))));
    set(
        "stemmer",
        match p.stemmer.and_then(|s| s.stemming_params) {
            Some(stemming_algorithm::StemmingParams::Snowball(s)) => {
                json!({"type": "snowball", "language": s.language})
            }
            Some(stemming_algorithm::StemmingParams::Disabled(_)) => json!({"type": "none"}),
            None => Json::Null,
        },
    );
    if p.scoring.is_some() {
        set("scoring", json!({"type": "bm25"}));
    }
    out
}

fn lookup_from(l: Option<LookupLocation>) -> Json {
    l.map_or(Json::Null, |l| json!({"collection": l.collection_name, "vector": l.vector_name}))
}

/// The older requests look for the unnamed vector unless told otherwise.
fn old_lookup_from(l: Option<LookupLocation>) -> Json {
    lookup_from(l.map(|l| LookupLocation { vector_name: l.vector_name.or(Some(String::new())), ..l }))
}

fn with_lookup(w: Option<WithLookup>) -> Json {
    w.map_or(Json::Null, |w| {
        json!({"collection": w.collection, "with_payload": with_payload(w.with_payload),
            "with_vector": with_vector(w.with_vectors)})
    })
}

fn prefetch(list: Vec<PrefetchQuery>) -> Result<Vec<Json>, Status> {
    let one = |p: PrefetchQuery| {
        Ok(
            json!({"lookup_from": lookup_from(p.lookup_from), "prefetch": prefetch(p.prefetch)?, "query": from_query(p.query)?, "using": p.using,
            "filter": filter(p.filter)?, "params": params(p.params)?, "score_threshold": p.score_threshold,
            "limit": p.limit}),
        )
    };
    list.into_iter().map(one).collect()
}

fn query_body(q: QueryPoints) -> Result<Json, Status> {
    no_shard_key(&q.shard_key_selector)?;
    Ok(
        json!({"lookup_from": lookup_from(q.lookup_from), "prefetch": prefetch(q.prefetch)?, "query": from_query(q.query)?, "using": q.using,
        "filter": filter(q.filter)?, "params": params(q.params)?, "score_threshold": q.score_threshold,
        "limit": q.limit, "offset": q.offset, "with_payload": with_payload(q.with_payload),
        "with_vector": with_vector(q.with_vectors)}),
    )
}

fn old_vector(data: Vec<f32>, indices: Option<SparseIndices>) -> Json {
    match indices {
        Some(i) => json!({"indices": i.data, "values": data}),
        None => json!(data),
    }
}

fn search_body(s: SearchPoints) -> Result<Json, Status> {
    no_shard_key(&s.shard_key_selector)?;
    Ok(
        json!({"query": old_vector(s.vector, s.sparse_indices), "using": s.vector_name, "filter": filter(s.filter)?,
        "limit": s.limit, "offset": s.offset, "params": params(s.params)?, "score_threshold": s.score_threshold,
        "with_payload": with_payload(s.with_payload), "with_vector": with_vector(s.with_vectors)}),
    )
}

fn examples(ids_: Vec<PointId>, vectors: Vec<Vector>) -> Result<Vec<Json>, Status> {
    let mut out = ids(ids_)?;
    for v in vectors {
        out.push(from_vector(v)?);
    }
    Ok(out)
}

fn recommend_body(r: RecommendPoints) -> Result<Json, Status> {
    no_shard_key(&r.shard_key_selector)?;
    let query = json!({"recommend": {"positive": examples(r.positive, r.positive_vectors)?,
        "negative": examples(r.negative, r.negative_vectors)?, "strategy": strategy(r.strategy)}});
    Ok(
        json!({"lookup_from": old_lookup_from(r.lookup_from), "query": query, "using": r.using, "filter": filter(r.filter)?, "limit": r.limit, "offset": r.offset,
        "params": params(r.params)?, "score_threshold": r.score_threshold,
        "with_payload": with_payload(r.with_payload), "with_vector": with_vector(r.with_vectors)}),
    )
}

fn example(v: Option<VectorExample>) -> Result<Json, Status> {
    match v.and_then(|v| v.example).ok_or_else(|| bad("example is empty"))? {
        vector_example::Example::Id(i) => from_id(i),
        vector_example::Example::Vector(v) => from_vector(v),
    }
}

fn discover_body(d: DiscoverPoints) -> Result<Json, Status> {
    no_shard_key(&d.shard_key_selector)?;
    let pair = |p: ContextExamplePair| {
        Ok(json!({"positive": example(p.positive)?, "negative": example(p.negative)?}))
    };
    let context = d.context.into_iter().map(pair).collect::<Result<Vec<_>, Status>>()?;
    let query = match d.target.and_then(|t| t.target) {
        Some(target_vector::Target::Single(t)) => {
            json!({"discover": {"target": example(Some(t))?, "context": context}})
        }
        None => json!({"context": context}),
    };
    Ok(
        json!({"lookup_from": old_lookup_from(d.lookup_from), "query": query, "using": d.using, "filter": filter(d.filter)?, "limit": d.limit, "offset": d.offset,
        "params": params(d.params)?, "with_payload": with_payload(d.with_payload),
        "with_vector": with_vector(d.with_vectors)}),
    )
}

// ---------- results ----------

fn order_value(v: &Json) -> Option<OrderValue> {
    let variant = match v.as_i64() {
        Some(i) => order_value::Variant::Int(i),
        None => order_value::Variant::Float(v.as_f64()?),
    };
    Some(OrderValue { variant: Some(variant) })
}

fn scored(p: &Json) -> ScoredPoint {
    ScoredPoint {
        id: to_id(&p["id"]),
        payload: payload(&p["payload"]),
        score: p["score"].as_f64().unwrap_or_default() as f32,
        version: p["version"].as_u64().unwrap_or_default(),
        vectors: to_vectors(&p["vector"]),
        shard_key: None,
        order_value: order_value(&p["order_value"]),
    }
}

fn retrieved(p: &Json) -> RetrievedPoint {
    RetrievedPoint {
        id: to_id(&p["id"]),
        payload: payload(&p["payload"]),
        vectors: to_vectors(&p["vector"]),
        shard_key: None,
        order_value: order_value(&p["order_value"]),
    }
}

fn update_result(v: &Json) -> UpdateResult {
    let done = v["status"] == "completed";
    let status = if done { UpdateStatus::Completed } else { UpdateStatus::Acknowledged };
    UpdateResult { operation_id: v["operation_id"].as_u64(), status: status as i32 }
}

// ---------- updates ----------

fn structs(points: Vec<PointStruct>) -> Result<Vec<Json>, Status> {
    let one = |p: PointStruct| {
        Ok(json!({"id": need_id(p.id)?, "payload": from_map(p.payload), "vector": from_vectors(p.vectors)?}))
    };
    points.into_iter().map(one).collect()
}

fn point_vectors(points: Vec<PointVectors>) -> Result<Vec<Json>, Status> {
    points
        .into_iter()
        .map(|p| Ok(json!({"id": need_id(p.id)?, "vector": from_vectors(p.vectors)?})))
        .collect()
}

fn mode(m: Option<i32>) -> &'static str {
    match m.map(UpdateMode::try_from) {
        Some(Ok(UpdateMode::InsertOnly)) => "insert_only",
        Some(Ok(UpdateMode::UpdateOnly)) => "update_only",
        _ => "upsert",
    }
}

fn operation(o: PointsUpdateOperation) -> Result<Json, Status> {
    use points_update_operation::Operation as O;
    let key = match &o.operation {
        Some(O::Upsert(x)) => &x.shard_key_selector,
        Some(O::DeletePoints(x)) => &x.shard_key_selector,
        Some(O::SetPayload(x)) => &x.shard_key_selector,
        Some(O::OverwritePayload(x)) => &x.shard_key_selector,
        Some(O::DeletePayload(x)) => &x.shard_key_selector,
        Some(O::ClearPayload(x)) => &x.shard_key_selector,
        Some(O::UpdateVectors(x)) => &x.shard_key_selector,
        Some(O::DeleteVectors(x)) => &x.shard_key_selector,
        _ => &None,
    };
    no_shard_key(key)?;
    use points_update_operation::Operation::*;
    let names = |v: Option<VectorsSelector>| v.map(|v| v.names).unwrap_or_default();
    Ok(match o.operation.ok_or_else(|| bad("operation is empty"))? {
        Upsert(u) => {
            json!({"upsert": {"points": structs(u.points)?, "update_filter": filter(u.update_filter)?,
            "update_mode": mode(u.update_mode)}})
        }
        DeleteDeprecated(s) => json!({"delete": selector(Some(s))?}),
        DeletePoints(d) => json!({"delete": selector(d.points)?}),
        SetPayload(s) => json!({"set_payload":
            with(selector(s.points_selector)?, json!({"payload": from_map(s.payload), "key": s.key}))}),
        OverwritePayload(s) => json!({"overwrite_payload":
            with(selector(s.points_selector)?, json!({"payload": from_map(s.payload), "key": s.key}))}),
        DeletePayload(d) => {
            json!({"delete_payload": with(selector(d.points_selector)?, json!({"keys": d.keys}))})
        }
        ClearPayloadDeprecated(s) => json!({"clear_payload": selector(Some(s))?}),
        ClearPayload(c) => json!({"clear_payload": selector(c.points)?}),
        UpdateVectors(u) => json!({"update_vectors": {"points": point_vectors(u.points)?,
            "update_filter": filter(u.update_filter)?}}),
        DeleteVectors(d) => json!({"delete_vectors":
            with(selector(d.points_selector)?, json!({"vector": names(d.vectors)}))}),
    })
}

// ---------- collections ----------

fn hnsw(h: Option<HnswConfigDiff>) -> Json {
    h.map_or(Json::Null, |h| {
        json!({"m": h.m, "ef_construct": h.ef_construct, "full_scan_threshold": h.full_scan_threshold,
            "payload_m": h.payload_m})
    })
}

fn product(p: ProductQuantization) -> Json {
    let names = ["x4", "x8", "x16", "x32", "x64"];
    json!({"product": {"compression": names.get(p.compression as usize).unwrap_or(&"x16")}})
}

fn binary(b: BinaryQuantization) -> Json {
    let names = ["one_bit", "two_bits", "one_and_half_bits"];
    json!({"binary": {"encoding": b.encoding.and_then(|e| names.get(e as usize))}})
}

fn turbo(t: TurboQuantization) -> Json {
    let names = ["bits1", "bits1_5", "bits2", "bits4", "bits8"];
    json!({"turbo": {"bits": t.bits.and_then(|b| names.get(b as usize))}})
}

fn quantization(q: Option<QuantizationConfig>) -> Json {
    use quantization_config::Quantization::*;
    q.and_then(|q| q.quantization).map_or(Json::Null, |q| match q {
        Scalar(s) => json!({"scalar": {"type": "int8", "quantile": s.quantile}}),
        Product(p) => product(p),
        Binary(b) => binary(b),
        Turboquant(t) => turbo(t),
    })
}

fn new_quantization(q: Option<QuantizationConfigDiff>) -> Json {
    use quantization_config_diff::Quantization::*;
    q.and_then(|q| q.quantization).map_or(Json::Null, |q| match q {
        Scalar(s) => json!({"scalar": {"type": "int8", "quantile": s.quantile}}),
        Product(p) => product(p),
        Binary(b) => binary(b),
        Turboquant(t) => turbo(t),
        Disabled(_) => json!("Disabled"),
    })
}

const DATATYPES: [&str; 7] = ["float32", "float32", "uint8", "float16", "turbo4", "turbo8", "turbo16"];

fn vector_params(p: VectorParams) -> Result<Json, Status> {
    let distance = Distance::try_from(p.distance).unwrap_or_default().as_str_name();
    let mut out = json!({"size": p.size, "distance": distance});
    let mut set = |k: &str, v: Json| {
        if !v.is_null() {
            out[k] = v;
        }
    };
    set("hnsw_config", hnsw(p.hnsw_config));
    set("quantization_config", quantization(p.quantization_config));
    set("on_disk", json!(p.on_disk));
    set("datatype", json!(p.datatype.and_then(|d| DATATYPES.get(d as usize))));
    set("multivector_config", p.multivector_config.map_or(Json::Null, |_| json!({"comparator": "max_sim"})));
    Ok(out)
}

/// Names of the values of `Memory`.
const MEMORY: [&str; 4] = ["unknown", "cold", "cached", "pinned"];

fn payload_storage(p: Option<PayloadStorageParams>) -> Json {
    let place = p.and_then(|p| p.memory).and_then(|m| MEMORY.get(m as usize));
    place.map_or(Json::Null, |m| json!({"memory": m}))
}

fn create_body(c: CreateCollection) -> Result<Json, Status> {
    let mut out = json!({});
    out["vectors"] = match c.vectors_config.and_then(|v| v.config) {
        None => json!({}),
        Some(vectors_config::Config::Params(p)) => vector_params(p)?,
        Some(vectors_config::Config::ParamsMap(m)) => {
            let all: Result<Map<_, _>, Status> =
                m.map.into_iter().map(|(k, v)| Ok((k, vector_params(v)?))).collect();
            Json::Object(all?)
        }
    };
    if let Some(s) = c.sparse_vectors_config {
        let one = |p: SparseVectorParams| match p.modifier {
            Some(m) if m == Modifier::Idf as i32 => json!({"modifier": "idf"}),
            _ => json!({}),
        };
        out["sparse_vectors"] = Json::Object(s.map.into_iter().map(|(k, v)| (k, one(v))).collect());
    }
    let more = [
        ("hnsw_config", hnsw(c.hnsw_config)),
        ("quantization_config", quantization(c.quantization_config)),
        ("shard_number", json!(c.shard_number)),
        ("on_disk_payload", json!(c.on_disk_payload)),
        ("payload", payload_storage(c.payload)),
        ("replication_factor", json!(c.replication_factor)),
        ("write_consistency_factor", json!(c.write_consistency_factor)),
        ("metadata", if c.metadata.is_empty() { Json::Null } else { from_map(c.metadata) }),
        ("strict_mode_config", strict_mode(c.strict_mode_config)),
    ];
    for (k, v) in more.into_iter().filter(|(_, v)| !v.is_null()) {
        out[k] = v;
    }
    Ok(out)
}

/// Strict mode that is switched on, which the request for REST refuses. Everything else of it
/// has no effect.
fn strict_mode(s: Option<StrictModeConfig>) -> Json {
    match s.and_then(|s| s.enabled) {
        Some(true) => json!({"enabled": true}),
        _ => Json::Null,
    }
}

fn to_hnsw(h: &Json) -> Option<HnswConfigDiff> {
    h.is_object().then(|| HnswConfigDiff {
        m: h["m"].as_u64(),
        ef_construct: h["ef_construct"].as_u64(),
        full_scan_threshold: h["full_scan_threshold"].as_u64(),
        payload_m: h["payload_m"].as_u64(),
        ..HnswConfigDiff::default()
    })
}

fn to_quantization(q: &Json) -> Option<QuantizationConfig> {
    use quantization_config::Quantization::*;
    let place = |v: &Json, names: &[&str]| names.iter().position(|n| v == n).map(|i| i as i32);
    let (kind, v) = q.as_object()?.iter().find(|(_, v)| v.is_object())?;
    let found = match kind.as_str() {
        "scalar" => Scalar(ScalarQuantization {
            r#type: QuantizationType::Int8 as i32,
            quantile: v["quantile"].as_f64().map(|q| q as f32),
            ..ScalarQuantization::default()
        }),
        "product" => Product(ProductQuantization {
            compression: place(&v["compression"], &["x4", "x8", "x16", "x32", "x64"])?,
            ..ProductQuantization::default()
        }),
        "binary" => Binary(BinaryQuantization {
            encoding: place(&v["encoding"], &["one_bit", "two_bits", "one_and_half_bits"]),
            ..BinaryQuantization::default()
        }),
        _ => Turboquant(TurboQuantization {
            bits: place(&v["bits"], &["bits1", "bits1_5", "bits2", "bits4", "bits8"]),
            ..TurboQuantization::default()
        }),
    };
    Some(QuantizationConfig { quantization: Some(found) })
}

fn to_vector_params(v: &Json) -> VectorParams {
    VectorParams {
        size: v["size"].as_u64().unwrap_or_default(),
        distance: Distance::from_str_name(v["distance"].as_str().unwrap_or_default()).unwrap_or_default()
            as i32,
        hnsw_config: to_hnsw(&v["hnsw_config"]),
        quantization_config: to_quantization(&v["quantization_config"]),
        on_disk: v["on_disk"].as_bool(),
        datatype: v["datatype"]
            .as_str()
            .and_then(|d| DATATYPES[1..].iter().position(|x| *x == d))
            .map(|i| i as i32 + 1),
        multivector_config: v["multivector_config"].is_object().then(MultiVectorConfig::default),
        ..VectorParams::default()
    }
}

fn collection_info(v: &Json) -> CollectionInfo {
    let params = &v["config"]["params"];
    let vectors = &params["vectors"];
    let vectors = if vectors["size"].is_u64() {
        vectors_config::Config::Params(to_vector_params(vectors))
    } else {
        let map = vectors
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.clone(), to_vector_params(v)))
            .collect();
        vectors_config::Config::ParamsMap(VectorParamsMap { map })
    };
    let sparse = params["sparse_vectors"].as_object().map(|o| {
        let one = |v: &Json| SparseVectorParams {
            index: None,
            modifier: (v["modifier"] == "idf").then_some(Modifier::Idf as i32),
        };
        SparseVectorConfig { map: o.iter().map(|(k, v)| (k.clone(), one(v))).collect() }
    });
    let kind = |v: &Json| {
        let mut name = text(v);
        name[..1.min(v.as_str().map_or(0, str::len))].make_ascii_uppercase();
        PayloadSchemaType::from_str_name(&name).unwrap_or(PayloadSchemaType::UnknownType) as i32
    };
    let schema = v["payload_schema"].as_object().into_iter().flatten();
    let schema = schema.map(|(k, v)| {
        (
            k.clone(),
            PayloadSchemaInfo {
                data_type: kind(&v["data_type"]),
                params: None,
                points: v["points"].as_u64(),
            },
        )
    });
    let o = &v["config"]["optimizer_config"];
    CollectionInfo {
        status: CollectionStatus::Green as i32,
        optimizer_status: Some(OptimizerStatus { ok: true, error: String::new() }),
        segments_count: 1,
        config: Some(CollectionConfig {
            quantization_config: to_quantization(&v["config"]["quantization_config"]),
            params: Some(CollectionParams {
                shard_number: 1,
                on_disk_payload: params["on_disk_payload"] == true,
                payload: params["payload"].is_object().then(|| PayloadStorageParams {
                    memory: MEMORY.iter().position(|m| params["payload"]["memory"] == *m).map(|i| i as i32),
                }),
                vectors_config: Some(VectorsConfig { config: Some(vectors) }),
                replication_factor: Some(1),
                write_consistency_factor: Some(1),
                sparse_vectors_config: sparse,
                ..CollectionParams::default()
            }),
            hnsw_config: to_hnsw(&v["config"]["hnsw_config"]),
            optimizer_config: Some(OptimizersConfigDiff {
                deleted_threshold: o["deleted_threshold"].as_f64(),
                vacuum_min_vector_number: o["vacuum_min_vector_number"].as_u64(),
                default_segment_number: Some(1),
                flush_interval_sec: Some(0),
                ..OptimizersConfigDiff::default()
            }),
            wal_config: Some(WalConfigDiff {
                wal_capacity_mb: Some(64),
                wal_segments_ahead: Some(0),
                ..WalConfigDiff::default()
            }),
            metadata: payload(&v["config"]["metadata"]),
            ..CollectionConfig::default()
        }),
        payload_schema: schema.collect(),
        points_count: v["points_count"].as_u64(),
        indexed_vectors_count: v["indexed_vectors_count"].as_u64(),
        warnings: list(&v["warnings"])
            .iter()
            .map(|w| CollectionWarning { message: text(&w["message"]) })
            .collect(),
        ..CollectionInfo::default()
    }
}

fn alias_list(v: &Json) -> Vec<AliasDescription> {
    let one = |a: &Json| AliasDescription {
        alias_name: text(&a["alias_name"]),
        collection_name: text(&a["collection_name"]),
    };
    list(&v["aliases"]).iter().map(one).collect()
}

macro_rules! unavailable {
    ($($name:ident($request:ty) -> $reply:ty;)*) => {$(
        // Written out because `async_trait` does not look inside macros.
        fn $name<'a, 'b>(
            &'a self,
            _: Request<$request>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Reply<$reply>> + Send + 'b>>
        where
            'a: 'b,
            Self: 'b,
        {
            let status = Status::unimplemented(concat!(stringify!($name), " is not supported"));
            Box::pin(std::future::ready(Err(status)))
        }
    )*};
}

#[tonic::async_trait]
impl collections_server::Collections for Service {
    async fn get(&self, r: Request<GetCollectionInfoRequest>) -> Reply<GetCollectionInfoResponse> {
        let (v, time) =
            self.call("GET", &["collections", &r.get_ref().collection_name], None, Json::Null).await?;
        Ok(Response::new(GetCollectionInfoResponse { result: Some(collection_info(&v)), time }))
    }

    async fn list(&self, _: Request<ListCollectionsRequest>) -> Reply<ListCollectionsResponse> {
        let (v, time) = self.call("GET", &["collections"], None, Json::Null).await?;
        let collections = list(&v["collections"])
            .iter()
            .map(|c| CollectionDescription { name: text(&c["name"]) })
            .collect();
        Ok(Response::new(ListCollectionsResponse { collections, time }))
    }

    async fn create(&self, r: Request<CreateCollection>) -> Reply<CollectionOperationResponse> {
        let r = r.into_inner();
        let name = r.collection_name.clone();
        let (_, time) = self.call("PUT", &["collections", &name], None, create_body(r)?).await?;
        Ok(Response::new(CollectionOperationResponse { result: true, time }))
    }

    async fn update(&self, r: Request<UpdateCollection>) -> Reply<CollectionOperationResponse> {
        let r = r.into_inner();
        let one = |p: VectorParamsDiff| {
            json!({"hnsw_config": hnsw(p.hnsw_config), "on_disk": p.on_disk,
                "quantization_config": new_quantization(p.quantization_config)})
        };
        let vectors = match r.vectors_config.and_then(|v| v.config) {
            None => Json::Null,
            Some(vectors_config_diff::Config::Params(p)) => json!({"": one(p)}),
            Some(vectors_config_diff::Config::ParamsMap(m)) => {
                m.map.into_iter().map(|(k, v)| (k, one(v))).collect::<Map<_, _>>().into()
            }
        };
        let sparse = r.sparse_vectors_config.map(|s| {
            let one = |v: SparseVectorParams| json!({"modifier": v.modifier.filter(|m| *m != 0)});
            s.map.into_iter().map(|(k, v)| (k, one(v))).collect::<Map<_, _>>()
        });
        let mut body = json!({"hnsw_config": hnsw(r.hnsw_config), "vectors": vectors, "sparse_vectors": sparse,
            "quantization_config": new_quantization(r.quantization_config),
            "params": r.params.map(|p| json!({"on_disk_payload": p.on_disk_payload, "payload": payload_storage(p.payload)}))});
        if !r.metadata.is_empty() {
            body["metadata"] = from_map(r.metadata);
        }
        body["strict_mode_config"] = strict_mode(r.strict_mode_config);
        let (_, time) = self.call("PATCH", &["collections", &r.collection_name], None, body).await?;
        Ok(Response::new(CollectionOperationResponse { result: true, time }))
    }

    async fn delete(&self, r: Request<DeleteCollection>) -> Reply<CollectionOperationResponse> {
        let (v, time) =
            self.call("DELETE", &["collections", &r.get_ref().collection_name], None, Json::Null).await?;
        Ok(Response::new(CollectionOperationResponse { result: v == json!(true), time }))
    }

    async fn update_aliases(&self, r: Request<ChangeAliases>) -> Reply<CollectionOperationResponse> {
        use alias_operations::Action::*;
        let one = |a: AliasOperations| {
            Ok(match a.action.ok_or_else(|| bad("alias action is empty"))? {
                CreateAlias(c) => {
                    json!({"create_alias": {"collection_name": c.collection_name, "alias_name": c.alias_name}})
                }
                RenameAlias(c) => {
                    json!({"rename_alias": {"old_alias_name": c.old_alias_name, "new_alias_name": c.new_alias_name}})
                }
                DeleteAlias(c) => json!({"delete_alias": {"alias_name": c.alias_name}}),
            })
        };
        let actions = r.into_inner().actions.into_iter().map(one).collect::<Result<Vec<_>, Status>>()?;
        let (_, time) =
            self.call("POST", &["collections", "aliases"], None, json!({"actions": actions})).await?;
        Ok(Response::new(CollectionOperationResponse { result: true, time }))
    }

    async fn list_collection_aliases(
        &self,
        r: Request<ListCollectionAliasesRequest>,
    ) -> Reply<ListAliasesResponse> {
        let path = ["collections", &r.get_ref().collection_name, "aliases"];
        let (v, time) = self.call("GET", &path, None, Json::Null).await?;
        Ok(Response::new(ListAliasesResponse { aliases: alias_list(&v), time }))
    }

    async fn list_aliases(&self, _: Request<ListAliasesRequest>) -> Reply<ListAliasesResponse> {
        let (v, time) = self.call("GET", &["aliases"], None, Json::Null).await?;
        Ok(Response::new(ListAliasesResponse { aliases: alias_list(&v), time }))
    }

    async fn collection_exists(
        &self,
        r: Request<CollectionExistsRequest>,
    ) -> Reply<CollectionExistsResponse> {
        let path = ["collections", &r.get_ref().collection_name, "exists"];
        let (v, time) = self.call("GET", &path, None, Json::Null).await?;
        let result = Some(CollectionExists { exists: v["exists"] == json!(true) });
        Ok(Response::new(CollectionExistsResponse { result, time }))
    }

    unavailable! {
        collection_cluster_info(CollectionClusterInfoRequest) -> CollectionClusterInfoResponse;
        update_collection_cluster_setup(UpdateCollectionClusterSetupRequest) -> UpdateCollectionClusterSetupResponse;
        create_shard_key(CreateShardKeyRequest) -> CreateShardKeyResponse;
        delete_shard_key(DeleteShardKeyRequest) -> DeleteShardKeyResponse;
        list_shard_keys(ListShardKeysRequest) -> ListShardKeysResponse;
    }
}

#[tonic::async_trait]
impl points_server::Points for Service {
    async fn upsert(&self, r: Request<UpsertPoints>) -> Reply<PointsOperationResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        let r = r.into_inner();
        let body = json!({"points": structs(r.points)?, "update_filter": filter(r.update_filter)?, "update_mode": mode(r.update_mode)});
        self.points("PUT", &r.collection_name, &["points"], r.wait, body).await
    }

    async fn delete(&self, r: Request<DeletePoints>) -> Reply<PointsOperationResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        let r = r.into_inner();
        self.points("POST", &r.collection_name, &["points", "delete"], r.wait, selector(r.points)?).await
    }

    async fn get(&self, r: Request<GetPoints>) -> Reply<GetResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let body = json!({"ids": ids(r.ids)?, "with_payload": with_payload(r.with_payload), "with_vector": with_vector(r.with_vectors)});
        let (v, time) = self.read(&["collections", &r.collection_name, "points"], r.timeout, body).await?;
        Ok(Response::new(GetResponse { result: list(&v).iter().map(retrieved).collect(), time, usage: None }))
    }

    async fn update_vectors(&self, r: Request<UpdatePointVectors>) -> Reply<PointsOperationResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        let r = r.into_inner();
        let body = json!({"points": point_vectors(r.points)?, "update_filter": filter(r.update_filter)?});
        self.points("PUT", &r.collection_name, &["points", "vectors"], r.wait, body).await
    }

    async fn delete_vectors(&self, r: Request<DeletePointVectors>) -> Reply<PointsOperationResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        let r = r.into_inner();
        let names = r.vectors.map(|v| v.names).unwrap_or_default();
        let body = with(selector(r.points_selector)?, json!({"vector": names}));
        self.points("POST", &r.collection_name, &["points", "vectors", "delete"], r.wait, body).await
    }

    async fn set_payload(&self, r: Request<SetPayloadPoints>) -> Reply<PointsOperationResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        let r = r.into_inner();
        let body = with(selector(r.points_selector)?, json!({"payload": from_map(r.payload), "key": r.key}));
        self.points("POST", &r.collection_name, &["points", "payload"], r.wait, body).await
    }

    async fn overwrite_payload(&self, r: Request<SetPayloadPoints>) -> Reply<PointsOperationResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        let r = r.into_inner();
        let body = with(selector(r.points_selector)?, json!({"payload": from_map(r.payload), "key": r.key}));
        self.points("PUT", &r.collection_name, &["points", "payload"], r.wait, body).await
    }

    async fn delete_payload(&self, r: Request<DeletePayloadPoints>) -> Reply<PointsOperationResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        let r = r.into_inner();
        let body = with(selector(r.points_selector)?, json!({"keys": r.keys}));
        self.points("POST", &r.collection_name, &["points", "payload", "delete"], r.wait, body).await
    }

    async fn clear_payload(&self, r: Request<ClearPayloadPoints>) -> Reply<PointsOperationResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        let r = r.into_inner();
        self.points("POST", &r.collection_name, &["points", "payload", "clear"], r.wait, selector(r.points)?)
            .await
    }

    async fn create_field_index(
        &self,
        r: Request<CreateFieldIndexCollection>,
    ) -> Reply<PointsOperationResponse> {
        let r = r.into_inner();
        let kinds = ["keyword", "integer", "float", "geo", "text", "bool", "datetime", "uuid"];
        let kind = r.field_type.and_then(|t| kinds.get(t as usize)).unwrap_or(&"keyword");
        let schema = match r.field_index_params.and_then(|p| p.index_params) {
            Some(payload_index_params::IndexParams::TextIndexParams(p)) => text_index(p),
            _ => json!(kind),
        };
        let body = json!({"field_name": r.field_name, "field_schema": schema});
        self.points("PUT", &r.collection_name, &["index"], r.wait, body).await
    }

    async fn delete_field_index(
        &self,
        r: Request<DeleteFieldIndexCollection>,
    ) -> Reply<PointsOperationResponse> {
        let r = r.into_inner();
        self.points("DELETE", &r.collection_name, &["index", &r.field_name], r.wait, Json::Null).await
    }

    async fn search(&self, r: Request<SearchPoints>) -> Reply<SearchResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let (name, timeout) = (r.collection_name.clone(), r.timeout);
        let (result, time) = self.query(&name, timeout, search_body(r)?).await?;
        Ok(Response::new(SearchResponse { result, time, usage: None }))
    }

    async fn search_batch(&self, r: Request<SearchBatchPoints>) -> Reply<SearchBatchResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let bodies = r.search_points.into_iter().map(search_body).collect::<Result<_, _>>()?;
        let (result, time) = self.batch(&r.collection_name, r.timeout, bodies).await?;
        Ok(Response::new(SearchBatchResponse { result, time, usage: None }))
    }

    async fn search_groups(&self, r: Request<SearchPointGroups>) -> Reply<SearchGroupsResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let body = json!({"with_lookup": with_lookup(r.with_lookup), "query": old_vector(r.vector, r.sparse_indices), "using": r.vector_name,
            "filter": filter(r.filter)?, "limit": r.limit, "group_size": r.group_size, "group_by": r.group_by,
            "params": params(r.params)?, "score_threshold": r.score_threshold,
            "with_payload": with_payload(r.with_payload), "with_vector": with_vector(r.with_vectors)});
        let (result, time) = self.groups(&r.collection_name, r.timeout, body).await?;
        Ok(Response::new(SearchGroupsResponse { result: Some(result), time, usage: None }))
    }

    async fn scroll(&self, r: Request<ScrollPoints>) -> Reply<ScrollResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let offset = r.offset.map(from_id).transpose()?;
        let body = json!({"filter": filter(r.filter)?, "offset": offset, "limit": r.limit,
            "with_payload": with_payload(r.with_payload), "with_vector": with_vector(r.with_vectors),
            "order_by": r.order_by.map(order)});
        let path = ["collections", &r.collection_name, "points", "scroll"];
        let (v, time) = self.read(&path, r.timeout, body).await?;
        let result = list(&v["points"]).iter().map(retrieved).collect();
        Ok(Response::new(ScrollResponse {
            next_page_offset: to_id(&v["next_page_offset"]),
            result,
            time,
            usage: None,
        }))
    }

    async fn recommend(&self, r: Request<RecommendPoints>) -> Reply<RecommendResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let (name, timeout) = (r.collection_name.clone(), r.timeout);
        let (result, time) = self.query(&name, timeout, recommend_body(r)?).await?;
        Ok(Response::new(RecommendResponse { result, time, usage: None }))
    }

    async fn recommend_batch(&self, r: Request<RecommendBatchPoints>) -> Reply<RecommendBatchResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let bodies = r.recommend_points.into_iter().map(recommend_body).collect::<Result<_, _>>()?;
        let (result, time) = self.batch(&r.collection_name, r.timeout, bodies).await?;
        Ok(Response::new(RecommendBatchResponse { result, time, usage: None }))
    }

    async fn recommend_groups(&self, r: Request<RecommendPointGroups>) -> Reply<RecommendGroupsResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let query = json!({"recommend": {"positive": examples(r.positive, r.positive_vectors)?,
            "negative": examples(r.negative, r.negative_vectors)?, "strategy": strategy(r.strategy)}});
        let body = json!({"with_lookup": with_lookup(r.with_lookup), "lookup_from": old_lookup_from(r.lookup_from), "query": query, "using": r.using, "filter": filter(r.filter)?, "limit": r.limit,
            "group_size": r.group_size, "group_by": r.group_by, "params": params(r.params)?,
            "score_threshold": r.score_threshold, "with_payload": with_payload(r.with_payload),
            "with_vector": with_vector(r.with_vectors)});
        let (result, time) = self.groups(&r.collection_name, r.timeout, body).await?;
        Ok(Response::new(RecommendGroupsResponse { result: Some(result), time, usage: None }))
    }

    async fn discover(&self, r: Request<DiscoverPoints>) -> Reply<DiscoverResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let (name, timeout) = (r.collection_name.clone(), r.timeout);
        let (result, time) = self.query(&name, timeout, discover_body(r)?).await?;
        Ok(Response::new(DiscoverResponse { result, time, usage: None }))
    }

    async fn discover_batch(&self, r: Request<DiscoverBatchPoints>) -> Reply<DiscoverBatchResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let bodies = r.discover_points.into_iter().map(discover_body).collect::<Result<_, _>>()?;
        let (result, time) = self.batch(&r.collection_name, r.timeout, bodies).await?;
        Ok(Response::new(DiscoverBatchResponse { result, time, usage: None }))
    }

    async fn count(&self, r: Request<CountPoints>) -> Reply<CountResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let path = ["collections", &r.collection_name, "points", "count"];
        let (v, time) = self.read(&path, r.timeout, json!({"filter": filter(r.filter)?})).await?;
        let result = Some(CountResult { count: v["count"].as_u64().unwrap_or_default() });
        Ok(Response::new(CountResponse { result, time, usage: None }))
    }

    async fn update_batch(&self, r: Request<UpdateBatchPoints>) -> Reply<UpdateBatchResponse> {
        let r = r.into_inner();
        let operations = r.operations.into_iter().map(operation).collect::<Result<Vec<_>, _>>()?;
        let path = ["collections", &r.collection_name, "points", "batch"];
        let (v, time) = self.call("POST", &path, r.wait, json!({"operations": operations})).await?;
        Ok(Response::new(UpdateBatchResponse {
            result: list(&v).iter().map(update_result).collect(),
            time,
            usage: None,
        }))
    }

    async fn query(&self, r: Request<QueryPoints>) -> Reply<QueryResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let (name, timeout) = (r.collection_name.clone(), r.timeout);
        let (result, time) = Service::query(self, &name, timeout, query_body(r)?).await?;
        Ok(Response::new(QueryResponse { result, time, usage: None }))
    }

    async fn query_batch(&self, r: Request<QueryBatchPoints>) -> Reply<QueryBatchResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let alone = r.on_error == Some(BatchErrorMode::FailQuery as i32);
        let bodies = r.query_points.into_iter().map(query_body).collect::<Result<_, _>>()?;
        let (result, time) = self.batch_with(&r.collection_name, r.timeout, bodies, alone).await?;
        Ok(Response::new(QueryBatchResponse { result, time, usage: None }))
    }

    async fn query_groups(&self, r: Request<QueryPointGroups>) -> Reply<QueryGroupsResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let body = json!({"with_lookup": with_lookup(r.with_lookup), "lookup_from": lookup_from(r.lookup_from), "prefetch": prefetch(r.prefetch)?, "query": from_query(r.query)?, "using": r.using,
            "filter": filter(r.filter)?, "params": params(r.params)?, "score_threshold": r.score_threshold,
            "limit": r.limit, "group_size": r.group_size, "group_by": r.group_by,
            "with_payload": with_payload(r.with_payload), "with_vector": with_vector(r.with_vectors)});
        let (result, time) = self.groups(&r.collection_name, r.timeout, body).await?;
        Ok(Response::new(QueryGroupsResponse { result: Some(result), time, usage: None }))
    }

    async fn facet(&self, r: Request<FacetCounts>) -> Reply<FacetResponse> {
        no_shard_key(&r.get_ref().shard_key_selector)?;
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let r = r.into_inner();
        let body = json!({"key": r.key, "filter": filter(r.filter)?, "limit": r.limit});
        let (v, time) = self.read(&["collections", &r.collection_name, "facet"], r.timeout, body).await?;
        let hit = |h: &Json| {
            let variant = match &h["value"] {
                Json::String(s) => facet_value::Variant::StringValue(s.clone()),
                Json::Bool(b) => facet_value::Variant::BoolValue(*b),
                n => facet_value::Variant::IntegerValue(n.as_i64().unwrap_or_default()),
            };
            FacetHit {
                value: Some(FacetValue { variant: Some(variant) }),
                count: h["count"].as_u64().unwrap_or_default(),
            }
        };
        Ok(Response::new(FacetResponse {
            hits: list(&v["hits"]).iter().map(hit).collect(),
            time,
            usage: None,
        }))
    }

    async fn create_vector_name(
        &self,
        r: Request<CreateVectorNameRequest>,
    ) -> Reply<PointsOperationResponse> {
        use create_vector_name_request::VectorConfig::*;
        let r = r.into_inner();
        let datatype = |d: Option<i32>| d.and_then(|d| DATATYPES.get(d as usize));
        let body = match r.vector_config.ok_or_else(|| bad("`vector_config` is required"))? {
            DenseConfig(d) => {
                let multi = d.multivector_config.map(|_| json!({"comparator": "max_sim"}));
                let distance = Distance::try_from(d.distance).map_or("", |d| d.as_str_name());
                json!({"dense": {"size": d.size, "distance": distance, "datatype": datatype(d.datatype),
                    "multivector_config": multi}})
            }
            SparseConfig(s) => {
                let idf = s.modifier == Some(Modifier::Idf as i32);
                json!({"sparse": {"modifier": idf.then_some("idf"), "datatype": datatype(s.datatype)}})
            }
        };
        self.points("PUT", &r.collection_name, &["vectors", &r.vector_name], r.wait, body).await
    }

    async fn delete_vector_name(
        &self,
        r: Request<DeleteVectorNameRequest>,
    ) -> Reply<PointsOperationResponse> {
        let r = r.into_inner();
        self.points("DELETE", &r.collection_name, &["vectors", &r.vector_name], r.wait, Json::Null).await
    }

    async fn search_matrix_pairs(&self, r: Request<SearchMatrixPoints>) -> Reply<SearchMatrixPairsResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let (v, time) = self.matrix(r.into_inner(), "pairs").await?;
        let pair = |p: &Json| SearchMatrixPair {
            a: to_id(&p["a"]),
            b: to_id(&p["b"]),
            score: p["score"].as_f64().unwrap_or_default() as f32,
        };
        let result = Some(SearchMatrixPairs { pairs: list(&v["pairs"]).iter().map(pair).collect() });
        Ok(Response::new(SearchMatrixPairsResponse { result, time, usage: None }))
    }

    async fn search_matrix_offsets(
        &self,
        r: Request<SearchMatrixPoints>,
    ) -> Reply<SearchMatrixOffsetsResponse> {
        self.newest(r.metadata(), r.get_ref().read_consistency.is_some())?;
        let (v, time) = self.matrix(r.into_inner(), "offsets").await?;
        let numbers = |k: &str| list(&v[k]).iter().map(|x| x.as_u64().unwrap_or_default()).collect();
        let result = Some(SearchMatrixOffsets {
            offsets_row: numbers("offsets_row"),
            offsets_col: numbers("offsets_col"),
            scores: floats(&v["scores"]),
            ids: list(&v["ids"]).iter().filter_map(to_id).collect(),
        });
        Ok(Response::new(SearchMatrixOffsetsResponse { result, time, usage: None }))
    }
}

fn snapshot(v: &Json) -> SnapshotDescription {
    let at = chrono::NaiveDateTime::parse_from_str(
        v["creation_time"].as_str().unwrap_or_default(),
        "%Y-%m-%dT%H:%M:%S",
    );
    SnapshotDescription {
        name: text(&v["name"]),
        creation_time: at.ok().map(|t| prost_types::Timestamp { seconds: t.and_utc().timestamp(), nanos: 0 }),
        size: v["size"].as_i64().unwrap_or_default(),
        checksum: None,
    }
}

#[tonic::async_trait]
impl snapshots_server::Snapshots for Service {
    async fn create(&self, r: Request<CreateSnapshotRequest>) -> Reply<CreateSnapshotResponse> {
        let path = ["collections", &r.get_ref().collection_name, "snapshots"];
        let (v, time) = self.call("POST", &path, None, Json::Null).await?;
        Ok(Response::new(CreateSnapshotResponse { snapshot_description: Some(snapshot(&v)), time }))
    }

    async fn list(&self, r: Request<ListSnapshotsRequest>) -> Reply<ListSnapshotsResponse> {
        let path = ["collections", &r.get_ref().collection_name, "snapshots"];
        let (v, time) = self.call("GET", &path, None, Json::Null).await?;
        Ok(Response::new(ListSnapshotsResponse {
            snapshot_descriptions: list(&v).iter().map(snapshot).collect(),
            time,
        }))
    }

    async fn delete(&self, r: Request<DeleteSnapshotRequest>) -> Reply<DeleteSnapshotResponse> {
        let path = ["collections", &r.get_ref().collection_name, "snapshots", &r.get_ref().snapshot_name];
        let (_, time) = self.call("DELETE", &path, None, Json::Null).await?;
        Ok(Response::new(DeleteSnapshotResponse { time }))
    }

    async fn create_full(&self, _: Request<CreateFullSnapshotRequest>) -> Reply<CreateSnapshotResponse> {
        let (v, time) = self.call("POST", &["snapshots"], None, Json::Null).await?;
        Ok(Response::new(CreateSnapshotResponse { snapshot_description: Some(snapshot(&v)), time }))
    }

    async fn list_full(&self, _: Request<ListFullSnapshotsRequest>) -> Reply<ListSnapshotsResponse> {
        let (v, time) = self.call("GET", &["snapshots"], None, Json::Null).await?;
        Ok(Response::new(ListSnapshotsResponse {
            snapshot_descriptions: list(&v).iter().map(snapshot).collect(),
            time,
        }))
    }

    async fn delete_full(&self, r: Request<DeleteFullSnapshotRequest>) -> Reply<DeleteSnapshotResponse> {
        let path = ["snapshots", &r.get_ref().snapshot_name];
        let (_, time) = self.call("DELETE", &path, None, Json::Null).await?;
        Ok(Response::new(DeleteSnapshotResponse { time }))
    }
}

#[tonic::async_trait]
impl qdrant_server::Qdrant for Service {
    async fn health_check(&self, _: Request<HealthCheckRequest>) -> Reply<HealthCheckReply> {
        Ok(Response::new(HealthCheckReply {
            title: "grauri".into(),
            version: api::API_LEVEL.into(),
            commit: None,
        }))
    }
}

/// The only request that needs no key. Its message is empty, so a few bytes are enough.
const HEALTH: &str = "/qdrant.Qdrant/HealthCheck";
const HEALTH_BYTES: usize = 64;

/// All services as one router. Keys are checked before a request is read.
pub fn router(db: Arc<Db>, limit: usize, keys: Keys, count: fn(bool)) -> axum::Router {
    let relay = db.ha.clone().map(|ha| Relay::new(db.clone(), ha, keys.clone(), true, limit));
    let s = Service { db: db.clone() };
    let points = points_server::PointsServer::new(s.clone())
        .max_decoding_message_size(limit)
        .max_encoding_message_size(usize::MAX);
    let check = move |r: axum::extract::Request, next: axum::middleware::Next| {
        let path = r.uri().path();
        let open = path == HEALTH;
        let who = keys.check(&db, r.headers());
        // Only for servers without a key: with one, a page would have to know it.
        let kind = r.headers().get("content-type").map_or(&b""[..], |v| v.as_bytes());
        let web = keys.full.is_none()
            && (r.headers().contains_key("origin")
                || r.headers().contains_key("sec-fetch-site")
                || !kind.starts_with(b"application/grpc"));
        let refused = match &who {
            _ if open => None,
            Access::ReadOnly | Access::Token(_) if !who.changes() && !only_reads_grpc(path) => {
                Some(Status::permission_denied("this API key can only read"))
            }
            Access::Invalid(why) => Some(Status::permission_denied(why.clone())),
            // The dashboard uses REST only, and other pages can make a browser send the cookie.
            Access::Denied | Access::Person(_) => Some(Status::unauthenticated("Must provide an API key")),
            _ if web => Some(Status::permission_denied("requests of websites are refused")),
            _ => None,
        };
        if !open && (who.refused() || matches!(who, Access::Person(_))) {
            crate::access::REFUSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let reads = only_reads_grpc(path);
        let (limit, most) = if reads { (limit.min(READ_LIMIT), 1_000_000) } else { (limit, 8_000_000) };
        let limit = if open { HEALTH_BYTES } else { limit };
        async move {
            let need;
            let answer = match refused {
                Some(status) => return status.into_http(),
                None => {
                    let (head, body) = r.into_parts();
                    // Strangers are told so before any of it is read.
                    if open && axum::body::HttpBody::size_hint(&body).lower() > limit as u64 {
                        let why = format!("the request is larger than {limit} bytes");
                        return Status::resource_exhausted(why).into_http();
                    }
                    let (raw, _held) = match limits::collect(body, limit, reads).await {
                        Ok(b) => b,
                        Err(why) => return refused_grpc(&why).into_http(),
                    };
                    // Every value takes much more memory than the two bytes it can have here.
                    let (values, floats) = limits::fields(&raw, most);
                    if values >= most {
                        let why = "the request has too many values; send it in parts";
                        return Status::resource_exhausted(why).into_http();
                    }
                    need = if reads { 0 } else { limits::estimate(raw.len() * 2, values * 2 + floats) };
                    let _share = match memory::share(need).await {
                        Ok(s) => s,
                        Err(why) => return refused_grpc(&why).into_http(),
                    };
                    let strict = head.headers.contains_key(crate::relay::NEWEST);
                    let meant = crate::relay::meant_for(&head.headers);
                    let run = next.run(axum::extract::Request::from_parts(head, raw.into()));
                    let run = MEANT.scope(meant, STRICT.scope(strict, run));
                    let run = async {
                        let answer = run.await;
                        answer::message(answer, MADE.with(|m| m.take()))
                    };
                    match NEED.scope(need, MADE.scope(Default::default(), WHO.scope(who, run))).await {
                        Ok(answer) => answer,
                        Err(e) => return no_room(e).into_http(),
                    }
                }
            };
            memory::done(need);
            // Errors come as a header; a stream that starts well has none.
            count(answer.headers().get("grpc-status").is_some_and(|s| s != "0"));
            answer
        }
    };
    let router = tonic::service::Routes::new(qdrant_server::QdrantServer::new(s.clone()))
        .add_service(collections_server::CollectionsServer::new(s.clone()))
        .add_service(points)
        .add_service(snapshots_server::SnapshotsServer::new(s))
        .into_axum_router()
        .layer(axum::middleware::from_fn(check));
    match relay {
        Some(relay) => router.layer(axum::middleware::from_fn(move |r, next| relay.clone().handle(r, next))),
        None => router,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use collections_server::Collections;
    use points_server::Points;
    use prost::Message;
    use std::sync::LazyLock;

    /// Requests that change what a filter finds must not be carried out twice, however they came.
    #[test]
    fn only_requests_that_name_their_points_repeat() {
        let framed = |m: Vec<u8>| [&[0][..], &(m.len() as u32).to_be_bytes(), &m].concat();
        let by = |one: points_selector::PointsSelectorOneOf| {
            Some(PointsSelector { points_selector_one_of: Some(one) })
        };
        let ids = by(points_selector::PointsSelectorOneOf::Points(PointsIdsList::default()));
        let filter = by(points_selector::PointsSelectorOneOf::Filter(Filter::default()));
        for (points, right) in [(ids, true), (filter, false), (None, false)] {
            let delete =
                framed(DeletePoints { points: points.clone(), ..Default::default() }.encode_to_vec());
            assert_eq!(repeats("/qdrant.Points/Delete", &delete), right);
            let set = SetPayloadPoints { points_selector: points, ..Default::default() };
            assert_eq!(repeats("/qdrant.Points/SetPayload", &framed(set.encode_to_vec())), right);
        }
        let upsert = |f| framed(UpsertPoints { update_filter: f, ..Default::default() }.encode_to_vec());
        assert!(repeats("/qdrant.Points/Upsert", &upsert(None)));
        assert!(!repeats("/qdrant.Points/Upsert", &upsert(Some(Filter::default()))));
        assert!(!repeats("/qdrant.Points/Upsert", b"no message"));
        let rest = |method: &str, path: &str, body: Json| {
            let path: Vec<&str> = path.split('/').collect();
            api::repeats(method, &path, body.to_string().as_bytes())
        };
        let point = json!({"points": [{"id": 1, "vector": {}}]});
        assert!(rest("PUT", "collections/c/points", point.clone()));
        assert!(rest("POST", "collections/c/points/delete", json!({"points": [1]})));
        assert!(!rest("POST", "collections/c/points/delete", json!({"filter": {}})));
        let set = json!({"payload": {"a": 1}, "filter": {"must": [{"key": "a", "match": {"value": 2}}]}});
        assert!(!rest("POST", "collections/c/points/payload", set.clone()));
        let (put, some) = (json!({"upsert": point}), json!({"set_payload": {"payload": {}, "points": [1]}}));
        assert!(rest(
            "POST",
            "collections/c/points/batch",
            json!({"operations": [put, {"delete": {"points": [1]}}]})
        ));
        assert!(!rest("POST", "collections/c/points/batch", json!({"operations": [put, some]})));
        assert!(!rest("POST", "collections/c/points/batch", json!({"operations": [{"set_payload": set}]})));
        // Texts become vectors only later.
        let text = json!({"points": [{"id": 1, "vector": {"text": "a", "model": "a/b"}}], "filter": null});
        assert!(rest("PUT", "collections/c/points", text));
        let batch = |all: Vec<points_update_operation::Operation>| {
            let one = |o| PointsUpdateOperation { operation: Some(o) };
            let all = all.into_iter().map(one).collect();
            framed(UpdateBatchPoints { operations: all, ..Default::default() }.encode_to_vec())
        };
        use points_update_operation::{Operation as O, PointStructList, SetPayload};
        let ids = by(points_selector::PointsSelectorOneOf::Points(PointsIdsList::default()));
        let (put, set) = (
            O::Upsert(PointStructList::default()),
            O::SetPayload(SetPayload { points_selector: ids, ..Default::default() }),
        );
        assert!(repeats("/qdrant.Points/UpdateBatch", &batch(vec![put.clone(), put.clone()])));
        assert!(repeats("/qdrant.Points/UpdateBatch", &batch(vec![set.clone()])));
        assert!(!repeats("/qdrant.Points/UpdateBatch", &batch(vec![put, set])));
        // Searches always do.
        assert!(rest("POST", "collections/c/points/query", json!({})));
    }

    /// A count without any numbers came from a client and must not end the request.
    #[test]
    fn an_older_vector_without_numbers_is_an_empty_vector() {
        let v = Vector { vectors_count: Some(1), ..Vector::default() };
        assert_eq!(from_vector(v).unwrap(), json!([]));
        let v = Vector { data: vec![1.0, 2.0, 3.0, 4.0], vectors_count: Some(2), ..Vector::default() };
        assert_eq!(from_vector(v).unwrap(), json!([[1.0, 2.0], [3.0, 4.0]]));
    }

    static RUNTIME: LazyLock<tokio::runtime::Runtime> =
        LazyLock::new(|| tokio::runtime::Runtime::new().unwrap());

    /// A request over REST with these rights.
    fn rest_as(s: &Service, who: &Access, method: &str, path: &str, body: Json) -> Result<Json, ApiError> {
        api::ask(&s.db, who, method, path, body)
    }

    fn rest(s: &Service, method: &str, path: &str, body: Json) -> Result<Json, ApiError> {
        rest_as(s, &Access::Full, method, path, body)
    }

    /// The answer to a call of gRPC that comes with the full key.
    fn grpc<T>(call: impl std::future::Future<Output = Reply<T>>) -> Result<T, Status> {
        RUNTIME.block_on(WHO.scope(Access::Full, call)).map(Response::into_inner)
    }

    /// A collection `c` of 40 points. A fifth of them each has null as its `note`, an empty list, a
    /// text, a list with null in it, and no `note` at all.
    fn service() -> (tempfile::TempDir, Service) {
        let dir = tempfile::tempdir().unwrap();
        let s = Service { db: Db::open(dir.path()).unwrap() };
        rest(&s, "PUT", "collections/c", json!({"vectors": {"size": 4, "distance": "Dot"}})).unwrap();
        let notes = [json!(null), json!([]), json!("text"), json!([null, "a"])];
        let point = |i: u64| {
            let x = i as f32;
            let mut payload = json!({"group": i % 4});
            if let Some(note) = notes.get((i % 5) as usize) {
                payload["note"] = note.clone();
            }
            json!({"id": i, "vector": [(x * 0.37).sin(), (x * 0.11).cos(), x / 40.0, 1.0], "payload": payload})
        };
        let points: Vec<Json> = (1..=40).map(point).collect();
        rest(&s, "PUT", "collections/c/points", json!({"points": points})).unwrap();
        (dir, s)
    }

    fn id(n: u64) -> PointId {
        PointId { point_id_options: Some(point_id::PointIdOptions::Num(n)) }
    }

    fn number(id: &Option<PointId>) -> u64 {
        match id.as_ref().and_then(|i| i.point_id_options.as_ref()) {
            Some(point_id::PointIdOptions::Num(n)) => *n,
            other => panic!("{other:?}"),
        }
    }

    /// Ids and scores of an answer of REST.
    fn near(points: &Json) -> Vec<(u64, f32)> {
        let one = |p: &Json| (p["id"].as_u64().unwrap(), p["score"].as_f64().unwrap() as f32);
        list(points).iter().map(one).collect()
    }

    /// The same of an answer of gRPC.
    fn far(points: &[ScoredPoint]) -> Vec<(u64, f32)> {
        points.iter().map(|p| (number(&p.id), p.score)).collect()
    }

    /// The older requests for recommendations and discovery answer over REST like the queries that
    /// they are rewritten to, and like the calls of gRPC.
    #[test]
    fn older_requests_answer_over_rest_as_their_queries_and_as_grpc() {
        let (_dir, s) = service();
        let ask = |path: &str, body: &Json| {
            rest(&s, "POST", &format!("collections/c/points/{path}"), body.clone()).unwrap()
        };
        let ids = |all: &[u64]| all.iter().map(|n| id(*n)).collect::<Vec<_>>();
        let recommend = |positive: &[u64], negative: &[u64]| RecommendPoints {
            collection_name: "c".into(),
            positive: ids(positive),
            negative: ids(negative),
            limit: 5,
            ..Default::default()
        };
        let a = json!({"positive": [1, 2], "negative": [3], "limit": 5});
        let b = json!({"positive": [7], "limit": 5});
        let query = |r: &Json| {
            let recommend = json!({"positive": r["positive"], "negative": r["negative"]});
            ask("query", &json!({"query": {"recommend": recommend}, "limit": 5}))["points"].clone()
        };
        let got = ask("recommend/batch", &json!({"searches": [a, b]}));
        assert_eq!(got, json!([query(&a), query(&b)]));
        assert_eq!(got, json!([ask("recommend", &a), ask("recommend", &b)]));
        let call = RecommendBatchPoints {
            collection_name: "c".into(),
            recommend_points: vec![recommend(&[1, 2], &[3]), recommend(&[7], &[])],
            ..Default::default()
        };
        let other = grpc(Points::recommend_batch(&s, Request::new(call))).unwrap().result;
        assert_eq!((list(&got).len(), other.len()), (2, 2));
        for (got, other) in list(&got).iter().zip(&other) {
            assert_eq!(near(got).len(), 5);
            assert_eq!(near(got), far(&other.result));
        }

        let grouped = json!({"group_by": "group", "limit": 3, "group_size": 2});
        let mut older = grouped.clone();
        older["positive"] = json!([1, 2]);
        older["negative"] = json!([3]);
        let mut query = grouped;
        query["query"] = json!({"recommend": {"positive": [1, 2], "negative": [3]}});
        let got = ask("recommend/groups", &older);
        assert_eq!(got, ask("query/groups", &query));
        let call = RecommendPointGroups {
            collection_name: "c".into(),
            positive: ids(&[1, 2]),
            negative: ids(&[3]),
            group_by: "group".into(),
            limit: 3,
            group_size: 2,
            ..Default::default()
        };
        let other = grpc(Points::recommend_groups(&s, Request::new(call))).unwrap().result.unwrap().groups;
        assert_eq!((list(&got["groups"]).len(), other.len()), (3, 3));
        for (got, other) in list(&got["groups"]).iter().zip(&other) {
            assert_eq!(near(&got["hits"]).len(), 2);
            assert_eq!(near(&got["hits"]), far(&other.hits));
        }

        // With a target it is a discovery, without one a search in the context.
        let example = |n: u64| Some(VectorExample { example: Some(vector_example::Example::Id(id(n))) });
        let discover = |target: Option<u64>| DiscoverPoints {
            collection_name: "c".into(),
            target: target.map(|t| TargetVector { target: example(t).map(target_vector::Target::Single) }),
            context: vec![
                ContextExamplePair { positive: example(4), negative: example(9) },
                ContextExamplePair { positive: example(11), negative: example(2) },
            ],
            limit: 5,
            ..Default::default()
        };
        let context = json!([{"positive": 4, "negative": 9}, {"positive": 11, "negative": 2}]);
        let with = json!({"target": 5, "context": context, "limit": 5});
        let without = json!({"context": context, "limit": 5});
        let queries = [
            json!({"query": {"discover": {"target": 5, "context": context}}, "limit": 5}),
            json!({"query": {"context": context}, "limit": 5}),
        ];
        let mut both = Vec::new();
        for ((older, query), target) in [&with, &without].into_iter().zip(&queries).zip([Some(5), None]) {
            let got = ask("discover", older);
            assert_eq!(got, ask("query", query)["points"]);
            let other = grpc(Points::discover(&s, Request::new(discover(target)))).unwrap().result;
            assert_eq!(near(&got).len(), 5);
            assert_eq!(near(&got), far(&other));
            both.push(got);
        }
        assert_ne!(both[0], both[1]);
        let got = ask("discover/batch", &json!({"searches": [with, without]}));
        assert_eq!(got, Json::Array(both));
        let call = DiscoverBatchPoints {
            collection_name: "c".into(),
            discover_points: vec![discover(Some(5)), discover(None)],
            ..Default::default()
        };
        let other = grpc(Points::discover_batch(&s, Request::new(call))).unwrap().result;
        assert_eq!(other.len(), 2);
        for (got, other) in list(&got).iter().zip(&other) {
            assert_eq!(near(got), far(&other.result));
        }

        // What is no request is refused as such.
        for (path, wrong) in [
            ("recommend/batch", json!({"searches": [7]})),
            ("recommend/groups", json!("x")),
            ("discover", json!([1])),
            ("discover/batch", json!({})),
            ("discover/batch", json!({"searches": [[]]})),
        ] {
            let e = rest(&s, "POST", &format!("collections/c/points/{path}"), wrong);
            assert!(matches!(e, Err(ApiError::BadRequest(_))), "{path}: {e:?}");
        }
    }

    /// What a single node says about its cluster, itself and its problems, to everybody who may
    /// list the collections.
    #[test]
    fn a_single_node_answers_about_cluster_telemetry_and_issues() {
        let (_dir, s) = service();
        let get = |who: &Access, path: &str| rest_as(&s, who, "GET", path, Json::Null);
        assert_eq!(get(&Access::Full, "cluster").unwrap(), json!({"status": "disabled"}));
        assert_eq!(get(&Access::Full, "issues").unwrap(), json!({"issues": []}));
        // The parts that every client expects, and nothing else.
        let telemetry = |who: &Access, collections: usize| {
            let mut found = get(who, "telemetry").unwrap();
            let id = found["id"].take();
            assert!(uuid::Uuid::parse_str(id.as_str().unwrap()).is_ok(), "{id}");
            let began = found["app"]["startup"].take();
            let began = chrono::DateTime::parse_from_rfc3339(began.as_str().unwrap()).unwrap();
            assert!(began <= chrono::Utc::now(), "{began}");
            let build = env!("CARGO_PKG_VERSION");
            let app = json!({"name": "grauri", "version": api::API_LEVEL, "build": build, "startup": null});
            let count = json!({"number_of_collections": collections});
            let all = json!({"id": null, "app": app, "collections": count, "cluster": {"enabled": false}});
            assert_eq!(found, all);
            assert_eq!(get(who, "telemetry").unwrap()["id"], id, "the name of the process stays");
        };
        rest(&s, "PUT", "collections/d", json!({"vectors": {}})).unwrap();
        telemetry(&Access::Full, 2);
        let reader = |names: Option<&[String]>| {
            Access::Token(Arc::new(crate::token::Token::of(crate::accounts::Role::Reader, names)))
        };
        let (own, other) = (["c".to_string()], ["other".to_string()]);
        let all = [
            (Access::Full, true),
            (Access::ReadOnly, true),
            (reader(None), true),
            (reader(Some(&own[..])), true),
            (reader(Some(&other[..])), true),
            (Access::Invalid("no".into()), false),
            (Access::Denied, false),
        ];
        for (i, (who, allowed)) in all.iter().enumerate() {
            assert_eq!(get(who, "collections").is_ok(), *allowed, "{i}");
            for path in ["cluster", "telemetry", "issues"] {
                assert_eq!(get(who, path).is_ok(), *allowed, "{i}: {path}");
            }
        }
        assert!(matches!(get(&Access::Denied, "cluster"), Err(ApiError::Unauthorized(_))));
        // Only the collections of a key are counted for it.
        for (who, collections) in [(&all[1], 2), (&all[2], 2), (&all[3], 1), (&all[4], 0)] {
            telemetry(&who.0, collections);
        }
    }

    /// Nothing enforces strict mode, so nobody can switch it on, in any of the four ways.
    #[test]
    fn strict_mode_is_refused_by_name() {
        let (_dir, s) = service();
        let named = |m: &str| m.contains("strict mode") && m.contains("`strict_mode_config`");
        let config =
            |enabled| Some(StrictModeConfig { enabled, max_query_limit: Some(10), ..Default::default() });
        let create = |name: &str, enabled: Option<bool>| {
            let params = VectorParams { size: 4, distance: Distance::Dot as i32, ..Default::default() };
            let vectors = VectorsConfig { config: Some(vectors_config::Config::Params(params)) };
            let r = CreateCollection {
                collection_name: name.into(),
                vectors_config: Some(vectors),
                strict_mode_config: config(enabled),
                ..Default::default()
            };
            grpc(Collections::create(&s, Request::new(r)))
        };
        let update = |enabled: Option<bool>| {
            let r = UpdateCollection {
                collection_name: "c".into(),
                strict_mode_config: config(enabled),
                ..Default::default()
            };
            grpc(Collections::update(&s, Request::new(r)))
        };
        for refused in [create("no", Some(true)), update(Some(true))] {
            let e = refused.unwrap_err();
            assert_eq!(e.code(), tonic::Code::InvalidArgument);
            assert!(named(e.message()), "{}", e.message());
        }
        let vectors = json!({"size": 4, "distance": "Dot"});
        let on = json!({"enabled": true, "max_query_limit": 10});
        // Whatever is not false could be meant as true.
        let odd = json!({"enabled": "true"});
        for (method, path, body) in [
            ("PUT", "collections/no", json!({"vectors": vectors, "strict_mode_config": on})),
            ("PATCH", "collections/c", json!({"strict_mode_config": on})),
            ("PUT", "collections/no", json!({"vectors": vectors, "strict_mode_config": odd})),
            ("PATCH", "collections/c", json!({"strict_mode_config": odd})),
        ] {
            match rest(&s, method, path, body) {
                Err(ApiError::BadRequest(m)) => assert!(named(&m), "{m}"),
                other => panic!("{method}: {other:?}"),
            }
        }
        // Without `enabled`, or with false, it is accepted and has no effect.
        for (i, enabled) in [Some(false), None].into_iter().enumerate() {
            assert!(create(&format!("g{i}"), enabled).unwrap().result);
            assert!(update(enabled).unwrap().result);
        }
        let off = [json!({"enabled": false}), json!({"max_query_limit": 10}), json!({}), Json::Null];
        for (i, strict) in off.iter().enumerate() {
            let body = json!({"vectors": vectors, "strict_mode_config": strict});
            assert_eq!(rest(&s, "PUT", &format!("collections/r{i}"), body).unwrap(), json!(true));
            let body = json!({"strict_mode_config": strict});
            assert_eq!(rest(&s, "PATCH", "collections/c", body).unwrap(), json!(true));
        }
        let mut names = s.db.names();
        names.sort();
        assert_eq!(names, ["c", "g0", "g1", "r0", "r1", "r2", "r3"]);
    }

    /// A condition on a field says with true or false whether the field is empty or null, and
    /// selects the same points over REST as over gRPC.
    #[test]
    fn empty_and_null_as_true_or_false_select_the_same_points() {
        let (_dir, s) = service();
        let scroll = |condition: Json| {
            let body = json!({"filter": {"must": [condition]}, "limit": 100});
            rest(&s, "POST", "collections/c/points/scroll", body)
        };
        let rest_ids = |condition: Json| -> Vec<u64> {
            let found = scroll(condition).unwrap();
            list(&found["points"]).iter().map(|p| p["id"].as_u64().unwrap()).collect()
        };
        let grpc_ids = |is_empty: Option<bool>, is_null: Option<bool>| -> Vec<u64> {
            let field = FieldCondition { key: "note".into(), is_empty, is_null, ..Default::default() };
            let one = Condition { condition_one_of: Some(condition::ConditionOneOf::Field(field)) };
            let filter = Some(Filter { must: vec![one], ..Default::default() });
            let r =
                ScrollPoints { collection_name: "c".into(), filter, limit: Some(100), ..Default::default() };
            let found = grpc(Points::scroll(&s, Request::new(r))).unwrap().result;
            found.iter().map(|p| number(&p.id)).collect()
        };
        let all: Vec<u64> = (1..=40).collect();
        for kind in ["is_empty", "is_null"] {
            let over_grpc = |b: bool| match kind {
                "is_empty" => grpc_ids(Some(b), None),
                _ => grpc_ids(None, Some(b)),
            };
            let yes = rest_ids(json!({"key": "note", kind: true}));
            let no = rest_ids(json!({"key": "note", kind: false}));
            assert_eq!((&yes, &no), (&over_grpc(true), &over_grpc(false)), "{kind}");
            // The same as with the key inside.
            assert_eq!(yes, rest_ids(json!({kind: {"key": "note"}})), "{kind}");
            assert_eq!(no, rest_ids(json!({"must_not": [{kind: {"key": "note"}}]})), "{kind}");
            // Every point is on one of the two sides.
            assert!(!yes.is_empty() && !no.is_empty(), "{kind}");
            let mut both = [yes, no].concat();
            both.sort_unstable();
            assert_eq!(both, all, "{kind}");
        }
        // Points without the field, with null and with an empty list are empty.
        let empty: Vec<u64> = (1..=40).filter(|i| [0, 1, 4].contains(&(i % 5))).collect();
        assert_eq!(rest_ids(json!({"key": "note", "is_empty": true})), empty);
        // With both, the order of gRPC decides.
        for (is_empty, is_null) in [(true, true), (true, false), (false, true), (false, false)] {
            let both = json!({"key": "note", "is_empty": is_empty, "is_null": is_null});
            assert_eq!(rest_ids(both), grpc_ids(Some(is_empty), Some(is_null)), "{is_empty} {is_null}");
        }
        for wrong in [
            json!({"key": "note", "is_empty": 1}),
            json!({"key": "note", "is_null": "yes"}),
            json!({"key": "note", "is_empty": true, "match": {"value": 1}}),
            json!({"is_empty": true}),
        ] {
            let e = scroll(wrong.clone());
            assert!(matches!(e, Err(ApiError::BadRequest(_))), "{wrong}: {e:?}");
        }
    }

    /// `timeout` is read in every call that has one and only reads, and makes the time shorter.
    #[test]
    fn a_request_over_grpc_can_ask_for_less_time() {
        let (_dir, s) = service();
        macro_rules! zero {
            ($($call:ident $message:ident),*) => {$(
                let r = $message { collection_name: "c".into(), timeout: Some(0), ..Default::default() };
                let e = grpc(Points::$call(&s, Request::new(r))).unwrap_err();
                assert_eq!(e.code(), tonic::Code::InvalidArgument, "{}", stringify!($call));
                assert!(e.message().contains("`timeout`"), "{}: {}", stringify!($call), e.message());
            )*};
        }
        zero!(get GetPoints, scroll ScrollPoints, count CountPoints, facet FacetCounts);
        zero!(search SearchPoints, search_batch SearchBatchPoints, search_groups SearchPointGroups);
        zero!(recommend RecommendPoints, recommend_batch RecommendBatchPoints);
        zero!(recommend_groups RecommendPointGroups, discover DiscoverPoints);
        zero!(discover_batch DiscoverBatchPoints, query QueryPoints, query_batch QueryBatchPoints);
        zero!(query_groups QueryPointGroups, search_matrix_pairs SearchMatrixPoints);
        zero!(search_matrix_offsets SearchMatrixPoints);

        // All these conditions for all these points take far longer than a second.
        let points: Vec<Json> = (100..4000).map(|i| json!({"id": i, "vector": [i, 1, 2, 3]})).collect();
        rest(&s, "PUT", "collections/c/points", json!({"points": points})).unwrap();
        let condition = |key: &str| Condition {
            condition_one_of: Some(condition::ConditionOneOf::IsEmpty(IsEmptyCondition { key: key.into() })),
        };
        let count = |conditions: usize, timeout: Option<u64>| {
            let filter = Filter { must: vec![condition("a.b.c.d.e.f"); conditions], ..Default::default() };
            let r = CountPoints {
                collection_name: "c".into(),
                filter: Some(filter),
                timeout,
                ..Default::default()
            };
            grpc(Points::count(&s, Request::new(r)))
        };
        let begin = Instant::now();
        let e = count(150_000, Some(1)).unwrap_err();
        assert_eq!(e.code(), tonic::Code::DeadlineExceeded, "{e:?}");
        assert!(e.message().contains("more than 1 second;"), "{}", e.message());
        assert!(begin.elapsed().as_secs() < 20, "{:?}", begin.elapsed());
        // What is done in time does not notice.
        for timeout in [Some(1), Some(1_000_000), None] {
            assert_eq!(count(1, timeout).unwrap().result.unwrap().count, 3940);
        }
    }

    /// A busy server says so, and when to come back.
    #[test]
    fn a_busy_server_says_so_over_grpc() {
        let _alone = limits::ALONE.lock();
        let (_dir, s) = service();
        let large = |timeout| {
            let r = GetPoints {
                collection_name: "c".into(),
                ids: vec![id(1); 40_000],
                timeout: Some(timeout),
                ..Default::default()
            };
            grpc(Points::get(&s, Request::new(r)))
        };
        // Two others hold nearly all the memory for answers.
        let (busy, _held) = limits::run(true, || {
            let _kept = (limits::borrow(200 << 20), limits::borrow(100 << 20));
            Ok(large(1))
        });
        let e = busy.unwrap().unwrap_err();
        assert_eq!(e.code(), tonic::Code::ResourceExhausted, "{e:?}");
        assert!(e.message().contains("too many large answers"), "{}", e.message());
        assert_eq!(e.metadata().get("retry-after").unwrap(), "1");
        assert_eq!(large(30).unwrap().result.len(), 40_000);
    }

    /// A busy server and a request that needed too long have codes of their own, also when the
    /// error comes from another cell.
    #[test]
    fn limits_of_the_server_have_their_own_codes() {
        use crate::wire::Wire;
        let (_dir, s) = service();
        for (e, code) in [
            (ApiError::Busy("busy".into()), tonic::Code::ResourceExhausted),
            (ApiError::Late("late".into()), tonic::Code::DeadlineExceeded),
            (ApiError::BadRequest("the answer would be too large".into()), tonic::Code::InvalidArgument),
        ] {
            let mut raw = Vec::new();
            e.put(&mut raw);
            let sent = ApiError::read(&mut &raw[..]).unwrap();
            assert_eq!(format!("{sent:?}"), format!("{e:?}"));
            let text = format!("{e:?}");
            let status = s.refuse(sent);
            assert_eq!(status.code(), code, "{text}");
            assert!(text.contains(status.message()), "{text}");
        }
    }
}
