//! Embedding models that run inside the server: texts and pictures become vectors without
//! another service. Models are read from a directory in the usual layout of Hugging Face and
//! Sentence Transformers.
mod file;
mod nets;
mod pictures;

use crate::types::{ApiError, ApiResult};
use candle_core::{Tensor, D};
use candle_nn::{linear_b, Linear, Module};
use nets::{Bert, Captions, Eye, Modern, Net, Nomic, Qwen, Rows};
use parking_lot::{Condvar, Mutex};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use tokenizers::{Tokenizer, TruncationParams};

/// Texts that are computed together. Similar lengths are grouped.
const BATCH: usize = 16;
/// Words that are computed together, unless one text alone is longer.
const WORDS: usize = 8192;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Pooling {
    Mean,
    First,
    Last,
}

/// A step after the result of a text was put together.
struct Dense {
    line: Linear,
    tanh: bool,
}

struct Model {
    tokenizer: Tokenizer,
    net: Box<dyn Net>,
    /// Numbers of a word, for an estimate of the memory.
    size: usize,
    fill: u32,
    /// All texts are filled up to this length. The model learned it that way.
    fixed: Option<usize>,
    pooling: Pooling,
    after: Vec<Dense>,
    /// Texts that the model expects in front of queries and documents.
    before: [String; 2],
    eye: Option<(Eye, pictures::Plan)>,
}

static WAITING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

struct Place;

impl Place {
    fn take() -> ApiResult<Place> {
        let place = Place;
        if WAITING.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= 64 {
            return Err(ApiError::BadRequest(
                "too many texts are waiting for a model; try again in a moment".into(),
            ));
        }
        Ok(place)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        WAITING.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

type Fail = Box<dyn std::error::Error + Send + Sync>;

/// The request has no time left.
#[derive(Debug)]
struct Late;

impl std::fmt::Display for Late {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("computing with the model takes too long. Send fewer or shorter texts or pictures")
    }
}

impl std::error::Error for Late {}

fn read(path: &Path) -> Result<Value, Fail> {
    let raw = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(serde_json::from_slice(&raw).map_err(|e| format!("{}: {e}", path.display()))?)
}

/// The module of Sentence Transformers in this folder, for example `2_Dense`.
fn modules(dir: &Path) -> Vec<(String, String)> {
    let all = read(&dir.join("modules.json")).unwrap_or(Value::Null);
    let one = |m: &Value| {
        let kind = m["type"].as_str()?.rsplit('.').next()?;
        Some((kind.to_string(), m["path"].as_str()?.to_string()))
    };
    all.as_array().into_iter().flatten().filter_map(one).collect()
}

/// Length of the vectors, from the settings alone.
fn size_of(dir: &Path) -> Option<u64> {
    let last = modules(dir).into_iter().rfind(|(kind, _)| kind == "Dense");
    if let Some((_, path)) = last {
        return read(&dir.join(path).join("config.json")).ok()?["out_features"].as_u64();
    }
    let c = read(&dir.join("config.json")).ok()?;
    let usual = match c["model_type"].as_str()? {
        "clip" => return c["projection_dim"].as_u64().or(Some(512)),
        "siglip" => return c["text_config"]["hidden_size"].as_u64().or(Some(768)),
        "distilbert" => &c["dim"],
        "nomic_bert" => &c["n_embd"],
        _ => &c["hidden_size"],
    };
    usual.as_u64()
}

const KINDS: &str =
    "bert, roberta, xlm-roberta, mpnet, distilbert, modernbert, nomic_bert, qwen3, clip and siglip";

impl Model {
    fn load(dir: &Path) -> Result<Model, Fail> {
        let config = read(&dir.join("config.json"))?;
        let kind = config["model_type"].as_str().unwrap_or_default();
        let v = file::open(dir)?;
        let mut eye = None;
        let (mut most, mut fixed) = (usize::MAX, None);
        let pictures = |clip: bool| -> Result<_, Fail> {
            let eye = Eye::load(clip, &config, &v)?;
            let plan = pictures::Plan::new(&read(&dir.join("preprocessor_config.json"))?, eye.side)?;
            Ok((eye, plan))
        };
        let net: Box<dyn Net> = match kind {
            "bert" | "roberta" | "xlm-roberta" | "mpnet" | "distilbert" => {
                let net = Bert::load(kind, &config, v.clone())?;
                most = net.longest;
                Box::new(net)
            }
            "modernbert" => Box::new(Modern::load(&config, v.clone())?),
            "nomic_bert" => Box::new(Nomic::load(&config, v.clone())?),
            "qwen3" => Box::new(Qwen::load(&config, v.clone())?),
            "clip" | "siglip" => {
                let clip = kind == "clip";
                eye = Some(pictures(clip)?);
                let net = Captions::load(clip, &config, &v)?;
                most = net.longest;
                fixed = (!clip).then_some(most);
                Box::new(net)
            }
            _ => return Err(format!("models of the type `{kind}` are not supported, only {KINDS}").into()),
        };
        let mut tokenizer = Tokenizer::from_file(dir.join("tokenizer.json"))?;
        let limit =
            read(&dir.join("sentence_bert_config.json")).ok().and_then(|c| c["max_seq_length"].as_u64());
        let limit = limit.or(config["max_position_embeddings"].as_u64()).map_or(most, |n| n as usize);
        let max_length = limit.min(most).max(1);
        tokenizer.with_truncation(Some(TruncationParams { max_length, ..TruncationParams::default() }))?;
        tokenizer.with_padding(None);
        let all = modules(dir);
        let mut after = Vec::new();
        for (kind, path) in &all {
            match kind.as_str() {
                // Whoever wants vectors of length 1 uses the distance Cosine.
                "Transformer" | "Pooling" | "Normalize" => {}
                "Dense" => {
                    let dir = dir.join(path);
                    let c = read(&dir.join("config.json"))?;
                    let number =
                        |n: &str| c[n].as_u64().map(|n| n as usize).ok_or(format!("{path} has no {n}"));
                    let tanh = match c["activation_function"].as_str().and_then(|a| a.rsplit('.').next()) {
                        Some("Tanh") => true,
                        Some("Identity") | None => false,
                        Some(other) => return Err(format!("the step `{other}` is not supported").into()),
                    };
                    let bias = c["bias"].as_bool().unwrap_or(true);
                    let v = file::open(&dir)?.pp("linear");
                    after.push(Dense {
                        line: linear_b(number("in_features")?, number("out_features")?, bias, v)?,
                        tanh,
                    });
                }
                other => return Err(format!("the step `{other}` of the model is not supported").into()),
            }
        }
        let path = all.iter().find(|(kind, _)| kind == "Pooling").map_or("1_Pooling", |(_, path)| path);
        let c = read(&dir.join(path).join("config.json")).unwrap_or(Value::Null);
        let chosen: Vec<&str> = c
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(k, v)| k.starts_with("pooling_mode_") && **v == true)
            .map(|(k, _)| &k["pooling_mode_".len()..])
            .collect();
        let pooling = match chosen[..] {
            [] if eye.is_some() || kind == "qwen3" => Pooling::Last,
            [] | ["mean_tokens"] => Pooling::Mean,
            ["cls_token"] => Pooling::First,
            ["lasttoken"] => Pooling::Last,
            _ => return Err(format!("the pooling {} is not supported", chosen.join(" with ")).into()),
        };
        let prompts = read(&dir.join("config_sentence_transformers.json")).unwrap_or(Value::Null);
        let prompt = |names: &[&str]| {
            let found = names.iter().find_map(|n| prompts["prompts"][*n].as_str());
            found.unwrap_or_default().to_string()
        };
        let before = [prompt(&["query"]), prompt(&["document", "passage"])];
        if c["include_prompt"] == false && pooling == Pooling::Mean && before.iter().any(|b| !b.is_empty()) {
            return Err("a pooling that leaves out the text in front is not supported".into());
        }
        let size = config["hidden_size"].as_u64().or(config["dim"].as_u64()).unwrap_or(768) as usize;
        let fill = config["pad_token_id"].as_u64().or(config["text_config"]["pad_token_id"].as_u64());
        // The mask hides the filling, so elsewhere its number does not matter.
        let fill = match fixed {
            Some(_) => tokenizer.token_to_id("<pad>").or(fill.map(|n| n as u32)).unwrap_or(0),
            None => 0,
        };
        Ok(Model { tokenizer, net, size, fill, fixed, pooling, after, before, eye })
    }

    /// One vector per text, not normalised.
    fn embed(&self, texts: &[&str], query: bool, lanes: &Lanes) -> Result<Vec<Vec<f32>>, Fail> {
        let before = &self.before[!query as usize];
        let texts: Vec<String> = texts.iter().map(|t| format!("{before}{}", cut(t))).collect();
        let tokens = self.tokenizer.encode_batch(texts, true)?;
        let mut order: Vec<usize> = (0..tokens.len()).collect();
        order.sort_by_key(|i| tokens[*i].len());
        // The longest first, so that no processor is left with them at the end.
        let mut parts: Vec<&[usize]> = Vec::new();
        let mut rest = &order[..];
        while let Some(longest) = rest.last() {
            let long = tokens[*longest].len().max(1);
            let n = (WORDS / long).clamp(1, BATCH).min(rest.len());
            // Filling up a short text to a long one costs more than its own turn.
            let near = rest[rest.len() - n..].iter().filter(|i| 4 * tokens[**i].len() >= 3 * long).count();
            let n = near.max(1);
            let (front, part) = rest.split_at(rest.len() - n);
            parts.push(part);
            rest = front;
        }
        let (next, until) = (AtomicUsize::new(0), crate::limits::until());
        let work = || {
            let mut done = Vec::new();
            while let Some(part) = parts.get(next.fetch_add(1, Ordering::Relaxed)) {
                let rows: Vec<&[u32]> = part.iter().map(|i| tokens[*i].get_ids()).collect();
                // Others get their turn between two parts.
                let _lane = lanes.take();
                time(until)?;
                let words = rows.len() * rows.iter().map(|r| r.len()).max().unwrap_or(0);
                room(words * self.size * 40 + (128 << 20).min(words * words * 64))?;
                done.extend(part.iter().copied().zip(self.forward(&rows)?));
            }
            Ok::<_, Fail>(done)
        };
        together(lanes.all.min(parts.len()), tokens.len(), work)
    }

    fn forward(&self, rows: &[&[u32]]) -> candle_core::Result<Vec<Vec<f32>>> {
        let whole: Vec<Vec<u32>>;
        let filled: Vec<&[u32]>;
        let rows = match self.fixed {
            None => Rows::new(rows, self.fill)?,
            Some(n) => {
                let one = |r: &&[u32]| [r, &vec![self.fill; n.saturating_sub(r.len())][..]].concat();
                whole = rows.iter().map(one).collect();
                filled = whole.iter().map(Vec::as_slice).collect();
                Rows::new(&filled, self.fill)?
            }
        };
        let x = self.net.forward(&rows)?;
        let mut x = match self.pooling {
            Pooling::First => x.narrow(1, 0, 1)?.squeeze(1)?,
            Pooling::Last => {
                let one = |(i, n): (usize, &usize)| {
                    x.narrow(0, i, 1)?.narrow(1, n.saturating_sub(1), 1)?.squeeze(1)
                };
                Tensor::cat(&rows.lengths.iter().enumerate().map(one).collect::<Result<Vec<_>, _>>()?, 0)?
            }
            Pooling::Mean => {
                let mask = rows.mask.unsqueeze(D::Minus1)?;
                x.broadcast_mul(&mask)?.sum(1)?.broadcast_div(&mask.sum(1)?.clamp(1f32, f32::MAX)?)?
            }
        };
        for d in &self.after {
            x = d.line.forward(&x)?;
            if d.tanh {
                x = x.tanh()?;
            }
        }
        x.to_vec2()
    }

    /// One vector per picture, not normalised.
    fn see(&self, all: &[&str], lanes: &Lanes) -> Result<Vec<Vec<f32>>, Fail> {
        let (eye, plan) = self.eye.as_ref().ok_or("the model does not know pictures")?;
        let (next, until) = (AtomicUsize::new(0), crate::limits::until());
        let work = || {
            let mut done = Vec::new();
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(one) = all.get(i) else { return Ok::<_, Fail>(done) };
                let _lane = lanes.take();
                time(until)?;
                done.push((i, eye.look(plan.read(one)?)?));
            }
        };
        together(lanes.all.min(all.len()), all.len(), work)
    }
}

/// Ends the work once the request has no time left. Asked before every part of it.
fn time(until: Option<Instant>) -> Result<(), Fail> {
    if until.is_some_and(|t| Instant::now() > t) {
        return Err(Late.into());
    }
    Ok(())
}

fn failed(model: &str, e: Fail) -> ApiError {
    let why = format!("model `{model}`: {e}");
    match e.is::<Late>() {
        true => ApiError::Late(why),
        false => ApiError::BadRequest(why),
    }
}

/// Memory for one more part of the work, or a refusal before the system ends the process.
fn room(need: usize) -> Result<(), Fail> {
    if crate::memory::lacks(need) {
        return Err(
            "the memory is too full to compute with a model now. Send shorter or fewer texts, or try again"
                .into(),
        );
    }
    Ok(())
}

type Done = Result<Vec<(usize, Vec<f32>)>, Fail>;

/// Runs the same work in several threads and puts the results in their places.
fn together(threads: usize, count: usize, work: impl Fn() -> Done + Sync) -> Result<Vec<Vec<f32>>, Fail> {
    let done = std::thread::scope(|s| {
        let more: Vec<_> = (1..threads).map(|_| s.spawn(&work)).collect();
        let mut done = vec![work()];
        done.extend(more.into_iter().map(|t| t.join().expect("the model does not panic")));
        done
    });
    let mut out = vec![Vec::new(); count];
    for one in done {
        one?.into_iter().for_each(|(i, v)| out[i] = v);
    }
    Ok(out)
}

/// Computations at the same time: one for each processor, because most steps of a
/// computation use only one.
struct Lanes {
    all: usize,
    free: Mutex<usize>,
    freed: Condvar,
}

struct Lane<'a>(&'a Lanes);

impl Lanes {
    fn take(&self) -> Lane<'_> {
        let mut free = self.free.lock();
        while *free == 0 {
            self.freed.wait(&mut free);
        }
        *free -= 1;
        Lane(self)
    }
}

impl Drop for Lane<'_> {
    fn drop(&mut self) {
        *self.0.free.lock() += 1;
        self.0.freed.notify_one();
    }
}

struct Models {
    dir: PathBuf,
    names: Vec<String>,
    /// Loaded when they are first used.
    loaded: Mutex<BTreeMap<String, Arc<Model>>>,
    /// For documents and for queries, so that a search does not wait until documents are stored.
    lanes: [Lanes; 2],
}

static MODELS: OnceLock<Models> = OnceLock::new();

/// Makes the models in the directory available, by the names of its folders.
pub fn set_directory(dir: PathBuf) -> std::io::Result<Vec<String>> {
    let mut names = Vec::new();
    for one in std::fs::read_dir(&dir)? {
        let one = one?;
        // Names of Hugging Face have an owner: `owner/model`.
        let name = one.file_name().to_string_lossy().into_owned();
        if one.path().join("config.json").is_file() {
            names.push(name);
        } else if one.path().is_dir() {
            for inner in std::fs::read_dir(one.path())? {
                let inner = inner?;
                if inner.path().join("config.json").is_file() {
                    names.push(format!("{name}/{}", inner.file_name().to_string_lossy()));
                }
            }
        }
    }
    names.sort();
    let all = std::thread::available_parallelism().map_or(1, |n| n.get());
    let lanes = [(); 2].map(|_| Lanes { all, free: Mutex::new(all), freed: Condvar::new() });
    let _ = MODELS.set(Models { dir, names: names.clone(), loaded: Mutex::default(), lanes });
    Ok(names)
}

/// Loads the model in the background, so that the first search does not wait for it.
/// With several models it is unknown which ones are needed; they are loaded when used.
pub fn warm() {
    if let Some(models) = MODELS.get().filter(|m| m.names.len() == 1) {
        std::thread::spawn(|| drop(models.get(&models.names[0])));
    }
}

/// Names and vector sizes.
pub fn list() -> Value {
    let Some(models) = MODELS.get() else { return json!([]) };
    let one = |n: &String| {
        let dir = models.dir.join(n);
        json!({"name": n, "size": size_of(&dir), "pictures": dir.join("preprocessor_config.json").is_file()})
    };
    models.names.iter().map(one).collect()
}

impl Models {
    fn get(&self, name: &str) -> ApiResult<Arc<Model>> {
        let bad = |m: String| ApiError::BadRequest(m);
        let mut loaded = self.loaded.lock();
        if let Some(m) = loaded.get(name) {
            return Ok(m.clone());
        }
        let parts: Vec<&str> = name.split('/').collect();
        let odd = |p: &&str| p.is_empty() || p.starts_with('.') || p.contains(['\\', '\0']);
        let dir = self.dir.join(name);
        if parts.len() > 2 || parts.iter().any(odd) || !dir.join("config.json").is_file() {
            return Err(bad(format!("the server has no model `{name}`")));
        }
        let start = Instant::now();
        let m = Model::load(&dir).map_err(|e| {
            eprintln!("model {name}: {e}");
            bad(format!("the model `{name}` cannot be used: {e}"))
        })?;
        println!("loaded model {name} in {:.1?}", start.elapsed());
        let m = Arc::new(m);
        loaded.insert(name.to_string(), m.clone());
        Ok(m)
    }
}

/// No model reads more than the start of a very long text.
fn cut(text: &str) -> &str {
    text.char_indices().nth(20_000).map_or(text, |(end, _)| &text[..end])
}

/// Keys whose contents belong to the user and are never looked into.
const PRIVATE: [&str; 6] = ["payload", "payloads", "filter", "update_filter", "metadata", "params"];

fn is_text(v: &Value) -> bool {
    let model = v["model"].as_str().unwrap_or("bm25").to_lowercase();
    v["text"].is_string() && model != "bm25" && model != "qdrant/bm25"
}

fn is_picture(v: &Value) -> bool {
    v["image"].is_string() && v["model"].is_string()
}

fn collect<'a>(v: &'a mut Value, out: &mut Vec<&'a mut Value>) {
    if v.is_object() && (is_text(v) || is_picture(v)) {
        out.push(v);
        return;
    }
    match v {
        Value::Object(o) => {
            o.iter_mut().filter(|(k, _)| !PRIVATE.contains(&k.as_str())).for_each(|(_, v)| collect(v, out))
        }
        // Lists of numbers are long and hold no texts.
        Value::Array(a) if !a.first().is_some_and(Value::is_number) || a.iter().any(Value::is_object) => {
            a.iter_mut().for_each(|v| collect(v, out))
        }
        _ => {}
    }
}

/// Replaces `{"text": ..., "model": ...}` in a request by the vector of the text, and
/// `{"image": ..., "model": ...}` by that of the picture.
pub fn fill(body: &mut Value, query: bool) -> ApiResult<()> {
    let Some(models) = MODELS.get() else { return Ok(()) };
    let mut found = Vec::new();
    collect(body, &mut found);
    let most = if query { 64 } else { 2000 };
    if found.len() > most {
        return Err(ApiError::BadRequest(format!(
            "a request may have at most {most} texts and pictures for models"
        )));
    }
    let mut by_model: BTreeMap<(String, bool), Vec<&mut Value>> = BTreeMap::new();
    for v in found {
        let model = v["model"].as_str().unwrap_or_default().to_string();
        by_model.entry((model, is_picture(v))).or_default().push(v);
    }
    for ((name, picture), list) in by_model {
        let model = models.get(&name)?;
        let key = if picture { "image" } else { "text" };
        let all: Vec<&str> = list.iter().map(|v| v[key].as_str().unwrap_or_default()).collect();
        // Everybody waits for the same processors, so a long queue helps nobody.
        let _place = Place::take()?;
        let lanes = &models.lanes[query as usize];
        let vectors = if picture { model.see(&all, lanes) } else { model.embed(&all, query, lanes) };
        let vectors = vectors.map_err(|e| failed(&name, e))?;
        for (v, vector) in list.into_iter().zip(vectors) {
            *v = json!(vector);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_request_without_time_is_no_mistake() {
        assert!(time(None).is_ok() && time(Some(Instant::now() + Duration::from_secs(60))).is_ok());
        let e = failed("a/b", time(Some(Instant::now() - Duration::from_millis(1))).unwrap_err());
        assert!(matches!(&e, ApiError::Late(m) if m.contains("`a/b`") && m.contains("too long")), "{e:?}");
        assert!(matches!(failed("a/b", "damaged".into()), ApiError::BadRequest(_)));
    }

    #[test]
    fn only_vectors_are_looked_at() {
        let text = |t: &str| json!({"text": t, "model": "a/b"});
        let mut body = json!({"points": [
            {"id": 1, "vector": text("one"), "payload": {"x": text("private")}},
            {"id": 2, "vector": {"d": text("two"), "s": {"text": "t", "model": "Qdrant/bm25"}, "n": [1.0, 2.0]}}],
            "filter": {"must": [text("private")]}, "prefetch": [{"query": {"nearest": text("three")}}],
            "query": {"recommend": {"positive": [1, text("four")]}}});
        let mut found = Vec::new();
        collect(&mut body, &mut found);
        let mut texts: Vec<&str> = found.iter().map(|v| v["text"].as_str().unwrap()).collect();
        texts.sort();
        assert_eq!(texts, ["four", "one", "three", "two"]);
    }
}
