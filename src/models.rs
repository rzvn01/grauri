//! Embedding models that run inside the server: texts become vectors without
//! another service. Models of the BERT family are read from a directory in the
//! usual layout of Hugging Face and Sentence Transformers.
use crate::types::{ApiError, ApiResult};
use candle_core::{DType, Device, Module, Tensor, D};
use candle_nn::{embedding, layer_norm, linear, Embedding, LayerNorm, Linear, VarBuilder};
use parking_lot::{Condvar, Mutex};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use tokenizers::{Tokenizer, TruncationParams};

/// Texts that are computed together. Similar lengths are grouped.
const BATCH: usize = 16;

struct Layer {
    query: Linear,
    key: Linear,
    value: Linear,
    joined: Linear,
    norm: LayerNorm,
    wide: Linear,
    narrow: Linear,
    last: LayerNorm,
}

enum Pooling {
    Mean,
    First,
}

struct Model {
    tokenizer: Tokenizer,
    words: Embedding,
    places: Embedding,
    kinds: Option<Embedding>,
    norm: LayerNorm,
    layers: Vec<Layer>,
    heads: usize,
    /// Number of the first position.
    start: u32,
    pooling: Pooling,
    /// Texts that the model expects in front of queries and documents.
    before: [String; 2],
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

fn read(path: &Path) -> Result<Value, Fail> {
    let raw = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(serde_json::from_slice(&raw).map_err(|e| format!("{}: {e}", path.display()))?)
}

impl Model {
    fn load(dir: &Path) -> Result<Model, Fail> {
        let config = read(&dir.join("config.json"))?;
        let number =
            |k: &str| config[k].as_u64().map(|n| n as usize).ok_or(format!("config.json has no {k}"));
        let kind = config["model_type"].as_str().unwrap_or_default();
        if !["bert", "roberta", "xlm-roberta"].contains(&kind) {
            return Err(format!("models of the type `{kind}` are not supported").into());
        }
        if !matches!(config["hidden_act"].as_str(), None | Some("gelu"))
            || !matches!(config["position_embedding_type"].as_str(), None | Some("absolute"))
        {
            return Err("this variant of the model is not supported".into());
        }
        let (size, places) = (number("hidden_size")?, number("max_position_embeddings")?);
        let start = if kind == "bert" { 0 } else { config["pad_token_id"].as_u64().unwrap_or(1) as u32 + 1 };
        let mut tokenizer = Tokenizer::from_file(dir.join("tokenizer.json"))?;
        let limit = read(&dir.join("sentence_bert_config.json")).ok();
        let limit = limit.and_then(|c| c["max_seq_length"].as_u64()).map_or(places, |n| n as usize);
        let max_length = limit.min(places - start as usize);
        tokenizer.with_truncation(Some(TruncationParams { max_length, ..TruncationParams::default() }))?;
        tokenizer.with_padding(None);
        let file = dir.join("model.safetensors");
        let raw = std::fs::read(&file).map_err(|e| format!("{}: {e}", file.display()))?;
        let all = VarBuilder::from_buffered_safetensors(raw, DType::F32, &Device::Cpu)?;
        let prefix = ["bert", "roberta"]
            .into_iter()
            .find(|p| all.contains_tensor(&format!("{p}.embeddings.word_embeddings.weight")));
        let v = prefix.map_or_else(|| all.clone(), |p| all.pp(p));
        let e = v.pp("embeddings");
        let epsilon = config["layer_norm_eps"].as_f64().unwrap_or(1e-12);
        let kinds = config["type_vocab_size"].as_u64().unwrap_or(0) as usize;
        let kinds = (kinds > 0).then(|| embedding(kinds, size, e.pp("token_type_embeddings"))).transpose()?;
        let middle = number("intermediate_size")?;
        let one = |i: usize| -> candle_core::Result<Layer> {
            let l = v.pp(format!("encoder.layer.{i}"));
            let a = l.pp("attention");
            Ok(Layer {
                query: linear(size, size, a.pp("self.query"))?,
                key: linear(size, size, a.pp("self.key"))?,
                value: linear(size, size, a.pp("self.value"))?,
                joined: linear(size, size, a.pp("output.dense"))?,
                norm: layer_norm(size, epsilon, a.pp("output.LayerNorm"))?,
                wide: linear(size, middle, l.pp("intermediate.dense"))?,
                narrow: linear(middle, size, l.pp("output.dense"))?,
                last: layer_norm(size, epsilon, l.pp("output.LayerNorm"))?,
            })
        };
        let pooling = read(&dir.join("1_Pooling/config.json")).unwrap_or(Value::Null);
        let pooling = match (&pooling["pooling_mode_cls_token"], &pooling["pooling_mode_mean_tokens"]) {
            (Value::Bool(true), _) => Pooling::First,
            (_, Value::Bool(true) | Value::Null) => Pooling::Mean,
            _ => return Err("only mean and first token pooling are supported".into()),
        };
        let prompts = read(&dir.join("config_sentence_transformers.json")).unwrap_or(Value::Null);
        let prompt = |names: &[&str]| {
            let found = names.iter().find_map(|n| prompts["prompts"][*n].as_str());
            found.unwrap_or_default().to_string()
        };
        Ok(Model {
            tokenizer,
            words: embedding(number("vocab_size")?, size, e.pp("word_embeddings"))?,
            places: embedding(places, size, e.pp("position_embeddings"))?,
            kinds,
            norm: layer_norm(size, epsilon, e.pp("LayerNorm"))?,
            layers: (0..number("num_hidden_layers")?).map(one).collect::<candle_core::Result<_>>()?,
            heads: number("num_attention_heads")?,
            start,
            pooling,
            before: [prompt(&["query"]), prompt(&["document", "passage"])],
        })
    }

    /// One vector per text, not normalised.
    fn embed(&self, texts: &[&str], query: bool, lanes: &Lanes) -> Result<Vec<Vec<f32>>, Fail> {
        let before = &self.before[!query as usize];
        let texts: Vec<String> = texts.iter().map(|t| format!("{before}{}", cut(t))).collect();
        let tokens = self.tokenizer.encode_batch(texts, true)?;
        let mut order: Vec<usize> = (0..tokens.len()).collect();
        order.sort_by_key(|i| tokens[*i].len());
        // The longest first, so that no processor is left with them at the end.
        let parts: Vec<&[usize]> = order.chunks(BATCH).rev().collect();
        let next = AtomicUsize::new(0);
        let work = || {
            let mut done = Vec::new();
            while let Some(part) = parts.get(next.fetch_add(1, Ordering::Relaxed)) {
                let rows: Vec<&[u32]> = part.iter().map(|i| tokens[*i].get_ids()).collect();
                // Others get their turn between two parts.
                let _lane = lanes.take();
                done.extend(part.iter().copied().zip(self.forward(&rows)?));
            }
            Ok::<_, candle_core::Error>(done)
        };
        let mut out = vec![Vec::new(); tokens.len()];
        let done = std::thread::scope(|s| {
            let more: Vec<_> = (1..lanes.all.min(parts.len())).map(|_| s.spawn(work)).collect();
            let mut done = vec![work()];
            done.extend(more.into_iter().map(|t| t.join().expect("the model does not panic")));
            done
        });
        for one in done {
            one?.into_iter().for_each(|(i, v)| out[i] = v);
        }
        Ok(out)
    }

    fn forward(&self, rows: &[&[u32]]) -> candle_core::Result<Vec<Vec<f32>>> {
        let cpu = &Device::Cpu;
        let (n, longest) = (rows.len(), rows.iter().map(|r| r.len()).max().unwrap_or(0).max(1));
        // The mask hides the filling, so its number does not matter.
        let fill = |f: &dyn Fn(&[u32], usize) -> f32| -> Vec<f32> {
            rows.iter().flat_map(|r| (0..longest).map(move |i| f(r, i))).collect()
        };
        let ids: Vec<u32> =
            rows.iter().flat_map(|r| (0..longest).map(|i| r.get(i).copied().unwrap_or(0))).collect();
        let ids = Tensor::from_vec(ids, (n, longest), cpu)?;
        let mask = Tensor::from_vec(fill(&|r, i| (i < r.len()) as u8 as f32), (n, longest), cpu)?;
        let hidden = fill(&|r, i| if i < r.len() { 0.0 } else { f32::MIN });
        let hidden = Tensor::from_vec(hidden, (n, 1, 1, longest), cpu)?;
        let places: Vec<u32> = (self.start..self.start + longest as u32).collect();
        let places = Tensor::from_vec(places, (1, longest), cpu)?;
        let mut x = self.words.forward(&ids)?.broadcast_add(&self.places.forward(&places)?)?;
        if let Some(kinds) = &self.kinds {
            x = x.broadcast_add(&kinds.forward(&Tensor::zeros((1, longest), DType::U32, cpu)?)?)?;
        }
        x = self.norm.forward(&x)?;
        let size = x.dim(D::Minus1)?;
        let split =
            |x: Tensor| x.reshape((n, longest, self.heads, size / self.heads))?.transpose(1, 2)?.contiguous();
        for l in &self.layers {
            let (q, k) = (split(l.query.forward(&x)?)?, split(l.key.forward(&x)?)?);
            let v = split(l.value.forward(&x)?)?;
            let scores =
                (q.matmul(&k.transpose(2, 3)?.contiguous()?)? / ((size / self.heads) as f64).sqrt())?;
            let shares = candle_nn::ops::softmax(&scores.broadcast_add(&hidden)?, D::Minus1)?;
            let seen = shares.matmul(&v)?.transpose(1, 2)?.contiguous()?.reshape((n, longest, size))?;
            x = l.norm.forward(&(l.joined.forward(&seen)? + x)?)?;
            let more = l.narrow.forward(&l.wide.forward(&x)?.gelu_erf()?)?;
            x = l.last.forward(&(more + x)?)?;
        }
        let pooled = match self.pooling {
            Pooling::First => x.narrow(1, 0, 1)?.squeeze(1)?,
            Pooling::Mean => {
                let mask = mask.unsqueeze(2)?;
                x.broadcast_mul(&mask)?.sum(1)?.broadcast_div(&mask.sum(1)?.clamp(1f32, f32::MAX)?)?
            }
        };
        pooled.to_vec2()
    }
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
    let size =
        |n: &String| read(&models.dir.join(n).join("config.json")).map(|c| c["hidden_size"].clone()).ok();
    models.names.iter().map(|n| json!({"name": n, "size": size(n)})).collect()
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
        let start = std::time::Instant::now();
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

fn collect<'a>(v: &'a mut Value, out: &mut Vec<&'a mut Value>) {
    if v.is_object() && is_text(v) {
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

/// Replaces `{"text": ..., "model": ...}` in a request by the vector of the text.
pub fn fill(body: &mut Value, query: bool) -> ApiResult<()> {
    let Some(models) = MODELS.get() else { return Ok(()) };
    let mut found = Vec::new();
    collect(body, &mut found);
    let most = if query { 64 } else { 2000 };
    if found.len() > most {
        return Err(ApiError::BadRequest(format!("a request may have at most {most} texts for models")));
    }
    let mut by_model: BTreeMap<String, Vec<&mut Value>> = BTreeMap::new();
    for v in found {
        by_model.entry(v["model"].as_str().unwrap_or_default().to_string()).or_default().push(v);
    }
    for (name, list) in by_model {
        let model = models.get(&name)?;
        let texts: Vec<&str> = list.iter().map(|v| v["text"].as_str().unwrap_or_default()).collect();
        // Everybody waits for the same processors, so a long queue helps nobody.
        let _place = Place::take()?;
        let vectors = model.embed(&texts, query, &models.lanes[query as usize]);
        let vectors = vectors.map_err(|e| ApiError::BadRequest(format!("model `{name}`: {e}")))?;
        for (v, vector) in list.into_iter().zip(vectors) {
            *v = json!(vector);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
