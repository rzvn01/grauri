//! Splitting text into terms, and sparse vectors for keyword search (BM25).
use crate::types::{ApiError, ApiResult, Vector};
use rust_stemmers::{Algorithm, Stemmer};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::OnceLock;
use unicode_segmentation::UnicodeSegmentation;

/// `language <tab> word <tab> word ...`, see NOTICE.
static STOPWORDS: &str = include_str!("stopwords.tsv");

fn stopwords(language: &str) -> Option<&'static Vec<&'static str>> {
    static ALL: OnceLock<HashMap<&str, Vec<&str>>> = OnceLock::new();
    let load = || {
        let line =
            |l: &'static str| l.split_once('\t').map(|(name, words)| (name, words.split('\t').collect()));
        STOPWORDS.lines().filter_map(line).collect()
    };
    ALL.get_or_init(load).get(language)
}

fn algorithm(language: &str) -> Option<Algorithm> {
    use Algorithm::*;
    Some(match language {
        "arabic" => Arabic,
        "danish" => Danish,
        "dutch" => Dutch,
        "english" => English,
        "finnish" => Finnish,
        "french" => French,
        "german" => German,
        "greek" => Greek,
        "hungarian" => Hungarian,
        "italian" => Italian,
        "norwegian" => Norwegian,
        "portuguese" => Portuguese,
        "romanian" => Romanian,
        "russian" => Russian,
        "spanish" => Spanish,
        "swedish" => Swedish,
        "tamil" => Tamil,
        "turkish" => Turkish,
        _ => return None,
    })
}

#[derive(PartialEq)]
enum Tokenizer {
    Word,
    Whitespace,
    Prefix,
    Multilingual,
}

pub struct Analyzer {
    tokenizer: Tokenizer,
    lowercase: bool,
    stopwords: HashSet<String>,
    stemmer: Option<Stemmer>,
    min: usize,
    max: usize,
}

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

impl Analyzer {
    /// `language` supplies the stemmer and stop words that are not given.
    pub fn new(options: &Value, language: Option<&str>) -> ApiResult<Analyzer> {
        let o = options;
        let tokenizer = match o["tokenizer"].as_str().unwrap_or("word") {
            "word" => Tokenizer::Word,
            "whitespace" => Tokenizer::Whitespace,
            "prefix" => Tokenizer::Prefix,
            "multilingual" => Tokenizer::Multilingual,
            t => return Err(bad(format!("tokenizer `{t}` is not supported"))),
        };
        if o["ascii_folding"] == Value::Bool(true) {
            return Err(bad("`ascii_folding` is not supported"));
        }
        let lowercase = o["lowercase"].as_bool().unwrap_or(true);
        let mut words: HashSet<String> = HashSet::new();
        let mut add = |name: &str, needed: bool| match stopwords(name) {
            Some(list) => {
                words.extend(list.iter().map(|w| w.to_string()));
                Ok(())
            }
            None if needed => Err(bad(format!("no stop words for the language `{name}`"))),
            None => Ok(()),
        };
        match &o["stopwords"] {
            Value::Null => language.map_or(Ok(()), |l| add(l, false))?,
            Value::String(name) => add(name, true)?,
            set => {
                for name in set["languages"].as_array().into_iter().flatten().filter_map(Value::as_str) {
                    add(name, true)?;
                }
                for w in set["custom"].as_array().into_iter().flatten().filter_map(Value::as_str) {
                    words.insert(if lowercase { w.to_lowercase() } else { w.to_string() });
                }
            }
        }
        let stemmer = match (&o["stemmer"], o["stemmer"]["type"].as_str()) {
            (Value::Null, _) => language.and_then(algorithm),
            (_, Some("none")) => None,
            (s, _) => {
                let name = s["language"].as_str().unwrap_or_default();
                Some(algorithm(name).ok_or_else(|| bad(format!("no stemmer for the language `{name}`")))?)
            }
        };
        let length = |k: &str, default: u64| o[k].as_u64().unwrap_or(default) as usize;
        Ok(Analyzer {
            tokenizer,
            lowercase,
            stopwords: words,
            stemmer: stemmer.map(Stemmer::create),
            min: length("min_token_len", 0),
            max: length("max_token_len", u32::MAX as u64),
        })
    }

    pub fn terms(&self, text: &str, query: bool) -> Vec<String> {
        let mut out = Vec::new();
        let mut parts: Box<dyn Iterator<Item = &str>> = match self.tokenizer {
            Tokenizer::Whitespace => Box::new(text.split_whitespace()),
            // Word boundaries of Unicode: scripts without spaces, such as Chinese,
            // give one term per character.
            Tokenizer::Multilingual => Box::new(
                text.unicode_words()
                    .flat_map(|w| w.split(|c: char| !c.is_alphanumeric()))
                    .filter(|t| !t.is_empty()),
            ),
            _ => Box::new(text.split(|c: char| !c.is_alphanumeric()).filter(|t| !t.is_empty())),
        };
        for part in &mut parts {
            let mut term: String = part.chars().take(1024).collect();
            if self.lowercase {
                term = term.to_lowercase();
            }
            let prefix = self.tokenizer == Tokenizer::Prefix;
            if !(prefix && query) && self.stopwords.contains(&term) {
                continue;
            }
            if let Some(s) = &self.stemmer {
                term = s.stem(&term).into_owned();
            }
            let length = term.chars().count();
            if prefix {
                let longest = length.min(self.max);
                if longest < self.min.max(1) {
                    continue;
                }
                let first = if query { longest } else { self.min.max(1) };
                out.extend((first..=longest).map(|n| term.chars().take(n).collect::<String>()));
            } else if (self.min..=self.max).contains(&length) {
                out.push(term);
            }
        }
        out
    }
}

/// MurmurHash3, 32 bit, seed 0.
fn murmur3(data: &[u8]) -> u32 {
    let mix = |k: u32| k.wrapping_mul(0xcc9e_2d51).rotate_left(15).wrapping_mul(0x1b87_3593);
    let (blocks, rest) = data.as_chunks::<4>();
    let mut h = 0u32;
    for b in blocks {
        h = (h ^ mix(u32::from_le_bytes(*b))).rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64);
    }
    let mut last = [0; 4];
    last[..rest.len()].copy_from_slice(rest);
    h ^= mix(u32::from_le_bytes(last));
    h ^= data.len() as u32;
    h = (h ^ (h >> 16)).wrapping_mul(0x85eb_ca6b);
    h = (h ^ (h >> 13)).wrapping_mul(0xc2b2_ae35);
    h ^ (h >> 16)
}

/// True for `{"text": ..., "model": ...}`.
pub fn is_document(v: &Value) -> bool {
    v["text"].is_string() && v["model"].is_string()
}

/// The sparse vector of a text, for the model `qdrant/bm25`.
pub fn embed(v: &Value, query: bool) -> ApiResult<Vector> {
    let model = v["model"].as_str().unwrap_or_default().to_lowercase();
    if model != "qdrant/bm25" && model != "bm25" {
        return Err(bad(format!(
            "the model `{model}` is not supported; the server can only compute `qdrant/bm25`"
        )));
    }
    let o = &v["options"];
    let language = o["language"].as_str().unwrap_or("english");
    let terms = Analyzer::new(o, Some(language))?.terms(v["text"].as_str().unwrap_or_default(), query);
    let number = |k: &str, default: f64| o[k].as_f64().unwrap_or(default);
    let (k, b, average) = (number("k", 1.2), number("b", 0.75), number("avg_len", 256.0));
    let length = terms.len() as f64;
    let mut counts: BTreeMap<u32, f64> = BTreeMap::new();
    for t in &terms {
        *counts.entry((murmur3(t.as_bytes()) as i32).unsigned_abs()).or_default() += 1.0;
    }
    let weight =
        |n: f64| if query { 1.0 } else { n * (k + 1.0) / (n + k * (1.0 - b + b * length / average)) };
    let (ids, values) = counts.into_iter().map(|(i, n)| (i, weight(n) as f32)).unzip();
    Ok(Vector::Sparse(ids, values))
}

/// Term statistics of one text field, for the `text` query.
#[derive(Default)]
pub struct Scores {
    /// Slot, count, and the version of the slot the entry belongs to.
    lists: HashMap<Box<str>, Vec<(u32, u32, u32)>>,
    documents: HashMap<Box<str>, u32>,
    /// Length and version per slot. Entries of older versions are ignored.
    slots: Vec<(u32, u32)>,
    count: usize,
    total: u64,
}

impl Scores {
    fn counts(terms: &[String]) -> HashMap<&str, u32> {
        let mut out = HashMap::new();
        terms.iter().for_each(|t| *out.entry(t.as_str()).or_default() += 1);
        out
    }

    pub fn add(&mut self, slot: u32, terms: &[String]) {
        if self.slots.len() <= slot as usize {
            self.slots.resize(slot as usize + 1, (0, 0));
        }
        if terms.is_empty() {
            return;
        }
        let entry = &mut self.slots[slot as usize];
        entry.0 = terms.len() as u32;
        let version = entry.1;
        self.count += 1;
        self.total += terms.len() as u64;
        for (t, n) in Self::counts(terms) {
            self.lists.entry(t.into()).or_default().push((slot, n, version));
            *self.documents.entry(t.into()).or_default() += 1;
        }
    }

    pub fn remove(&mut self, slot: u32, terms: &[String]) {
        let Some(entry) = self.slots.get_mut(slot as usize).filter(|e| e.0 > 0) else { return };
        self.total -= entry.0 as u64;
        *entry = (0, entry.1 + 1);
        self.count -= 1;
        for t in Self::counts(terms).into_keys() {
            if let Some(n) = self.documents.get_mut(t) {
                *n -= 1;
            }
        }
    }

    pub fn search(
        &self,
        terms: &[String],
        k: f32,
        b: f32,
        allowed: &dyn Fn(u32) -> bool,
    ) -> HashMap<u32, f32> {
        let mut out: HashMap<u32, f32> = HashMap::new();
        let average = self.total as f32 / self.count.max(1) as f32;
        for t in terms.iter().collect::<HashSet<_>>() {
            let Some(list) = self.lists.get(t.as_str()) else { continue };
            let (n, df) = (self.count as f32, self.documents[t.as_str()] as f32);
            let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln().max(0.0);
            for (slot, count, version) in list {
                let (length, now) = self.slots[*slot as usize];
                if now == *version && allowed(*slot) {
                    let count = *count as f32;
                    let norm = k * (1.0 - b + b * length as f32 / average);
                    *out.entry(*slot).or_default() += idf * count * (k + 1.0) / (count + norm);
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multilingual_terms() {
        let a = Analyzer::new(&serde_json::json!({"tokenizer": "multilingual"}), None).unwrap();
        assert_eq!(
            a.terms("Roboter-Arm 机器人 don't", false),
            ["roboter", "arm", "机", "器", "人", "don", "t"]
        );
    }

    #[test]
    fn murmur_matches_published_values() {
        for (text, hash) in [("", 0), ("hello", 0x248b_fa47), ("hello, world", 0x149b_bb7f)] {
            assert_eq!(murmur3(text.as_bytes()), hash, "{text}");
        }
    }
}
