//! Payload indexes. They only suggest candidates: entries of changed or deleted
//! points stay behind, so every candidate is checked against its real payload.
use crate::filter::{parse_date, tokens, values_at, Payload, Test};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;

#[derive(Hash, PartialEq, Eq)]
enum Key {
    Text(Box<str>),
    Int(i64),
    Bool(bool),
}

#[derive(PartialEq)]
struct Num(f64);

impl Eq for Num {}
impl PartialOrd for Num {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Num {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&o.0)
    }
}

pub struct FieldIndex {
    kind: String,
    exact: HashMap<Key, Vec<u32>>,
    order: BTreeMap<Num, Vec<u32>>,
}

/// Slots that may match, as lists to be joined.
pub enum Found<'a> {
    Unknown,
    /// More than the limit.
    Many,
    Lists(usize, Vec<&'a [u32]>),
}

impl<'a> Found<'a> {
    pub fn of(lists: impl Iterator<Item = &'a [u32]>, limit: usize) -> Found<'a> {
        let (mut size, mut all) = (0, Vec::new());
        for l in lists {
            size += l.len();
            all.push(l);
            if size > limit {
                return Found::Many;
            }
        }
        Found::Lists(size, all)
    }

    /// For conditions that must all hold: the shorter one is enough.
    pub fn both(self, other: Found<'a>) -> Found<'a> {
        match (self, other) {
            (Found::Lists(a, x), Found::Lists(b, y)) => {
                if a <= b {
                    Found::Lists(a, x)
                } else {
                    Found::Lists(b, y)
                }
            }
            (l @ Found::Lists(..), _) | (_, l @ Found::Lists(..)) => l,
            (Found::Many, _) | (_, Found::Many) => Found::Many,
            _ => Found::Unknown,
        }
    }

    /// For alternatives: all of them are needed.
    pub fn either(self, other: Found<'a>, limit: usize) -> Found<'a> {
        match (self, other) {
            (Found::Unknown, _) | (_, Found::Unknown) => Found::Unknown,
            (Found::Lists(a, mut x), Found::Lists(b, y)) if a + b <= limit => {
                x.extend(y);
                Found::Lists(a + b, x)
            }
            _ => Found::Many,
        }
    }
}

fn whole(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_f64().filter(|x| x.fract() == 0.0 && x.abs() < 9e15).map(|x| x as i64))
}

impl FieldIndex {
    pub fn new(kind: &str) -> FieldIndex {
        FieldIndex { kind: kind.to_string(), exact: HashMap::new(), order: BTreeMap::new() }
    }

    pub fn add(&mut self, slot: u32, payload: &Payload, path: &str) {
        for v in values_at(payload, path) {
            for v in v.as_array().map_or(std::slice::from_ref(v), |a| a) {
                self.add_value(slot, v);
            }
        }
    }

    fn add_value(&mut self, slot: u32, v: &Value) {
        let push = |l: &mut Vec<u32>| {
            if l.last() != Some(&slot) {
                l.push(slot);
            }
        };
        let number = match self.kind.as_str() {
            "integer" | "float" => v.as_f64(),
            "datetime" => v.as_str().and_then(parse_date),
            "geo" => v.get("lat").and_then(Value::as_f64),
            _ => None,
        };
        if let Some(x) = number {
            push(self.order.entry(Num(x)).or_default());
        }
        match (self.kind.as_str(), v) {
            ("text", Value::String(s)) => {
                for t in tokens(s) {
                    push(self.exact.entry(Key::Text(t.into())).or_default());
                }
            }
            _ => {
                if let Some(k) = self.key(v) {
                    push(self.exact.entry(k).or_default());
                }
            }
        }
    }

    fn key(&self, v: &Value) -> Option<Key> {
        match (self.kind.as_str(), v) {
            ("keyword" | "uuid", Value::String(s)) => Some(Key::Text(s.as_str().into())),
            ("bool", Value::Bool(b)) => Some(Key::Bool(*b)),
            ("integer", Value::Number(_)) => whole(v).map(Key::Int),
            _ => None,
        }
    }

    fn between(&self, low: f64, high: f64, limit: usize) -> Found<'_> {
        if low > high {
            return Found::Lists(0, Vec::new());
        }
        let range = (Bound::Included(Num(low)), Bound::Included(Num(high)));
        Found::of(self.order.range(range).map(|(_, l)| l.as_slice()), limit)
    }

    pub fn find(&self, test: &Test, limit: usize) -> Found<'_> {
        let list = |k: Key| self.exact.get(&k).map_or(&[][..], |l| l);
        let bounds = |b: &[Option<f64>; 4]| {
            // Zero has two representations; include both.
            let low = b[0].into_iter().chain(b[1]).fold(f64::NEG_INFINITY, f64::max);
            let high = b[2].into_iter().chain(b[3]).fold(f64::INFINITY, f64::min);
            (if low == 0.0 { -0.0 } else { low }, if high == 0.0 { 0.0 } else { high })
        };
        match (test, self.kind.as_str()) {
            (Test::Any(values), "keyword" | "uuid" | "bool" | "integer") => {
                let keys: Option<Vec<Key>> = values.iter().map(|v| self.key(v)).collect();
                keys.map_or(Found::Unknown, |k| Found::of(k.into_iter().map(list), limit))
            }
            (Test::Text { text, any, .. }, "text") => {
                let lists = tokens(text).into_iter().map(|t| list(Key::Text(t.into())));
                if *any {
                    return Found::of(lists, limit);
                }
                // All words are required, so the rarest one decides.
                match lists.min_by_key(|l| l.len()) {
                    Some(l) => Found::of(std::iter::once(l), limit),
                    None => Found::Unknown,
                }
            }
            (Test::Range(b), "integer" | "float") | (Test::Dates(b), "datetime") => {
                let (low, high) = bounds(b);
                self.between(low, high, limit)
            }
            (Test::Box { top, bottom, .. }, "geo") => self.between(*bottom, *top, limit),
            (Test::Radius { lat, meters, .. }, "geo") => {
                let d = (meters / 6_371_008.8).to_degrees() + 1e-6;
                self.between(lat - d, lat + d, limit)
            }
            (Test::Polygon(rings), "geo") => {
                let lats = || rings[0].iter().map(|p| p.0);
                self.between(
                    lats().fold(f64::INFINITY, f64::min),
                    lats().fold(f64::NEG_INFINITY, f64::max),
                    limit,
                )
            }
            _ => Found::Unknown,
        }
    }
}
