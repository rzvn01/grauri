//! Payload indexes. They only suggest candidates: entries of changed or deleted
//! points stay behind, so every candidate is checked against its real payload.
use crate::filter::{inside, parse_date, Test};
use crate::packed::View;
use crate::text::{Analyzer, Scores, Use};
use crate::types::ApiResult;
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

/// Settings of an indexed payload field.
pub struct Field {
    pub kind: String,
    /// As the client sent them.
    pub spec: Value,
    pub analyzer: Option<Analyzer>,
    pub scored: bool,
}

impl Field {
    /// Reads the settings of the index of a payload field.
    pub fn new(spec: &Value) -> ApiResult<Field> {
        let kind = spec.as_str().or(spec["type"].as_str()).unwrap_or("keyword").to_string();
        let analyzer = if kind == "text" { Some(Analyzer::new(spec, None)?) } else { None };
        let scored = spec["scoring"].is_object() || spec["scoring"] == Value::Bool(true);
        Ok(Field { kind, spec: spec.clone(), analyzer, scored })
    }
}

fn field_terms(payload: View, path: &str, a: &Analyzer) -> Vec<String> {
    let all = payload.at(path).into_iter().flat_map(View::each);
    all.filter_map(View::as_str).flat_map(|s| a.terms(s, Use::Document)).collect()
}

/// Slots with the same value. Many values belong to a single point.
enum List {
    One(u32),
    #[allow(clippy::box_collection)] // With the vector itself, every list would be larger.
    Many(Box<Vec<u32>>),
}

impl List {
    fn slots(&self) -> &[u32] {
        match self {
            List::One(s) => std::slice::from_ref(s),
            List::Many(l) => l,
        }
    }

    /// Returns how many entries that makes.
    fn add(&mut self, slot: u32) -> usize {
        match self {
            List::One(s) if *s == slot => return 0,
            List::One(s) => *self = List::Many(Box::new(vec![*s, slot])),
            List::Many(l) if l.last() == Some(&slot) => return 0,
            List::Many(l) => l.push(slot),
        }
        1
    }
}

pub struct FieldIndex {
    kind: String,
    pub scores: Option<Scores>,
    exact: HashMap<Key, List>,
    order: BTreeMap<Num, List>,
    /// The number or time of every slot, for checks without the payload. See `Numbers`.
    single: Vec<f64>,
    /// How many entries all lists have together.
    size: usize,
    /// How many of them came with changed payloads. As many old ones may be left.
    late: usize,
    /// How many slots in `single` are `ASK`.
    asks: usize,
}

/// A slot without any number.
const NONE: f64 = f64::from_bits(0x7ff8_0000_0000_0001);
/// Several numbers, or not known: the payload has to be read.
const ASK: f64 = f64::from_bits(0x7ff8_0000_0000_0002);

/// Limits for the number of a slot.
pub struct Numbers<'a>(&'a [f64], &'a [Option<f64>; 4]);

impl Numbers<'_> {
    /// None if the payload has to be read.
    pub fn check(&self, slot: u32) -> Option<bool> {
        let x = *self.0.get(slot as usize)?;
        if x.is_nan() {
            return (x.to_bits() == NONE.to_bits()).then_some(false);
        }
        Some(inside(self.1, x))
    }
}

/// One bit per slot.
#[derive(Default, Debug)]
pub struct Mask(Vec<u64>);

impl Mask {
    /// The slots in these lists.
    pub fn new(slots: usize, lists: &[&[u32]]) -> Mask {
        let mut bits = vec![0u64; slots.div_ceil(64)];
        lists.iter().flat_map(|l| l.iter()).for_each(|s| bits[*s as usize / 64] |= 1 << (s % 64));
        Mask(bits)
    }

    /// Adds a slot.
    pub fn add(&mut self, slot: u32) {
        let at = slot as usize / 64;
        self.0.resize(self.0.len().max(at + 1), 0);
        self.0[at] |= 1 << (slot % 64);
    }

    /// Whether a slot is in it.
    pub fn has(&self, slot: u32) -> bool {
        self.0.get(slot as usize / 64).is_some_and(|x| x >> (slot % 64) & 1 == 1)
    }
}

/// Slots that may match, as lists to be joined.
pub enum Found<'a> {
    Unknown,
    /// More than the limit.
    Many,
    Lists(usize, Vec<&'a [u32]>),
}

#[cfg(test)]
thread_local! {
    /// How many lists `Found::of` has looked at.
    pub static COLLECTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<'a> Found<'a> {
    /// The lists, or `Many` if they have more than `limit` slots together.
    pub fn of(lists: impl Iterator<Item = &'a [u32]>, limit: usize) -> Found<'a> {
        let (mut size, mut all) = (0, Vec::new());
        for l in lists {
            #[cfg(test)]
            COLLECTED.set(COLLECTED.get() + 1);
            size += l.len();
            all.push(l);
            if size > limit {
                return Found::Many;
            }
        }
        Found::Lists(size, all)
    }

    /// The limit for another condition that must hold too: longer lists are of no use.
    pub fn limit(&self, limit: usize) -> usize {
        match self {
            Found::Lists(size, _) => limit.min(*size),
            _ => limit,
        }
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

fn whole(v: &serde_json::Number) -> Option<i64> {
    v.as_i64().or_else(|| v.as_f64().filter(|x| x.fract() == 0.0 && x.abs() < 9e15).map(|x| x as i64))
}

impl FieldIndex {
    /// Without values.
    pub fn new(field: &Field) -> FieldIndex {
        let scores = field.scored.then(Scores::default);
        FieldIndex {
            kind: field.kind.clone(),
            scores,
            exact: HashMap::new(),
            order: BTreeMap::new(),
            single: Vec::new(),
            size: 0,
            late: 0,
            asks: 0,
        }
    }

    /// How many entries all lists have together, counted one by one.
    #[cfg(test)]
    pub fn entries(&self) -> usize {
        let lists = self.exact.values().chain(self.order.values()).map(|l| l.slots().len());
        let all = lists.sum::<usize>() + self.scores.as_ref().map_or(0, Scores::entries);
        assert_eq!(all, self.size);
        all
    }

    /// Whether changed payloads added a quarter as many entries as there are others, or as
    /// there are points if that is more: a new index has to read all of them.
    pub fn outgrown(&self, points: usize) -> bool {
        self.late > 0 && self.late >= (self.size - self.late).max(points) / 4
    }

    /// Like `add`, for a slot that is in the index with other values. They stay there.
    pub fn add_again(&mut self, slot: u32, payload: View, path: &str, field: &Field) {
        let before = self.size;
        self.add(slot, payload, path, field);
        self.late += self.size - before;
    }

    /// Without the payload, some words count as more common than they are.
    pub fn remove(&mut self, slot: u32, payload: Option<View>, path: &str, field: &Field) {
        if let (Some(s), Some(a)) = (&mut self.scores, &field.analyzer) {
            s.remove(slot, &payload.map(|p| field_terms(p, path, a)).unwrap_or_default());
        }
    }

    /// Adds the values of a point at the path of the field.
    pub fn add(&mut self, slot: u32, payload: View, path: &str, field: &Field) {
        if let Some(a) = &field.analyzer {
            let terms = field_terms(payload, path, a);
            if let Some(s) = &mut self.scores {
                self.size += s.add(slot, &terms);
            }
            for t in terms {
                let (list, mut new) = (self.exact.entry(Key::Text(t.into())), 1);
                list.and_modify(|l| new = l.add(slot)).or_insert(List::One(slot));
                self.size += new;
            }
            return;
        }
        if self.has_numbers() {
            let more = (slot as usize + 1).saturating_sub(self.single.len());
            self.single.resize(self.single.len() + more, ASK);
            let one = &mut self.single[slot as usize];
            self.asks = self.asks + more - (one.to_bits() == ASK.to_bits()) as usize;
            *one = NONE;
        }
        payload.at(path).into_iter().flat_map(View::each).for_each(|v| self.add_value(slot, v));
    }

    fn add_value(&mut self, slot: u32, v: View) {
        let number = match self.kind.as_str() {
            "integer" | "float" => v.as_f64(),
            "datetime" => v.as_str().and_then(parse_date),
            "geo" => v.get("lat").and_then(View::as_f64),
            _ => None,
        };
        if let Some(x) = number {
            if let Some(one) = self.single.get_mut(slot as usize) {
                let first = one.to_bits() == NONE.to_bits();
                self.asks += (!first && one.to_bits() != ASK.to_bits()) as usize;
                *one = if first { x } else { ASK };
            }
            let mut new = 1;
            self.order.entry(Num(x)).and_modify(|l| new = l.add(slot)).or_insert(List::One(slot));
            self.size += new;
        }
        if let Some(k) = self.key_of(v) {
            let mut new = 1;
            self.exact.entry(k).and_modify(|l| new = l.add(slot)).or_insert(List::One(slot));
            self.size += new;
        }
    }

    fn has_numbers(&self) -> bool {
        matches!(self.kind.as_str(), "integer" | "float" | "datetime")
    }

    /// The test as limits for numbers, if it is one.
    pub fn numbers<'a>(&'a self, test: &'a Test) -> Option<Numbers<'a>> {
        match (test, self.kind.as_str()) {
            (Test::Range(b), "integer" | "float") | (Test::Dates(b), "datetime") => {
                Some(Numbers(&self.single, b))
            }
            _ => None,
        }
    }

    /// Whether `numbers` answers for nearly every slot. Slots with several numbers need their
    /// payload.
    pub fn answers(&self) -> bool {
        self.asks <= self.single.len() / 64
    }

    fn key(&self, v: &Value) -> Option<Key> {
        match (self.kind.as_str(), v) {
            ("keyword" | "uuid", Value::String(s)) => Some(Key::Text(s.as_str().into())),
            ("bool", Value::Bool(b)) => Some(Key::Bool(*b)),
            ("integer", Value::Number(n)) => whole(n).map(Key::Int),
            _ => None,
        }
    }

    fn key_of(&self, v: View) -> Option<Key> {
        match self.kind.as_str() {
            "keyword" | "uuid" => v.as_str().map(|s| Key::Text(s.into())),
            "bool" => v.as_bool().map(Key::Bool),
            "integer" => v.as_number().as_ref().and_then(whole).map(Key::Int),
            _ => None,
        }
    }

    fn between(&self, low: f64, high: f64, limit: usize) -> Found<'_> {
        self.range(&[None, Some(low), None, Some(high)], limit)
    }

    /// Exactly the values above, from, below and up to these limits.
    fn range(&self, b: &[Option<f64>; 4], limit: usize) -> Found<'_> {
        // Zero has two representations that count as the same value.
        let zero = |x: f64, as_zero: f64| if x == 0.0 { as_zero } else { x };
        let low = match (b[0], b[1]) {
            (Some(above), from) if from.is_none_or(|f| above >= f) => Bound::Excluded(zero(above, 0.0)),
            (_, Some(from)) => Bound::Included(zero(from, -0.0)),
            _ => Bound::Unbounded,
        };
        let high = match (b[2], b[3]) {
            (Some(below), to) if to.is_none_or(|t| below <= t) => Bound::Excluded(zero(below, -0.0)),
            (_, Some(to)) => Bound::Included(zero(to, 0.0)),
            _ => Bound::Unbounded,
        };
        if let (Bound::Included(l) | Bound::Excluded(l), Bound::Included(h) | Bound::Excluded(h)) =
            (low, high)
        {
            let open = matches!(low, Bound::Excluded(_)) || matches!(high, Bound::Excluded(_));
            if l > h || l == h && open {
                return Found::Lists(0, Vec::new());
            }
        }
        Found::of(self.order.range((low.map(Num), high.map(Num))).map(|(_, l)| l.slots()), limit)
    }

    /// If `find` returns nothing that fails the test, as long as the payloads are the ones
    /// that were indexed: how many lists it may have to collect.
    pub fn exact(&self, test: &Test) -> Option<usize> {
        match (test, self.kind.as_str()) {
            (Test::Any(values), "keyword" | "uuid" | "bool" | "integer") => Some(values.len()),
            (Test::Range(_), "integer" | "float") | (Test::Dates(_), "datetime") => Some(self.order.len()),
            _ => None,
        }
    }

    /// The lists of all slots with one of the values of a match, and how many slots that are, if
    /// it is a match for which they are exact. None if they have more than `limit` slots.
    pub fn having(&self, test: &Test, limit: usize) -> Option<(usize, Vec<&[u32]>)> {
        if !matches!(test, Test::Any(_)) || self.exact(test).is_none() {
            return None;
        }
        match self.find(test, limit, None) {
            Found::Lists(size, lists) => Some((size, lists)),
            _ => None,
        }
    }

    /// The points that pass a test, if the index can tell and they are not more than `limit`.
    pub fn find(&self, test: &Test, limit: usize, analyzer: Option<&Analyzer>) -> Found<'_> {
        let list = |k: Key| self.exact.get(&k).map_or(&[][..], List::slots);
        match (test, self.kind.as_str()) {
            (Test::Any(values), "keyword" | "uuid" | "bool" | "integer") => {
                let keys: Option<Vec<Key>> = values.iter().map(|v| self.key(v)).collect();
                keys.map_or(Found::Unknown, |k| Found::of(k.into_iter().map(list), limit))
            }
            (Test::Text { text, any, .. }, "text") => {
                let terms = analyzer.map(|a| a.terms(text, Use::Filter)).unwrap_or_default();
                let lists = terms.into_iter().map(|t| list(Key::Text(t.into())));
                if *any {
                    return Found::of(lists, limit);
                }
                // All words are required, so the rarest one decides.
                match lists.min_by_key(|l| l.len()) {
                    Some(l) => Found::of(std::iter::once(l), limit),
                    // No words match no point.
                    None => Found::of(std::iter::empty(), limit),
                }
            }
            (Test::Range(b), "integer" | "float") | (Test::Dates(b), "datetime") => self.range(b, limit),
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
