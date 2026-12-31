//! JSON in a compact form that is read without unpacking it. Payloads are kept like this.
//!
//! One byte says what a value is, and is the value for whole numbers up to 127. Texts,
//! lists and objects have their length in front, so what is not needed is skipped.
use crate::limits::tick;
use serde_json::{Map, Number, Value};

const NULL: u8 = 0x80;
const FALSE: u8 = 0x81;
const TRUE: u8 = 0x82;
/// A whole number, and one below zero with its bits turned around.
const WHOLE: u8 = 0x83;
const BELOW: u8 = 0x84;
const FLOAT: u8 = 0x85;
/// A float that has the same value in single precision.
const SHORT: u8 = 0x86;
const TEXT: u8 = 0x87;
const LIST: u8 = 0x88;
const OBJECT: u8 = 0x89;
/// Lists and objects from 255 bytes on have the length in the four bytes after this one.
const LONG: u8 = 255;

fn put_number(out: &mut Vec<u8>, mut n: u64) {
    while n > 127 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

fn put_text(out: &mut Vec<u8>, s: &str) {
    put_number(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

fn put_whole(out: &mut Vec<u8>, kind: u8, fill: impl FnOnce(&mut Vec<u8>)) {
    out.extend_from_slice(&[kind, 0]);
    let start = out.len();
    fill(out);
    let len = out.len() - start;
    if len < LONG as usize {
        out[start - 1] = len as u8;
    } else {
        out[start - 1] = LONG;
        out.splice(start..start, (len as u32).to_le_bytes());
    }
}

fn put(out: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null => out.push(NULL),
        Value::Bool(b) => out.push(if *b { TRUE } else { FALSE }),
        Value::Number(n) => match (n.as_u64(), n.as_i64()) {
            (Some(n @ 0..128), _) => out.push(n as u8),
            (Some(n), _) => {
                out.push(WHOLE);
                put_number(out, n);
            }
            (_, Some(n)) => {
                out.push(BELOW);
                put_number(out, !n as u64);
            }
            _ => {
                let x = n.as_f64().unwrap_or_default();
                if f64::from(x as f32).to_bits() == x.to_bits() {
                    out.push(SHORT);
                    out.extend_from_slice(&(x as f32).to_le_bytes());
                } else {
                    out.push(FLOAT);
                    out.extend_from_slice(&x.to_le_bytes());
                }
            }
        },
        Value::String(s) => {
            out.push(TEXT);
            put_text(out, s);
        }
        Value::Array(a) => put_whole(out, LIST, |out| a.iter().for_each(|v| put(out, v))),
        Value::Object(o) => put_object(out, o),
    }
}

fn put_object(out: &mut Vec<u8>, o: &Map<String, Value>) {
    put_whole(out, OBJECT, |out| {
        for (k, v) in o {
            put_text(out, k);
            put(out, v);
        }
    });
}

/// A payload in its compact form.
pub fn pack(o: &Map<String, Value>) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    put_object(&mut out, o);
    out
}

/// Any value, to be read with `View::new`.
pub fn pack_value(out: &mut Vec<u8>, v: &Value) {
    put(out, v);
}

fn number(b: &[u8]) -> (u64, &[u8]) {
    let (mut n, mut shift) = (0, 0);
    for (i, x) in b.iter().enumerate() {
        n |= u64::from(x & 127) << shift;
        if *x < 128 {
            return (n, &b[i + 1..]);
        }
        shift += 7;
    }
    panic!("a packed value is incomplete");
}

/// Splits after a length and that many bytes.
fn part(b: &[u8]) -> (&[u8], &[u8]) {
    let (n, rest) = number(b);
    rest.split_at(n as usize)
}

fn body(b: &[u8]) -> (&[u8], &[u8]) {
    if b[0] < LONG {
        return b[1..].split_at(b[0] as usize);
    }
    let (n, rest) = b[1..].split_first_chunk::<4>().expect("a packed value has its length");
    rest.split_at(u32::from_le_bytes(*n) as usize)
}

/// Splits after the first value.
fn first(b: &[u8]) -> (View<'_>, &[u8]) {
    let rest = &b[1..];
    let rest = match b[0] {
        WHOLE | BELOW => number(rest).1,
        FLOAT => &rest[8..],
        SHORT => &rest[4..],
        TEXT => part(rest).1,
        LIST | OBJECT => body(rest).1,
        _ => rest,
    };
    (View(&b[..b.len() - rest.len()]), rest)
}

/// A packed value.
#[derive(Clone, Copy)]
pub struct View<'a>(&'a [u8]);

/// Packed values one after the other.
pub struct Items<'a>(&'a [u8]);

impl<'a> Iterator for Items<'a> {
    type Item = View<'a>;

    fn next(&mut self) -> Option<View<'a>> {
        if self.0.is_empty() {
            return None;
        }
        let (v, rest) = first(self.0);
        self.0 = rest;
        Some(v)
    }
}

impl<'a> View<'a> {
    /// `raw` has to come from `pack` or `pack_value`.
    pub fn new(raw: &'a [u8]) -> View<'a> {
        View(raw)
    }

    /// The value null.
    pub fn nothing() -> View<'static> {
        View(&[NULL])
    }

    /// Whether both are the same bytes, and so the same value.
    pub fn same(self, other: View) -> bool {
        self.0 == other.0
    }

    /// Whether it is null.
    pub fn is_null(self) -> bool {
        self.0[0] == NULL
    }

    /// The value, if it is true or false.
    pub fn as_bool(self) -> Option<bool> {
        match self.0[0] {
            TRUE => Some(true),
            FALSE => Some(false),
            _ => None,
        }
    }

    /// The value, if it is a number.
    pub fn as_number(self) -> Option<Number> {
        let rest = &self.0[1..];
        match self.0[0] {
            n @ 0..128 => Some(n.into()),
            WHOLE => Some(number(rest).0.into()),
            BELOW => Some((!(number(rest).0 as i64)).into()),
            FLOAT | SHORT => Number::from_f64(self.as_f64()?),
            _ => None,
        }
    }

    /// The value as a float, if it is a number.
    pub fn as_f64(self) -> Option<f64> {
        let rest = &self.0[1..];
        match self.0[0] {
            n @ 0..128 => Some(n.into()),
            WHOLE => Some(number(rest).0 as f64),
            BELOW => Some(!(number(rest).0 as i64) as f64),
            FLOAT => Some(f64::from_le_bytes(rest.try_into().ok()?)),
            SHORT => Some(f32::from_le_bytes(rest.try_into().ok()?).into()),
            _ => None,
        }
    }

    /// The value, if it is a text.
    pub fn as_str(self) -> Option<&'a str> {
        (self.0[0] == TEXT)
            .then(|| std::str::from_utf8(part(&self.0[1..]).0).expect("packed texts are UTF-8"))
    }

    /// The values, if it is a list.
    pub fn as_list(self) -> Option<Items<'a>> {
        (self.0[0] == LIST).then(|| Items(body(&self.0[1..]).0))
    }

    /// The elements of a list, or the one value.
    pub fn each(self) -> Items<'a> {
        self.as_list().unwrap_or(Items(self.0))
    }

    /// Whether it is an object.
    pub fn is_object(self) -> bool {
        self.0[0] == OBJECT
    }

    fn fields(self) -> impl Iterator<Item = (&'a [u8], View<'a>)> {
        let mut left = if self.is_object() { body(&self.0[1..]).0 } else { &[] };
        std::iter::from_fn(move || {
            if left.is_empty() {
                return None;
            }
            let (k, rest) = part(left);
            let (v, rest) = first(rest);
            left = rest;
            Some((k, v))
        })
    }

    /// The value with this key, if it is an object.
    pub fn get(self, key: &str) -> Option<View<'a>> {
        self.fields().find(|(k, _)| *k == key.as_bytes()).map(|(_, v)| v)
    }

    /// Whether it equals a JSON value. 1 and 1.0 are equal.
    pub fn is(self, v: &Value) -> bool {
        match v {
            Value::Null => self.is_null(),
            Value::Bool(b) => self.as_bool() == Some(*b),
            // Whole numbers and floats with the same value are the same.
            Value::Number(x) => self
                .as_number()
                .is_some_and(|y| *x == y || (x.is_f64() || y.is_f64()) && x.as_f64() == y.as_f64()),
            Value::String(s) => self.0[0] == TEXT && part(&self.0[1..]).0 == s.as_bytes(),
            Value::Array(_) | Value::Object(_) => self.value() == *v,
        }
    }

    /// The same as JSON.
    pub fn value(self) -> Value {
        match self.0[0] {
            NULL => Value::Null,
            TRUE | FALSE => Value::Bool(self.0[0] == TRUE),
            TEXT => Value::String(self.as_str().unwrap_or_default().into()),
            LIST => Value::Array(self.each().map(View::value).collect()),
            OBJECT => Value::Object(self.map()),
            _ => self.as_number().map_or(Value::Null, Value::Number),
        }
    }

    /// The fields of an object.
    pub fn map(self) -> Map<String, Value> {
        self.fields().map(|(k, v)| (String::from_utf8_lossy(k).into_owned(), v.value())).collect()
    }

    /// Values at a path such as `a.b`, `a[].b` or `a[0]`.
    pub fn at(self, path: &str) -> Vec<View<'a>> {
        if path.len() > 64 {
            tick(path.len() / 16);
        }
        if let Some(v) = self.get(path) {
            return vec![v];
        }
        if !path.contains(['.', '[', '"']) {
            return Vec::new();
        }
        let mut now = vec![self];
        for part in path.split('.') {
            let (name, index) = match part.strip_suffix(']').and_then(|p| p.split_once('[')) {
                Some((name, index)) => (name.trim_matches('"'), Some(index)),
                None => (part.trim_matches('"'), None),
            };
            let mut next = Vec::new();
            for v in now.into_iter().filter_map(|v| v.get(name)) {
                match (index, v.as_list()) {
                    (None, _) => next.push(v),
                    (Some(""), Some(list)) => next.extend(list),
                    (Some(i), Some(mut list)) => next.extend(i.parse().ok().and_then(|i| list.nth(i))),
                    _ => {}
                }
            }
            now = next;
        }
        now
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn packed(v: &Value) -> Vec<u8> {
        pack(v.as_object().unwrap())
    }

    #[test]
    fn values_come_back_exactly() {
        let deep = (0..100).fold(json!(1), |v, i| if i % 2 == 0 { json!([v]) } else { json!({"k": v}) });
        let v = json!({
            "": null, "a": true, "b": false, "n": [0, 1, 127, 128, 300, u64::MAX, i64::MAX, -1, -128, i64::MIN],
            "f": [0.0, -0.0, 1.0, 1.5, 0.1, 1e300, -1e-300, 5e-324, f64::MAX, 16777217.0], "t": ["", "ä \"\n", "x".repeat(300)],
            "o": {"p": {}, "q": [], "r": {"long": (0..500).collect::<Vec<_>>()}}, "deep": deep});
        let raw = packed(&v);
        let back = Value::Object(View::new(&raw).map());
        assert_eq!(back, v);
        assert_eq!(back.to_string(), v.to_string());
        for (k, x) in v.as_object().unwrap() {
            let own = View::new(&raw).get(k).unwrap();
            assert!(own.is(x), "{k}");
            assert_eq!(own.as_f64(), x.as_f64());
            assert_eq!(own.as_str(), x.as_str());
        }
        for sizes in [250..260, 65_530..65_540] {
            for n in sizes {
                let v = json!({"a": ["x".repeat(n)], "b": 1});
                assert_eq!(Value::Object(View::new(&packed(&v)).map()), v);
            }
        }
    }

    #[test]
    fn paths_find_the_same_as_in_json() {
        let v = json!({"a": {"b": [1, {"c": 2}, {"c": [3, 4]}]}, "a.b": 5, "d": [{"e": 6}, {"e": 7}, 8], "x y": {"z": 9}, "n": [[1, 2], [3]]});
        let raw = packed(&v);
        let find =
            |path: &str| json!(View::new(&raw).at(path).into_iter().map(View::value).collect::<Vec<_>>());
        for (path, want) in [
            ("a.b", json!([5])),
            ("a", json!([{"b": [1, {"c": 2}, {"c": [3, 4]}]}])),
            ("a.b[].c", json!([2, [3, 4]])),
            ("a.b[1].c", json!([2])),
            ("a.b[9]", json!([])),
            ("d[].e", json!([6, 7])),
            ("d[0]", json!([{"e": 6}])),
            ("d.e", json!([])),
            ("\"x y\".z", json!([9])),
            ("n[]", json!([[1, 2], [3]])),
            ("n[x]", json!([])),
            ("missing", json!([])),
            ("", json!([])),
        ] {
            assert_eq!(find(path), want, "{path}");
        }
    }

    #[test]
    fn whole_numbers_equal_floats() {
        let raw = packed(&json!({"a": 1, "b": 1.0, "c": -2, "d": "1"}));
        let is = |k: &str, v: Value| View::new(&raw).get(k).unwrap().is(&v);
        assert!(is("a", json!(1.0)) && is("b", json!(1)) && is("c", json!(-2.0)));
        assert!(!is("a", json!("1")) && !is("d", json!(1)) && !is("c", json!(2)) && !is("a", json!(true)));
    }
}
