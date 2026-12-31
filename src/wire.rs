//! How questions and answers look on their way to another cell. Numbers go as their bits, so an
//! answer is the same to the last digit as if it had been made here.
use crate::packed::{pack_value, View};
use crate::types::{PointId, Vector};
use serde_json::{Map, Value};

pub trait Wire: Sized {
    fn put(&self, out: &mut Vec<u8>);
    /// None if the text is cut off or means nothing.
    fn read(b: &mut &[u8]) -> Option<Self>;
}

fn bytes<'a>(b: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, rest) = b.split_at_checked(n)?;
    *b = rest;
    Some(head)
}

macro_rules! numbers {
    ($($t:ty),*) => {$(
        impl Wire for $t {
            fn put(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
            fn read(b: &mut &[u8]) -> Option<$t> {
                Some(<$t>::from_le_bytes(bytes(b, size_of::<$t>())?.try_into().ok()?))
            }
        }
    )*};
}
numbers!(u8, u32, u64, f32, f64);

impl Wire for usize {
    fn put(&self, out: &mut Vec<u8>) {
        (*self as u64).put(out);
    }
    fn read(b: &mut &[u8]) -> Option<usize> {
        u64::read(b)?.try_into().ok()
    }
}

impl Wire for bool {
    fn put(&self, out: &mut Vec<u8>) {
        out.push((*self).into());
    }
    fn read(b: &mut &[u8]) -> Option<bool> {
        match u8::read(b)? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }
}

impl Wire for () {
    fn put(&self, _: &mut Vec<u8>) {}
    fn read(_: &mut &[u8]) -> Option<()> {
        Some(())
    }
}

/// The same as a list of its elements.
pub fn put_all<T: Wire>(all: &[T], out: &mut Vec<u8>) {
    all.len().put(out);
    all.iter().for_each(|x| x.put(out));
}

/// Appends a text with its length.
pub fn put_text(s: &str, out: &mut Vec<u8>) {
    s.len().put(out);
    out.extend_from_slice(s.as_bytes());
}

impl Wire for String {
    fn put(&self, out: &mut Vec<u8>) {
        put_text(self, out);
    }
    fn read(b: &mut &[u8]) -> Option<String> {
        let n = usize::read(b)?;
        String::from_utf8(bytes(b, n)?.to_vec()).ok()
    }
}

impl<T: Wire> Wire for Vec<T> {
    fn put(&self, out: &mut Vec<u8>) {
        put_all(self, out);
    }
    fn read(b: &mut &[u8]) -> Option<Vec<T>> {
        let n = usize::read(b)?;
        // A wrong number must not reserve room for more than there can be.
        let mut out = Vec::with_capacity(n.min(b.len()));
        for _ in 0..n {
            out.push(T::read(b)?);
        }
        Some(out)
    }
}

impl<T: Wire> Wire for Option<T> {
    fn put(&self, out: &mut Vec<u8>) {
        self.is_some().put(out);
        self.iter().for_each(|x| x.put(out));
    }
    fn read(b: &mut &[u8]) -> Option<Option<T>> {
        if bool::read(b)? {
            T::read(b).map(Some)
        } else {
            Some(None)
        }
    }
}

macro_rules! tuples {
    ($(($($t:ident $i:tt),*)),*) => {$(
        impl<$($t: Wire),*> Wire for ($($t,)*) {
            fn put(&self, out: &mut Vec<u8>) {
                $(self.$i.put(out);)*
            }
            fn read(b: &mut &[u8]) -> Option<Self> {
                Some(($($t::read(b)?,)*))
            }
        }
    )*};
}
tuples!((A 0, B 1), (A 0, B 1, C 2), (A 0, B 1, C 2, D 3));

impl Wire for Value {
    fn put(&self, out: &mut Vec<u8>) {
        let start = out.len();
        0u64.put(out);
        pack_value(out, self);
        let size = (out.len() - start - 8) as u64;
        out[start..start + 8].copy_from_slice(&size.to_le_bytes());
    }
    fn read(b: &mut &[u8]) -> Option<Value> {
        let n = usize::read(b)?;
        let raw = bytes(b, n)?;
        (!raw.is_empty()).then(|| View::new(raw).value())
    }
}

impl Wire for Map<String, Value> {
    fn put(&self, out: &mut Vec<u8>) {
        self.len().put(out);
        for (k, v) in self {
            k.put(out);
            v.put(out);
        }
    }
    fn read(b: &mut &[u8]) -> Option<Self> {
        (0..usize::read(b)?).map(|_| <(String, Value)>::read(b)).collect()
    }
}

impl Wire for PointId {
    fn put(&self, out: &mut Vec<u8>) {
        self.key(out);
    }
    fn read(b: &mut &[u8]) -> Option<PointId> {
        let n = if *b.first()? == 0 { 9 } else { 17 };
        PointId::from_key(bytes(b, n)?)
    }
}

impl Wire for Vector {
    fn put(&self, out: &mut Vec<u8>) {
        match self {
            Vector::Dense(v) => {
                out.push(0);
                v.put(out);
            }
            Vector::Sparse(ids, v) => {
                out.push(1);
                ids.put(out);
                v.put(out);
            }
            Vector::Multi(size, v) => {
                out.push(2);
                size.put(out);
                v.put(out);
            }
        }
    }
    fn read(b: &mut &[u8]) -> Option<Vector> {
        Some(match u8::read(b)? {
            0 => Vector::Dense(Wire::read(b)?),
            1 => {
                let (ids, v) = <(Vec<u32>, Vec<f32>)>::read(b)?;
                // Terms without values ask how common they are.
                (ids.len() == v.len() || v.is_empty()).then_some(Vector::Sparse(ids, v))?
            }
            2 => {
                let (size, v) = <(usize, Vec<f32>)>::read(b)?;
                (size > 0 && v.len().is_multiple_of(size)).then_some(Vector::Multi(size, v))?
            }
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn back<T: Wire + PartialEq + std::fmt::Debug>(x: T) {
        let mut raw = Vec::new();
        x.put(&mut raw);
        let mut rest = &raw[..];
        assert_eq!(T::read(&mut rest).as_ref(), Some(&x));
        assert!(rest.is_empty());
        // A text that is cut off is no value, and reads nothing beyond its end.
        for n in 0..raw.len() {
            assert_ne!(T::read(&mut &raw[..n]), Some(x_of(&raw)), "{n} of {}", raw.len());
        }
        fn x_of<T: Wire>(raw: &[u8]) -> T {
            T::read(&mut &raw[..]).unwrap()
        }
    }

    #[test]
    fn everything_comes_back_as_it_was() {
        back((1u8, u32::MAX, u64::MAX, true));
        back(vec![0.1f32, -0.0, f32::INFINITY, f32::MIN_POSITIVE]);
        back(vec![0.1f64, 1e300, f64::NEG_INFINITY]);
        back((Some("ä \0".to_string()), None::<u32>, Vec::<u32>::new()));
        back(json!({"a": [1, -2, 0.1, null, "x"], "b": {"c": 1.5}}));
        back(json!({"a": 1, "b": 2}).as_object().unwrap().clone());
        back(vec![PointId::Num(u64::MAX), PointId::Uuid(uuid::Uuid::from_u128(7))]);
        back(vec![
            Vector::Dense(vec![0.3]),
            Vector::Sparse(vec![1, 9], vec![0.5, 2.0]),
            Vector::Multi(2, vec![1.0, 2.0, 3.0, 4.0]),
        ]);
    }

    #[test]
    fn a_wrong_length_reserves_nothing() {
        let mut raw = Vec::new();
        u64::MAX.put(&mut raw);
        assert_eq!(Vec::<u64>::read(&mut &raw[..]), None);
        assert_eq!(String::read(&mut &raw[..]), None);
        assert_eq!(Value::read(&mut &raw[..]), None);
    }
}
