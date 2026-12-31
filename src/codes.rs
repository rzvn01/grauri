//! Short codes for vectors, searched instead of the originals.
//!
//! With 8 bits per dimension, values are rounded on a scale of their own per
//! vector. With 4, 2 or 1 bits, vectors are rotated first by a fixed random
//! rotation. It spreads what a vector says evenly over all dimensions, so that
//! coarse rounding loses little, whatever model made the vectors. Every code keeps
//! a factor that corrects the shortening caused by the rounding.
use crate::distance::Distance;

#[derive(Clone, Copy)]
pub struct Code<'a> {
    pub bytes: &'a [u8],
    pub scale: f32,
    /// Squared length of the original.
    pub norm: f32,
    /// Sum of the values after subtracting the middle.
    pub sum: f32,
}

/// Turns vectors of one size into codes.
pub struct Coder {
    size: usize,
    pub bits: u8,
    /// Subtracted from every value. Without it, vectors of whole numbers from 0 to
    /// 255 would all point in nearly the same direction.
    middle: f32,
    signs: Vec<Vec<f32>>,
    /// All originals have the length 1, or 0.
    unit: bool,
}

/// A query in the form that is fast to compare with codes.
pub struct Query {
    /// 8 and 4 bits: one byte per dimension.
    bytes: Vec<u8>,
    /// 2 and 1 bits: the bits of the rounded values, lowest first.
    planes: Vec<Vec<u64>>,
    scale: f32,
    /// Smallest value, for `planes`.
    low: f32,
    /// Sum of the rounded values.
    rounded: f32,
    norm: f32,
    sum: f32,
}

const ROUNDS: usize = 4;

fn hadamard(v: &mut [f32]) {
    let mut half = 1;
    while half < v.len() {
        for block in v.chunks_exact_mut(half * 2) {
            let (a, b) = block.split_at_mut(half);
            for (x, y) in a.iter_mut().zip(b) {
                (*x, *y) = (*x + *y, *x - *y);
            }
        }
        half *= 2;
    }
    let scale = 1.0 / (v.len() as f32).sqrt();
    v.iter_mut().for_each(|x| *x *= scale);
}

fn as_signed(b: &[u8]) -> &[i8] {
    // SAFETY: both types have the same size and allow every bit pattern.
    unsafe { std::slice::from_raw_parts(b.as_ptr().cast(), b.len()) }
}

fn words(b: &[u8]) -> impl Iterator<Item = u64> + '_ {
    b.as_chunks::<8>().0.iter().map(|w| u64::from_le_bytes(*w))
}

impl Coder {
    /// Codes with so many bits for each dimension. `unit`: all vectors have the length 1.
    pub fn new(size: usize, bits: u8, middle: f32, unit: bool) -> Coder {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut sign = || {
            x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let y = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            let y = (y ^ (y >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            if (y ^ (y >> 31)) >> 63 == 0 {
                1.0
            } else {
                -1.0
            }
        };
        let rounds = if bits == 8 { 0 } else { ROUNDS };
        Coder {
            size,
            bits,
            middle,
            signs: (0..rounds).map(|_| (0..size).map(|_| sign()).collect()).collect(),
            unit,
        }
    }

    /// Bytes per vector with the other fields, which stand behind the code. Most vectors need
    /// only one of them.
    pub fn row(&self) -> usize {
        self.width() + 4 * (1 + !self.unit as usize + (self.middle != 0.0) as usize)
    }

    /// Appends a row.
    pub fn store(&self, v: &[f32], out: &mut Vec<u8>) {
        let (scale, norm, sum) = self.encode(v, out);
        out.extend(scale.to_le_bytes());
        if !self.unit {
            out.extend(norm.to_le_bytes());
        }
        if self.middle != 0.0 {
            out.extend(sum.to_le_bytes());
        }
    }

    /// A stored code with the numbers behind it.
    pub fn read<'a>(&self, row: &'a [u8]) -> Code<'a> {
        let (bytes, rest) = row.split_at(self.width());
        let mut rest = rest.as_chunks::<4>().0.iter().map(|b| f32::from_le_bytes(*b));
        let mut next = || rest.next().unwrap_or_default();
        let scale = next();
        // A vector of zeros has no scale if it was rotated.
        let norm = if !self.unit { next() } else { (scale != 0.0) as u8 as f32 };
        Code { bytes, scale, norm, sum: if self.middle != 0.0 { next() } else { 0.0 } }
    }

    /// Bytes per vector.
    pub fn width(&self) -> usize {
        match self.bits {
            8 => self.size,
            4 => self.size.div_ceil(2),
            b => self.size.div_ceil(64) * 8 * b as usize,
        }
    }

    /// Keeps all lengths and angles.
    fn rotate(&self, v: &[f32]) -> Vec<f32> {
        let mut v = v.to_vec();
        let n = v.len();
        let part = 1 << n.ilog2();
        for (round, signs) in self.signs.iter().enumerate() {
            v.iter_mut().zip(signs).for_each(|(x, s)| *x *= s);
            hadamard(if round % 2 == 0 { &mut v[..part] } else { &mut v[n - part..] });
            if part < n {
                // Mixes the parts that a transform did not reach.
                let (a, b) = v.split_at_mut(n - n / 2);
                for (x, y) in a.iter_mut().zip(b) {
                    let s = std::f32::consts::FRAC_1_SQRT_2;
                    (*x, *y) = ((*x + *y) * s, (*x - *y) * s);
                }
            }
        }
        v
    }

    /// Appends the code and returns its other fields.
    pub fn encode(&self, v: &[f32], out: &mut Vec<u8>) -> (f32, f32, f32) {
        let whole: f32 = v.iter().map(|x| x * x).sum();
        let v: Vec<f32> = v.iter().map(|x| x - self.middle).collect();
        let sum = v.iter().sum();
        (self.centered(&v, out), whole, sum)
    }

    fn centered(&self, v: &[f32], out: &mut Vec<u8>) -> f32 {
        let norm: f32 = v.iter().map(|x| x * x).sum();
        if self.bits == 8 {
            let max = v.iter().fold(0f32, |m, x| m.max(x.abs()));
            let scale = if max > 0.0 { max / 127.0 } else { 1.0 };
            out.extend(v.iter().map(|x| (x / scale).round() as i8 as u8));
            return scale;
        }
        let v = self.rotate(v);
        let levels = 1i32 << self.bits;
        let top = (levels - 1) as f32;
        // Values become the odd numbers from -top to top. The best step depends on the
        // vector; the angle to the original decides.
        let odd = |x: f32, step: f32| {
            let u = ((x / step + top) * 0.5).round().clamp(0.0, top);
            (u as u8, u * 2.0 - top)
        };
        let spread = (norm / v.len() as f32).sqrt().max(f32::MIN_POSITIVE);
        let quality = |step: f32| {
            let (mut own, mut product) = (0.0f32, 0.0f32);
            for x in &v {
                let o = odd(*x, step).1;
                own += o * o;
                product += o * x;
            }
            (product / own.sqrt(), product)
        };
        let steps: &[f32] = match self.bits {
            1 => &[1.0],
            2 => &[0.4, 0.5, 0.6],
            _ => &[0.13, 0.17, 0.21, 0.26],
        };
        let (_, product, step) = steps
            .iter()
            .map(|s| (quality(s * spread), s * spread))
            .map(|((q, p), s)| (q, p, s))
            .fold((f32::NEG_INFINITY, 0.0, spread), |a, b| if b.0 > a.0 { b } else { a });
        let values = v.iter().map(|x| odd(*x, step).0);
        if self.bits == 4 {
            let values: Vec<u8> = values.collect();
            out.extend(values.chunks(2).map(|p| p[0] | p.get(1).unwrap_or(&0) << 4));
        } else {
            let start = out.len();
            out.resize(start + self.width(), 0);
            let plane = self.width() / self.bits as usize;
            for (i, u) in values.enumerate() {
                for b in 0..self.bits as usize {
                    out[start + b * plane + i / 8] |= (u >> b & 1) << (i % 8);
                }
            }
        }
        if product > 0.0 {
            norm / product
        } else {
            0.0
        }
    }

    /// Prepares a vector for the comparison with many codes.
    pub fn query(&self, v: &[f32]) -> Query {
        let norm = v.iter().map(|x| x * x).sum();
        let v: Vec<f32> = v.iter().map(|x| x - self.middle).collect();
        let sum = v.iter().sum();
        let (bytes, planes) = (Vec::new(), Vec::new());
        let mut q = Query { bytes, planes, scale: 1.0, low: 0.0, rounded: 0.0, norm, sum };
        if self.bits == 8 {
            q.scale = self.centered(&v, &mut q.bytes);
            return q;
        }
        let v = self.rotate(&v);
        if self.bits == 4 {
            let max = v.iter().fold(f32::MIN_POSITIVE, |m, x| m.max(x.abs()));
            q.scale = max / 127.0;
            q.bytes = v.iter().map(|x| (x / q.scale).round() as i8 as u8).collect();
            q.rounded = as_signed(&q.bytes).iter().map(|x| *x as f32).sum();
            return q;
        }
        // One bit is so coarse that a finer query would not help.
        let depth = if self.bits == 1 { 4 } else { 6 };
        let low = v.iter().copied().fold(f32::INFINITY, f32::min);
        let high = v.iter().copied().fold(f32::NEG_INFINITY, f32::max);
        q.scale = ((high - low) / ((1 << depth) - 1) as f32).max(f32::MIN_POSITIVE);
        q.low = low;
        q.planes = vec![vec![0; self.size.div_ceil(64)]; depth];
        for (i, x) in v.iter().enumerate() {
            let u = ((x - low) / q.scale).round() as u64;
            q.rounded += low + u as f32 * q.scale;
            for (b, plane) in q.planes.iter_mut().enumerate() {
                plane[i / 64] |= (u >> b & 1) << (i % 64);
            }
        }
        q
    }

    /// Similarity of a query and a stored vector.
    pub fn near(&self, metric: Distance, q: &Query, c: Code) -> f32 {
        let product = match self.bits {
            8 => {
                let q = Code { bytes: &q.bytes, scale: q.scale, norm: q.norm, sum: q.sum };
                return self.whole(metric, q, c);
            }
            4 => (2 * nibbles(&q.bytes, c.bytes)) as f32 * q.scale - 15.0 * q.rounded * q.scale,
            bits => {
                let (mut total, mut ones) = (0u32, 0u32);
                for (b, own) in c.bytes.chunks_exact(self.width() / bits as usize).enumerate() {
                    let (t, o) = popcounts(&q.planes, own);
                    total += t << b;
                    ones += o << b;
                }
                let raised = q.scale * total as f32 + q.low * ones as f32;
                2.0 * raised - ((1 << bits) - 1) as f32 * q.rounded
            }
        };
        close(metric, product * c.scale + self.shift(q.sum, c.sum), q.norm, c.norm)
    }

    /// Similarity of two stored vectors.
    pub fn sim(&self, metric: Distance, a: Code, b: Code) -> f32 {
        if self.bits == 8 {
            return self.whole(metric, a, b);
        }
        let own = |c: Code| (c.norm - self.shift(c.sum, c.sum)).max(0.0);
        let lengths = (own(a) * own(b)).sqrt();
        let product = if self.bits == 1 {
            let apart: u32 = words(a.bytes).zip(words(b.bytes)).map(|(x, y)| (x ^ y).count_ones()).sum();
            // Two signs agree with a probability that follows from the angle.
            let same = 1.0 - 2.0 * apart as f32 / self.size as f32;
            (same * std::f32::consts::FRAC_PI_2).sin() * lengths
        } else {
            let value = |c: Code, i: usize| -> i32 {
                if self.bits == 4 {
                    return 2 * (c.bytes[i / 2] >> (i % 2 * 4) & 15) as i32 - 15;
                }
                let plane = c.bytes.len() / 2;
                let bit = |b: usize| (c.bytes[b * plane + i / 8] >> (i % 8) & 1) as i32;
                2 * (bit(0) + 2 * bit(1)) - 3
            };
            let sum: i32 = if self.bits == 4 && self.size.is_multiple_of(2) {
                let pairs = a.bytes.iter().zip(b.bytes);
                pairs
                    .map(|(x, y)| {
                        ODD[*x as usize & 15] * ODD[*y as usize & 15]
                            + ODD[*x as usize >> 4] * ODD[*y as usize >> 4]
                    })
                    .sum()
            } else if self.bits == 2 {
                two_bits(a.bytes, b.bytes, self.size)
            } else {
                (0..self.size).map(|i| value(a, i) * value(b, i)).sum()
            };
            (sum as f32 * a.scale * b.scale).clamp(-lengths, lengths)
        };
        close(metric, product + self.shift(a.sum, b.sum), a.norm, b.norm)
    }

    /// What subtracting the middle takes away from a product.
    fn shift(&self, a: f32, b: f32) -> f32 {
        self.middle * (a + b + self.size as f32 * self.middle)
    }

    fn whole(&self, metric: Distance, a: Code, b: Code) -> f32 {
        let (x, y) = (as_signed(a.bytes), as_signed(b.bytes));
        if metric == Distance::Manhattan {
            let apart = x.iter().zip(y).map(|(x, y)| (*x as f32 * a.scale - *y as f32 * b.scale).abs());
            return -apart.sum::<f32>();
        }
        let product = a.scale * b.scale * dot(x, y) as f32;
        close(metric, product + self.shift(a.sum, b.sum), a.norm, b.norm)
    }
}

const ODD: [i32; 16] = [-15, -13, -11, -9, -7, -5, -3, -1, 1, 3, 5, 7, 9, 11, 13, 15];

/// Sum of the products of values stored as two planes, each from -3 to 3.
fn two_bits(a: &[u8], b: &[u8], size: usize) -> i32 {
    let half = a.len() / 2;
    let and =
        |x: &[u8], y: &[u8]| words(x).zip(words(y)).map(|(x, y)| (x & y).count_ones() as i32).sum::<i32>();
    let ones = |x: &[u8]| words(x).map(|x| x.count_ones() as i32).sum::<i32>();
    let ((a0, a1), (b0, b1)) = (a.split_at(half), b.split_at(half));
    let product = and(a0, b0) + 2 * (and(a0, b1) + and(a1, b0)) + 4 * and(a1, b1);
    let (sa, sb) = (ones(a0) + 2 * ones(a1), ones(b0) + 2 * ones(b1));
    4 * product - 6 * (sa + sb) + 9 * size as i32
}

fn close(metric: Distance, product: f32, a: f32, b: f32) -> f32 {
    match metric {
        Distance::Euclid => -(a + b - 2.0 * product).max(0.0),
        Distance::CosineRaw => product / (a * b).sqrt().max(f32::MIN_POSITIVE),
        _ => product,
    }
}

macro_rules! fast {
    ($(#[$doc:meta])* $name:ident, $fast:ident, $plain:ident, $features:literal, $test:expr, ($($a:ident: $t:ty),*) -> $r:ty) => {
        $(#[$doc])*
        fn $name($($a: $t),*) -> $r {
            #[cfg(target_arch = "x86_64")]
            if $test {
                // SAFETY: the features were just checked.
                return unsafe { $fast($($a),*) };
            }
            $plain($($a),*)
        }
    };
}

#[inline(always)]
fn popcounts_plain(planes: &[Vec<u64>], own: &[u8]) -> (u32, u32) {
    let mut total = 0;
    for (b, plane) in planes.iter().enumerate() {
        total += plane.iter().zip(words(own)).map(|(x, y)| (x & y).count_ones()).sum::<u32>() << b;
    }
    (total, words(own).map(u64::count_ones).sum())
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "popcnt")]
fn popcounts_fast(planes: &[Vec<u64>], own: &[u8]) -> (u32, u32) {
    popcounts_plain(planes, own)
}

fast! {
    /// Weighted sum of the bits that query and code share, and all bits of the code.
    popcounts, popcounts_fast, popcounts_plain, "popcnt", is_x86_feature_detected!("popcnt"),
    (planes: &[Vec<u64>], own: &[u8]) -> (u32, u32)
}

#[inline(always)]
fn nibbles_plain(q: &[u8], c: &[u8]) -> i32 {
    let one = |(i, x): (usize, &i8)| *x as i32 * (c[i / 2] >> (i % 2 * 4) & 15) as i32;
    as_signed(q).iter().enumerate().map(one).sum()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn nibbles_fast(q: &[u8], c: &[u8]) -> i32 {
    use std::arch::x86_64::*;
    let ((cq, _), (cc, _)) = (q.as_chunks::<32>(), c.as_chunks::<16>());
    let blocks = cq.len().min(cc.len());
    let mut acc = _mm256_setzero_si256();
    let (low, one) = (_mm_set1_epi8(15), _mm256_set1_epi16(1));
    for (x, y) in cq.iter().zip(cc) {
        // SAFETY: the chunks are exactly 32 and 16 bytes long; the loads are unaligned.
        let (x, y) = unsafe { (_mm256_loadu_si256(x.as_ptr().cast()), _mm_loadu_si128(y.as_ptr().cast())) };
        let (even, odd) = (_mm_and_si128(y, low), _mm_and_si128(_mm_srli_epi16::<4>(y), low));
        let values = _mm256_set_m128i(_mm_unpackhi_epi8(even, odd), _mm_unpacklo_epi8(even, odd));
        // At most 2 * 15 * 127, which fits into 16 bits.
        acc = _mm256_add_epi32(acc, _mm256_madd_epi16(_mm256_maddubs_epi16(values, x), one));
    }
    let mut lanes = [0i32; 8];
    // SAFETY: `lanes` is exactly 32 bytes long.
    unsafe { _mm256_storeu_si256(lanes.as_mut_ptr().cast(), acc) };
    lanes.iter().sum::<i32>() + nibbles_plain(&q[blocks * 32..], &c[blocks * 16..])
}

fast! {
    /// Products of signed bytes and packed values from 0 to 15.
    nibbles, nibbles_fast, nibbles_plain, "avx2", is_x86_feature_detected!("avx2"), (q: &[u8], c: &[u8]) -> i32
}

#[inline(always)]
fn dot_plain(a: &[i8], b: &[i8]) -> i32 {
    let ((ca, ra), (cb, rb)) = (a.as_chunks::<32>(), b.as_chunks::<32>());
    let mut total = ra.iter().zip(rb).map(|(x, y)| *x as i32 * *y as i32).sum::<i32>();
    for (x, y) in ca.iter().zip(cb) {
        total += (0..32).map(|i| (x[i] as i16 * y[i] as i16) as i32).sum::<i32>();
    }
    total
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn dot_fast(a: &[i8], b: &[i8]) -> i32 {
    use std::arch::x86_64::*;
    let ((ca, ra), (cb, rb)) = (a.as_chunks::<16>(), b.as_chunks::<16>());
    let mut acc = _mm256_setzero_si256();
    for (x, y) in ca.iter().zip(cb) {
        // SAFETY: both chunks are exactly 16 bytes long; the loads are unaligned.
        let (x, y) = unsafe { (_mm_loadu_si128(x.as_ptr().cast()), _mm_loadu_si128(y.as_ptr().cast())) };
        acc = _mm256_add_epi32(acc, _mm256_madd_epi16(_mm256_cvtepi8_epi16(x), _mm256_cvtepi8_epi16(y)));
    }
    let mut lanes = [0i32; 8];
    // SAFETY: `lanes` is exactly 32 bytes long.
    unsafe { _mm256_storeu_si256(lanes.as_mut_ptr().cast(), acc) };
    lanes.iter().sum::<i32>() + dot_plain(ra, rb)
}

fast! { dot, dot_fast, dot_plain, "avx2", is_x86_feature_detected!("avx2"), (a: &[i8], b: &[i8]) -> i32 }

#[cfg(test)]
mod tests {
    use super::*;

    /// Bell-shaped values that are nothing like random signs: a few dimensions
    /// carry most of the length, as in vectors of real models.
    fn make(seed: u64, size: usize) -> Vec<f32> {
        let mut x = seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 40) as f32 / (1 << 24) as f32
        };
        let mut one = |i: usize| ((0..12).map(|_| next()).sum::<f32>() - 6.0) / (1.0 + i as f32 / 20.0);
        (0..size).map(&mut one).collect()
    }

    #[test]
    fn codes_are_close_to_the_original_for_all_metrics() {
        // Largest typical error, as a share of the lengths.
        for (bits, near, both, middle) in [
            (8, 0.004, 0.006, 0.0),
            (4, 0.012, 0.02, 0.0),
            (2, 0.04, 0.07, 0.0),
            (1, 0.06, 0.11, 0.0),
            // Errors stay small next to the part that all vectors share.
            (4, 0.003, 0.004, 100.0),
            (1, 0.01, 0.02, 100.0),
        ] {
            for size in [384, 131, 64] {
                let coder = Coder::new(size, bits, middle, false);
                for metric in [Distance::Cosine, Distance::Dot, Distance::Euclid, Distance::Manhattan] {
                    if metric == Distance::Manhattan && bits < 8 {
                        continue;
                    }
                    let (mut one, mut two) = (0.0, 0.0);
                    for s in 0..200 {
                        let (mut a, mut b) = (make(s + 1, size), make(s + 1000, size));
                        // Half of the pairs are similar.
                        if s % 2 == 0 {
                            b.iter_mut().zip(&a).for_each(|(b, a)| *b = 0.4 * *b + a);
                        }
                        if middle > 0.0 {
                            a.iter_mut().chain(&mut b).for_each(|x| *x = *x * 30.0 + middle);
                        } else {
                            metric.prepare(&mut a);
                            metric.prepare(&mut b);
                        }
                        let (mut x, mut y) = (Vec::new(), Vec::new());
                        let ((sa, na, ma), (sb, nb, mb)) =
                            (coder.encode(&a, &mut x), coder.encode(&b, &mut y));
                        assert_eq!(x.len(), coder.width());
                        let (x, y) = (
                            Code { bytes: &x, scale: sa, norm: na, sum: ma },
                            Code { bytes: &y, scale: sb, norm: nb, sum: mb },
                        );
                        let real = metric.sim(&a, &b);
                        let size = (na * nb).sqrt().max(real.abs());
                        one += ((coder.near(metric, &coder.query(&a), y) - real) / size).powi(2);
                        two += ((coder.sim(metric, x, y) - real) / size).powi(2);
                    }
                    let (one, two) = ((one / 200.0f32).sqrt(), (two / 200.0f32).sqrt());
                    let more = (384.0 / size as f32).sqrt()
                        * if matches!(metric, Distance::Euclid | Distance::Manhattan) { 2.0 } else { 1.0 };
                    assert!(one < near * more, "{metric:?}, {bits} bits, {size}: error {one} of a query");
                    assert!(two < both * more, "{metric:?}, {bits} bits, {size}: error {two} of two codes");
                }
            }
        }
    }

    #[test]
    fn rows_hold_what_is_needed() {
        for (bits, middle, unit) in
            [(8, 127.5, false), (8, 0.0, true), (4, 0.0, false), (2, 0.0, true), (1, 3.0, false)]
        {
            let coder = Coder::new(70, bits, middle, unit);
            for seed in 0..5 {
                let mut v = make(seed, 70);
                if seed == 0 {
                    v.fill(0.0);
                }
                if unit {
                    Distance::Cosine.prepare(&mut v);
                }
                let (mut code, mut row) = (Vec::new(), Vec::new());
                let (scale, norm, sum) = coder.encode(&v, &mut code);
                coder.store(&v, &mut row);
                assert_eq!(row.len(), coder.row());
                let back = coder.read(&row);
                assert_eq!((back.bytes, back.scale), (&code[..], scale));
                assert!((back.norm - norm).abs() < 1e-5 || bits == 8 && unit);
                assert!(middle == 0.0 || back.sum == sum);
            }
        }
    }

    #[test]
    fn fast_and_plain_code_agree() {
        for size in [1, 2, 31, 32, 33, 100, 385] {
            let q: Vec<u8> =
                make(3, size).iter().map(|x| (x * 40.0).clamp(-127.0, 127.0) as i8 as u8).collect();
            let c: Vec<u8> = (0..size.div_ceil(2)).map(|i| (i * 37 % 256) as u8).collect();
            assert_eq!(nibbles(&q, &c), nibbles_plain(&q, &c), "{size}");
            assert_eq!(dot(as_signed(&q), as_signed(&q)), dot_plain(as_signed(&q), as_signed(&q)), "{size}");
        }
        assert_eq!(nibbles(&[129; 4096], &[255; 2048]), -127 * 15 * 4096);
        assert_eq!(dot(&[-127; 4096], &[-127; 4096]), 127 * 127 * 4096);
    }

    #[test]
    fn a_rotation_keeps_lengths() {
        for size in [1, 2, 3, 64, 100, 1536] {
            let v = make(9, size);
            let sum = |v: &[f32]| v.iter().map(|x| x * x).sum::<f32>();
            assert!(
                (sum(&Coder::new(size, 1, 0.0, false).rotate(&v)) - sum(&v)).abs() < 1e-3 * sum(&v),
                "{size}"
            );
        }
    }
}
