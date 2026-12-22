//! One byte per dimension instead of four. Each vector has its own scale.
use crate::distance::Distance;

#[derive(Clone, Copy)]
pub struct Code<'a> {
    pub bytes: &'a [i8],
    pub scale: f32,
    /// Squared length of the original.
    pub norm: f32,
}

pub fn encode(v: &[f32], out: &mut Vec<i8>) -> (f32, f32) {
    let max = v.iter().fold(0f32, |m, x| m.max(x.abs()));
    let scale = if max > 0.0 { max / 127.0 } else { 1.0 };
    out.extend(v.iter().map(|x| (x / scale).round() as i8));
    (scale, v.iter().map(|x| x * x).sum())
}

#[inline(always)]
fn sum(a: &[i8], b: &[i8]) -> i32 {
    let ((ca, ra), (cb, rb)) = (a.as_chunks::<32>(), b.as_chunks::<32>());
    let mut total = ra.iter().zip(rb).map(|(x, y)| *x as i32 * *y as i32).sum::<i32>();
    for (x, y) in ca.iter().zip(cb) {
        total += (0..32).map(|i| (x[i] as i16 * y[i] as i16) as i32).sum::<i32>();
    }
    total
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn sum_avx2(a: &[i8], b: &[i8]) -> i32 {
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
    lanes.iter().sum::<i32>() + sum(ra, rb)
}

fn dot(a: &[i8], b: &[i8]) -> i32 {
    #[cfg(target_arch = "x86_64")]
    if is_x86_feature_detected!("avx2") {
        // SAFETY: the feature was just checked.
        return unsafe { sum_avx2(a, b) };
    }
    sum(a, b)
}

pub fn sim(metric: Distance, a: Code, b: Code) -> f32 {
    let product = || a.scale * b.scale * dot(a.bytes, b.bytes) as f32;
    match metric {
        Distance::Cosine | Distance::Dot => product(),
        Distance::Euclid => -(a.norm + b.norm - 2.0 * product()).max(0.0),
        Distance::Manhattan => {
            let pairs = a.bytes.iter().zip(b.bytes);
            -pairs.map(|(x, y)| (*x as f32 * a.scale - *y as f32 * b.scale).abs()).sum::<f32>()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_close_to_the_original_for_all_metrics() {
        let make = |seed: u32| -> Vec<f32> {
            (0..131u32).map(|i| ((i * 7919 + seed * 104_729) % 2003) as f32 / 1000.0 - 1.0).collect()
        };
        for metric in [Distance::Cosine, Distance::Dot, Distance::Euclid, Distance::Manhattan] {
            for s in 0..20 {
                let (mut a, mut b) = (make(s), make(s + 31));
                metric.prepare(&mut a);
                metric.prepare(&mut b);
                let (mut x, mut y) = (Vec::new(), Vec::new());
                let ((sa, na), (sb, nb)) = (encode(&a, &mut x), encode(&b, &mut y));
                let got = sim(
                    metric,
                    Code { bytes: &x, scale: sa, norm: na },
                    Code { bytes: &y, scale: sb, norm: nb },
                );
                let real = metric.sim(&a, &b);
                let size = (na * nb).sqrt().max(real.abs());
                assert!((got - real).abs() < 0.02 * size, "{metric:?}: {got} instead of {real}");
            }
        }
        let extreme = vec![-127i8; 4096];
        assert_eq!(dot(&extreme, &extreme), 127 * 127 * 4096);
        assert_eq!(sum(&extreme, &extreme), 127 * 127 * 4096);
    }
}
