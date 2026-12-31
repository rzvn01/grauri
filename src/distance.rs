//! Vector similarity. Larger is always closer; `score` converts to what clients
//! expect to see.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Distance {
    Cosine,
    /// The same for vectors that cannot be normalised, such as whole numbers.
    CosineRaw,
    Dot,
    Euclid,
    Manhattan,
}

impl Distance {
    /// The distance with this name in the interface.
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "Cosine" => Distance::Cosine,
            "Dot" => Distance::Dot,
            "Euclid" => Distance::Euclid,
            "Manhattan" => Distance::Manhattan,
            _ => return None,
        })
    }

    /// Brings a vector into the form in which it is stored.
    pub fn prepare(self, v: &mut [f32]) {
        if self == Distance::Cosine {
            let norm = dot(v, v).sqrt();
            if norm > f32::EPSILON {
                v.iter_mut().for_each(|x| *x /= norm);
            }
        }
    }

    /// How similar two vectors are. More is always nearer.
    pub fn sim(self, a: &[f32], b: &[f32]) -> f32 {
        match self {
            Distance::Cosine | Distance::Dot => dot(a, b),
            Distance::CosineRaw => {
                let lengths = (dot(a, a) * dot(b, b)).sqrt();
                if lengths > 0.0 {
                    dot(a, b) / lengths
                } else {
                    0.0
                }
            }
            Distance::Euclid => -l2(a, b),
            Distance::Manhattan => -a.iter().zip(b).map(|(x, y)| (x - y).abs()).sum::<f32>(),
        }
    }

    /// The score that a client sees.
    pub fn score(self, sim: f32) -> f32 {
        match self {
            Distance::Cosine | Distance::CosineRaw | Distance::Dot => sim,
            Distance::Euclid => (-sim).max(0.0).sqrt(),
            Distance::Manhattan => -sim,
        }
    }

    /// The similarity behind a score; the inverse of `score`.
    pub fn unscore(self, score: f32) -> f32 {
        match self {
            Distance::Cosine | Distance::CosineRaw | Distance::Dot => score,
            Distance::Euclid => -score * score,
            Distance::Manhattan => -score,
        }
    }

    /// Whether the nearest point has the smallest score.
    pub fn smaller_is_better(self) -> bool {
        matches!(self, Distance::Euclid | Distance::Manhattan)
    }
}

#[inline(always)]
fn fold(a: &[f32], b: &[f32], f: impl Fn(f32, f32, f32) -> f32) -> f32 {
    let mut acc = [0f32; 32];
    let ((ca, ra), (cb, rb)) = (a.as_chunks::<32>(), b.as_chunks::<32>());
    let tail = ra.iter().zip(rb).fold(0.0, |s, (x, y)| f(s, *x, *y));
    for (x, y) in ca.iter().zip(cb) {
        for i in 0..32 {
            acc[i] = f(acc[i], x[i], y[i]);
        }
    }
    acc.iter().sum::<f32>() + tail
}

macro_rules! dispatch {
    ($name:ident, $fast:ident, $plain:expr, $fused:expr) => {
        #[cfg(target_arch = "x86_64")]
        #[target_feature(enable = "avx2,fma")]
        fn $fast(a: &[f32], b: &[f32]) -> f32 {
            fold(a, b, $fused)
        }

        pub fn $name(a: &[f32], b: &[f32]) -> f32 {
            #[cfg(target_arch = "x86_64")]
            if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
                // SAFETY: both features were just checked.
                return unsafe { $fast(a, b) };
            }
            fold(a, b, $plain)
        }
    };
}

dispatch!(dot, dot_avx2, |s, x, y| s + x * y, |s, x, y| x.mul_add(y, s));
dispatch!(l2, l2_avx2, |s, x, y| s + (x - y) * (x - y), |s, x, y| (x - y).mul_add(x - y, s));
