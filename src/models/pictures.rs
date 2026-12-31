//! Pictures from requests: decoded, brought to the size of the model and to its colours.
//! Resizing gives the same numbers as the library that the models were trained with (Pillow).
use super::Fail;
use crate::token::decode;
use image::{ImageReader, Limits};
use serde_json::Value;
use std::io::Cursor;

/// Bits behind the point, as in Pillow.
const BITS: u32 = 22;

#[derive(Clone, Copy, Debug, PartialEq)]
enum How {
    Linear,
    Cubic,
}

/// How the model wants its pictures.
pub struct Plan {
    /// The shorter side gets this length, or both do.
    short: Option<usize>,
    side: usize,
    how: How,
    mean: [f32; 3],
    spread: [f32; 3],
}

impl Plan {
    /// Reads how pictures are prepared for a model with this side length.
    pub fn new(config: &Value, side: usize) -> Result<Plan, Fail> {
        let three = |n: &str| -> Result<[f32; 3], Fail> {
            let list = config[n].as_array().map(|l| l.iter().filter_map(|x| x.as_f64()).map(|x| x as f32));
            let list: Vec<f32> = list.into_iter().flatten().collect();
            list.try_into().map_err(|_| format!("preprocessor_config.json has no usable `{n}`").into())
        };
        let number = |v: &Value| v.as_u64().map(|n| n as usize);
        let size = &config["size"];
        let both = (number(&size["height"]), number(&size["width"]));
        let short = match both {
            (Some(h), Some(w)) if h == side && w == side => None,
            (None, None) => Some(number(&size["shortest_edge"]).or(number(size)).unwrap_or(side)),
            _ => return Err("the pictures of this model have another shape".into()),
        };
        let crop = &config["crop_size"];
        let crop = number(&crop["height"]).or(number(crop)).unwrap_or(side);
        if short.is_some_and(|s| s < side || s > 4096) || crop != side {
            return Err("the pictures of this model have another size".into());
        }
        let how = match config["resample"].as_u64() {
            Some(2) => How::Linear,
            Some(3) | None => How::Cubic,
            _ => return Err("this way to resize pictures is not supported".into()),
        };
        Ok(Plan { short, side, how, mean: three("image_mean")?, spread: three("image_std")? })
    }

    /// The colours one after the other, for the model.
    pub fn read(&self, text: &str) -> Result<Vec<f32>, Fail> {
        let raw = bytes(text)?;
        let mut limits = Limits::default();
        (limits.max_image_width, limits.max_image_height) = (Some(16_384), Some(16_384));
        limits.max_alloc = Some(256 << 20);
        let open = || ImageReader::new(Cursor::new(&raw)).with_guessed_format();
        let bad = |e| format!("the picture cannot be read: {e}");
        let (w, h) = open()?.into_dimensions().map_err(bad)?;
        if w.max(h) <= 16_384 {
            super::room(w as usize * h as usize * 8 + (32 << 20))?;
        }
        let mut reader = open()?;
        reader.limits(limits);
        let picture = reader.decode().map_err(bad)?.into_rgb8();
        let (w, h) = (picture.width() as usize, picture.height() as usize);
        let side = self.side;
        let (to_w, to_h) = match self.short {
            None => (side, side),
            Some(s) if w <= h => (s, s * h / w),
            Some(s) => (s * w / h, s),
        };
        if to_w.max(to_h) > 64 * side {
            return Err("the picture is too long and narrow".into());
        }
        let small = resize(picture.as_raw(), (w, h), (to_w, to_h), self.how);
        let (left, top) = ((to_w - side) / 2, (to_h - side) / 2);
        let mut out = Vec::with_capacity(3 * side * side);
        for c in 0..3 {
            for y in top..top + side {
                let row = &small[3 * (y * to_w + left)..3 * (y * to_w + left + side)];
                out.extend(
                    row.iter()
                        .skip(c)
                        .step_by(3)
                        .map(|v| (*v as f32 / 255.0 - self.mean[c]) / self.spread[c]),
                );
            }
        }
        Ok(out)
    }
}

/// `data:image/png;base64,...`, or only what comes after the comma.
fn bytes(text: &str) -> Result<Vec<u8>, Fail> {
    if text.starts_with("http://") || text.starts_with("https://") {
        return Err("the server does not fetch pictures. Send the picture itself as Base64".into());
    }
    let text = match text.strip_prefix("data:") {
        Some(rest) => rest.split_once(";base64,").ok_or("the picture must be Base64")?.1,
        None => text,
    };
    let letters: String = text
        .chars()
        .filter(|c| !c.is_ascii_whitespace())
        .map(|c| {
            if c == '+' {
                '-'
            } else if c == '/' {
                '_'
            } else {
                c
            }
        })
        .collect();
    decode(&letters).filter(|b| !b.is_empty()).ok_or_else(|| "the picture is not valid Base64".into())
}

fn weight(how: How, x: f64) -> f64 {
    let x = x.abs();
    match how {
        How::Linear => (1.0 - x).max(0.0),
        How::Cubic if x < 1.0 => (1.5 * x - 2.5) * x * x + 1.0,
        How::Cubic if x < 2.0 => ((-0.5 * x + 2.5) * x - 4.0) * x + 2.0,
        How::Cubic => 0.0,
    }
}

/// For each new place: the first old one, and how much of each counts.
fn shares(from: usize, to: usize, how: How) -> Vec<(usize, Vec<i64>)> {
    let scale = from as f64 / to as f64;
    let wide = scale.max(1.0);
    let reach = wide * if how == How::Cubic { 2.0 } else { 1.0 };
    let one = |i: usize| {
        let middle = (i as f64 + 0.5) * scale;
        let first = (middle - reach + 0.5).max(0.0) as usize;
        let end = ((middle + reach + 0.5) as usize).min(from);
        let all: Vec<f64> = (first..end).map(|x| weight(how, (x as f64 - middle + 0.5) / wide)).collect();
        let sum: f64 = all.iter().sum();
        let whole = |w: &f64| {
            let v = w / sum * (1u64 << BITS) as f64;
            (if v < 0.0 { v - 0.5 } else { v + 0.5 }) as i64
        };
        (first, all.iter().map(whole).collect())
    };
    (0..to).map(one).collect()
}

fn mix(shares: &[i64], value: impl Fn(usize) -> u8) -> u8 {
    let sum: i64 = shares.iter().enumerate().map(|(i, w)| w * value(i) as i64).sum();
    ((sum + (1 << (BITS - 1))) >> BITS).clamp(0, 255) as u8
}

fn resize(old: &[u8], (w, h): (usize, usize), (to_w, to_h): (usize, usize), how: How) -> Vec<u8> {
    let mut wide = vec![0; 3 * to_w * h];
    if to_w == w {
        wide.copy_from_slice(old);
    } else {
        let shares = shares(w, to_w, how);
        for (row, out) in old.chunks_exact(3 * w).zip(wide.chunks_exact_mut(3 * to_w)) {
            for ((first, s), out) in shares.iter().zip(out.as_chunks_mut::<3>().0) {
                (0..3).for_each(|c| out[c] = mix(s, |i| row[3 * (first + i) + c]));
            }
        }
    }
    if to_h == h {
        return wide;
    }
    let row = 3 * to_w;
    let mut out = vec![0; row * to_h];
    for ((first, s), out) in shares(h, to_h, how).iter().zip(out.chunks_exact_mut(row)) {
        out.iter_mut().enumerate().for_each(|(x, o)| *o = mix(s, |i| wide[(first + i) * row + x]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan() -> Plan {
        let config = serde_json::json!({"size": {"shortest_edge": 4}, "crop_size": 4, "resample": 3,
            "image_mean": [0, 0, 0], "image_std": [1, 1, 1]});
        Plan::new(&config, 4).unwrap()
    }

    fn png(w: u32, h: u32) -> String {
        let mut out = Cursor::new(Vec::new());
        let one = image::RgbImage::from_fn(w, h, |x, _| image::Rgb([(x * 20) as u8, 100, 0]));
        one.write_to(&mut out, image::ImageFormat::Png).unwrap();
        crate::token::encode(out.get_ref())
    }

    #[test]
    fn pictures_are_cut_in_the_middle() {
        let v = plan().read(&png(12, 4)).unwrap();
        let first: Vec<u8> = v[..4].iter().map(|x| (x * 255.0).round() as u8).collect();
        assert_eq!((v.len(), first), (48, vec![80, 100, 120, 140]));
        assert!(v[16..32].iter().all(|x| (x * 255.0).round() == 100.0) && v[32..].iter().all(|x| *x == 0.0));
        let whole = format!("data:image/png;base64,{}", png(12, 4).replace('-', "+").replace('_', "/"));
        assert_eq!(plan().read(&whole).unwrap(), v);
    }

    #[test]
    fn what_is_no_picture_is_refused() {
        for wrong in [
            "",
            "x",
            "AAAA",
            "https://example.org/a.png",
            "data:image/png,abc",
            "data:image/svg+xml;base64,PHN2Zy8+",
        ] {
            assert!(plan().read(wrong).is_err(), "{wrong}");
        }
        // Small as a file, huge in memory.
        let raw = decode(&png(1, 1)).unwrap();
        let mut huge = raw.clone();
        huge[16..24].copy_from_slice(&[0, 0, 0x3f, 0xff, 0, 0, 0x3f, 0xff]);
        let sum = crc32fast::hash(&huge[12..29]).to_be_bytes();
        huge[29..33].copy_from_slice(&sum);
        assert!(plan().read(&crate::token::encode(&huge)).is_err());
        assert!(plan().read(&png(2000, 1)).is_err());
    }
}
