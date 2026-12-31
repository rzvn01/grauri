//! Settings of vectors: reading them from a request and choosing what is not given.
use super::*;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Type {
    Full,
    Half,
    Bytes,
}

/// Ends what `as_stored` has begun.
pub struct AsStored(pub(super) ());

impl Drop for AsStored {
    fn drop(&mut self) {
        STORED.set(false);
    }
}

/// From now on, the vectors that this thread prepares were stored before. Whoever normalises them
/// again changes their last digits.
pub fn as_stored() -> AsStored {
    STORED.set(true);
    AsStored(())
}

impl Params {
    /// Brings a vector into the form in which it is stored and compared.
    pub(super) fn prepare(&self, v: &mut [f32]) -> ApiResult<()> {
        if !STORED.get() {
            self.distance.prepare(v);
        }
        match self.kind {
            Type::Full => {}
            Type::Half => v.iter_mut().for_each(|x| *x = half::f16::from_f32(*x).to_f32()),
            // Cuts off fractions; values outside of 0 to 255 become the nearest limit.
            Type::Bytes => v.iter_mut().for_each(|x| *x = *x as u8 as f32),
        }
        // Stored like this, a point could not be read from a backup or snapshot again.
        if v.iter().any(|x| !x.is_finite()) {
            return Err(ApiError::BadRequest("a number in the vector is too large for its data type".into()));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct Params {
    pub size: usize,
    pub distance: Distance,
    pub m: usize,
    pub ef_construct: usize,
    /// Vector data up to this many bytes is compared completely.
    pub full_scan: usize,
    /// Points hold several vectors, compared by the sum of best matches.
    pub multi: bool,
    /// Search on codes with 8, 4, 2 or 1 bits per dimension, originals in a cache
    /// file. Zero searches the originals.
    pub bits: u8,
    /// The codes were chosen for `on_disk`, not by the client.
    pub small: bool,
    /// How numbers are rounded and kept in memory.
    pub kind: Type,
    pub cache: PathBuf,
}

/// Vectors with fewer dimensions keep more bits for `on_disk`: a code needs a certain length
/// to tell neighbours apart.
pub(super) fn bits_on_disk(size: u64) -> u8 {
    match size {
        128.. => 2,
        64.. => 4,
        _ => 8,
    }
}

/// Bits per dimension for searches. All methods use the same kind of codes, in the
/// size that was asked for. `small` is about vectors with `on_disk`, see `parse_params`.
pub(super) fn bits_of(v: &Value, whole: &Value, small: bool) -> ApiResult<u8> {
    let bad = |m: String| ApiError::BadRequest(m);
    let own = [v, whole].into_iter().map(|v| &v["quantization_config"]).find(|q| q.is_object());
    let turbo = |t: &Value| match t.as_str() {
        Some("turbo4") => 4,
        Some("turbo8" | "turbo16") => 8,
        _ => 0,
    };
    let Some(q) = own else {
        let on_disk = if small { bits_on_disk(v["size"].as_u64().unwrap_or(0)) } else { 8 };
        return Ok(if v["on_disk"] == json!(true) { on_disk } else { turbo(&v["datatype"]) });
    };
    let (kind, given) = q
        .as_object()
        .and_then(|o| o.iter().find(|(_, v)| !v.is_null()))
        .ok_or_else(|| bad("`quantization_config` needs `scalar`, `product`, `binary` or `turbo`".into()))?;
    let pick = |key: &str, default: &str, all: &[(&str, u8)]| {
        let name = given[key].as_str().unwrap_or(default);
        let found = all.iter().find(|x| x.0 == name).map(|x| x.1);
        found.ok_or_else(|| bad(format!("unknown `{key}` `{name}` for the quantization `{kind}`")))
    };
    match kind.as_str() {
        "scalar" => pick("type", "", &[("int8", 8)]),
        "product" => pick("compression", "", &[("x4", 8), ("x8", 4), ("x16", 2), ("x32", 1), ("x64", 1)]),
        "binary" => pick("encoding", "one_bit", &[("one_bit", 1), ("one_and_half_bits", 2), ("two_bits", 2)]),
        "turbo" => {
            pick("bits", "bits4", &[("bits1", 1), ("bits1_5", 2), ("bits2", 2), ("bits4", 4), ("bits8", 8)])
        }
        _ => Err(bad(format!("quantization `{kind}` is not supported"))),
    }
}

/// With `small`, `on_disk` means codes of 2 bits instead of 8. Collections from the time
/// before that keep the 8 bits, because their results could change.
pub fn parse_params(v: &Value, whole: &Value, small: bool) -> ApiResult<Params> {
    let bad = |m: String| ApiError::BadRequest(m);
    let size = v["size"].as_u64().filter(|s| (1..=65536).contains(s));
    let name = v["distance"].as_str().unwrap_or_default();
    let hnsw = &whole["hnsw_config"];
    let multi = v.get("multivector_config").is_some_and(|x| !x.is_null());
    let own =
        |k: &str, default: u64| v["hnsw_config"][k].as_u64().or(hnsw[k].as_u64()).unwrap_or(default) as usize;
    Ok(Params {
        size: size.ok_or_else(|| bad("vector size must be between 1 and 65536".into()))? as usize,
        distance: match Distance::parse(name) {
            Some(Distance::Cosine) if v["datatype"] == json!("uint8") => Distance::CosineRaw,
            Some(d) => d,
            None => return Err(bad(format!("unknown distance `{name}`"))),
        },
        // Zero turns the index off, or leaves it to `payload_m`. One index serves both here.
        m: match own("m", 16) {
            0 => own("payload_m", 0).min(128),
            m => m.min(128),
        },
        ef_construct: own("ef_construct", 100).clamp(4, 4096),
        full_scan: own("full_scan_threshold", FULL_SCAN_KB).saturating_mul(1024),
        multi,
        small: small && !v["quantization_config"].is_object() && !whole["quantization_config"].is_object(),
        bits: match bits_of(v, whole, small)? {
            _ if multi => 0,
            // These take one byte already.
            8 if v["datatype"] == json!("uint8") && v["on_disk"] != json!(true) => 0,
            // Sums of differences do not survive a rotation.
            1..8 if name == "Manhattan" => 8,
            bits => bits,
        },
        kind: match v["datatype"].as_str() {
            None | Some("float32" | "turbo4" | "turbo8" | "turbo16") => Type::Full,
            Some("float16") => Type::Half,
            Some("uint8") => Type::Bytes,
            Some(t) => return Err(bad(format!("unknown datatype `{t}`"))),
        },
        cache: PathBuf::new(),
    })
}

/// Settings that change resource use but not results are accepted and reported.
pub fn ignored_settings(config: &Value, small: bool) -> Vec<String> {
    let mut out = Vec::new();
    let named = config["vectors"].as_object().into_iter().flat_map(|o| o.values());
    if config["quantization_config"].is_object()
        && named.chain([&config["vectors"]]).any(|v| v["multivector_config"].is_object())
    {
        out.push("quantization_config: multi-vectors are not compressed".to_string());
    }
    let mut check = |at: &str, v: &Value| {
        let q = &v["quantization_config"];
        if q["product"].is_object() {
            out.push(format!(
                "{at}quantization_config: codes of the size that product quantization would have"
            ));
        }
        if q["product"]["compression"] == json!("x64") {
            out.push(format!("{at}quantization_config: x32 is the strongest compression"));
        }
        if q["binary"]["encoding"] == json!("one_and_half_bits") || q["turbo"]["bits"] == json!("bits1_5") {
            out.push(format!("{at}quantization_config: 2 bits are used instead of 1.5"));
        }
        if v["on_disk"] == json!(true) {
            let bits = parse_params(v, config, small).map_or(8, |p| p.bits);
            let more = if small || bits != 8 || q.is_object() || config["quantization_config"].is_object() {
                ""
            } else {
                "; set `on_disk` again for codes that need less memory"
            };
            out.push(format!(
                "{at}on_disk: originals are on disk, codes of {bits} bits per dimension stay in memory{more}"
            ));
        }
        if v["datatype"].as_str().is_some_and(|t| t.starts_with("turbo")) {
            out.push(format!("{at}datatype: originals are kept as float32, searches use codes of that size"));
        }
    };
    check("", config);
    check("vectors.", &config["vectors"]);
    if let Some(named) = config["vectors"].as_object() {
        named.iter().filter(|(_, v)| v.is_object()).for_each(|(n, v)| check(&format!("vectors.{n}."), v));
    }
    for k in ["shard_number", "replication_factor", "write_consistency_factor"] {
        let used = k == "shard_number" && crate::parts::number(config).is_ok_and(|n| n > 1);
        if !used && config[k].as_u64().is_some_and(|n| n > 1) {
            out.push(format!("{k} has no effect: the server runs as a single node"));
        }
    }
    out
}
