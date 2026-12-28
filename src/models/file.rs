//! Reads the numbers of a model one by one. Reading a whole file first would take its size
//! in memory twice while it is loaded.
use super::Fail;
use candle_core::{DType, Device, Shape, Tensor};
use candle_nn::var_builder::SimpleBackend;
use candle_nn::{Init, VarBuilder};
use serde_json::Value;
use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

struct Place {
    file: Arc<File>,
    kind: DType,
    shape: Vec<usize>,
    start: u64,
    len: usize,
}

struct Numbers(HashMap<String, Place>);

/// Adds what one file holds.
fn look(path: &Path, all: &mut HashMap<String, Place>) -> Result<(), Fail> {
    let fail = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
    let file = Arc::new(File::open(path).map_err(|e| fail(&e))?);
    let size = file.metadata()?.len();
    let mut n = [0; 8];
    file.read_exact_at(&mut n, 0).map_err(|e| fail(&e))?;
    let head = u64::from_le_bytes(n);
    if head > size.saturating_sub(8) || head > 100 << 20 {
        return Err(fail(&"the file is damaged").into());
    }
    let mut text = vec![0; head as usize];
    file.read_exact_at(&mut text, 8)?;
    let names: HashMap<String, Value> = serde_json::from_slice(&text).map_err(|e| fail(&e))?;
    for (name, v) in names.into_iter().filter(|(n, _)| n != "__metadata__") {
        let kind = match v["dtype"].as_str() {
            Some("F32") => DType::F32,
            Some("F16") => DType::F16,
            Some("BF16") => DType::BF16,
            Some("F64") => DType::F64,
            // Positions and other whole numbers are computed here.
            _ => continue,
        };
        let numbers = |v: &Value| v.as_array()?.iter().map(Value::as_u64).collect::<Option<Vec<u64>>>();
        let (shape, at) = (numbers(&v["shape"]), numbers(&v["data_offsets"]));
        let (Some(shape), Some([from, to])) = (shape, at.as_deref()) else {
            return Err(fail(&"the file is damaged").into());
        };
        let count = shape.iter().try_fold(kind.size_in_bytes() as u64, |n, s| n.checked_mul(*s));
        let end = to.checked_add(8 + head).filter(|end| *end <= size);
        if end.is_none() || from > to || count != Some(to - from) {
            return Err(fail(&format!("`{name}` does not fit into the file")).into());
        }
        let shape = shape.iter().map(|s| *s as usize).collect();
        let place =
            Place { file: file.clone(), kind, shape, start: 8 + head + from, len: (to - from) as usize };
        all.insert(name, place);
    }
    Ok(())
}

/// The numbers in `model.safetensors`, or in the parts that a large model is cut into.
pub fn open(dir: &Path) -> Result<VarBuilder<'static>, Fail> {
    let (one, list) = (dir.join("model.safetensors"), dir.join("model.safetensors.index.json"));
    let mut all = HashMap::new();
    if one.is_file() || !list.is_file() {
        look(&one, &mut all)?;
    } else {
        let index = super::read(&list)?;
        let files = index["weight_map"].as_object().ok_or("the list of the parts is damaged")?;
        let files: std::collections::BTreeSet<&str> = files.values().filter_map(Value::as_str).collect();
        for f in files {
            if f.contains(['/', '\\']) || f.starts_with('.') {
                return Err(format!("`{f}` is no file of the model").into());
            }
            look(&dir.join(f), &mut all)?;
        }
    }
    Ok(VarBuilder::from_backend(Box::new(Numbers(all)), DType::F32, Device::Cpu))
}

impl SimpleBackend for Numbers {
    fn get(
        &self,
        shape: Shape,
        name: &str,
        _: Init,
        kind: DType,
        to: &Device,
    ) -> candle_core::Result<Tensor> {
        let t = self.get_unchecked(name, kind, to)?;
        if t.shape() != &shape {
            candle_core::bail!("`{name}` has the shape {:?} and not {shape:?}", t.shape());
        }
        Ok(t)
    }

    fn get_unchecked(&self, name: &str, kind: DType, to: &Device) -> candle_core::Result<Tensor> {
        let Some(p) = self.0.get(name) else { candle_core::bail!("the model has no `{name}`") };
        let mut raw = vec![0; p.len];
        p.file.read_exact_at(&mut raw, p.start)?;
        Tensor::from_raw_buffer(&raw, p.kind, &p.shape, to)?.to_dtype(kind)
    }

    fn contains_tensor(&self, name: &str) -> bool {
        self.0.contains_key(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, head: &str, data: &[u8]) {
        let head = head.as_bytes();
        std::fs::write(dir.join(name), [&(head.len() as u64).to_le_bytes()[..], head, data].concat())
            .unwrap();
    }

    #[test]
    fn numbers_come_from_one_file_or_from_parts() {
        let d = tempfile::tempdir().unwrap();
        let ones = [1f32.to_le_bytes(), 2f32.to_le_bytes()].concat();
        let halves =
            [half::f16::from_f32(0.5).to_le_bytes(), half::f16::from_f32(-3.0).to_le_bytes()].concat();
        write(d.path(), "a.safetensors", r#"{"x":{"dtype":"F32","shape":[2],"data_offsets":[0,8]}}"#, &ones);
        write(
            d.path(),
            "b.safetensors",
            r#"{"__metadata__":{"f":"pt"},"y":{"dtype":"F16","shape":[1,2],"data_offsets":[0,4]},"n":{"dtype":"I64","shape":[0],"data_offsets":[4,4]}}"#,
            &halves,
        );
        let index = d.path().join("model.safetensors.index.json");
        std::fs::write(&index, r#"{"weight_map":{"x":"a.safetensors","y":"b.safetensors"}}"#).unwrap();
        let v = open(d.path()).unwrap();
        assert_eq!(v.get(2, "x").unwrap().to_vec1::<f32>().unwrap(), [1.0, 2.0]);
        assert_eq!(v.get((1, 2), "y").unwrap().to_vec2::<f32>().unwrap(), [[0.5, -3.0]]);
        assert!(v.get(3, "x").is_err() && v.get(2, "z").is_err() && !v.contains_tensor("n"));
        std::fs::write(&index, r#"{"weight_map":{"x":"../a.safetensors"}}"#).unwrap();
        assert!(open(d.path()).is_err());
    }

    #[test]
    fn a_damaged_file_is_refused() {
        let d = tempfile::tempdir().unwrap();
        for head in [
            r#"{"x":{"dtype":"F32","shape":[2],"data_offsets":[0,12]}}"#,
            r#"{"x":{"dtype":"F32","shape":[3],"data_offsets":[0,8]}}"#,
            r#"{"x":{"dtype":"F32","shape":[2],"data_offsets":[8,0]}}"#,
            r#"{"x":{"dtype":"F32","shape":[4611686018427387904,8],"data_offsets":[0,8]}}"#,
            r#"{"x":{"dtype":"F32","shape":[2]}}"#,
            "{",
        ] {
            write(d.path(), "model.safetensors", head, &[0; 8]);
            assert!(open(d.path()).is_err(), "{head}");
        }
        std::fs::write(d.path().join("model.safetensors"), u64::MAX.to_le_bytes()).unwrap();
        assert!(open(d.path()).is_err());
        std::fs::write(d.path().join("model.safetensors"), "x").unwrap();
        assert!(open(d.path()).is_err());
    }
}
