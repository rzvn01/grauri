//! The networks. Each turns numbers of words, or a picture, into one row of numbers per place.
use super::Fail;
use candle_core::{Device, Module, Result, Tensor, D};
use candle_nn::{embedding, layer_norm, linear_b, Embedding, LayerNorm, Linear, VarBuilder};
use serde_json::Value;

/// Scores of an attention that are in memory at the same time. Long texts need the square of
/// their length, so they are worked off in parts.
const SCORES: usize = 16 << 20;
/// Low enough to give no share, and far from the end of the numbers, where sums break.
const HIDDEN: f32 = -1e9;

/// Texts of similar length, filled up to the longest.
pub struct Rows {
    pub ids: Tensor,
    /// 1 for a word, 0 for the filling. One row per text.
    pub mask: Tensor,
    pub lengths: Vec<usize>,
    pub longest: usize,
}

impl Rows {
    /// Texts as rows of the same length, filled up with `fill`.
    pub fn new(rows: &[&[u32]], fill: u32) -> Result<Rows> {
        let lengths: Vec<usize> = rows.iter().map(|r| r.len()).collect();
        let longest = lengths.iter().copied().max().unwrap_or(0).max(1);
        let each = |f: &dyn Fn(&[u32], usize) -> f32| -> Vec<f32> {
            rows.iter().flat_map(|r| (0..longest).map(move |i| f(r, i))).collect()
        };
        let ids: Vec<u32> =
            rows.iter().flat_map(|r| (0..longest).map(|i| r.get(i).copied().unwrap_or(fill))).collect();
        let shape = (rows.len(), longest);
        let mask = Tensor::from_vec(each(&|r, i| (i < r.len()) as u8 as f32), shape, &Device::Cpu)?;
        Ok(Rows { ids: Tensor::from_vec(ids, shape, &Device::Cpu)?, mask, lengths, longest })
    }

    /// Added to the scores, so that nobody looks at the filling.
    fn hidden(&self) -> Result<Tensor> {
        self.mask.affine(-HIDDEN as f64, HIDDEN as f64)?.unsqueeze(1)?.unsqueeze(1)
    }
}

pub trait Net: Send + Sync {
    fn forward(&self, rows: &Rows) -> Result<Tensor>;
}

/// What a place may look at, besides the filling.
enum See {
    All,
    /// Only what comes before it.
    Before,
    /// Only places that are this close.
    Near(usize),
    /// Another number for each head and distance.
    Table(Tensor),
}

impl See {
    /// Numbers to add for the places `start..start + n`, None for zeros.
    fn part(&self, start: usize, n: usize, all: usize) -> Result<Option<Tensor>> {
        let make = |f: &dyn Fn(usize, usize) -> bool| {
            let v: Vec<f32> = (start..start + n)
                .flat_map(|i| (0..all).map(move |j| (i, j)))
                .map(|(i, j)| if f(i, j) { 0.0 } else { HIDDEN })
                .collect();
            Tensor::from_vec(v, (1, 1, n, all), &Device::Cpu).map(Some)
        };
        match self {
            See::All => Ok(None),
            See::Before => make(&|i, j| j <= i),
            See::Near(d) if all <= d + 1 => Ok(None),
            See::Near(d) => make(&|i, j| i.abs_diff(j) <= *d),
            See::Table(t) => t.narrow(2, start, n).map(Some),
        }
    }
}

fn heads(x: Tensor, n: usize) -> Result<Tensor> {
    let (texts, long, size) = x.dims3()?;
    x.reshape((texts, long, n, size / n))?.transpose(1, 2)?.contiguous()
}

/// Everybody looks at everybody. The three are cut into heads already.
fn attend(q: &Tensor, k: &Tensor, v: &Tensor, hidden: Option<&Tensor>, see: &See) -> Result<Tensor> {
    let (texts, heads, long, size) = q.dims4()?;
    let all = k.dim(2)?;
    let k = k.transpose(2, 3)?.contiguous()?;
    let step = (SCORES / (texts * heads * all).max(1)).clamp(1, long);
    let mut out = Vec::new();
    for start in (0..long).step_by(step) {
        let n = step.min(long - start);
        let q = if n == long { q.clone() } else { q.narrow(2, start, n)?.contiguous()? };
        let mut scores = (q.matmul(&k)? / (size as f64).sqrt())?;
        for more in [hidden.cloned(), see.part(start, n, all)?].into_iter().flatten() {
            scores = scores.broadcast_add(&more)?;
        }
        out.push(candle_nn::ops::softmax(&scores, D::Minus1)?.matmul(v)?);
    }
    let seen = if out.len() == 1 { out.remove(0) } else { Tensor::cat(&out, 2)? };
    seen.transpose(1, 2)?.contiguous()?.reshape((texts, long, heads * size))
}

/// Turns places into angles.
struct Turn {
    cos: Tensor,
    sin: Tensor,
}

impl Turn {
    fn new(long: usize, size: usize, base: f64) -> Result<Turn> {
        let step = |i: usize| 1.0 / base.powf((2 * (i % (size / 2))) as f64 / size as f64);
        let all: Vec<f64> = (0..long).flat_map(|p| (0..size).map(move |i| p as f64 * step(i))).collect();
        let make = |f: fn(f64) -> f64| {
            let v: Vec<f32> = all.iter().map(|x| f(*x) as f32).collect();
            Tensor::from_vec(v, (long, size), &Device::Cpu)
        };
        Ok(Turn { cos: make(f64::cos)?, sin: make(f64::sin)? })
    }

    fn turn(&self, x: &Tensor) -> Result<Tensor> {
        let half = x.dim(D::Minus1)? / 2;
        let (a, b) = (x.narrow(D::Minus1, 0, half)?, x.narrow(D::Minus1, half, half)?);
        x.broadcast_mul(&self.cos)? + Tensor::cat(&[&b.neg()?, &a], D::Minus1)?.broadcast_mul(&self.sin)?
    }
}

#[derive(Clone, Copy)]
pub enum Act {
    Gelu,
    /// The older, less exact one.
    GeluTanh,
    GeluQuick,
    Silu,
    Relu,
}

impl Act {
    /// The activation function with this name in the file of a model.
    pub fn new(name: &str) -> std::result::Result<Act, String> {
        Ok(match name {
            "gelu" => Act::Gelu,
            "gelu_new" | "gelu_pytorch_tanh" => Act::GeluTanh,
            "quick_gelu" => Act::GeluQuick,
            "silu" | "swish" | "swiglu" => Act::Silu,
            "relu" => Act::Relu,
            other => return Err(format!("the function `{other}` of the model is not supported")),
        })
    }

    fn on(self, x: &Tensor) -> Result<Tensor> {
        match self {
            Act::Gelu => x.gelu_erf(),
            Act::GeluTanh => x.gelu(),
            Act::GeluQuick => x * candle_nn::ops::sigmoid(&(x * 1.702)?)?,
            Act::Silu => x.silu(),
            Act::Relu => x.relu(),
        }
    }
}

/// Settings of a model, with the names that its kind uses.
pub struct Config<'a>(pub &'a Value);

impl Config<'_> {
    /// The first of these settings that the file of a model has.
    pub fn number(&self, names: &[&str]) -> std::result::Result<usize, String> {
        let found = names.iter().find_map(|n| self.0[*n].as_u64()).filter(|n| (1..1 << 30).contains(n));
        found.map(|n| n as usize).ok_or_else(|| format!("config.json has no {}", names[0]))
    }

    fn real(&self, names: &[&str], default: f64) -> f64 {
        names.iter().find_map(|n| self.0[*n].as_f64()).unwrap_or(default)
    }

    fn act(&self, names: &[&str]) -> std::result::Result<Act, String> {
        Act::new(names.iter().find_map(|n| self.0[*n].as_str()).unwrap_or("gelu"))
    }

    /// Refuses variants that would be computed wrongly without a word.
    fn only(&self, name: &str, fine: &[Value]) -> std::result::Result<(), String> {
        let v = &self.0[name];
        if v.is_null() || fine.contains(v) {
            return Ok(());
        }
        Err(format!("this variant of the model is not supported: `{name}` is {v}"))
    }

    fn heads(&self, size: usize, names: &[&str]) -> std::result::Result<usize, String> {
        let n = self.number(names)?;
        if size.is_multiple_of(n) {
            Ok(n)
        } else {
            Err("the heads do not fit the size of the model".into())
        }
    }
}

/// The part of the names in front of `probe`, which some files have and others leave out.
fn inside<'a>(v: VarBuilder<'a>, prefixes: &[&str], probe: &str) -> VarBuilder<'a> {
    match prefixes.iter().find(|p| v.contains_tensor(&format!("{p}.{probe}"))) {
        Some(p) => v.pp(*p),
        None => v,
    }
}

// ---------- BERT and its relatives ----------

struct Layer {
    query: Linear,
    key: Linear,
    value: Linear,
    joined: Linear,
    norm: LayerNorm,
    wide: Linear,
    narrow: Linear,
    last: LayerNorm,
}

pub struct Bert {
    words: Embedding,
    places: Embedding,
    kinds: Option<Embedding>,
    norm: LayerNorm,
    layers: Vec<Layer>,
    heads: usize,
    act: Act,
    /// Number of the first place.
    pub start: usize,
    pub longest: usize,
    /// One number per head for each group of distances.
    far: Option<Tensor>,
}

/// Names of the parts of a layer: query, key, value, joined, norm, wide, narrow, last.
type Names = [&'static str; 8];
const BERT: Names = [
    "attention.self.query",
    "attention.self.key",
    "attention.self.value",
    "attention.output.dense",
    "attention.output.LayerNorm",
    "intermediate.dense",
    "output.dense",
    "output.LayerNorm",
];
const MPNET: Names = [
    "attention.attn.q",
    "attention.attn.k",
    "attention.attn.v",
    "attention.attn.o",
    "attention.LayerNorm",
    "intermediate.dense",
    "output.dense",
    "output.LayerNorm",
];
const DISTIL: Names = [
    "attention.q_lin",
    "attention.k_lin",
    "attention.v_lin",
    "attention.out_lin",
    "sa_layer_norm",
    "ffn.lin1",
    "ffn.lin2",
    "output_layer_norm",
];

/// Group of a distance: near ones have their own, far ones share. As in T5.
fn group(distance: i64, groups: i64) -> i64 {
    let half = groups / 2;
    let (side, n) = (if distance > 0 { half } else { 0 }, distance.abs());
    let exact = half / 2;
    if n < exact {
        return side + n;
    }
    let far = ((n as f32 / exact as f32).ln() / (128.0 / exact as f32).ln() * (half - exact) as f32) as i64;
    side + (exact + far).min(half - 1)
}

impl Bert {
    /// Reads the weights of a model of the BERT family.
    pub fn load(kind: &str, config: &Value, v: VarBuilder) -> std::result::Result<Bert, Fail> {
        let c = Config(config);
        c.only("position_embedding_type", &["absolute".into()])?;
        c.only("is_decoder", &[false.into()])?;
        let (names, layer) = match kind {
            "mpnet" => (MPNET, "encoder.layer"),
            "distilbert" => (DISTIL, "transformer.layer"),
            _ => (BERT, "encoder.layer"),
        };
        let size = c.number(&["hidden_size", "dim"])?;
        let places = c.number(&["max_position_embeddings"])?;
        let middle = c.number(&["intermediate_size", "hidden_dim"])?;
        let heads = c.heads(size, &["num_attention_heads", "n_heads"])?;
        let epsilon = c.real(&["layer_norm_eps"], 1e-12);
        let v = inside(v, &["bert", "roberta", "mpnet", "distilbert"], "embeddings.word_embeddings.weight");
        let e = v.pp("embeddings");
        let kinds = if ["mpnet", "distilbert"].contains(&kind) {
            0
        } else {
            config["type_vocab_size"].as_u64().unwrap_or(0)
        };
        let one = |i: usize| -> Result<Layer> {
            let l = v.pp(format!("{layer}.{i}"));
            let line = |n: usize, from, to| linear_b(from, to, true, l.pp(names[n]));
            let norm = |n: usize| layer_norm(size, epsilon, l.pp(names[n]));
            Ok(Layer {
                query: line(0, size, size)?,
                key: line(1, size, size)?,
                value: line(2, size, size)?,
                joined: line(3, size, size)?,
                norm: norm(4)?,
                wide: line(5, size, middle)?,
                narrow: line(6, middle, size)?,
                last: norm(7)?,
            })
        };
        let far = match kind {
            "mpnet" => {
                let groups = config["relative_attention_num_buckets"].as_u64().unwrap_or(32) as usize;
                Some(v.get((groups, heads), "encoder.relative_attention_bias.weight")?)
            }
            _ => None,
        };
        let layers = c.number(&["num_hidden_layers", "n_layers"])?;
        let start = match kind {
            "bert" | "distilbert" => 0,
            _ => config["pad_token_id"].as_u64().unwrap_or(1) as usize + 1,
        };
        Ok(Bert {
            words: embedding(c.number(&["vocab_size"])?, size, e.pp("word_embeddings"))?,
            places: embedding(places, size, e.pp("position_embeddings"))?,
            kinds: (kinds > 0)
                .then(|| embedding(kinds as usize, size, e.pp("token_type_embeddings")))
                .transpose()?,
            norm: layer_norm(size, epsilon, e.pp("LayerNorm"))?,
            layers: (0..layers).map(one).collect::<Result<_>>()?,
            heads,
            act: c.act(&["hidden_act", "activation"])?,
            start,
            longest: places
                .checked_sub(start)
                .filter(|n| *n > 0)
                .ok_or("the model has no places for words")?,
            far,
        })
    }

    fn table(&self, long: usize) -> Result<See> {
        let Some(far) = &self.far else { return Ok(See::All) };
        let groups = far.dim(0)? as i64;
        let all: Vec<u32> = (0..long as i64)
            .flat_map(|i| (0..long as i64).map(move |j| group(j - i, groups) as u32))
            .collect();
        let all = far.index_select(&Tensor::from_vec(all, long * long, &Device::Cpu)?, 0)?;
        Ok(See::Table(all.reshape((long, long, self.heads))?.permute((2, 0, 1))?.contiguous()?.unsqueeze(0)?))
    }
}

impl Net for Bert {
    fn forward(&self, rows: &Rows) -> Result<Tensor> {
        let long = rows.longest as u32;
        let start = self.start as u32;
        let places = Tensor::arange(start, start + long, &Device::Cpu)?.unsqueeze(0)?;
        let mut x = self.words.forward(&rows.ids)?.broadcast_add(&self.places.forward(&places)?)?;
        if let Some(kinds) = &self.kinds {
            x = x.broadcast_add(&kinds.forward(&places.zeros_like()?)?)?;
        }
        x = self.norm.forward(&x)?;
        let (hidden, see) = (rows.hidden()?, self.table(rows.longest)?);
        for l in &self.layers {
            let cut = |l: &Linear| heads(l.forward(&x)?, self.heads);
            let seen = attend(&cut(&l.query)?, &cut(&l.key)?, &cut(&l.value)?, Some(&hidden), &see)?;
            x = l.norm.forward(&(l.joined.forward(&seen)? + x)?)?;
            let more = l.narrow.forward(&self.act.on(&l.wide.forward(&x)?)?)?;
            x = l.last.forward(&(more + x)?)?;
        }
        Ok(x)
    }
}

// ---------- ModernBERT ----------

struct ModernLayer {
    before: Option<LayerNorm>,
    all: Linear,
    joined: Linear,
    middle: LayerNorm,
    wide: Linear,
    narrow: Linear,
    /// Sees everything, not only what is near.
    global: bool,
}

pub struct Modern {
    words: Embedding,
    norm: LayerNorm,
    layers: Vec<ModernLayer>,
    last: LayerNorm,
    heads: usize,
    head: usize,
    act: Act,
    near: usize,
    /// For layers that see everything, and for the others.
    bases: [f64; 2],
}

fn norm_b(size: usize, epsilon: f64, bias: bool, v: VarBuilder) -> Result<LayerNorm> {
    let config = candle_nn::LayerNormConfig { eps: epsilon, remove_mean: true, affine: bias };
    layer_norm(size, config, v)
}

impl Modern {
    /// Reads the weights of a ModernBERT model.
    pub fn load(config: &Value, v: VarBuilder) -> std::result::Result<Modern, Fail> {
        let c = Config(config);
        let size = c.number(&["hidden_size"])?;
        let middle = c.number(&["intermediate_size"])?;
        let heads = c.heads(size, &["num_attention_heads"])?;
        let epsilon = c.real(&["norm_eps", "layer_norm_eps"], 1e-5);
        let yes = |n: &str| config[n] == true;
        let (attention, mlp, norm) = (yes("attention_bias"), yes("mlp_bias"), yes("norm_bias"));
        let every = config["global_attn_every_n_layers"].as_u64().unwrap_or(3).max(1) as usize;
        let v = inside(v, &["model"], "embeddings.tok_embeddings.weight");
        let one = |i: usize| -> Result<ModernLayer> {
            let l = v.pp(format!("layers.{i}"));
            let global = match config["layer_types"][i].as_str() {
                Some(t) => t == "full_attention",
                None => i.is_multiple_of(every),
            };
            Ok(ModernLayer {
                before: (i > 0).then(|| norm_b(size, epsilon, norm, l.pp("attn_norm"))).transpose()?,
                all: linear_b(size, 3 * size, attention, l.pp("attn.Wqkv"))?,
                joined: linear_b(size, size, attention, l.pp("attn.Wo"))?,
                middle: norm_b(size, epsilon, norm, l.pp("mlp_norm"))?,
                wide: linear_b(size, 2 * middle, mlp, l.pp("mlp.Wi"))?,
                narrow: linear_b(middle, size, mlp, l.pp("mlp.Wo"))?,
                global,
            })
        };
        let base = |kind: &str, old: &str, default: f64| {
            let new = config["rope_parameters"][kind]["rope_theta"].as_f64();
            new.unwrap_or_else(|| c.real(&[old], default))
        };
        Ok(Modern {
            words: embedding(c.number(&["vocab_size"])?, size, v.pp("embeddings.tok_embeddings"))?,
            norm: norm_b(size, epsilon, norm, v.pp("embeddings.norm"))?,
            layers: (0..c.number(&["num_hidden_layers"])?).map(one).collect::<Result<_>>()?,
            last: norm_b(size, epsilon, norm, v.pp("final_norm"))?,
            heads,
            head: size / heads,
            act: c.act(&["hidden_activation"])?,
            near: config["local_attention"].as_u64().unwrap_or(128) as usize / 2,
            bases: [
                base("full_attention", "global_rope_theta", 160_000.0),
                base("sliding_attention", "local_rope_theta", 10_000.0),
            ],
        })
    }
}

/// Query, key and value from one row of numbers.
fn three(x: &Tensor, n: usize) -> Result<[Tensor; 3]> {
    let size = x.dim(D::Minus1)? / 3;
    let one = |i: usize| heads(x.narrow(D::Minus1, i * size, size)?.contiguous()?, n);
    Ok([one(0)?, one(1)?, one(2)?])
}

impl Net for Modern {
    fn forward(&self, rows: &Rows) -> Result<Tensor> {
        let [all, near] = self.bases.map(|b| Turn::new(rows.longest, self.head, b));
        let (all, near, hidden) = (all?, near?, rows.hidden()?);
        let window = See::Near(self.near);
        let mut x = self.norm.forward(&self.words.forward(&rows.ids)?)?;
        for l in &self.layers {
            let y = match &l.before {
                Some(n) => n.forward(&x)?,
                None => x.clone(),
            };
            let [q, k, v] = three(&l.all.forward(&y)?, self.heads)?;
            let (turn, see) = if l.global { (&all, &See::All) } else { (&near, &window) };
            let seen = attend(&turn.turn(&q)?, &turn.turn(&k)?, &v, Some(&hidden), see)?;
            x = (x + l.joined.forward(&seen)?)?;
            let wide = l.wide.forward(&l.middle.forward(&x)?)?.chunk(2, D::Minus1)?;
            x = (&x + l.narrow.forward(&(self.act.on(&wide[0])? * &wide[1])?)?)?;
        }
        self.last.forward(&x)
    }
}

// ---------- Nomic ----------

struct NomicLayer {
    all: Linear,
    joined: Linear,
    norm: LayerNorm,
    wide: Linear,
    gate: Linear,
    narrow: Linear,
    last: LayerNorm,
}

pub struct Nomic {
    words: Embedding,
    kinds: Embedding,
    norm: LayerNorm,
    layers: Vec<NomicLayer>,
    heads: usize,
    head: usize,
    act: Act,
    base: f64,
}

impl Nomic {
    /// Reads the weights of a Nomic model.
    pub fn load(config: &Value, v: VarBuilder) -> std::result::Result<Nomic, Fail> {
        let c = Config(config);
        for name in ["prenorm", "parallel_block", "causal", "qkv_proj_bias", "mlp_fc1_bias", "mlp_fc2_bias"] {
            c.only(name, &[false.into()])?;
        }
        c.only("rotary_emb_fraction", &[1.0.into(), 1.into()])?;
        c.only("num_experts", &[])?;
        c.only("rotary_scaling_factor", &[])?;
        let size = c.number(&["n_embd", "hidden_size"])?;
        let middle = c.number(&["n_inner", "intermediate_size"])?;
        let heads = c.heads(size, &["n_head", "num_attention_heads"])?;
        let epsilon = c.real(&["layer_norm_epsilon", "layer_norm_eps"], 1e-12);
        let one = |i: usize| -> Result<NomicLayer> {
            let l = v.pp(format!("encoder.layers.{i}"));
            let line = |from, to, name: &str| linear_b(from, to, false, l.pp(name));
            Ok(NomicLayer {
                all: line(size, 3 * size, "attn.Wqkv")?,
                joined: line(size, size, "attn.out_proj")?,
                norm: layer_norm(size, epsilon, l.pp("norm1"))?,
                wide: line(size, middle, "mlp.fc11")?,
                gate: line(size, middle, "mlp.fc12")?,
                narrow: line(middle, size, "mlp.fc2")?,
                last: layer_norm(size, epsilon, l.pp("norm2"))?,
            })
        };
        let e = v.pp("embeddings");
        Ok(Nomic {
            words: embedding(c.number(&["vocab_size"])?, size, e.pp("word_embeddings"))?,
            kinds: embedding(c.number(&["type_vocab_size"])?, size, e.pp("token_type_embeddings"))?,
            norm: layer_norm(size, epsilon, v.pp("emb_ln"))?,
            layers: (0..c.number(&["n_layer", "num_hidden_layers"])?).map(one).collect::<Result<_>>()?,
            heads,
            head: size / heads,
            act: c.act(&["activation_function"])?,
            base: c.real(&["rotary_emb_base"], 10_000.0),
        })
    }
}

impl Net for Nomic {
    fn forward(&self, rows: &Rows) -> Result<Tensor> {
        let turn = Turn::new(rows.longest, self.head, self.base)?;
        let hidden = rows.hidden()?;
        let kinds = self.kinds.forward(&rows.ids.zeros_like()?)?;
        let mut x = self.norm.forward(&(self.words.forward(&rows.ids)? + kinds)?)?;
        for l in &self.layers {
            let [q, k, v] = three(&l.all.forward(&x)?, self.heads)?;
            let seen = attend(&turn.turn(&q)?, &turn.turn(&k)?, &v, Some(&hidden), &See::All)?;
            x = l.norm.forward(&(l.joined.forward(&seen)? + x)?)?;
            let wide = (self.act.on(&l.gate.forward(&x)?)? * l.wide.forward(&x)?)?;
            x = l.last.forward(&(l.narrow.forward(&wide)? + x)?)?;
        }
        Ok(x)
    }
}

// ---------- Qwen3 ----------

struct QwenLayer {
    before: LayerNorm,
    query: Linear,
    key: Linear,
    value: Linear,
    joined: Linear,
    query_norm: LayerNorm,
    key_norm: LayerNorm,
    middle: LayerNorm,
    gate: Linear,
    wide: Linear,
    narrow: Linear,
}

pub struct Qwen {
    words: Embedding,
    layers: Vec<QwenLayer>,
    last: LayerNorm,
    heads: usize,
    /// Several heads share a key and a value.
    pairs: usize,
    head: usize,
    act: Act,
    base: f64,
}

impl Qwen {
    /// Reads the weights of a Qwen model.
    pub fn load(config: &Value, v: VarBuilder) -> std::result::Result<Qwen, Fail> {
        let c = Config(config);
        c.only("use_sliding_window", &[false.into()])?;
        c.only("rope_scaling", &[])?;
        let size = c.number(&["hidden_size"])?;
        let middle = c.number(&["intermediate_size"])?;
        let heads = c.number(&["num_attention_heads"])?;
        let pairs = c.number(&["num_key_value_heads"]).unwrap_or(heads);
        let head = c.number(&["head_dim"]).unwrap_or(size / heads);
        if !heads.is_multiple_of(pairs) {
            return Err("the heads of the model do not fit together".into());
        }
        let (epsilon, bias) = (c.real(&["rms_norm_eps"], 1e-6), config["attention_bias"] == true);
        let v = inside(v, &["model"], "embed_tokens.weight");
        let norm = |n: usize, v: VarBuilder| {
            Ok::<_, candle_core::Error>(LayerNorm::rms_norm(v.get(n, "weight")?, epsilon))
        };
        let one = |i: usize| -> Result<QwenLayer> {
            let l = v.pp(format!("layers.{i}"));
            let (a, m) = (l.pp("self_attn"), l.pp("mlp"));
            Ok(QwenLayer {
                before: norm(size, l.pp("input_layernorm"))?,
                query: linear_b(size, heads * head, bias, a.pp("q_proj"))?,
                key: linear_b(size, pairs * head, bias, a.pp("k_proj"))?,
                value: linear_b(size, pairs * head, bias, a.pp("v_proj"))?,
                joined: linear_b(heads * head, size, bias, a.pp("o_proj"))?,
                query_norm: norm(head, a.pp("q_norm"))?,
                key_norm: norm(head, a.pp("k_norm"))?,
                middle: norm(size, l.pp("post_attention_layernorm"))?,
                gate: linear_b(size, middle, false, m.pp("gate_proj"))?,
                wide: linear_b(size, middle, false, m.pp("up_proj"))?,
                narrow: linear_b(middle, size, false, m.pp("down_proj"))?,
            })
        };
        let base = config["rope_parameters"]["rope_theta"].as_f64();
        Ok(Qwen {
            words: embedding(c.number(&["vocab_size"])?, size, v.pp("embed_tokens"))?,
            layers: (0..c.number(&["num_hidden_layers"])?).map(one).collect::<Result<_>>()?,
            last: norm(size, v.pp("norm"))?,
            heads,
            pairs,
            head,
            act: c.act(&["hidden_act"])?,
            base: base.unwrap_or_else(|| c.real(&["rope_theta"], 1e6)),
        })
    }

    fn shared(&self, x: &Tensor) -> Result<Tensor> {
        let n = self.heads / self.pairs;
        if n == 1 {
            return Ok(x.clone());
        }
        let (texts, pairs, long, size) = x.dims4()?;
        x.unsqueeze(2)?.expand((texts, pairs, n, long, size))?.contiguous()?.reshape((
            texts,
            pairs * n,
            long,
            size,
        ))
    }
}

impl Net for Qwen {
    fn forward(&self, rows: &Rows) -> Result<Tensor> {
        let turn = Turn::new(rows.longest, self.head, self.base)?;
        let mut x = self.words.forward(&rows.ids)?;
        for l in &self.layers {
            let y = l.before.forward(&x)?;
            let q = turn.turn(&l.query_norm.forward(&heads(l.query.forward(&y)?, self.heads)?)?)?;
            let k = turn.turn(&l.key_norm.forward(&heads(l.key.forward(&y)?, self.pairs)?)?)?;
            let v = heads(l.value.forward(&y)?, self.pairs)?;
            // The filling comes last, and nobody looks at what comes later.
            let seen = attend(&q, &self.shared(&k)?, &self.shared(&v)?, None, &See::Before)?;
            x = (x + l.joined.forward(&seen)?)?;
            let y = l.middle.forward(&x)?;
            let wide = (self.act.on(&l.gate.forward(&y)?)? * l.wide.forward(&y)?)?;
            x = (x + l.narrow.forward(&wide)?)?;
        }
        self.last.forward(&x)
    }
}

// ---------- CLIP and SigLIP: texts and pictures ----------

struct PlainLayer {
    before: LayerNorm,
    query: Linear,
    key: Linear,
    value: Linear,
    joined: Linear,
    middle: LayerNorm,
    wide: Linear,
    narrow: Linear,
}

struct Plain {
    layers: Vec<PlainLayer>,
    heads: usize,
    act: Act,
}

/// Settings that these files leave out if they have the usual value.
struct Usual {
    size: u64,
    middle: u64,
    heads: u64,
    layers: u64,
    act: &'static str,
    epsilon: f64,
}

impl Plain {
    /// Also returns the size and the smallest number of the norms.
    fn load(config: &Value, u: &Usual, v: &VarBuilder) -> std::result::Result<(Plain, usize, f64), Fail> {
        let or = |n: &str, usual: u64| config[n].as_u64().unwrap_or(usual) as usize;
        let (size, middle) = (or("hidden_size", u.size), or("intermediate_size", u.middle));
        let heads = or("num_attention_heads", u.heads);
        if heads == 0 || !size.is_multiple_of(heads) {
            return Err("the heads do not fit the size of the model".into());
        }
        let epsilon = config["layer_norm_eps"].as_f64().unwrap_or(u.epsilon);
        let one = |i: usize| -> Result<PlainLayer> {
            let l = v.pp(format!("encoder.layers.{i}"));
            let line = |from, to, n: &str| linear_b(from, to, true, l.pp(n));
            Ok(PlainLayer {
                before: layer_norm(size, epsilon, l.pp("layer_norm1"))?,
                query: line(size, size, "self_attn.q_proj")?,
                key: line(size, size, "self_attn.k_proj")?,
                value: line(size, size, "self_attn.v_proj")?,
                joined: line(size, size, "self_attn.out_proj")?,
                middle: layer_norm(size, epsilon, l.pp("layer_norm2"))?,
                wide: line(size, middle, "mlp.fc1")?,
                narrow: line(middle, size, "mlp.fc2")?,
            })
        };
        let layers = (0..or("num_hidden_layers", u.layers)).map(one).collect::<Result<_>>()?;
        let act = Act::new(config["hidden_act"].as_str().unwrap_or(u.act))?;
        Ok((Plain { layers, heads, act }, size, epsilon))
    }

    fn forward(&self, mut x: Tensor, see: &See) -> Result<Tensor> {
        for l in &self.layers {
            let y = l.before.forward(&x)?;
            let cut = |l: &Linear| heads(l.forward(&y)?, self.heads);
            let seen = attend(&cut(&l.query)?, &cut(&l.key)?, &cut(&l.value)?, None, see)?;
            x = (x + l.joined.forward(&seen)?)?;
            let more = self.act.on(&l.wide.forward(&l.middle.forward(&x)?)?)?;
            x = (x + l.narrow.forward(&more)?)?;
        }
        Ok(x)
    }
}

/// The part for texts. Its last place holds the result.
pub struct Captions {
    words: Embedding,
    places: Embedding,
    plain: Plain,
    last: LayerNorm,
    to: Linear,
    see: See,
    pub longest: usize,
}

impl Captions {
    /// Reads the part of a CLIP or SigLIP model that is for texts.
    pub fn load(clip: bool, config: &Value, v: &VarBuilder) -> std::result::Result<Captions, Fail> {
        let t = &config["text_config"];
        let v = v.pp("text_model");
        let u = match clip {
            true => Usual { size: 512, middle: 2048, heads: 8, layers: 12, act: "quick_gelu", epsilon: 1e-5 },
            false => Usual {
                size: 768,
                middle: 3072,
                heads: 12,
                layers: 12,
                act: "gelu_pytorch_tanh",
                epsilon: 1e-6,
            },
        };
        let (plain, size, epsilon) = Plain::load(t, &u, &v)?;
        let or = |v: &Value, usual: u64| v.as_u64().unwrap_or(usual) as usize;
        let longest = or(&t["max_position_embeddings"], if clip { 77 } else { 64 });
        let words = or(&t["vocab_size"], if clip { 49408 } else { 32000 });
        let e = v.pp("embeddings");
        let out =
            if clip { or(&config["projection_dim"], 512) } else { or(&t["projection_size"], size as u64) };
        Ok(Captions {
            words: embedding(words, size, e.pp("token_embedding"))?,
            places: embedding(longest, size, e.pp("position_embedding"))?,
            plain,
            last: layer_norm(size, epsilon, v.pp("final_layer_norm"))?,
            to: match clip {
                true => linear_b(size, out, false, v.root().pp("text_projection"))?,
                false => linear_b(size, out, true, v.pp("head"))?,
            },
            see: if clip { See::Before } else { See::All },
            longest,
        })
    }
}

impl Net for Captions {
    fn forward(&self, rows: &Rows) -> Result<Tensor> {
        let places = Tensor::arange(0, rows.longest as u32, &Device::Cpu)?.unsqueeze(0)?;
        let x = self.words.forward(&rows.ids)?.broadcast_add(&self.places.forward(&places)?)?;
        self.to.forward(&self.last.forward(&self.plain.forward(x, &self.see)?)?)
    }
}

/// How the squares of a picture become one result.
enum Sum {
    /// One more place in front of them gathers everything.
    First { place: Tensor, norm: LayerNorm, to: Linear },
    /// A question that was learned looks at all of them.
    Asked {
        question: Tensor,
        parts: [Linear; 3],
        joined: Linear,
        norm: LayerNorm,
        wide: Linear,
        narrow: Linear,
    },
}

/// The part for pictures.
pub struct Eye {
    squares: candle_nn::Conv2d,
    places: Embedding,
    plain: Plain,
    last: LayerNorm,
    sum: Sum,
    /// Width and height that it needs.
    pub side: usize,
}

impl Eye {
    /// Reads the part of a CLIP or SigLIP model that is for pictures.
    pub fn load(clip: bool, config: &Value, v: &VarBuilder) -> std::result::Result<Eye, Fail> {
        let c = &config["vision_config"];
        let v = v.pp("vision_model");
        let u = Usual {
            size: 768,
            middle: 3072,
            heads: 12,
            layers: 12,
            act: if clip { "quick_gelu" } else { "gelu_pytorch_tanh" },
            epsilon: if clip { 1e-5 } else { 1e-6 },
        };
        let (plain, size, epsilon) = Plain::load(c, &u, &v)?;
        let side = c["image_size"].as_u64().unwrap_or(224) as usize;
        let square = c["patch_size"].as_u64().unwrap_or(if clip { 32 } else { 16 }) as usize;
        if square == 0 || side < square || side > 2048 {
            return Err("the model needs pictures of an odd size".into());
        }
        let count = (side / square) * (side / square);
        let e = v.pp("embeddings");
        let how = candle_nn::Conv2dConfig { stride: square, ..Default::default() };
        let squares = match clip {
            true => candle_nn::conv2d_no_bias(3, size, square, how, e.pp("patch_embedding"))?,
            false => candle_nn::conv2d(3, size, square, how, e.pp("patch_embedding"))?,
        };
        let sum = if clip {
            let out = config["projection_dim"].as_u64().unwrap_or(512) as usize;
            Sum::First {
                place: e.get(size, "class_embedding")?.reshape((1, 1, size))?,
                norm: layer_norm(size, epsilon, v.pp("pre_layrnorm"))?,
                to: linear_b(size, out, false, v.root().pp("visual_projection"))?,
            }
        } else {
            let h = v.pp("head");
            // The three are in one table.
            let (w, b) = (
                h.get((3 * size, size), "attention.in_proj_weight")?,
                h.get(3 * size, "attention.in_proj_bias")?,
            );
            let one = |i: usize| -> Result<Linear> {
                let (w, b) = (w.narrow(0, i * size, size)?.copy()?, b.narrow(0, i * size, size)?.copy()?);
                Ok(Linear::new(w, Some(b)))
            };
            let middle = c["intermediate_size"].as_u64().unwrap_or(u.middle) as usize;
            Sum::Asked {
                question: h.get((1, 1, size), "probe")?,
                parts: [one(0)?, one(1)?, one(2)?],
                joined: linear_b(size, size, true, h.pp("attention.out_proj"))?,
                norm: layer_norm(size, epsilon, h.pp("layernorm"))?,
                wide: linear_b(size, middle, true, h.pp("mlp.fc1"))?,
                narrow: linear_b(middle, size, true, h.pp("mlp.fc2"))?,
            }
        };
        Ok(Eye {
            squares,
            places: embedding(count + clip as usize, size, e.pp("position_embedding"))?,
            plain,
            last: layer_norm(size, epsilon, v.pp("post_layernorm"))?,
            sum,
            side,
        })
    }

    /// `picture` has the colours one after the other, for one picture.
    pub fn look(&self, picture: Vec<f32>) -> Result<Vec<f32>> {
        let x = Tensor::from_vec(picture, (1, 3, self.side, self.side), &Device::Cpu)?;
        let mut x = self.squares.forward(&x)?.flatten_from(2)?.transpose(1, 2)?.contiguous()?;
        if let Sum::First { place, .. } = &self.sum {
            x = Tensor::cat(&[place, &x], 1)?;
        }
        let places = Tensor::arange(0, x.dim(1)? as u32, &Device::Cpu)?.unsqueeze(0)?;
        x = (x + self.places.forward(&places)?)?;
        if let Sum::First { norm, .. } = &self.sum {
            x = norm.forward(&x)?;
        }
        x = self.plain.forward(x, &See::All)?;
        let out = match &self.sum {
            Sum::First { to, .. } => to.forward(&self.last.forward(&x.narrow(1, 0, 1)?)?)?,
            Sum::Asked { question, parts, joined, norm, wide, narrow } => {
                let x = self.last.forward(&x)?;
                let n = self.plain.heads;
                let (q, k) = (heads(parts[0].forward(question)?, n)?, heads(parts[1].forward(&x)?, n)?);
                let seen = attend(&q, &k, &heads(parts[2].forward(&x)?, n)?, None, &See::All)?;
                let y = joined.forward(&seen)?;
                (&y + narrow.forward(&self.plain.act.on(&wide.forward(&norm.forward(&y)?)?)?)?)?
            }
        };
        out.flatten_all()?.to_vec1()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_texts_give_the_same_in_parts() {
        let cpu = &Device::Cpu;
        let make = || Tensor::randn(0f32, 1.0, (2, 4, 50, 8), cpu).unwrap();
        let (q, k, v) = (make(), make(), make());
        let rows = Rows::new(&[&[1; 50], &[1; 20]], 0).unwrap();
        let hidden = rows.hidden().unwrap();
        for see in [See::All, See::Before, See::Near(5)] {
            let whole = attend(&q, &k, &v, Some(&hidden), &see).unwrap();
            let parts: Vec<Tensor> = (0..50)
                .step_by(7)
                .map(|i| {
                    // Each part by itself, with a table for exactly these places.
                    let n = 7.min(50 - i);
                    let table = see.part(i, n, 50).unwrap().map_or(See::All, See::Table);
                    attend(&q.narrow(2, i, n).unwrap().contiguous().unwrap(), &k, &v, Some(&hidden), &table)
                        .unwrap()
                })
                .collect();
            let far = (whole - Tensor::cat(&parts, 1).unwrap()).unwrap().abs().unwrap();
            assert!(far.max_all().unwrap().to_scalar::<f32>().unwrap() < 1e-5);
        }
    }

    #[test]
    fn distances_have_groups() {
        // As torch computes them for 32 groups.
        let of: Vec<i64> =
            [0, 1, -1, 7, -7, 8, -8, 20, -20, 127, -127, 500, -500].map(|d| group(d, 32)).to_vec();
        assert_eq!(of, [0, 17, 1, 23, 7, 24, 8, 26, 10, 31, 15, 31, 15]);
    }
}
