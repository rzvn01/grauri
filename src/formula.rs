//! Scores computed from earlier scores and payload values.
use crate::filter::{haversine, parse_date, Filter};
use crate::packed::View;
use crate::types::{ApiError, ApiResult};
use serde_json::{json, Value};

pub enum Expr {
    Number(f64),
    Score(usize),
    Key(String),
    When(Filter),
    Distance { lat: f64, lon: f64, to: String },
    DateKey(String),
    Many(char, Vec<Expr>),
    One(Function, Box<Expr>),
    Divide(Box<Expr>, Box<Expr>, Option<f64>),
    Power(Box<Expr>, Box<Expr>),
    Decay { shape: Shape, x: Box<Expr>, target: Box<Expr>, lambda: f64 },
}

#[derive(Clone, Copy)]
pub enum Function {
    Neg,
    Abs,
    Sqrt,
    Exp,
    Log10,
    Ln,
    Acosh,
}

#[derive(Clone, Copy)]
pub enum Shape {
    Linear,
    Exponential,
    Gauss,
}

pub struct Row<'a> {
    pub payload: View<'a>,
    pub scores: &'a dyn Fn(usize) -> Option<f32>,
    pub matches: &'a dyn Fn(&Filter) -> bool,
    pub defaults: &'a Value,
}

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

/// Numbers in a request have single precision.
fn single(v: &Value) -> Option<f64> {
    v.as_f64().map(|x| x as f32 as f64)
}

impl Expr {
    /// Reads a formula.
    pub fn parse(v: &Value) -> ApiResult<Expr> {
        if let Some(x) = single(v) {
            return Ok(Expr::Number(x));
        }
        if let Some(s) = v.as_str() {
            let Some(rest) = s.strip_prefix("$score") else { return Ok(Expr::Key(s.into())) };
            let index = rest.strip_prefix('[').and_then(|r| r.strip_suffix(']')).map(str::parse);
            return match (rest, index) {
                ("", _) => Ok(Expr::Score(0)),
                (_, Some(Ok(i))) => Ok(Expr::Score(i)),
                _ => Err(bad(format!("unknown variable `{s}`"))),
            };
        }
        let o = v.as_object().ok_or_else(|| bad("invalid expression"))?;
        let (name, x) = o.iter().next().ok_or_else(|| bad("empty expression"))?;
        let one = |v: &Value| Expr::parse(v).map(Box::new);
        let function = |f: Function| Ok(Expr::One(f, one(x)?));
        let many = |sign: char| {
            let list = x.as_array().ok_or_else(|| bad(format!("`{name}` needs a list")))?;
            Ok(Expr::Many(sign, list.iter().map(Expr::parse).collect::<ApiResult<_>>()?))
        };
        if o.len() > 1 {
            return Ok(Expr::When(Filter::parse_condition(v)?));
        }
        match name.as_str() {
            "mult" => many('*'),
            "sum" => many('+'),
            "max" => many('>'),
            "min" => many('<'),
            "neg" => function(Function::Neg),
            "abs" => function(Function::Abs),
            "sqrt" => function(Function::Sqrt),
            "exp" => function(Function::Exp),
            "log10" => function(Function::Log10),
            "ln" => function(Function::Ln),
            "acosh" => function(Function::Acosh),
            "div" => Ok(Expr::Divide(one(&x["left"])?, one(&x["right"])?, single(&x["by_zero_default"]))),
            "pow" => Ok(Expr::Power(one(&x["base"])?, one(&x["exponent"])?)),
            "datetime" => {
                let date = x.as_str().and_then(parse_date).ok_or_else(|| bad("invalid `datetime`"))?;
                Ok(Expr::Number(date))
            }
            "datetime_key" => {
                Ok(Expr::DateKey(x.as_str().ok_or_else(|| bad("`datetime_key` needs a key"))?.into()))
            }
            "geo_distance" => {
                let at =
                    |k: &str| x["origin"][k].as_f64().ok_or_else(|| bad("`geo_distance` needs an origin"));
                let to = x["to"].as_str().ok_or_else(|| bad("`geo_distance` needs `to`"))?.to_string();
                Ok(Expr::Distance { lat: at("lat")?, lon: at("lon")?, to })
            }
            "lin_decay" | "exp_decay" | "gauss_decay" => {
                let scale = single(&x["scale"]).unwrap_or(1.0);
                let middle = single(&x["midpoint"]).unwrap_or(0.5);
                let linear = name == "lin_decay";
                let inside =
                    if linear { (0.0..=1.0).contains(&middle) } else { middle > 0.0 && middle < 1.0 };
                if scale <= 0.0 || !inside {
                    return Err(bad(format!(
                        "`{name}`: scale must be positive and midpoint between 0 and 1"
                    )));
                }
                let (shape, lambda) = match name.as_str() {
                    "lin_decay" => (Shape::Linear, (1.0 - middle) / scale),
                    "exp_decay" => (Shape::Exponential, middle.ln() / scale),
                    _ => (Shape::Gauss, middle.ln() / (scale * scale)),
                };
                let target =
                    if x["target"].is_null() { Box::new(Expr::Number(0.0)) } else { one(&x["target"])? };
                Ok(Expr::Decay { shape, x: one(&x["x"])?, target, lambda })
            }
            _ => Ok(Expr::When(Filter::parse_condition(v)?)),
        }
    }

    fn size(&self) -> usize {
        1 + match self {
            Expr::Many(_, all) => all.iter().map(Expr::size).sum(),
            Expr::One(_, x) => x.size(),
            Expr::Divide(a, b, _) | Expr::Power(a, b) | Expr::Decay { x: a, target: b, .. } => {
                a.size() + b.size()
            }
            _ => 0,
        }
    }

    /// The score of a point. It must be a finite number.
    pub fn score(&self, row: &Row) -> ApiResult<f32> {
        crate::limits::tick(self.size());
        let x = self.value(row)? as f32;
        if x.is_finite() {
            Ok(x)
        } else {
            Err(bad("the formula gives a value that is not finite"))
        }
    }

    fn value(&self, row: &Row) -> ApiResult<f64> {
        let finite = |x: f64, what: &str| {
            if x.is_finite() {
                Ok(x)
            } else {
                Err(bad(format!("{what} gives a value that is not finite")))
            }
        };
        let field = |key: &str| -> ApiResult<Value> {
            let found = match row.payload.at(key)[..] {
                [v] => match v.value() {
                    Value::Array(mut a) if a.len() == 1 => a.pop(),
                    v => Some(v),
                },
                _ => None,
            };
            let v = found.or_else(|| row.defaults.get(key).cloned());
            // Copied for every point.
            crate::limits::tick(v.as_ref().map_or(0, |v| crate::limits::weight(v) / 64));
            v.ok_or_else(|| bad(format!("no value for `{key}` in a payload nor in `defaults`")))
        };
        Ok(match self {
            Expr::Number(x) => *x,
            Expr::Score(i) => match (row.scores)(*i) {
                Some(s) => s as f64,
                None => {
                    let named = row.defaults.get(format!("$score[{i}]"));
                    let named = named.or(row.defaults.get("$score").filter(|_| *i == 0));
                    named.and_then(Value::as_f64).unwrap_or(0.0)
                }
            },
            Expr::Key(k) => field(k)?.as_f64().ok_or_else(|| bad(format!("`{k}` is not a number")))?,
            Expr::When(f) => (row.matches)(f) as u8 as f64,
            Expr::DateKey(k) => {
                let v = field(k)?;
                v.as_str().and_then(parse_date).ok_or_else(|| bad(format!("`{k}` is not a date")))?
            }
            Expr::Distance { lat, lon, to } => {
                let v = field(to)?;
                let all = v.as_array().map_or(std::slice::from_ref(&v), |a| a);
                let far = |p: &Value| Some(haversine(*lat, *lon, p["lat"].as_f64()?, p["lon"].as_f64()?));
                let near = all.iter().filter_map(far).reduce(f64::min);
                near.ok_or_else(|| bad(format!("`{to}` is not a geo point")))?
            }
            Expr::Many('*', list) => {
                let mut out = 1.0;
                for e in list {
                    out *= e.value(row)?;
                    if out == 0.0 {
                        break;
                    }
                }
                out
            }
            Expr::Many(kind, list) => {
                let all = list.iter().map(|e| e.value(row)).collect::<ApiResult<Vec<f64>>>()?;
                match kind {
                    '+' => all.iter().sum(),
                    '>' => all.into_iter().fold(f64::NEG_INFINITY, f64::max),
                    _ => all.into_iter().fold(f64::INFINITY, f64::min),
                }
            }
            Expr::One(f, e) => {
                let x = e.value(row)?;
                match f {
                    Function::Neg => -x,
                    Function::Abs => x.abs(),
                    Function::Sqrt => finite(x.sqrt(), "sqrt")?,
                    Function::Exp => finite(x.exp(), "exp")?,
                    Function::Log10 => finite(x.log10(), "log10")?,
                    Function::Ln => finite(x.ln(), "ln")?,
                    Function::Acosh => finite(x.acosh(), "acosh")?,
                }
            }
            Expr::Divide(a, b, default) => {
                let a = a.value(row)?;
                if a == 0.0 {
                    return Ok(0.0);
                }
                let b = b.value(row)?;
                match default {
                    Some(d) if b == 0.0 => *d,
                    _ => finite(a / b, "div")?,
                }
            }
            Expr::Power(a, b) => finite(a.value(row)?.powf(b.value(row)?), "pow")?,
            Expr::Decay { shape, x, target, lambda } => {
                let d = x.value(row)? - target.value(row)?;
                match shape {
                    Shape::Linear => (1.0 - lambda * d.abs()).max(0.0),
                    Shape::Exponential => (lambda * d.abs()).exp(),
                    Shape::Gauss => (lambda * d * d).exp(),
                }
            }
        })
    }
}

/// The values for missing fields, if a request gives none.
pub fn no_defaults() -> Value {
    json!({})
}
