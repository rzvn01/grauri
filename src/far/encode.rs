//! The form in which searches and answers travel between cells.
use super::*;

impl Wire for Point {
    fn put(&self, out: &mut Vec<u8>) {
        self.id.put(out);
        self.payload.put(out);
        self.vectors.put(out);
    }
    fn read(b: &mut &[u8]) -> Option<Point> {
        Some(Point { id: Wire::read(b)?, payload: Wire::read(b)?, vectors: Wire::read(b)? })
    }
}

pub(super) fn put_search(s: &Search, out: &mut Vec<u8>) {
    put_text(s.using, out);
    match s.what {
        What::Nearest(v, p) => {
            out.push(0);
            v.put(out);
            (p.idf, p.exact, p.complete, p.raw_codes).put(out);
            (p.slots, p.ef, p.oversampling).put(out);
        }
        What::Examples(all, blend) => {
            out.push(1);
            put_all(all, out);
            blend.put(out);
        }
        What::Text { words, k, b } => {
            out.push(2);
            put_text(words, out);
            (k, b).put(out);
        }
    }
}

impl Wire for Blend {
    fn put(&self, out: &mut Vec<u8>) {
        let (kind, n) = match self {
            Blend::First => (0u8, 0),
            Blend::Best(n) => (1, *n),
            Blend::Sum(n) => (2, *n),
            Blend::Discover => (3, 0),
            Blend::Context => (4, 0),
            Blend::Feedback(..) => (5, 0),
        };
        (kind, n).put(out);
        if let Blend::Feedback(a, pairs) = self {
            a.put(out);
            pairs.put(out);
        }
    }
    fn read(b: &mut &[u8]) -> Option<Blend> {
        let (kind, n) = <(u8, usize)>::read(b)?;
        Some(match kind {
            0 => Blend::First,
            1 => Blend::Best(n),
            2 => Blend::Sum(n),
            3 => Blend::Discover,
            4 => Blend::Context,
            5 => Blend::Feedback(f32::read(b)?, Vec::read(b)?),
            _ => return None,
        })
    }
}

impl Wire for Counts {
    fn put(&self, out: &mut Vec<u8>) {
        (self.points, self.length).put(out);
        self.having.put(out);
    }
    fn read(b: &mut &[u8]) -> Option<Counts> {
        let (points, length, having) = Wire::read(b)?;
        Some(Counts { points, length, having })
    }
}

impl Wire for Tally {
    fn put(&self, out: &mut Vec<u8>) {
        (self.better, self.equal, self.compared).put(out);
    }
    fn read(b: &mut &[u8]) -> Option<Tally> {
        let (better, equal, compared) = Wire::read(b)?;
        Some(Tally { better, equal, compared })
    }
}

impl Wire for Given {
    fn put(&self, out: &mut Vec<u8>) {
        (self.candidate, self.branch, self.score).put(out);
    }
    fn read(b: &mut &[u8]) -> Option<Given> {
        let (candidate, branch, score) = Wire::read(b)?;
        Some(Given { candidate, branch, score })
    }
}

impl Wire for State {
    fn put(&self, out: &mut Vec<u8>) {
        (self.slots, self.indexed, self.payloads_failed).put(out);
    }
    fn read(b: &mut &[u8]) -> Option<State> {
        let (slots, indexed, payloads_failed) = Wire::read(b)?;
        Some(State { slots, indexed, payloads_failed })
    }
}

impl<T: Wire, E: Wire> Wire for Result<T, E> {
    fn put(&self, out: &mut Vec<u8>) {
        self.is_ok().put(out);
        match self {
            Ok(x) => x.put(out),
            Err(e) => e.put(out),
        }
    }
    fn read(b: &mut &[u8]) -> Option<Self> {
        Some(if bool::read(b)? { Ok(T::read(b)?) } else { Err(E::read(b)?) })
    }
}

impl Wire for ApiError {
    fn put(&self, out: &mut Vec<u8>) {
        let (kind, text): (u8, String) = match self {
            ApiError::BadRequest(m) => (0, m.clone()),
            ApiError::NotFound(m) => (1, m.clone()),
            ApiError::Conflict(m) => (2, m.clone()),
            ApiError::Unauthorized(m) => (3, m.clone()),
            ApiError::Forbidden(m) => (4, m.clone()),
            ApiError::Query(f) => {
                out.push(5);
                put_text(f.code, out);
                f.message.put(out);
                return f.point.put(out);
            }
            ApiError::Standby => (6, String::new()),
            ApiError::Storage(Error::Full(free)) => {
                out.push(7);
                return free.put(out);
            }
            ApiError::Storage(Error::Memory(used, limit)) => {
                out.push(8);
                return (*used, *limit).put(out);
            }
            ApiError::Storage(e) => (9, e.to_string()),
            ApiError::Outside(m) => (9, m.clone()),
            ApiError::Busy(m) => (10, m.clone()),
            ApiError::Late(m) => (11, m.clone()),
        };
        (kind, text).put(out);
    }
    fn read(b: &mut &[u8]) -> Option<ApiError> {
        Some(match u8::read(b)? {
            0 => ApiError::BadRequest(Wire::read(b)?),
            1 => ApiError::NotFound(Wire::read(b)?),
            2 => ApiError::Conflict(Wire::read(b)?),
            3 => ApiError::Unauthorized(Wire::read(b)?),
            4 => ApiError::Forbidden(Wire::read(b)?),
            5 => {
                let (code, message, point) = <(String, String, _)>::read(b)?;
                let known = ["point_not_found", "not_found"].into_iter().find(|c| *c == code);
                ApiError::Query(Fault { code: known.unwrap_or("bad_request"), message, point })
            }
            6 => {
                String::read(b)?;
                ApiError::Standby
            }
            7 => ApiError::Storage(Error::Full(u64::read(b)?)),
            8 => {
                let (used, limit) = Wire::read(b)?;
                ApiError::Storage(Error::Memory(used, limit))
            }
            9 => ApiError::Outside(Wire::read(b)?),
            10 => ApiError::Busy(Wire::read(b)?),
            11 => ApiError::Late(Wire::read(b)?),
            _ => return None,
        })
    }
}
