//! Parts in other cells, for whoever searches: they answer like parts in this process.
use super::*;

/// Ids by the numbers that this side gave them.
#[derive(Default)]
pub(super) struct Names {
    pub(super) ids: Vec<PointId>,
    pub(super) numbers: HashMap<PointId, u32>,
}

/// One part for one request.
pub struct Far {
    pub(super) cells: Arc<Cells>,
    pub(super) placed: Arc<Placed>,
    pub(super) part: usize,
    /// The rules for documents that apply to the request.
    pub(super) rules: Arc<Vec<Value>>,
    pub(super) strict: bool,
    pub(super) names: RwLock<Names>,
}

impl Far {
    /// All parts of a collection.
    pub fn all(cells: &Arc<Cells>, placed: &Arc<Placed>, rules: Vec<Value>) -> Vec<Far> {
        let rules = Arc::new(rules);
        let one = |part| Far {
            cells: cells.clone(),
            placed: placed.clone(),
            part,
            rules: rules.clone(),
            strict: STRICT.get(),
            names: RwLock::default(),
        };
        (0..placed.count()).map(one).collect()
    }

    pub(super) fn ask<T: Wire>(&self, what: u8, put: impl Fn(&mut Vec<u8>)) -> ApiResult<T> {
        let what = if self.strict { (what, Way::Strict) } else { (what, Way::Ask) };
        self.cells.ask(&self.placed, self.part, what, &self.rules, &put)
    }

    /// For calls that cannot fail in this process. The request ends with the error.
    pub(super) fn get<T: Wire>(&self, what: u8, put: impl Fn(&mut Vec<u8>)) -> T {
        self.ask(what, put).unwrap_or_else(|e| limits::fail(e))
    }

    pub(super) fn number(&self, ids: impl IntoIterator<Item = PointId>) -> Vec<u32> {
        let names = &mut *self.names.write();
        let one = |id| {
            *names.numbers.entry(id).or_insert_with(|| {
                names.ids.push(id);
                names.ids.len() as u32 - 1
            })
        };
        ids.into_iter().map(one).collect()
    }

    pub(super) fn ids(&self, slots: &[u32]) -> Vec<PointId> {
        let names = self.names.read();
        slots.iter().map(|s| names.ids[*s as usize]).collect()
    }

    pub(super) fn named<T>(&self, found: Vec<(PointId, T)>) -> Vec<(u32, T)> {
        let (ids, rest): (Vec<_>, Vec<_>) = found.into_iter().unzip();
        self.number(ids).into_iter().zip(rest).collect()
    }

    pub(super) fn put_scope(&self, scope: &Scope<u32>, out: &mut Vec<u8>) {
        put_filters(scope.filters, out);
        put_all(&scope.without.iter().copied().collect::<Vec<_>>(), out);
        scope.among.map(|a| self.ids(a)).put(out);
    }
}

pub(super) fn put_filters(all: Option<&[&Filter]>, out: &mut Vec<u8>) {
    all.is_some().put(out);
    let all = all.unwrap_or(&[]);
    all.len().put(out);
    all.iter().for_each(|f| f.sent().put(out));
}

pub(super) fn put_filter(f: Option<&Filter>, out: &mut Vec<u8>) {
    f.is_some().put(out);
    f.into_iter().for_each(|f| f.sent().put(out));
}

impl Part for Far {
    fn state(&self) -> State {
        self.get(STATE, |_| {})
    }

    /// Only decides how to search, so what the part said last is good enough.
    fn slots(&self) -> usize {
        match self.placed.slots[self.part].load(Ordering::Relaxed) {
            0 => self.state().slots,
            n => n,
        }
    }

    fn count(&self, filter: Option<&Filter>) -> usize {
        self.get(COUNT, |q| put_filter(filter, q))
    }

    fn id(&self, slot: u32) -> PointId {
        self.names.read().ids[slot as usize]
    }

    fn find(&self, ids: &[PointId]) -> Vec<Option<u32>> {
        let found: Vec<bool> = self.get(FIND, |q| put_all(ids, q));
        let one = |(id, found): (&PointId, bool)| found.then(|| self.number([*id])[0]);
        ids.iter().zip(found).map(one).collect()
    }

    fn scan(
        &self,
        from: Option<PointId>,
        filters: Option<&[&Filter]>,
        skip: usize,
        limit: usize,
    ) -> Vec<u32> {
        let found: Vec<PointId> = self.get(SCAN, |q| {
            from.put(q);
            put_filters(filters, q);
            (skip, limit).put(q);
        });
        self.number(found)
    }

    fn sample(&self, filters: Option<&[&Filter]>, n: usize) -> (Vec<u32>, usize) {
        let (found, total): (Vec<PointId>, usize) = self.get(SAMPLE, |q| {
            put_filters(filters, q);
            n.put(q);
        });
        (self.number(found), total)
    }

    fn ordered(&self, by: &Order, scope: &Scope<u32>, once: bool, limit: usize) -> Vec<(f64, u32, Value)> {
        let rows: Vec<(f64, PointId, Value)> = self.get(ORDERED, |q| {
            put_text(by.key, q);
            (by.desc, by.from).put(q);
            self.put_scope(scope, q);
            (once, limit).put(q);
        });
        let numbers = self.number(rows.iter().map(|r| r.1));
        rows.into_iter().zip(numbers).map(|((x, _, v), n)| (x, n, v)).collect()
    }

    fn counts(&self, s: &Search, corpus: Option<&Filter>) -> ApiResult<Counts> {
        self.ask(COUNTS, |q| {
            put_search(s, q);
            put_filter(corpus, q);
        })
    }

    fn best(&self, s: &Search, scope: &Scope<u32>, c: &Counts, take: usize) -> ApiResult<Vec<(u32, f32)>> {
        let found: Vec<(PointId, f32)> = self.ask(BEST, |q| {
            put_search(s, q);
            self.put_scope(scope, q);
            c.put(q);
            take.put(q);
        })?;
        Ok(self.named(found))
    }

    fn tally(&self, s: &Search, scope: &Scope<u32>, counts: &Counts, own: f32) -> ApiResult<Tally> {
        self.ask(TALLY, |q| {
            put_search(s, q);
            self.put_scope(scope, q);
            counts.put(q);
            own.put(q);
        })
    }

    fn formula(
        &self,
        f: (&Expr, &Value),
        defaults: &Value,
        scope: &Scope<u32>,
        scores: &[Given],
    ) -> Result<Vec<(u32, f32)>, (usize, ApiError)> {
        type Found = Result<Vec<(PointId, f32)>, (usize, ApiError)>;
        let found: ApiResult<Found> = self.ask(FORMULA, |q| {
            f.1.put(q);
            defaults.put(q);
            self.put_scope(scope, q);
            put_all(scores, q);
        });
        Ok(self.named(found.map_err(|e| (0, e))??))
    }

    fn vectors(&self, slots: &[u32], name: &str) -> Vec<Option<Vector>> {
        self.get(VECTORS, |q| {
            self.ids(slots).put(q);
            put_text(name, q);
        })
    }

    fn values(&self, slots: &[u32], path: &str) -> Vec<Vec<Value>> {
        self.get(VALUES, |q| {
            self.ids(slots).put(q);
            put_text(path, q);
        })
    }

    fn points(&self, slots: &[u32], shape: &Shape) -> Vec<Option<Map<String, Value>>> {
        self.get(POINTS, |q| {
            self.ids(slots).put(q);
            shape.put(q);
        })
    }

    fn facet(&self, path: &str, filter: Option<&Filter>, all: &mut Facets) -> Option<Later> {
        let found: Vec<(String, Value, usize)> = self.get(FACET, |q| {
            put_text(path, q);
            put_filter(filter, q);
        });
        for (text, v, n) in found {
            all.entry(text).or_insert((v, 0)).1 += n;
        }
        None
    }

    fn failed(&self, slot: u32, filters: &[&Filter], sent: &[Sent]) -> ApiResult<(bool, Vec<Value>)> {
        self.ask(FAILED, |q| {
            self.id(slot).put(q);
            put_filters(Some(filters), q);
            sent.len().put(q);
            for (f, at) in sent {
                f.put(q);
                at.put(q);
            }
        })
    }
}
