//! Which points a search may return: filters, with and without the payload indexes.
use super::*;

/// Points a search may return.
pub enum Allowed<'a> {
    /// Exactly these slots, ascending.
    Few(Vec<u32>),
    /// Slots are checked when a search reaches them.
    Check(Option<Test<'a>>, &'a HashSet<u32>, Option<Listed>),
}

/// Filters that all have to match.
pub struct Test<'a> {
    pub(super) filters: &'a [&'a Filter],
    /// What the indexes say without the payload, for each filter. Asked first.
    pub(super) plans: Vec<Said<'a>>,
    /// Every condition is a range that an index answers.
    pub(super) only: bool,
    /// Whether any condition looks at the payload.
    pub(super) reads: bool,
    /// The work of asking the plans about one slot, see `tick`.
    pub(super) steps: usize,
}

/// What the payload indexes say about a filter. Slots outside of the mask cannot pass.
pub struct Listed {
    pub(super) mask: Arc<Mask>,
    /// The others pass, unless their payload was replaced.
    pub(super) exact: bool,
    /// So few pass that a search should not compare the others on its way.
    pub(super) rare: bool,
    /// How many slots of the mask there are for each that the indexes do not reject, estimated.
    pub(super) wide: f64,
}

/// Looks for the filters in a request and finds out which points pass, where that means
/// reading many payloads from files. Changes and other requests go on meanwhile. To be kept
/// until the request is answered. `complete` is for requests that look at all points.
pub fn prepare(parts: &[RwLock<Inner>], body: &Value, complete: bool) -> ApiResult<Prepared> {
    fn filters<'a>(body: &'a Value, complete: bool, out: &mut Vec<(&'a Value, bool)>) {
        let q = &body["query"];
        let nearest = q.is_array() || q.is_u64() || q.is_string() || !q["nearest"].is_null();
        let complete = complete || !nearest || body["params"]["exact"] == json!(true);
        if body["filter"].is_object() && !out.iter().any(|f| f.0 == &body["filter"] && (f.1 || !complete)) {
            out.push((&body["filter"], complete));
        }
        match &body["prefetch"] {
            Value::Array(parts) => parts.iter().for_each(|p| filters(p, false, out)),
            one @ Value::Object(_) => filters(one, false, out),
            _ => {}
        }
    }
    let mut all = Vec::new();
    let many = |lock: &RwLock<Inner>| {
        let inner = lock.read();
        inner.payloads.many_in_files(inner.share)
    };
    if parts.iter().any(many) {
        filters(body, complete, &mut all);
    }
    let total = if all.is_empty() { 0 } else { parts.iter().map(|p| p.read().slots()).sum() };
    let mut known = Vec::new();
    for (v, complete) in all {
        let Some(f) = Filter::parse(Some(v))? else { continue };
        let mut found = Vec::new();
        for lock in parts {
            let (complete, payloads, sample) = {
                let inner = lock.read();
                let places: Vec<Place> = inner.sample().into_iter().map(|s| inner.place(s)).collect();
                (complete || inner.compares_all(total), inner.payloads.clone(), places)
            };
            if !complete && f.reads() && !rights::active() {
                // The system keeps what was read, so the next step takes no time.
                payloads.each(sample.into_iter().map(|p| (p, ())), &mut |_, _| {});
            }
            let wanted = lock.read().wants(&f, complete);
            if wanted {
                found.extend(look_through(lock, &f).map(Arc::new));
            }
        }
        if !found.is_empty() {
            known.push((v.clone(), found));
        }
    }
    // Points may change before the request reads them.
    rights::forget();
    Ok(Prepared::new(known))
}

/// None if the slots get new numbers meanwhile.
pub(super) fn look_through(lock: &RwLock<Inner>, f: &Filter) -> Option<Known> {
    let one = [f];
    let (generation, moment, may, total) = {
        let inner = lock.read();
        rights::prepare(&inner);
        let total = inner.slots.len();
        let may = inner.lists(&one, total / 2).map(|l| Mask::new(total, &l));
        (inner.generation, inner.payloads.moment(), may, total as u32)
    };
    let mut passed = Mask::default();
    for from in (0..total).step_by(1 << 16) {
        let mut read = Vec::new();
        let (payloads, schema) = {
            let inner = lock.read();
            if inner.generation != generation {
                return None;
            }
            let test = inner.test(&one);
            let part = (from..total.min(from + (1 << 16))).filter(|s| may.as_ref().is_none_or(|m| m.has(*s)));
            for s in part.filter(|s| rights::may_show(&inner, *s)) {
                match inner.known(s, &test) {
                    Some(true) => passed.add(s),
                    None if !inner.about(s, |c| f.rejects(c)) => {
                        read.push((inner.place(s), (s, inner.id(s))))
                    }
                    _ => {}
                }
            }
            (inner.payloads.clone(), inner.schema().clone())
        };
        payloads.each(read.into_iter(), &mut |(s, id), raw| {
            let ctx = Ctx { id: *id, has_vector: &|_| false, schema: &schema };
            if f.matches(&Doc::Here(readable(raw).view()), &ctx) {
                passed.add(*s);
            }
        });
    }
    Some(Known { generation, moment, passed })
}

/// Payloads that are read once nobody waits for the collection any more.
pub struct Later {
    pub(super) payloads: Payloads,
    pub(super) places: Vec<Place>,
}

impl Later {
    /// Calls `f` for the payloads, which may be read from files.
    pub fn each(self, mut f: impl FnMut(View)) {
        let all = self.places.into_iter().map(|p| (p, ()));
        self.payloads.each(all, &mut |_, raw| f(readable(raw).view()));
    }
}

impl Inner {
    /// Hidden points match nothing. Their rule comes first, so that the time a filter takes
    /// does not tell what is in them.
    pub fn matches(&self, slot: u32, f: Option<&[&Filter]>) -> bool {
        rights::shows(self, slot) && self.fits(slot, f.unwrap_or(&[]))
    }

    /// The same without the rule for the key.
    pub fn fits(&self, slot: u32, all: &[&Filter]) -> bool {
        if !self.live(slot) {
            return false;
        }
        if let Some(yes) = self.answered(slot, all) {
            return yes;
        }
        match self.payloads.in_memory(self.place(slot)) {
            Some(v) => self.holds(slot, &Doc::Here(v), all),
            None => self.holds(slot, &Doc::Later(&|| self.raw(slot), Default::default()), all),
        }
    }

    /// What was found out before the request got hold of the collection.
    pub(super) fn answered(&self, slot: u32, all: &[&Filter]) -> Option<bool> {
        let mut open = false;
        for f in all {
            let known = f.known.iter().find(|k| {
                k.generation == self.generation && self.payloads.known_at(self.place(slot), &k.moment)
            });
            match known.map(|k| k.passed.has(slot)) {
                Some(false) => return Some(false),
                Some(true) => {}
                None => open = true,
            }
        }
        (!open).then_some(true)
    }

    pub(super) fn holds(&self, slot: u32, doc: &Doc, all: &[&Filter]) -> bool {
        self.about(slot, |c| all.iter().all(|f| f.matches(doc, c)))
    }

    /// Calls `f` with what filters need besides the payload.
    pub(super) fn about(&self, slot: u32, f: impl Fn(&Ctx) -> bool) -> bool {
        let has = |name: &str| match self.dense.get(name) {
            Some(d) => d.present[slot as usize],
            None => {
                self.sparse.get(name).is_some_and(|x| x.vectors[slot as usize].is_some())
                    || self.multi.get(name).is_some_and(|x| x.vectors[slot as usize].is_some())
            }
        };
        f(&Ctx { id: self.id(slot), has_vector: &has, schema: &self.indexes.1 })
    }

    /// Lists that contain every slot that passes the filters, and maybe others.
    pub(super) fn lists(&self, f: &[&Filter], limit: usize) -> Option<Vec<&[u32]>> {
        let find = |f: &[&Filter]| {
            f.iter().fold(Found::Unknown, |found, f| {
                let most = found.limit(limit);
                found.both(f.find(&self.indexes, most))
            })
        };
        match rights::also(self, f, find) {
            Found::Lists(_, lists) => Some(lists),
            _ => None,
        }
    }

    /// Slots that pass the filters, ascending, if the indexes narrow them down.
    pub(super) fn narrow(&self, f: &[&Filter], limit: usize) -> Option<Vec<u32>> {
        let mut slots = self.lists(f, limit)?.concat();
        slots.sort_unstable();
        slots.dedup();
        let (exact, test) = (self.exact(f).is_some(), self.test(f));
        let shown = slots.into_iter().filter(|s| rights::shows(self, *s));
        Some(self.passing(shown, &test, exact))
    }

    /// The slots of a rule by its index, unless that is not exact.
    pub fn mask(&self, rule: &Filter) -> Option<Mask> {
        rule.exact(&self.indexes)?;
        match rule.find(&self.indexes, self.slots.len()) {
            Found::Lists(_, lists) => Some(Mask::new(self.slots.len(), &lists)),
            _ => None,
        }
    }

    /// What such a mask says about a slot. None if its payload has to be read.
    pub fn listed(&self, slot: u32, mask: &Mask) -> Option<bool> {
        if !self.live(slot) || !mask.has(slot) {
            return Some(false);
        }
        (!self.replaced.has(slot)).then_some(true)
    }

    /// The points that a key with a rule may see, for statistics.
    pub fn visible(&self) -> impl Iterator<Item = u32> + '_ {
        let live = (0..self.slots.len() as u32).filter(|s| self.live(*s));
        live.inspect(|_| tick(1)).filter(|s| rights::may_show(self, *s))
    }

    /// Candidates may come from the index, the answer may not.
    pub(super) fn shown(&self, mut hits: Vec<(u32, f32)>) -> Vec<(u32, f32)> {
        hits.retain(|h| rights::shows(self, h.0));
        hits
    }

    pub(super) fn exact(&self, f: &[&Filter]) -> Option<usize> {
        // The lists may come from the rule of the key instead.
        let ([one], false) = (f, rights::active()) else { return None };
        one.exact(&self.indexes)
    }

    /// For slots from `lists`. Reading the payload is slow and not needed if the lists are
    /// exact.
    pub(super) fn passes(&self, s: u32, f: &Test, exact: bool) -> bool {
        if exact && !self.replaced.has(s) {
            return self.live(s);
        }
        self.check(s, f)
    }

    pub(super) fn test<'a>(&'a self, filters: &'a [&'a Filter]) -> Test<'a> {
        self.planned(filters, 0)
    }

    /// The same, with as many masks as this much work allows, see `Filter::plan`.
    pub(super) fn planned<'a>(&'a self, filters: &'a [&'a Filter], mut work: usize) -> Test<'a> {
        let plan = |f: &&'a Filter| f.plan(&self.indexes, self.slots.len(), &mut work);
        let plans: Vec<_> = filters.iter().map(plan).collect();
        let only = plans.iter().all(Said::only);
        let steps = 1 + plans.iter().map(Said::leaves).sum::<usize>() / 64;
        Test { filters, plans, only, reads: filters.iter().any(|f| f.reads() && !self.knows(f)), steps }
    }

    /// Whether points of this part were looked at for the filter before the request.
    pub(super) fn knows(&self, f: &Filter) -> bool {
        f.known.iter().any(|k| k.generation == self.generation && self.payloads.has_any_of(&k.moment))
    }

    /// Those of the slots that pass, ascending. Payloads in files are read together. As with
    /// `check`, these are candidates: what is returned must pass `rights::shows`.
    pub(super) fn passing(&self, slots: impl Iterator<Item = u32>, f: &Test, exact: bool) -> Vec<u32> {
        if !f.reads || !self.payloads.any_in_files() {
            return slots.filter(|s| self.passes(*s, f, exact)).collect();
        }
        let (mut out, mut read) = (Vec::new(), Vec::new());
        // The rule for the key comes first. For hidden points, nothing is read for the filter.
        let unknown = slots.filter(|s| rights::may_show(self, *s)).filter(|s| {
            let known = if exact && !self.replaced.has(*s) { Some(self.live(*s)) } else { self.known(*s, f) };
            out.extend(known.filter(|yes| *yes).map(|_| *s));
            let more = known.is_none();
            more && !self.about(*s, |c| f.filters.iter().any(|f| f.rejects(c)))
        });
        self.each_payload(unknown, |s, v| read.extend(self.holds(s, &Doc::Here(v), f.filters).then_some(s)));
        out.extend(read);
        out.sort_unstable();
        out
    }

    /// The same as `matches`, but reads the payload only if it has to.
    pub(super) fn check(&self, s: u32, f: &Test) -> bool {
        rights::may_show(self, s) && self.known(s, f).unwrap_or_else(|| self.fits(s, f.filters))
    }

    /// None if the payload has to be read. Says nothing about the rule for the key.
    pub(super) fn known(&self, s: u32, f: &Test) -> Option<bool> {
        tick(f.steps);
        let mut sure = true;
        for p in &f.plans {
            match p.check(s, &self.replaced) {
                Some(false) => return Some(false),
                Some(true) => {}
                None => sure = false,
            }
        }
        let live = self.live(s);
        if sure || !live {
            return Some(live);
        }
        self.answered(s, f.filters)
    }

    /// Some points from everywhere.
    pub(super) fn sample(&self) -> Vec<u32> {
        // Pseudo-random slots: a fixed step would hit the same group every time in
        // regular data.
        let total = self.slots.len() as u64;
        let sample = (0..1000u64).map(|i| {
            let x = (i + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            ((x ^ (x >> 29)).wrapping_mul(0xbf58_476d_1ce4_e5b9) >> 20) % total.max(1)
        });
        sample.map(|s| s as u32).filter(|s| self.live(*s)).collect()
    }

    /// Share of points that pass, estimated from a sample.
    pub(super) fn share(&self, f: &Test) -> f64 {
        let sample = self.sample();
        self.passing(sample.iter().copied(), f, false).len() as f64 / sample.len().max(1) as f64
    }

    /// Matching points in id order.
    pub fn scan<'a>(
        &'a self,
        from: Option<PointId>,
        f: Option<&'a [&'a Filter]>,
    ) -> Box<dyn Iterator<Item = u32> + 'a> {
        let narrowed = match f {
            None if !rights::active() => None,
            f => self.narrow(f.unwrap_or(&[]), self.slots.len() / 4),
        };
        if let Some(slots) = narrowed {
            let mut ids: Vec<(PointId, u32)> = slots.into_iter().map(|s| (self.id(s), s)).collect();
            ids.retain(|(id, _)| from.is_none_or(|f| *id >= f));
            ids.sort_unstable();
            return Box::new(ids.into_iter().map(|(_, s)| s));
        }
        let all = self.ids.from(from);
        let filters = match f {
            Some(f) => f,
            None if rights::active() => &[],
            None => return Box::new(all),
        };
        if !self.payloads.any_in_files() {
            return Box::new(all.filter(move |s| self.matches(*s, f)));
        }
        // Payloads in files are read together, more and more of them as nobody knows how many
        // the caller needs.
        let (mut all, total, test) = (all, self.slots.len(), self.test(filters));
        let (mut size, mut ready) = (64, Vec::new().into_iter());
        Box::new(std::iter::from_fn(move || loop {
            if let Some(s) = ready.next() {
                return Some(s);
            }
            let next: Vec<u32> = all.by_ref().take(if size > total / 8 { total } else { size }).collect();
            if next.is_empty() {
                return None;
            }
            size *= 8;
            let shown = next.iter().copied().filter(|s| rights::shows(self, *s));
            let found = Mask::new(total, &[&self.passing(shown, &test, false)]);
            ready = next.into_iter().filter(|s| found.has(*s)).collect::<Vec<_>>().into_iter();
        }))
    }

    /// Whether searches in some vectors go without the index. `total` is for all parts.
    pub(super) fn compares_all(&self, total: usize) -> bool {
        let slots = self.slots.len();
        let all =
            |d: &Column| total * d.params.size * 4 <= d.params.full_scan || d.indexed + INDEX_FROM < slots;
        self.dense.values().any(all)
    }

    /// Whether a request reads so many payloads from files for this filter that it should not
    /// keep the collection meanwhile.
    pub(super) fn wants(&self, f: &Filter, complete: bool) -> bool {
        if !self.payloads.many_in_files(self.share) || !f.reads() || f.names_vectors() {
            return false;
        }
        let (one, total) = ([f], self.slots.len());
        let test = self.test(&one);
        if test.only || self.exact(&one).is_some() {
            return false;
        }
        let lists = self.lists(&one, FEW).or_else(|| self.lists(&one, total / 2));
        let may = lists.map_or(total, |l| l.iter().map(|l| l.len()).sum());
        may > TOGETHER && (complete || may <= FEW || self.share(&test) < 0.02)
    }

    /// Which points a search may return: those that match the filters, are not in `without`, and
    /// are in `among` if that is given.
    pub fn allowed<'a>(
        &'a self,
        f: Option<&'a [&'a Filter]>,
        without: &'a HashSet<u32>,
        among: Option<&[u32]>,
    ) -> Allowed<'a> {
        rights::prepare(self);
        let keep = |s: &u32| !without.contains(s);
        if let Some(set) = among {
            let live = |s: &u32| keep(s) && self.live(*s) && rights::shows(self, *s);
            let mut slots: Vec<u32> = set.iter().copied().filter(live).collect();
            if let Some(f) = f {
                slots = self.passing(slots.into_iter(), &self.test(f), false);
            }
            slots.sort_unstable();
            return Allowed::Few(slots);
        }
        let f = match f {
            Some(f) => f,
            None if rights::active() => &[],
            None => return Allowed::Check(None, without, None),
        };
        if let Some(mut slots) = self.narrow(f, FEW) {
            slots.retain(keep);
            return Allowed::Few(slots);
        }
        let (total, exact) = (self.slots.len(), self.exact(f));
        // Collecting very many short lists, as with times, takes longer than it can save if
        // many points pass.
        let lists = if exact.is_some_and(|n| n < total / 16) { self.lists(f, total) } else { None };
        // Exact lists answer for every slot themselves.
        let test = self.planned(f, if lists.is_some() { 0 } else { MASKS });
        let share = match &lists {
            Some(l) => l.iter().map(|l| l.len()).sum::<usize>() as f64 / total as f64,
            None => self.share(&test),
        };
        // Walking the graph works well unless hardly any point passes.
        if share < 0.02 {
            let all = 0..total as u32;
            return Allowed::Few(self.passing(all.filter(keep), &test, false));
        }
        // Reading the payload of every point on the way is slow, so the indexes reject
        // most of them first. If many pass, only exact lists save enough.
        let rare = share < 0.3;
        let lists = if rare && lists.is_none() { self.lists(f, total / 2) } else { lists };
        let listed = lists.map(|l| {
            let size = l.iter().map(|l| l.len()).sum();
            // The test may have made the same mask.
            let ready = test.plans.iter().find_map(|p| p.mask(size)).cloned();
            let mask = ready.unwrap_or_else(|| Arc::new(Mask::new(total, &l)));
            let mut wide = 1.0;
            if rare && exact.is_none() && !rights::active() {
                let some: Vec<u32> = self.sample().into_iter().filter(|s| mask.has(*s)).collect();
                let left = some.iter().filter(|s| self.known(**s, &test) != Some(false)).count();
                wide = some.len().max(1) as f64 / left.max(1) as f64;
            }
            Listed { mask, exact: exact.is_some(), rare, wide }
        });
        Allowed::Check(Some(test), without, listed)
    }

    pub(super) fn is_allowed(&self, s: u32, allowed: &Allowed) -> bool {
        match allowed {
            Allowed::Few(slots) => slots.binary_search(&s).is_ok(),
            Allowed::Check(Some(f), without, Some(l)) => {
                l.mask.has(s) && !without.contains(&s) && self.passes(s, f, l.exact)
            }
            Allowed::Check(Some(f), without, None) => !without.contains(&s) && self.check(s, f),
            Allowed::Check(None, without, _) => !without.contains(&s) && self.matches(s, None),
        }
    }

    pub(super) fn candidates<'a>(
        &'a self,
        allowed: &'a Allowed,
        from: usize,
    ) -> Box<dyn Iterator<Item = u32> + 'a> {
        match allowed {
            Allowed::Few(slots) => Box::new(slots.iter().copied()),
            // Many payloads in files are read together.
            Allowed::Check(Some(f), without, l)
                if f.reads
                    && !f.only
                    && self.slots.len() - from > TOGETHER
                    && self.payloads.any_in_files() =>
            {
                let (all, exact) =
                    (from as u32..self.slots.len() as u32, l.as_ref().is_some_and(|l| l.exact));
                let may = all.filter(|s| l.as_ref().is_none_or(|l| l.mask.has(*s)) && !without.contains(s));
                Box::new(self.passing(may, f, exact).into_iter())
            }
            Allowed::Check(..) => {
                Box::new((from as u32..self.slots.len() as u32).filter(|s| self.is_allowed(*s, allowed)))
            }
        }
    }

    /// Calls `f` with the payloads of all points that pass, unless many are in files.
    pub fn each_passing(&self, filter: Option<&Filter>, mut f: impl FnMut(View)) -> Option<Later> {
        let one = filter.map(|f| vec![f]);
        let slots = self.scan(None, one.as_deref());
        if !self.payloads.many_in_files(self.share) {
            self.each_payload(slots, |_, v| f(v));
            return None;
        }
        let places = slots.map(|s| self.place(s)).collect();
        Some(Later { payloads: self.payloads.clone(), places })
    }
}
