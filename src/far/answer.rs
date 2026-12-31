//! What a cell answers to the front.
use super::*;

/// What the relay of this cell has to know about an answer: `Standby` if nothing was tried because
/// this server does not lead, `Stopped` if it is unknown.
#[derive(Default)]
pub struct Told(pub Option<ApiError>);

/// Answers a question of the front. An error is an answer as well.
pub fn answer(db: &Db, question: &[u8], reads: bool, told: &mut Told) -> Vec<u8> {
    let b = &mut &question[..];
    let head = (|| {
        let version = u8::read(b)?;
        Some((version, String::read(b)?, Vec::<Value>::read(b)?, Option::<u64>::read(b)?, u8::read(b)?))
    })();
    let mut out = Vec::new();
    let mut reply = |spent: usize, slots: usize, done: ApiResult<Vec<u8>>| {
        (spent, slots).put(&mut out);
        done.is_ok().put(&mut out);
        match done {
            Ok(raw) => out.extend(raw),
            Err(e) => e.put(&mut out),
        }
    };
    let Some((VERSION, name, rules, left, what)) = head else {
        reply(0, 0, Err(ApiError::Outside("this cell has another version than the front".into())));
        return out;
    };
    let set = matches!(what, MARK | MARKED);
    if reads && (changes(what) || set) {
        reply(0, 0, Err(unread()));
        return out;
    }
    if set {
        let done = backed_up(db, what, b);
        // The relay looks for the leader.
        told.0 = matches!(done, Err(ApiError::Standby)).then_some(ApiError::Standby);
        reply(0, 0, done);
        return out;
    }
    if changes(what) {
        let done = limits::unlimited(|| carry_out(db, &name, what, b));
        if matches!(done, Err(ApiError::Storage(Error::Fenced))) && db.ha.is_none() {
            // Answers from this process would be outdated from now on.
            eprintln!("{}; stopping", Error::Fenced);
            std::process::exit(4);
        }
        told.0 = match &done {
            Err(ApiError::Standby) => Some(ApiError::Standby),
            // Another leader can have found it in the log.
            Err(ApiError::Storage(Error::Fenced | Error::Stopped(_))) => {
                Some(ApiError::Storage(Error::Stopped("the leader changed".into())))
            }
            _ => None,
        };
        // The front passes only the text on, so that says what helps.
        let done = done.map_err(|e| match e {
            ApiError::Storage(Error::Full(_) | Error::Memory(..)) => e,
            ApiError::Storage(e) if db.ha.is_none() && db.found_damage() => {
                ApiError::Outside(format!("{e}. {}", db.what_now()))
            }
            e => e,
        });
        reply(0, 0, done.map(|()| Vec::new()));
        return out;
    }
    if what == LIST {
        let mut raw = Vec::new();
        db.list_parts().put(&mut raw);
        reply(0, 0, Ok(raw));
        return out;
    }
    let mut slots = 0;
    let c = db.hidden(&name);
    let work = || {
        let c = c.as_ref().map_err(|_| ApiError::NotFound(not_here(&name)))?;
        let parse = |v: &Value| Ok(Arc::new(Filter::parse(Some(v))?.ok_or_else(unread)?));
        let rules: Vec<Arc<Filter>> = rules.iter().map(parse).collect::<ApiResult<_>>()?;
        // Without rules, too: this thread can belong to a request that has some.
        let _view = rights::enter_for(c, rules);
        let mut raw = Vec::new();
        slots = answer_question(c, what, b, &mut raw)?;
        Ok(raw)
    };
    let left = left.map_or(limits::USUAL, Duration::from_millis);
    let (done, held) = limits::run_for(left, work);
    reply(held.size(), slots, done);
    out
}

/// The part of this cell in a backup of all cells.
pub(super) fn backed_up(db: &Db, what: u8, b: &mut &[u8]) -> ApiResult<Vec<u8>> {
    if !db.still_leads() {
        return Err(ApiError::Standby);
    }
    let backup = db.backup.get();
    let backup = backup.ok_or_else(|| ApiError::BadRequest("backups are not set up there".into()))?;
    let mut raw = Vec::new();
    if what == MARK {
        let (front, term, cell, set) = <(String, Term, usize, String)>::read(b).ok_or_else(unread)?;
        // Changes that were begun before are stored by now, and those that arrive later are refused.
        let _front = db.accept(&front, term, cell)?;
        backup.mark(db, &set, cell)?;
    } else {
        backup.marked(&String::read(b).ok_or_else(unread)?)?.put(&mut raw);
    }
    Ok(raw)
}

pub(super) fn not_here(name: &str) -> String {
    format!("Not found: there is no `{name}` in this cell")
}

pub(super) fn unread() -> ApiError {
    ApiError::Outside("a question of the front cannot be read".into())
}

/// `GRAURI_SLOW_SETTINGS_MS`, only for tests: as if all points had to be read.
pub fn slowly() {
    static GIVEN: OnceLock<Option<u64>> = OnceLock::new();
    pause(&GIVEN, "GRAURI_SLOW_SETTINGS_MS");
}

pub(super) fn pause(given: &OnceLock<Option<u64>>, name: &str) {
    let given = given.get_or_init(|| std::env::var(name).ok()?.parse().ok());
    given.iter().for_each(|ms| std::thread::sleep(Duration::from_millis(*ms)));
}

pub(super) fn carry_out(db: &Db, name: &str, what: u8, b: &mut &[u8]) -> ApiResult<()> {
    let (front, term, cell) = <(String, Term, usize)>::read(b).ok_or_else(unread)?;
    // Until the change is stored, nobody with a higher number begins. Changes of settings can take
    // long, and others must not wait for them. If one of them comes late, the front notices it and
    // puts it right.
    let accepted = db.accept(&front, term, cell)?;
    let _front = (what < SCHEMA).then_some(accepted);
    // Asked again once the collection is free: others can have come first while this one waited.
    let still = || {
        slowly();
        db.still(term)
    };
    match what {
        CHANGE | STORED => {
            let (update, again) = (Update::read(b).ok_or_else(unread)?, bool::read(b).ok_or_else(unread)?);
            let _stored = (what == STORED).then(as_stored);
            db.change_part(name, update, again)?;
        }
        FILL => db.fill_part(name, Vec::read(b).ok_or_else(unread)?)?,
        CREATE => {
            let (config, share) = <(Value, usize)>::read(b).ok_or_else(unread)?;
            db.create_part(name, config, share)?;
        }
        DELETE => {
            db.delete_here(name)?;
        }
        SCHEMA => {
            let (field, spec) = <(String, Option<Value>)>::read(b).ok_or_else(unread)?;
            let c = db.hidden(name)?;
            if c.held().settings().schema().get(&field).map(|f| &f.spec) != spec.as_ref() {
                db.set_schema_of(&c, name, &field, spec.as_ref(), &still)?;
            }
        }
        SETTINGS => {
            let new = Value::read(b).ok_or_else(unread)?;
            db.change_settings_of(&db.hidden(name)?, name, &new, false, &still)?;
        }
        REPLACE => {
            let new = Value::read(b).ok_or_else(unread)?;
            db.change_settings_of(&db.hidden(name)?, name, &new, true, &still)?;
        }
        ADD_VECTOR => {
            let (vector, spec) = <(String, Value)>::read(b).ok_or_else(unread)?;
            db.add_vector_to(&db.hidden(name)?, name, &vector, &spec, &still)?;
        }
        REMOVE_VECTOR => {
            let vector = String::read(b).ok_or_else(unread)?;
            db.remove_vector_from(&db.hidden(name)?, name, &vector, &still)?;
        }
        _ => return Err(unread()),
    }
    Ok(())
}

/// Filters that came with a question.
pub(super) struct Filters(pub(super) Option<Vec<Value>>);

impl Filters {
    pub(super) fn read(b: &mut &[u8]) -> Option<Filters> {
        let some = bool::read(b)?;
        let all = Vec::read(b)?;
        Some(Filters(some.then_some(all)))
    }

    /// Reads payloads for the filters before anybody has to wait for them, as `prepare` does for
    /// a request of a client. `nearest` is for searches that look only at some of the points.
    pub(super) fn ready(&self, c: &Collection, nearest: bool) -> ApiResult<crate::filter::Prepared> {
        let one = |f: &Value| json!({"filter": f, "query": if nearest { json!([]) } else { Value::Null }});
        let all: Vec<Value> = self.0.iter().flatten().map(one).collect();
        prepare(&c.parts, &json!({"prefetch": all}), false)
    }

    pub(super) fn parse(&self) -> ApiResult<Option<Vec<Filter>>> {
        let one = |v| Filter::parse(Some(v))?.ok_or_else(unread);
        self.0.as_ref().map(|all| all.iter().map(one).collect()).transpose()
    }
}

pub(super) struct Asked {
    pub(super) filters: Filters,
    pub(super) without: HashSet<PointId>,
    pub(super) among: Option<Vec<PointId>>,
}

impl Asked {
    pub(super) fn read(b: &mut &[u8]) -> Option<Asked> {
        let filters = Filters::read(b)?;
        Some(Asked { filters, without: Vec::read(b)?.into_iter().collect(), among: Option::read(b)? })
    }

    /// Calls `f` with the scope. `at` are the places of the candidates that are still there.
    pub(super) fn with<T>(
        &self,
        c: &Collection,
        nearest: bool,
        f: impl FnOnce(&Inner, &Scope<u32>, &[usize]) -> ApiResult<T>,
    ) -> ApiResult<T> {
        let _ready = self.filters.ready(c, nearest && self.among.is_none())?;
        let filters = self.filters.parse()?;
        let filters: Option<Vec<&Filter>> = filters.as_ref().map(|all| all.iter().collect());
        let inner = c.parts[0].read();
        let (mut among, mut at) = (Vec::new(), Vec::new());
        for (i, id) in self.among.iter().flatten().enumerate() {
            if let Some(s) = inner.slot(*id) {
                among.push(s);
                at.push(i);
            }
        }
        let among = self.among.is_some().then_some(&among[..]);
        f(&inner, &Scope { filters: filters.as_deref(), without: &self.without, among }, &at)
    }
}

/// The answer to `ROWS`.
pub(super) fn page(inner: &Inner, after: Option<PointId>, most: usize) -> Vec<(PointId, Vec<u8>)> {
    let most = if inner.in_files() { most.min(FROM_FILES) } else { most };
    // `scan` begins with the id itself.
    let next = inner.scan(after, None).filter(|s| Some(inner.id(*s)) != after);
    let slots: Vec<u32> = next.take(most).collect();
    let (mut rows, mut size) = (Vec::new(), 0);
    // Large points can fill the answer early, so not all are asked for at once.
    for some in slots.chunks(25) {
        inner.expect_points(some);
        for slot in some {
            let raw = inner.point(*slot).encode();
            limits::spend(raw.len());
            size += raw.len();
            rows.push((inner.id(*slot), raw));
            if size > PAGE {
                return rows;
            }
        }
    }
    rows
}

/// Answers a question that changes nothing. Returns the number of slots.
pub(super) fn answer_question(
    c: &Collection,
    what: u8,
    b: &mut &[u8],
    out: &mut Vec<u8>,
) -> ApiResult<usize> {
    let none = HashSet::new();
    match what {
        STATE => Part::state(&*c.parts[0].read()).put(out),
        COUNT => {
            let f = Filters(Option::read(b).ok_or_else(unread)?.map(|f| vec![f]));
            let _ready = f.ready(c, false)?;
            let f = f.parse()?;
            c.parts[0].read().count(f.as_ref().map(|f| &f[0])).put(out);
        }
        FIND => {
            let ids = Vec::read(b).ok_or_else(unread)?;
            let inner = c.parts[0].read();
            Part::find(&*inner, &ids).iter().map(Option::is_some).collect::<Vec<_>>().put(out);
        }
        SCAN => {
            let read =
                |b: &mut &[u8]| Some((Option::read(b)?, Filters::read(b)?, <(usize, usize)>::read(b)?));
            let (from, filters, (skip, limit)) = read(b).ok_or_else(unread)?;
            let all = filters.parse()?;
            let all: Option<Vec<&Filter>> = all.as_ref().map(|a| a.iter().collect());
            let inner = c.parts[0].read();
            ids(&inner, &Part::scan(&*inner, from, all.as_deref(), skip, limit)).put(out);
        }
        COPY => {
            let after = Option::read(b).ok_or_else(unread)?;
            let inner = c.parts[0].read();
            let (mut n, mut page) = (0usize, Vec::new());
            for slot in inner.scan(after, None).filter(|s| Some(inner.id(*s)) != after) {
                inner.point(slot).put(&mut page);
                n += 1;
                if page.len() > COPIED {
                    break;
                }
            }
            // The same as a list of them.
            n.put(out);
            out.extend(page);
        }
        SAMPLE => {
            let read = |b: &mut &[u8]| Some((Filters::read(b)?, usize::read(b)?));
            let (filters, n) = read(b).ok_or_else(unread)?;
            let _ready = filters.ready(c, false)?;
            let all = filters.parse()?;
            let all: Option<Vec<&Filter>> = all.as_ref().map(|a| a.iter().collect());
            let inner = c.parts[0].read();
            let (found, total) = inner.sample(all.as_deref(), n);
            (ids(&inner, &found), total).put(out);
        }
        ORDERED => {
            let read = |b: &mut &[u8]| {
                let order = <(String, bool, Option<f64>)>::read(b)?;
                Some((order, Asked::read(b)?, <(bool, usize)>::read(b)?))
            };
            let ((key, desc, from), scope, (once, limit)) = read(b).ok_or_else(unread)?;
            let rows = scope.with(c, false, |inner, scope, _| {
                let rows = inner.ordered(&Order { key: &key, desc, from }, scope, once, limit);
                Ok(rows.into_iter().map(|(x, s, v)| (x, inner.id(s), v)).collect::<Vec<_>>())
            })?;
            rows.put(out);
        }
        COUNTS => {
            let read = |b: &mut &[u8]| Some((Wanted::read(b)?, Option::read(b)?));
            let (s, corpus) = read(b).ok_or_else(unread)?;
            let corpus = Filters(corpus.map(|f| vec![f]));
            let _ready = corpus.ready(c, false)?;
            let corpus = corpus.parse()?;
            c.parts[0].read().counts(&s.search(), corpus.as_ref().map(|f| &f[0]))?.put(out);
        }
        BEST => {
            let read =
                |b: &mut &[u8]| Some((Wanted::read(b)?, Asked::read(b)?, Counts::read(b)?, usize::read(b)?));
            let (s, scope, counts, take) = read(b).ok_or_else(unread)?;
            let nearest = matches!(s.what, Kind::Nearest(_, p) if !p.exact);
            let found = scope.with(c, nearest, |inner, scope, _| {
                let found = inner.best(&s.search(), scope, &counts, take)?;
                Ok(found.into_iter().map(|(s, x)| (inner.id(s), x)).collect::<Vec<_>>())
            })?;
            found.put(out);
        }
        TALLY => {
            let read =
                |b: &mut &[u8]| Some((Wanted::read(b)?, Asked::read(b)?, Counts::read(b)?, f32::read(b)?));
            let (s, scope, counts, own) = read(b).ok_or_else(unread)?;
            scope.with(c, false, |inner, scope, _| inner.tally(&s.search(), scope, &counts, own))?.put(out);
        }
        FORMULA => {
            let read = |b: &mut &[u8]| {
                Some((Value::read(b)?, Value::read(b)?, Asked::read(b)?, Vec::<Given>::read(b)?))
            };
            let (sent, defaults, scope, scores) = read(b).ok_or_else(unread)?;
            let expr = Expr::parse(&sent)?;
            let found = scope.with(c, false, |inner, scope, at| {
                let scores = crate::parts::pick(&scores, at);
                let found = inner.formula((&expr, &sent), &defaults, scope, &scores);
                let found = found.map(|f| f.into_iter().map(|(s, x)| (inner.id(s), x)).collect::<Vec<_>>());
                Ok(found.map_err(|(i, e)| (at[i], e)))
            })?;
            found.put(out);
        }
        VECTORS => {
            let (ids, name) = <(Vec<PointId>, String)>::read(b).ok_or_else(unread)?;
            each(c, &ids, |inner, slots| Part::vectors(inner, slots, &name)).put(out);
        }
        VALUES => {
            let (ids, path) = <(Vec<PointId>, String)>::read(b).ok_or_else(unread)?;
            let found =
                each(c, &ids, |inner, slots| inner.values(slots, &path).into_iter().map(Some).collect());
            found.into_iter().map(Option::unwrap_or_default).collect::<Vec<Vec<Value>>>().put(out);
        }
        POINTS => {
            let read = |b: &mut &[u8]| Some((Vec::read(b)?, Shape::read(b)?));
            let (ids, shape) = read(b).ok_or_else(unread)?;
            each(c, &ids, |inner, slots| inner.points(slots, &shape)).put(out);
        }
        FACET => {
            let read = |b: &mut &[u8]| Some((String::read(b)?, Option::read(b)?));
            let (path, filter) = read(b).ok_or_else(unread)?;
            let filter = Filters(filter.map(|f| vec![f]));
            let _ready = filter.ready(c, false)?;
            let filter = filter.parse()?;
            let found = c.held().facet(&path, filter.as_ref().map(|f| &f[0]));
            found.into_iter().map(|(text, (v, n))| (text, v, n)).collect::<Vec<_>>().put(out);
        }
        FAILED => {
            let read = |b: &mut &[u8]| {
                Some((PointId::read(b)?, Filters::read(b)?, Vec::<(Value, String)>::read(b)?))
            };
            let (id, filters, sent) = read(b).ok_or_else(unread)?;
            let sent: Vec<Sent> = sent.iter().map(|(v, at)| (v, at.clone())).collect();
            let scope = Asked { filters, without: none, among: Some(vec![id]) };
            let found = scope.with(c, false, |inner, scope, _| match scope.among {
                Some([slot]) => Part::failed(inner, *slot, scope.filters.unwrap_or(&[]), &sent),
                _ => Err(Fault::no_point(id)),
            })?;
            found.put(out);
        }
        ROWS => {
            let (after, most) = <(Option<PointId>, usize)>::read(b).ok_or_else(unread)?;
            let inner = c.parts[0].read();
            // Whoever reads a damaged vector panics. The front has to know why there is no answer.
            let found = catch_unwind(AssertUnwindSafe(|| page(&inner, after, most)));
            let found = found.map_err(|e| match e.downcast::<String>() {
                Ok(why) => ApiError::Outside(*why),
                Err(e) => resume_unwind(e),
            })?;
            found.put(out);
        }
        _ => return Err(unread()),
    }
    Ok(c.parts[0].read().slots())
}

pub(super) fn ids(inner: &Inner, slots: &[u32]) -> Vec<PointId> {
    slots.iter().map(|s| inner.id(*s)).collect()
}

/// Asks about points of which some may be gone meanwhile.
pub(super) fn each<T>(
    c: &Collection,
    ids: &[PointId],
    f: impl FnOnce(&Inner, &[u32]) -> Vec<Option<T>>,
) -> Vec<Option<T>> {
    let inner = c.parts[0].read();
    let slots: Vec<Option<u32>> = ids.iter().map(|id| inner.slot(*id)).collect();
    let mut found = f(&inner, &slots.iter().copied().flatten().collect::<Vec<_>>()).into_iter();
    slots.iter().map(|s| s.and_then(|_| found.next().flatten())).collect()
}

/// A search that came with a question.
pub(super) struct Wanted {
    pub(super) using: String,
    pub(super) what: Kind,
}

pub(super) enum Kind {
    Nearest(Vector, SearchParams),
    Examples(Vec<Vector>, Blend),
    Text(String, f32, f32),
}

impl Wanted {
    pub(super) fn search(&self) -> Search<'_> {
        let what = match &self.what {
            Kind::Nearest(v, p) => What::Nearest(v, *p),
            Kind::Examples(all, blend) => What::Examples(all, blend),
            Kind::Text(words, k, b) => What::Text { words, k: *k, b: *b },
        };
        Search { using: &self.using, what }
    }

    pub(super) fn read(b: &mut &[u8]) -> Option<Wanted> {
        let using = String::read(b)?;
        let what = match u8::read(b)? {
            0 => {
                let v = Vector::read(b)?;
                let (idf, exact, complete, raw_codes) = <(bool, bool, bool, bool)>::read(b)?;
                let (slots, ef, oversampling) = <(usize, Option<usize>, Option<f64>)>::read(b)?;
                Kind::Nearest(v, SearchParams { idf, slots, exact, complete, ef, raw_codes, oversampling })
            }
            1 => Kind::Examples(Vec::read(b)?, Blend::read(b)?),
            2 => {
                let (words, k, b) = Wire::read(b)?;
                Kind::Text(words, k, b)
            }
            _ => return None,
        };
        Some(Wanted { using, what })
    }
}
