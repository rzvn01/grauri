//! Changes of points: what a request asks for, and the way from there into the log and into memory.
use super::*;

pub enum Selector {
    Ids(Vec<PointId>),
    Filter(Filter),
}

impl Selector {
    /// Reads which points a request means: a list of ids or a filter.
    pub fn parse(v: &Value) -> ApiResult<Selector> {
        if let Some(f) = Filter::parse(v.get("filter"))? {
            return Ok(Selector::Filter(f));
        }
        let ids = v["points"].as_array().ok_or_else(|| bad("`points` or `filter` is required"))?;
        Ok(Selector::Ids(ids.iter().map(PointId::parse).collect::<ApiResult<_>>()?))
    }

    /// `ids` are those of the list that belong to this part.
    pub(super) fn slots(&self, ids: &[PointId], inner: &Inner) -> Vec<u32> {
        match self {
            Selector::Ids(_) => {
                let mut seen = HashSet::new();
                ids.iter().filter_map(|i| inner.slot(*i)).filter(|s| seen.insert(*s)).collect()
            }
            Selector::Filter(f) => inner.scan(None, Some(&[f])).collect(),
        }
    }
}

#[derive(PartialEq)]
pub enum Mode {
    Upsert,
    InsertOnly,
    UpdateOnly,
}

pub enum Update {
    Upsert { points: Vec<Point>, mode: Mode, only: Option<Filter> },
    Delete(Selector),
    SetPayload { payload: Map<String, Value>, at: Option<String>, replace: bool, to: Selector },
    DeletePayload(Vec<String>, Selector),
    ClearPayload(Selector),
    SetVectors(Vec<(PointId, Vec<(String, Vector)>)>, Option<Filter>),
    DeleteVectors(Vec<String>, Selector),
}

pub(super) fn merge(into: &mut Map<String, Value>, from: &Map<String, Value>) {
    for (k, v) in from {
        into.insert(k.clone(), v.clone());
    }
}

/// Paths into a payload come from the client.
pub(super) fn check_path(path: &str) -> ApiResult<()> {
    if path.len() > 4096 || path.split('.').count() > 64 {
        return Err(bad("a payload key may have at most 64 parts"));
    }
    Ok(())
}

pub(super) fn set_at(root: &mut Map<String, Value>, path: &str, from: &Map<String, Value>) {
    let mut now = root;
    for part in path.split('.') {
        let next = now.entry(part).or_insert_with(|| json!({}));
        if !next.is_object() {
            *next = json!({});
        }
        now = next.as_object_mut().unwrap();
    }
    merge(now, from);
}

/// These lists are gone through for every point while other changes wait.
pub(super) fn check_number_of_names(names: usize) -> ApiResult<()> {
    if names > 10_000 {
        return Err(bad("at most 10,000 names in one request"));
    }
    Ok(())
}

/// Removes the value at a path like `a.b[].c` from a payload.
pub fn remove_at(root: &mut Map<String, Value>, path: &str) {
    if check_path(path).is_err() {
        return;
    }
    if root.remove(path).is_some() {
        return;
    }
    if let Some((head, rest)) = path.split_once('.') {
        match root.get_mut(head.trim_end_matches("[]")) {
            Some(Value::Object(o)) => remove_at(o, rest),
            Some(Value::Array(a)) if head.ends_with("[]") => {
                a.iter_mut().filter_map(Value::as_object_mut).for_each(|o| remove_at(o, rest))
            }
            _ => {}
        }
    }
}

/// The points of an update that belong to one part.
#[derive(Default)]
pub struct Own {
    pub(super) points: Vec<Point>,
    pub(super) ids: Vec<PointId>,
    pub(super) vectors: Vec<(PointId, Vec<(String, Vector)>)>,
    /// Where the points were in the request, if there are several parts.
    pub(super) at: Vec<usize>,
}

impl Own {
    pub(super) fn is_empty(&self) -> bool {
        self.points.is_empty() && self.ids.is_empty() && self.vectors.is_empty()
    }
}

/// Updates for parts in other cells.
impl Update {
    /// Finds the mistakes that do not depend on what is stored.
    pub(super) fn check(&self, inner: &Inner) -> ApiResult<()> {
        let fits = |vectors: &[(String, Vector)]| inner.prepare(&mut vectors.to_vec());
        let flat = |p: &Map<String, Value>| check_depth(&p.values().collect::<Vec<_>>());
        match self {
            Update::Upsert { points, .. } => {
                points.iter().try_for_each(|p| fits(&p.vectors))?;
                points.iter().try_for_each(|p| flat(&p.payload))
            }
            Update::SetVectors(list, _) => list.iter().try_for_each(|(_, v)| fits(v)),
            Update::SetPayload { payload, at, .. } => {
                at.as_deref().map_or(Ok(()), check_path)?;
                flat(payload)
            }
            Update::DeletePayload(keys, _) => check_number_of_names(keys.len()),
            Update::DeleteVectors(names, _) => {
                check_number_of_names(names.len())?;
                match names.iter().find(|n| !inner.has_vector_name(n)) {
                    Some(n) => Err(bad(format!("Wrong input: Not existing vector name error: {n}"))),
                    None => Ok(()),
                }
            }
            Update::Delete(_) | Update::ClearPayload(_) => Ok(()),
        }
    }

    /// Whether it names its points, instead of choosing them by a filter.
    pub(super) fn names_points(&self) -> bool {
        match self {
            Update::Upsert { .. } | Update::SetVectors(..) => true,
            Update::Delete(to)
            | Update::SetPayload { to, .. }
            | Update::DeletePayload(_, to)
            | Update::ClearPayload(to)
            | Update::DeleteVectors(_, to) => matches!(to, Selector::Ids(_)),
        }
    }

    /// The update for one part, with the points that are its own.
    pub(super) fn put_for(&self, own: &Own, out: &mut Vec<u8>) {
        let filter = |f: &Option<Filter>, out: &mut Vec<u8>| f.as_ref().map(|f| f.sent().clone()).put(out);
        let select = |to: &Selector, out: &mut Vec<u8>| match to {
            Selector::Ids(_) => {
                false.put(out);
                own.ids.put(out);
            }
            Selector::Filter(f) => {
                true.put(out);
                f.sent().put(out);
            }
        };
        match self {
            Update::Upsert { mode, only, .. } => {
                let mode = match mode {
                    Mode::Upsert => 0u8,
                    Mode::InsertOnly => 1,
                    Mode::UpdateOnly => 2,
                };
                (0u8, mode).put(out);
                own.points.len().put(out);
                own.points.iter().for_each(|p| p.put(out));
                filter(only, out);
            }
            Update::Delete(to) => {
                1u8.put(out);
                select(to, out);
            }
            Update::SetPayload { payload, at, replace, to } => {
                2u8.put(out);
                payload.put(out);
                at.put(out);
                replace.put(out);
                select(to, out);
            }
            Update::DeletePayload(keys, to) => {
                3u8.put(out);
                keys.put(out);
                select(to, out);
            }
            Update::ClearPayload(to) => {
                4u8.put(out);
                select(to, out);
            }
            Update::SetVectors(_, only) => {
                5u8.put(out);
                own.vectors.put(out);
                filter(only, out);
            }
            Update::DeleteVectors(names, to) => {
                6u8.put(out);
                names.put(out);
                select(to, out);
            }
        }
    }

    /// Reads a change that came from another cell.
    pub fn read(b: &mut &[u8]) -> Option<Update> {
        let parse = |v: &Value| Filter::parse(Some(v)).ok()?;
        let filter = |b: &mut &[u8]| match Option::<Value>::read(b)? {
            None => Some(None),
            Some(v) => parse(&v).map(Some),
        };
        let select = |b: &mut &[u8]| match bool::read(b)? {
            false => Some(Selector::Ids(Vec::read(b)?)),
            true => parse(&Value::read(b)?).map(Selector::Filter),
        };
        Some(match u8::read(b)? {
            0 => {
                let mode = match u8::read(b)? {
                    0 => Mode::Upsert,
                    1 => Mode::InsertOnly,
                    2 => Mode::UpdateOnly,
                    _ => return None,
                };
                Update::Upsert { points: Vec::read(b)?, mode, only: filter(b)? }
            }
            1 => Update::Delete(select(b)?),
            2 => {
                let (payload, at, replace) = Wire::read(b)?;
                Update::SetPayload { payload, at, replace, to: select(b)? }
            }
            3 => Update::DeletePayload(Vec::read(b)?, select(b)?),
            4 => Update::ClearPayload(select(b)?),
            5 => Update::SetVectors(Vec::read(b)?, filter(b)?),
            6 => Update::DeleteVectors(Vec::read(b)?, select(b)?),
            _ => return None,
        })
    }
}

impl Update {
    /// Whether the result is the same whatever is stored now.
    pub(super) fn is_plain(&self) -> bool {
        matches!(self, Update::Upsert { mode: Mode::Upsert, only: None, .. })
    }

    /// Whether it may be carried out a second time, if nobody knows whether the first time was
    /// stored. Others can have changed the points in between, but the result has to be one that
    /// is possible if it was carried out once, before or after them.
    ///
    /// That holds if the request names its points: the second time does the same to them. With a
    /// filter, the first time can change which points pass, so the two times together can change
    /// points that no single one would have changed.
    pub fn repeats(&self) -> bool {
        match self {
            Update::Upsert { only, .. } | Update::SetVectors(_, only) => only.is_none(),
            Update::Delete(to)
            | Update::SetPayload { to, .. }
            | Update::DeletePayload(_, to)
            | Update::ClearPayload(to)
            | Update::DeleteVectors(_, to) => matches!(to, Selector::Ids(_)),
        }
    }

    /// The same for several that belong together. If one of them depends on what is stored, it
    /// would find what the later ones have left behind.
    pub fn all_repeat(all: &[Update]) -> bool {
        match all {
            [one] => one.repeats(),
            _ => all.iter().all(|u| u.is_plain() || matches!(u, Update::Delete(Selector::Ids(_)))),
        }
    }

    /// Takes the points out of the update and gives them to their parts. What is left says what
    /// to do with them.
    pub fn split(&mut self, parts: usize) -> Vec<Own> {
        fn share<T>(
            list: &mut Vec<T>,
            id: impl Fn(&T) -> PointId,
            put: impl Fn(&mut Own, Vec<T>),
            out: &mut [Own],
        ) {
            let list = std::mem::take(list);
            if let [one] = out {
                return put(one, list);
            }
            let mut lists: Vec<Vec<T>> = out.iter().map(|_| Vec::new()).collect();
            for (i, x) in list.into_iter().enumerate() {
                let part = part_of(id(&x), out.len());
                out[part].at.push(i);
                lists[part].push(x);
            }
            out.iter_mut().zip(lists).for_each(|(own, list)| put(own, list));
        }
        let mut out: Vec<Own> = (0..parts).map(|_| Own::default()).collect();
        match self {
            Update::Upsert { points, .. } => share(points, |p| p.id, |own, l| own.points = l, &mut out),
            Update::SetVectors(list, _) => share(list, |p| p.0, |own, l| own.vectors = l, &mut out),
            Update::Delete(to)
            | Update::SetPayload { to, .. }
            | Update::DeletePayload(_, to)
            | Update::ClearPayload(to)
            | Update::DeleteVectors(_, to) => {
                if let Selector::Ids(ids) = to {
                    share(ids, |id| *id, |own, l| own.ids = l, &mut out);
                }
            }
        }
        out
    }

    /// What this means for the points of one part. An error comes with the place of its point in
    /// the request.
    pub fn changes(&self, own: Own, inner: &Inner) -> Result<Vec<Change>, (usize, ApiError)> {
        let Own { points, ids, vectors, at } = own;
        let place = |i: usize| at.get(i).copied().unwrap_or(i);
        match self {
            Update::Upsert { mode, only, .. } => {
                let mut points = points;
                for (i, p) in points.iter_mut().enumerate() {
                    inner.prepare(&mut p.vectors).map_err(|e| (place(i), e))?;
                }
                let only = only.as_ref().map(|f| vec![f]);
                points.retain(|p| match inner.slot(p.id) {
                    Some(s) => *mode != Mode::InsertOnly && inner.matches(s, only.as_deref()),
                    None => *mode != Mode::UpdateOnly,
                });
                Ok(points.into_iter().map(Change::Put).collect())
            }
            Update::SetVectors(_, only) => {
                let only = only.as_ref().map(|f| vec![f]);
                let mut points: BTreeMap<PointId, Point> = BTreeMap::new();
                for (i, (id, mut vectors)) in vectors.into_iter().enumerate() {
                    inner.prepare(&mut vectors).map_err(|e| (place(i), e))?;
                    let slot = inner.slot(id).ok_or_else(|| {
                        let m = format!("Not found: No point with id {} found", id.json());
                        (place(i), ApiError::NotFound(m))
                    })?;
                    if !inner.matches(slot, only.as_deref()) {
                        continue;
                    }
                    let p = points.entry(id).or_insert_with(|| inner.point(slot));
                    for (n, v) in vectors {
                        p.vectors.retain(|(have, _)| *have != n);
                        p.vectors.push((n, v));
                    }
                }
                Ok(points.into_values().map(Change::Put).collect())
            }
            // Mistakes in these are the same for all parts.
            _ => self.edits(&ids, inner).map_err(|e| (0, e)),
        }
    }

    pub(super) fn edits(&self, ids: &[PointId], inner: &Inner) -> ApiResult<Vec<Change>> {
        let edit = |to: &Selector, f: &dyn Fn(&mut Point)| {
            let edited = to.slots(ids, inner).into_iter().map(|s| {
                let mut p = inner.point(s);
                f(&mut p);
                Change::Payload(p)
            });
            Ok(edited.collect())
        };
        match self {
            Update::Upsert { .. } | Update::SetVectors(..) => Ok(Vec::new()),
            Update::Delete(sel) => {
                Ok(sel.slots(ids, inner).into_iter().map(|s| Change::Delete(inner.id(s))).collect())
            }
            Update::SetPayload { at: Some(path), .. } if check_path(path).is_err() => {
                check_path(path).map(|()| Vec::new())
            }
            Update::SetPayload { payload, at, replace, to } => edit(to, &|p| match at {
                _ if *replace => p.payload = payload.clone(),
                Some(path) => set_at(&mut p.payload, path, payload),
                None => merge(&mut p.payload, payload),
            }),
            Update::DeletePayload(keys, to) => {
                check_number_of_names(keys.len())?;
                edit(to, &|p| keys.iter().for_each(|k| remove_at(&mut p.payload, k)))
            }
            Update::ClearPayload(to) => edit(to, &|p| p.payload.clear()),
            Update::DeleteVectors(names, to) => {
                check_number_of_names(names.len())?;
                if let Some(n) = names.iter().find(|n| !inner.has_vector_name(n)) {
                    return Err(bad(format!("Wrong input: Not existing vector name error: {n}")));
                }
                let edited = to.slots(ids, inner).into_iter().map(|s| {
                    let mut p = inner.point(s);
                    p.vectors.retain(|(n, _)| !names.contains(n));
                    Change::Put(p)
                });
                Ok(edited.collect())
            }
        }
    }
}

impl Db {
    /// Durable first, visible second. Searches are not blocked while syncing, and other changes
    /// of the collection can join the same sync, see `gate`.
    pub fn update(&self, name: &str, update: Update) -> ApiResult<u64> {
        let again = update.repeats();
        self.update_or_ask_again(name, update, again)
    }

    /// If the write fails with standbys and may be repeated (`again`), the error lets the relay
    /// do that at the next leader. Otherwise the client has to look whether it was carried out.
    pub(super) fn update_or_ask_again(&self, name: &str, update: Update, again: bool) -> ApiResult<u64> {
        let c = self.get(name)?;
        match &c.placed {
            Some(placed) => self.update_far(&c, placed, name, update, again),
            None => self.update_here(&c, name, update, again),
        }
    }

    /// A change of a part, sent by the cell that has the collection.
    pub(crate) fn change_part(&self, name: &str, update: Update, again: bool) -> ApiResult<u64> {
        self.update_here(&*self.hidden(name)?, name, update, again)
    }

    /// Sends each part its own points. The parts store them independently of each other, so after
    /// an error some may have them. Mistakes in the request are found before that.
    pub(super) fn update_far(
        &self,
        c: &Collection,
        placed: &Placed,
        name: &str,
        mut update: Update,
        again: bool,
    ) -> ApiResult<u64> {
        update.check(&c.parts[0].read())?;
        // Later, this server may lead again, but others can have moved the parts meanwhile.
        let led = self.front_term()?.1;
        // A move waits for all changes that have begun, and the others wait for it.
        let _moves = placed.enter()?;
        if c.gate.is_closed() {
            return Err(ApiError::NotFound(format!("Not found: Collection `{name}` doesn't exist!")));
        }
        if !self.collections.read().values().any(|x| std::ptr::eq(&**x, c)) {
            return Err(ApiError::Standby);
        }
        if let Update::SetVectors(list, _) = &update {
            let ids: Vec<PointId> = list.iter().map(|p| p.0).collect();
            let find = || Ok(c.read().find(&ids).iter().position(Option::is_none));
            let missing = crate::limits::run_for(crate::limits::USUAL, find).0;
            // Without memory to look for them, this is like new data that does not fit.
            let missing = missing.map_err(|e| match (e, memory::short(0)) {
                (ApiError::BadRequest(_), Some((used, limit))) => Error::Memory(used, limit).into(),
                (e, _) => e,
            })?;
            if let Some(i) = missing {
                let m = format!("Not found: No point with id {} found", ids[i].json());
                return Err(ApiError::NotFound(m));
            }
        }
        let own = update.split(placed.count());
        let asked: Vec<usize> =
            (0..own.len()).filter(|i| !update.names_points() || !own[*i].is_empty()).collect();
        let cells = placed.link(self.cells.get())?;
        let on = self.hold.read();
        let one = |n: usize| {
            let i = asked[n];
            cells.change_in(led, placed.cell(i), &placed.name(i), (far::CHANGE, again), &|q| {
                update.put_for(&own[i], q);
                again.put(q);
            })
        };
        let done = crate::limits::beside(asked.len(), one);
        drop(on);
        let some = done.iter().any(Result::is_ok);
        // If a part says that nothing was tried, others can still have done something.
        let nothing = done.iter().all(|d| matches!(d, Err(ApiError::Standby)));
        done.into_iter().collect::<ApiResult<()>>().map_err(|e| match e {
            ApiError::Outside(m) if some => {
                ApiError::Outside(format!("{m}. Other parts of the collection have stored their points"))
            }
            // The relay would send all of it again.
            ApiError::Standby if !nothing && !again => ApiError::Outside(
                "the leader changed. Some parts of the collection have stored their points, others not"
                    .into(),
            ),
            e => e,
        })?;
        Ok(c.operations.fetch_add(1, Ordering::Relaxed))
    }

    pub(super) fn update_here(
        &self,
        c: &Collection,
        name: &str,
        update: Update,
        again: bool,
    ) -> ApiResult<u64> {
        // These make points smaller, so they are welcome when memory is short.
        let grows = !matches!(
            update,
            Update::DeletePayload(..) | Update::ClearPayload(_) | Update::DeleteVectors(..)
        );
        let kind = Kind { plain: update.is_plain(), grows, again };
        self.carry_out(c, name, kind, || {
            let changes = c.held().changes(update)?;
            for x in changes.iter().flatten() {
                if let Change::Put(p) | Change::Payload(p) | Change::Follow(p) = x {
                    check_depth(&p.payload.values().collect::<Vec<_>>())?;
                }
            }
            Ok(changes)
        })
    }

    /// Stores points of a part that comes from another cell, exactly as they are there.
    pub(crate) fn fill_part(&self, name: &str, points: Vec<Point>) -> ApiResult<()> {
        let c = self.hidden(name)?;
        let kind = Kind { plain: true, grows: true, again: true };
        self.carry_out(&c, name, kind, || {
            let inner = c.parts[0].read();
            points.iter().try_for_each(|p| inner.check_point(p))?;
            Ok(vec![points.into_iter().map(Change::Put).collect()])
        })?;
        Ok(())
    }

    /// `changes` works out what to do, for each part its own, while no other change can begin.
    pub(super) fn carry_out(
        &self,
        c: &Collection,
        name: &str,
        Kind { plain, grows, again }: Kind,
        changes: impl FnOnce() -> ApiResult<Vec<Vec<Change>>>,
    ) -> ApiResult<u64> {
        let entry = match c.share {
            0 => self.enter(c, name)?,
            _ => match c.gate.enter_within(SHORTLY) {
                None => return Err(ApiError::Outside(far::OCCUPIED.into())),
                Some(_) if c.gate.is_closed() => {
                    return Err(ApiError::NotFound(format!("Not found: Collection `{name}` doesn't exist!")))
                }
                Some(entry) => entry,
            },
        };
        if !plain {
            // It would be worked out from points that others are about to replace.
            entry.settle();
        }
        let changes = changes()?;
        let number = || c.operations.fetch_add(1, Ordering::Relaxed);
        if changes.iter().all(|own| own.is_empty()) {
            return Ok(number());
        }
        let ops = changes.iter().flatten().map(|x| match x {
            Change::Put(p) | Change::Payload(p) | Change::Follow(p) => {
                Op::Put(point_key(c.number, p.id), c.encode(p))
            }
            Change::Delete(id) => Op::Delete(point_key(c.number, *id)),
        });
        let ops: Vec<Op> = ops.collect();
        if grows && ops.iter().any(|op| matches!(op, Op::Put(..))) && memory::short(0).is_some() {
            // Points that were deleted before may make enough room.
            let _hold = c.gate.hold();
            c.compact(true, false);
        }
        let sent = self.hand_over(ops, grows.then_some(0), &|| entry.settle())?;
        // The numbers follow the log.
        let number = number();
        let ticket = entry.leave();
        crash_point("handed-over");
        let written = sent.pending.wait();
        crash_point("written-before-visible");
        let Kept { _engine, _change, memory } = sent.kept;
        let change = written.is_ok().then_some(Durable { changes, _memory: memory });
        // After a failure as well: the ones behind it wait for this one.
        ticket.finish(change, |ready| {
            c.show(ready);
            c.compact(memory::short(0).is_some(), false);
        });
        written.map_err(|e| match e {
            Error::Io(why) if again && self.ha.is_some() => Error::Stopped(why),
            e => e,
        })?;
        crash_point("visible-before-answer");
        Ok(number)
    }

    /// Carries out several updates, one after the other.
    pub fn update_all(&self, name: &str, all: Vec<Update>) -> ApiResult<Vec<u64>> {
        let (again, total) = (Update::all_repeat(&all), all.len());
        let mut done = Vec::new();
        for update in all {
            let one = self.update_or_ask_again(name, update, again);
            done.push(one.map_err(|e| match e {
                // The relay would begin with the first one again.
                ApiError::Standby | ApiError::Storage(Error::Fenced | Error::Stopped(_))
                    if !again && !done.is_empty() && self.ha.is_some() =>
                {
                    let n = done.len();
                    let why = format!("the leader changed after {n} of {total} operations were carried out");
                    ApiError::Storage(Error::Io(why))
                }
                e => e,
            })?);
        }
        Ok(done)
    }

    /// The own name. An alias can point to another collection from one moment to the next.
    pub(super) fn name_of(&self, c: &Arc<Collection>) -> ApiResult<String> {
        let all = self.collections.read();
        let own = all.iter().find(|(_, x)| Arc::ptr_eq(x, c)).map(|(n, _)| n.clone());
        own.ok_or_else(|| ApiError::NotFound("Not found: the collection was just replaced".into()))
    }

    /// The right to hand over the next change of points.
    pub(super) fn enter<'a>(&self, c: &'a Collection, name: &str) -> ApiResult<Entry<'a, Durable>> {
        let entry = c.gate.enter();
        if c.gate.is_closed() {
            return Err(ApiError::NotFound(format!("Not found: Collection `{name}` doesn't exist!")));
        }
        Ok(entry)
    }

    /// The collection for one change alone. All changes before are visible.
    pub(super) fn lock<'a>(&self, c: &'a Collection, name: &str) -> ApiResult<Quiet<'a, Durable>> {
        Ok(self.enter(c, name)?.quiet())
    }
}
