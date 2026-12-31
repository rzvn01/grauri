//! Rules that show only some points of a collection to a key, a user or a token.
//!
//! A rule is a filter for one collection. While a request of such a key runs, its thread has
//! a view: `Db::get` notes for every collection it hands out which rule applies, and the
//! readers of `Inner` leave out all other points. A collection that was reached in another
//! way shows nothing at all. So code that reads points needs no check of its own.
use crate::collection::Inner;
use crate::db::{Collection, Db};
use crate::filter::Filter;
use crate::index::Mask;
use crate::types::{ApiError, ApiResult};
use serde_json::{json, Map, Value};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::rc::Rc;
use std::sync::{Arc, LazyLock};

/// Rules as they are stored: a filter for each collection.
pub type Documents = BTreeMap<String, Value>;

/// The claim of a token with such rules.
pub const CLAIM: &str = "grauri_documents";

/// Rules are read again for every request.
const LONGEST: usize = 64 << 10;
const LEVELS: usize = 8;

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

// ---------- what a rule may be ----------

/// Filters of requests ignore some mistakes, and an empty one matches everything. In a rule,
/// both would show points that nobody meant to show.
fn strict(v: &Value, level: usize) -> Result<(), String> {
    let object = |v: &Value, what: &str| v.as_object().cloned().ok_or(format!("{what} must be an object"));
    let only = |o: &Map<String, Value>, known: &[&str], what: &str| match o
        .keys()
        .find(|k| !known.contains(&k.as_str()))
    {
        Some(k) => Err(format!("`{k}` is not supported in {what} of a rule")),
        None => Ok(()),
    };
    let key = |v: &Value| match v["key"].as_str() {
        Some(k) if !k.is_empty() => Ok(()),
        _ => Err("a condition needs a `key`".to_string()),
    };
    if level > LEVELS {
        return Err(format!("a rule may have at most {LEVELS} levels"));
    }
    let o = object(v, "a rule")?;
    only(&o, &["must", "should", "must_not"], "a filter")?;
    if o.is_empty() {
        return Err("an empty filter would show everything".into());
    }
    for (kind, list) in &o {
        let list = list.as_array().filter(|l| !l.is_empty());
        let list = list.ok_or(format!("`{kind}` must be a list with at least one condition"))?;
        for c in list {
            let o = object(c, "a condition")?;
            let single = |what: &str| only(&o, &[what], "a condition").map(|()| &o[what]);
            if o.contains_key("is_empty") || o.contains_key("is_null") {
                let x = single(if o.contains_key("is_empty") { "is_empty" } else { "is_null" })?;
                only(&object(x, "the condition")?, &["key"], "a condition")?;
                key(x)?;
            } else if o.contains_key("has_id") {
                single("has_id")?.as_array().ok_or("`has_id` must be a list")?;
            } else if o.contains_key("nested") {
                let x = single("nested")?;
                only(&object(x, "`nested`")?, &["key", "filter"], "`nested`")?;
                key(x)?;
                strict(&x["filter"], level + 1)?;
            } else if o.contains_key("key") {
                key(c)?;
                only(&o, &["key", "match", "range"], "a condition")?;
                let x = o.get("match").or(o.get("range")).filter(|_| o.len() == 2);
                let x = object(x.ok_or("a condition needs either `match` or `range`")?, "the condition")?;
                let simple = |v: &Value| v.is_string() || v.is_i64() || v.is_u64() || v.is_boolean();
                if o.contains_key("range") {
                    only(&x, &["gt", "gte", "lt", "lte"], "`range`")?;
                    if x.is_empty() || !x.values().all(|v| v.is_number() || v.is_string()) {
                        return Err("`range` needs a number or a date".into());
                    }
                    continue;
                }
                let fine = x.len() == 1
                    && x.iter().all(|(k, v)| match k.as_str() {
                        "value" => simple(v),
                        "any" => v.as_array().is_some_and(|l| l.iter().all(simple)),
                        "except" => v.as_array().is_some_and(|l| !l.is_empty() && l.iter().all(simple)),
                        _ => false,
                    });
                if !fine {
                    let kinds = "`value`, `any` or `except` with texts, whole numbers, true or false";
                    return Err(format!("`match` in a rule needs one of {kinds}"));
                }
            } else {
                strict(c, level + 1)?;
            }
        }
    }
    Ok(())
}

fn parse(v: &Value) -> ApiResult<Arc<Filter>> {
    strict(v, 1).map_err(bad)?;
    if v.to_string().len() > LONGEST {
        return Err(bad(format!("a rule may have at most {LONGEST} bytes")));
    }
    Filter::parse(Some(v))?.map(Arc::new).ok_or_else(|| bad("a rule must be a filter"))
}

/// The rules of one key, and its other collections.
#[derive(Debug)]
pub struct Rules {
    rules: BTreeMap<String, Arc<Filter>>,
    open: BTreeSet<String>,
}

impl Rules {
    /// None if anything is not understood, or a collection is both limited and open.
    pub fn new(documents: &Documents, open: BTreeSet<String>) -> Option<Rules> {
        let one = |(name, v): (&String, &Value)| Some((name.clone(), parse(v).ok()?));
        let rules: BTreeMap<_, _> = documents.iter().map(one).collect::<Option<_>>()?;
        rules.keys().all(|n| !open.contains(n)).then_some(Rules { rules, open })
    }

    /// The rules for a collection that is asked for by this name. An alias does not lead
    /// around the rule for the collection itself.
    fn of(&self, db: &Db, name: &str, c: Option<&Arc<Collection>>) -> Vec<Arc<Filter>> {
        let same = |n: &str| c.is_some_and(|c| db.find(n).is_ok_and(|other| Arc::ptr_eq(&other, c)));
        self.rules.iter().filter(|(n, _)| *n == name || same(n)).map(|(_, f)| f.clone()).collect()
    }

    /// Checks a request before anything is done for it.
    pub fn allow(&self, db: &Db, method: &str, path: &[&str]) -> ApiResult<()> {
        let limited = match path {
            ["collections", c, ..] => !self.of(db, c, db.find(c).ok().as_ref()).is_empty(),
            _ => false,
        };
        match decision(method, path) {
            Decision::Open | Decision::Filtered => Ok(()),
            Decision::Unlimited if !limited => Ok(()),
            _ => Err(ApiError::Forbidden(
                "this key only reads some of the points, and this request cannot be limited to them".into(),
            )),
        }
    }
}

// ---------- limits of accounts ----------

/// The collections and rules that a request by an administrator asks for. Limited
/// collections are only named with their rule: older versions then give no access to them.
pub fn change(
    ask: &Value,
    listed: Option<Option<Vec<String>>>,
    old: (&Option<Vec<String>>, &Documents),
) -> ApiResult<(Option<Vec<String>>, Documents)> {
    let given = match &ask["documents"] {
        Value::Null => None,
        Value::Object(o) => Some(o.iter().map(|(k, v)| (k.clone(), v.clone())).collect::<Documents>()),
        _ => return Err(bad("`documents` must have a filter for each limited collection")),
    };
    if listed.is_none() && given.is_none() {
        return Ok((old.0.clone(), old.1.clone()));
    }
    let names = listed.unwrap_or_else(|| all(old.0, old.1));
    // A client that does not know rules must not remove them by accident.
    let mut rules = given.clone().unwrap_or_else(|| old.1.clone());
    let Some(names) = names else {
        return match rules.is_empty() {
            true => Ok((None, rules)),
            false => Err(bad("with `documents`, name every allowed collection in `collections`")),
        };
    };
    if given.is_none() {
        rules.retain(|n, _| names.contains(n));
    }
    for (name, v) in &rules {
        if !names.contains(name) {
            return Err(bad(format!("`documents` names `{name}`, which is not in `collections`")));
        }
        parse(v).map_err(|e| match e {
            ApiError::BadRequest(m) => bad(format!("the rule for `{name}`: {m}")),
            e => e,
        })?;
    }
    Ok((Some(names.into_iter().filter(|n| !rules.contains_key(n)).collect()), rules))
}

/// All collections of an account, with and without a rule.
pub fn all(open: &Option<Vec<String>>, documents: &Documents) -> Option<Vec<String>> {
    let mut names: Vec<String> = open.as_ref()?.iter().chain(documents.keys()).cloned().collect();
    names.sort();
    Some(names)
}

// ---------- the view of a request ----------

struct View {
    rules: Arc<Rules>,
    /// Collections of this request, and what they show.
    seen: Vec<(Arc<Collection>, Vec<Arc<Filter>>)>,
    /// The same collections, as their indexes describe them.
    listed: Vec<Listed>,
}

struct Listed {
    inner: *const Inner,
    generation: u64,
    /// Slots that pass the rule by the index, if it knows that exactly.
    mask: Option<Mask>,
    /// Visible points for the statistics of words.
    corpus: Option<Rc<HashSet<u32>>>,
}

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static VIEW: RefCell<Option<View>> = const { RefCell::new(None) };
}

static NOTHING: LazyLock<Arc<Filter>> =
    LazyLock::new(|| Arc::new(Filter::parse_condition(&json!({"has_id": []})).expect("a valid filter")));

/// Ends the view, also when the request is stopped. The one before it is there again.
pub struct Guard(Option<View>);

impl Drop for Guard {
    fn drop(&mut self) {
        ACTIVE.set(self.0.is_some());
        VIEW.set(self.0.take());
    }
}

/// From now on, this thread sees only what the rules show.
pub fn enter(rules: Arc<Rules>) -> Guard {
    let before = VIEW.replace(Some(View { rules, seen: Vec::new(), listed: Vec::new() }));
    ACTIVE.set(true);
    Guard(before)
}

/// The same in another cell, for the one collection that a question is about. Without filters,
/// everything is seen.
pub fn enter_for(c: &Arc<Collection>, filters: Vec<Arc<Filter>>) -> Guard {
    let rules = Arc::new(Rules { rules: BTreeMap::new(), open: BTreeSet::new() });
    let limited = !filters.is_empty();
    let view = View { rules, seen: vec![(c.clone(), filters)], listed: Vec::new() };
    let before = VIEW.replace(limited.then_some(view));
    ACTIVE.set(limited);
    Guard(before)
}

/// What limits this request in a collection, for its parts in other cells.
pub fn sent(inner: &Inner) -> Vec<serde_json::Value> {
    if !active() {
        return Vec::new();
    }
    with(inner, |rules| rules.iter().map(|r| r.sent().clone()).collect())
}

/// Whether this thread answers a limited request.
#[inline]
pub fn active() -> bool {
    ACTIVE.get()
}

/// Called for every collection that is handed out.
pub fn note(db: &Db, name: &str, c: &Arc<Collection>) -> ApiResult<()> {
    if !active() {
        return Ok(());
    }
    VIEW.with_borrow_mut(|view| {
        let refused = || ApiError::Forbidden(format!("this key does not allow access to `{name}`"));
        let view = view.as_mut().ok_or_else(refused)?;
        let rules = view.rules.of(db, name, Some(c));
        if rules.is_empty() && !view.rules.open.contains(name) {
            return Err(refused());
        }
        match view.seen.iter_mut().find(|(x, _)| Arc::ptr_eq(x, c)) {
            // An alias that moves meanwhile takes no rule away.
            Some((_, old)) => {
                let new = rules.into_iter().filter(|r| !old.iter().any(|o| Arc::ptr_eq(o, r)));
                let new: Vec<_> = new.collect();
                old.extend(new);
            }
            None => view.seen.push((c.clone(), rules)),
        }
        Ok(())
    })
}

/// Calls `f` with the rules for these points.
fn with<T>(inner: &Inner, f: impl FnOnce(&[Arc<Filter>]) -> T) -> T {
    VIEW.with_borrow(|view| {
        // One range of addresses holds all parts of a collection.
        let has = |c: &Collection| {
            let all = c.parts.as_ptr_range();
            (all.start as usize..all.end as usize).contains(&(inner as *const Inner as usize))
        };
        let seen = view.as_ref().and_then(|v| v.seen.iter().find(|(c, _)| has(c)));
        match seen {
            Some((_, rules)) => f(rules),
            None => f(std::slice::from_ref(&NOTHING)),
        }
    })
}

/// Whether the request may know about this point.
#[inline]
pub fn shows(inner: &Inner, slot: u32) -> bool {
    !active() || with(inner, |rules| rules.iter().all(|r| inner.fits(slot, &[r])))
}

/// The same from the index where possible, because reading payloads is slow. Only to choose
/// candidates: what is returned must pass `shows`.
#[inline]
pub fn may_show(inner: &Inner, slot: u32) -> bool {
    if !active() {
        return true;
    }
    let quick = VIEW.with_borrow(|v| {
        let known = v.as_ref()?.listed.iter().find(|l| l.is(inner))?;
        inner.listed(slot, known.mask.as_ref()?)
    });
    quick.unwrap_or_else(|| shows(inner, slot))
}

impl Listed {
    fn is(&self, inner: &Inner) -> bool {
        std::ptr::eq(self.inner, inner) && self.generation == inner.generation
    }
}

/// Reads the indexes for `may_show`.
pub fn prepare(inner: &Inner) {
    let known = || VIEW.with_borrow(|v| v.as_ref().is_some_and(|v| v.listed.iter().any(|l| l.is(inner))));
    if !active() || known() {
        return;
    }
    let mask = with(inner, |rules| match rules {
        [one] => inner.mask(one),
        _ => None,
    });
    let new = Listed { inner, generation: inner.generation, mask, corpus: None };
    VIEW.with_borrow_mut(|v| {
        if let Some(v) = v {
            v.listed.push(new);
        }
    });
}

/// What `prepare` found counts only as long as the collection is held.
pub fn forget() {
    VIEW.with_borrow_mut(|v| v.iter_mut().for_each(|v| v.listed.clear()));
}

/// Narrows down with the rule as well. Rules are checked for every point anyway.
pub fn also<T>(inner: &Inner, f: &[&Filter], then: impl FnOnce(&[&Filter]) -> T) -> T {
    if !active() {
        return then(f);
    }
    with(inner, |rules| then(&rules.iter().map(|r| &**r).chain(f.iter().copied()).collect::<Vec<_>>()))
}

/// The points that count for the statistics of words. Those of all points would tell how
/// often a word is in the hidden ones.
pub fn corpus(inner: &Inner) -> Option<Rc<HashSet<u32>>> {
    if !active() {
        return None;
    }
    prepare(inner);
    let known =
        VIEW.with_borrow(|v| v.as_ref()?.listed.iter().find(|l| l.is(inner)).and_then(|l| l.corpus.clone()));
    if known.is_some() {
        return known;
    }
    let made = Rc::new(inner.visible().collect::<HashSet<u32>>());
    VIEW.with_borrow_mut(|v| {
        let all = v.iter_mut().flat_map(|v| &mut v.listed).filter(|l| l.is(inner));
        all.for_each(|l| l.corpus = Some(made.clone()));
    });
    Some(made)
}

// ---------- requests ----------

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Decision {
    /// The answer has nothing from points.
    Open,
    /// The view leaves out hidden points, and what is computed from them.
    Filtered,
    /// Cannot be limited, so only for collections without a rule.
    Unlimited,
    /// Not for keys with rules.
    Never,
}
use Decision::*;

/// Every route of the REST interface; gRPC uses the same ones. A route that is missing here is
/// refused, and a test fails.
const ROUTES: &[(&str, &str, Decision)] = &[
    ("GET", "users", Never),
    ("POST", "users", Never),
    ("GET", "keys", Never),
    ("POST", "keys", Never),
    ("PATCH", "keys/*", Never),
    ("DELETE", "keys/*", Never),
    ("GET", "collections", Open),
    // Without memory and disk, see `trim`.
    ("GET", "info", Open),
    ("GET", "aliases", Open),
    ("POST", "collections/aliases", Never),
    ("GET", "collections/*", Filtered),
    ("PUT", "collections/*", Never),
    ("PATCH", "collections/*", Never),
    ("DELETE", "collections/*", Never),
    // Its numbers of points are of all.
    ("GET", "collections/*/cluster", Unlimited),
    ("POST", "collections/*/cluster", Never),
    ("GET", "collections/*/exists", Open),
    ("GET", "collections/*/aliases", Open),
    ("PUT", "collections/*/vectors/*", Unlimited),
    ("DELETE", "collections/*/vectors/*", Unlimited),
    ("PUT", "collections/*/index", Unlimited),
    ("DELETE", "collections/*/index/*", Unlimited),
    // Changes: their answers and conditions would tell whether a hidden point exists.
    ("PUT", "collections/*/points", Unlimited),
    ("POST", "collections/*/points/delete", Unlimited),
    ("POST", "collections/*/points/payload", Unlimited),
    ("PUT", "collections/*/points/payload", Unlimited),
    ("POST", "collections/*/points/payload/delete", Unlimited),
    ("POST", "collections/*/points/payload/clear", Unlimited),
    ("PUT", "collections/*/points/vectors", Unlimited),
    ("POST", "collections/*/points/vectors/delete", Unlimited),
    ("POST", "collections/*/points/batch", Unlimited),
    ("GET", "collections/*/points/*", Filtered),
    ("POST", "collections/*/points", Filtered),
    ("POST", "collections/*/points/scroll", Filtered),
    ("POST", "collections/*/points/count", Filtered),
    ("POST", "collections/*/facet", Filtered),
    ("POST", "collections/*/points/query", Filtered),
    ("POST", "collections/*/points/explain", Filtered),
    ("POST", "collections/*/points/query/batch", Filtered),
    ("POST", "collections/*/points/query/groups", Filtered),
    ("POST", "collections/*/points/search/matrix/pairs", Filtered),
    ("POST", "collections/*/points/search/matrix/offsets", Filtered),
    ("POST", "collections/*/points/search", Filtered),
    ("POST", "collections/*/points/search/batch", Filtered),
    ("POST", "collections/*/points/search/groups", Filtered),
    ("POST", "collections/*/points/recommend", Filtered),
    ("POST", "collections/*/points/recommend/batch", Filtered),
    ("POST", "collections/*/points/recommend/groups", Filtered),
    ("POST", "collections/*/points/discover", Filtered),
    ("POST", "collections/*/points/discover/batch", Filtered),
    // What a single node says about its cluster, itself and its problems.
    ("GET", "cluster", Open),
    ("GET", "telemetry", Open),
    ("GET", "issues", Open),
    ("GET", "backups", Never),
    ("POST", "backups", Never),
    ("POST", "backups/check", Never),
    ("GET", "backups/running", Never),
    ("POST", "backups/restore", Never),
    ("POST", "backups/restore/preview", Never),
    ("GET", "snapshots", Never),
    ("GET", "deleted/snapshots", Never),
    ("POST", "snapshots", Never),
    ("DELETE", "snapshots/*", Never),
    ("PUT", "snapshots/recover", Never),
    // Names and sizes of the files tell about all points.
    ("GET", "collections/*/snapshots", Unlimited),
    ("POST", "collections/*/snapshots", Unlimited),
    ("DELETE", "collections/*/snapshots/*", Unlimited),
    ("PUT", "collections/*/snapshots/recover", Never),
    // These three are answered in bin/grauri, because they send files or text.
    ("GET", "collections/*/snapshots/*", Unlimited),
    ("POST", "collections/*/snapshots/upload", Never),
    ("GET", "metrics", Never),
];

/// What a limited key may do with this kind of request. If several fit, the strictest counts.
pub fn decision(method: &str, path: &[&str]) -> Decision {
    let fits = |pattern: &str| {
        let parts: Vec<&str> = pattern.split('/').collect();
        parts.len() == path.len() && parts.iter().zip(path).all(|(p, x)| *p == "*" || p == x)
    };
    // Several can fit, as with a collection named `aliases`. The strictest counts.
    let all = ROUTES.iter().filter(|(m, p, _)| *m == method && fits(p)).map(|r| r.2);
    all.max_by_key(|d| *d as u8).unwrap_or(Never)
}

/// Takes away what tells about the size of all data.
pub fn trim(path: &[&str], answer: &mut Value) {
    if let (["info"], Some(o)) = (path, answer.as_object_mut()) {
        o.retain(|k, _| !["memory", "disk"].contains(&k.as_str()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The routes that a `match` in this source has, as `METHOD a/*/b`.
    fn routes(source: &str) -> BTreeSet<String> {
        let source = source.split("#[cfg(test)]").next().unwrap();
        let mut out = BTreeSet::new();
        for (at, _) in source.match_indices("(\"") {
            let Some((method, rest)) = source[at + 2..].split_once("\", [") else { continue };
            if !["GET", "PUT", "POST", "PATCH", "DELETE"].contains(&method) {
                continue;
            }
            // Up to the bracket that closes the path.
            let (path, _) = rest.split_once("]) =>").expect("a route ends with `]) =>`");
            assert!(!path.contains("=>"), "{path}");
            let mut all = vec![Vec::new()];
            for part in path.split(", ") {
                let names: Vec<String> = match part.split_once('@').map_or(part, |x| x.1) {
                    p if p.contains('"') => p.split('"').skip(1).step_by(2).map(String::from).collect(),
                    _ => vec!["*".into()],
                };
                all = all
                    .iter()
                    .flat_map(|a| names.iter().map(move |n| [&a[..], std::slice::from_ref(n)].concat()))
                    .collect();
            }
            out.extend(all.into_iter().map(|p| format!("{method} {}", p.join("/"))));
        }
        out
    }

    #[test]
    fn every_route_has_a_decision() {
        let found = routes(include_str!("api.rs"));
        assert!(found.len() > 50, "{found:?}");
        let known: BTreeSet<String> = ROUTES.iter().map(|(m, p, _)| format!("{m} {p}")).collect();
        assert_eq!(known.len(), ROUTES.len(), "a route is listed twice");
        let missing: Vec<_> = found.difference(&known).collect();
        assert!(missing.is_empty(), "decide in ROUTES whether a rule for documents covers {missing:?}");
        let main = ["GET collections/*/snapshots/*", "POST collections/*/snapshots/upload", "GET metrics"];
        let gone: Vec<_> = known.difference(&found).filter(|r| !main.contains(&r.as_str())).collect();
        assert!(gone.is_empty(), "these routes do not exist: {gone:?}");
    }

    /// The other ways to answer: files in bin/grauri, and gRPC, which must use the routes.
    #[test]
    fn nothing_else_reads_collections() {
        let grpc = include_str!("grpc.rs");
        assert_eq!(grpc.matches("api::handle(").count(), 1);
        assert!(!grpc.contains("db.get(") && !grpc.contains(".parts["));
        let main = [
            include_str!("bin/grauri/main.rs"),
            include_str!("bin/grauri/files.rs"),
            include_str!("bin/grauri/metrics.rs"),
            include_str!("bin/grauri/serve.rs"),
            include_str!("bin/grauri/signin.rs"),
        ]
        .concat();
        assert_eq!(main.matches("db.get(").count(), 1, "only the metrics read collections there");
        assert_eq!(main.matches("api::handle(").count(), 1);
    }

    #[test]
    fn unknown_requests_are_refused() {
        for (m, p) in [
            ("POST", &["collections", "a", "points", "other"][..]),
            ("POST", &["collections", "a", "points", "query", "new"]),
            ("GET", &["collections", "a", "new"]),
            ("HEAD", &["collections", "a", "points", "1"]),
            ("GET", &["new"]),
            ("", &[]),
        ] {
            assert_eq!(decision(m, p), Never, "{m} {p:?}");
        }
        assert_eq!(decision("POST", &["collections", "a", "points", "query"]), Filtered);
    }

    #[test]
    fn rules_that_are_not_understood_are_refused() {
        let one = |c: Value| json!({"must": [c]});
        for wrong in [
            json!(null),
            json!([]),
            json!("hr"),
            json!({}),
            json!({"must": null}),
            json!({"must": []}),
            json!({"should": []}),
            json!({"must": {"key": "a", "match": {"value": 1}}}),
            json!({"must": [{"key": "a", "match": {"value": 1}}], "should": []}),
            json!({"must": [{"key": "a", "match": {"value": 1}}], "filter": {}}),
            json!({"min_should": {"conditions": [], "min_count": 0}}),
            json!({"key": "a", "match": {"value": 1}}),
            one(json!({})),
            one(json!({"must": []})),
            one(json!({"key": "a"})),
            one(json!({"key": "", "match": {"value": 1}})),
            one(json!({"key": 1, "match": {"value": 1}})),
            one(json!({"key": "a", "match": {}})),
            one(json!({"key": "a", "match": {"value": null}})),
            one(json!({"key": "a", "match": {"value": [1]}})),
            one(json!({"key": "a", "match": {"any": "hr"}})),
            one(json!({"key": "a", "match": {"any": [null]}})),
            one(json!({"key": "a", "match": {"any": ["x"], "value": "y"}})),
            one(json!({"key": "a", "match": {"except": []}})),
            one(json!({"key": "a", "match": {"text": "x"}})),
            one(json!({"key": "a", "match": {"value": 1}, "range": {"gt": 1}})),
            one(json!({"key": "a", "match": {"value": 1}, "extra": null})),
            one(json!({"key": "a", "range": {}})),
            one(json!({"key": "a", "range": {"gte": null}})),
            one(json!({"key": "a", "range": {"at_least": 1}})),
            one(json!({"key": "a", "range": {"gte": "no date"}})),
            one(json!({"key": "a", "values_count": {"gt": 0}})),
            one(json!({"has_vector": ""})),
            one(json!({"has_id": 1})),
            one(json!({"has_id": ["x"]})),
            one(json!({"is_null": true})),
            one(json!({"is_empty": {"key": "a"}, "key": "b"})),
            one(json!({"nested": {"key": "a", "filter": {}}})),
            one(json!({"nested": {"key": "a"}})),
        ] {
            assert!(parse(&wrong).is_err(), "{wrong}");
        }
        let mut deep = one(json!({"key": "a", "match": {"value": 1}}));
        for _ in 0..LEVELS {
            deep = one(deep);
        }
        assert!(parse(&deep).is_err());
        for fine in [
            one(json!({"key": "groups", "match": {"any": ["hr", "all"]}})),
            one(json!({"key": "groups", "match": {"any": []}})),
            one(json!({"key": "level", "range": {"lte": 3}})),
            one(json!({"key": "day", "range": {"gte": "2026-01-01"}})),
            json!({"should": [{"is_empty": {"key": "a"}}, {"must_not": [{"key": "a", "match": {"value": true}}]}]}),
            one(
                json!({"nested": {"key": "a", "filter": {"must": [{"key": "b", "match": {"except": [1]}}]}}}),
            ),
            one(json!({"has_id": [1, "6f9619ff-8b86-d011-b42d-00c04fc964ff"]})),
        ] {
            assert!(parse(&fine).is_ok(), "{fine}");
        }
    }

    #[test]
    fn changes_never_open_a_limited_collection_by_accident() {
        let rule = json!({"must": [{"key": "g", "match": {"value": "x"}}]});
        let old = (Some(vec!["b".to_string()]), Documents::from([("a".into(), rule.clone())]));
        let ask = |ask: Value, names: Option<Option<&[&str]>>| {
            let names = names.map(|n| n.map(|n| n.iter().map(|n| n.to_string()).collect()));
            change(&ask, names, (&old.0, &old.1))
        };
        assert_eq!(ask(json!({}), None).unwrap(), old);
        // As a client that knows no rules sends it.
        assert_eq!(ask(json!({}), Some(Some(&["a", "b"]))).unwrap(), old);
        assert_eq!(ask(json!({}), Some(Some(&["b"]))).unwrap().1.len(), 0);
        assert!(ask(json!({}), Some(None)).is_err());
        assert!(ask(json!({"documents": {"c": rule}}), None).is_err());
        assert!(ask(json!({"documents": {"a": {}}}), None).is_err());
        assert!(ask(json!({"documents": []}), None).is_err());
        let (open, rules) = ask(json!({"documents": {"b": rule}}), None).unwrap();
        assert_eq!((open.unwrap(), rules.len()), (vec!["a".to_string()], 1));
        let (open, rules) = ask(json!({"documents": {}}), None).unwrap();
        assert_eq!((open.unwrap().len(), rules.len()), (2, 0));
    }

    #[test]
    fn a_collection_from_elsewhere_shows_nothing() {
        let mut inner = Inner::new(&BTreeMap::new(), &BTreeMap::new());
        let point = crate::types::Point {
            id: crate::types::PointId::Num(1),
            payload: Map::new(),
            vectors: Vec::new(),
        };
        inner.apply(crate::collection::Change::Put(point));
        let id = crate::types::PointId::Num(1);
        assert!(inner.len() == 1 && inner.slot(id).is_some());
        let guard = enter(Arc::new(Rules::new(&Documents::new(), BTreeSet::new()).unwrap()));
        assert!(inner.is_empty() && inner.slot(id).is_none() && inner.scan(None, None).next().is_none());
        drop(guard);
        assert!(inner.len() == 1);
    }
}
