use super::*;
use std::time::Instant;

fn random(x: &mut u64) -> f32 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    (*x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
}

/// Groups of similar vectors, as real data has them.
fn vector(seed: u64, size: usize) -> Vec<f32> {
    let (mut a, mut b) = ((seed % 500 + 1) * 0x9e37_79b9_7f4a_7c15, (seed + 1) * 0xbf58_476d_1ce4_e5b9);
    (0..size).map(|_| random(&mut a) + random(&mut b)).collect()
}

fn filled(points: u64, size: usize, vector: impl Fn(u64, usize) -> Vec<f32>) -> Inner {
    let mut c = put_some(plain(size), points, 0..points, |i| Some(vector(i, size)));
    build(&mut c);
    c
}

fn plain(size: usize) -> Params {
    Params {
        size,
        distance: Distance::Cosine,
        m: 16,
        ef_construct: 100,
        full_scan: 0,
        multi: false,
        bits: 0,
        small: false,
        kind: Type::Full,
        cache: PathBuf::new(),
    }
}

/// The index is not begun.
fn put_all(
    params: Params,
    ids: impl Iterator<Item = u64>,
    vector: impl Fn(u64) -> Option<Vec<f32>>,
) -> Inner {
    put_some(params, 6000, ids, vector)
}

fn put_some(
    params: Params,
    points: u64,
    ids: impl Iterator<Item = u64>,
    vector: impl Fn(u64) -> Option<Vec<f32>>,
) -> Inner {
    let distance = params.distance;
    let mut c = Inner::new(&[(String::new(), params)].into(), &BTreeMap::new());
    for (f, kind) in [("tenth", "integer"), ("area", "integer"), ("time", "float")] {
        c.set_schema(f, Some(Field::new(&json!(kind)).unwrap()));
    }
    for i in ids {
        let v = vector(i).map(|mut v| {
            distance.prepare(&mut v);
            (String::new(), Vector::Dense(v))
        });
        let payload = json!({ "tenth": i.wrapping_mul(7919) / 7 % 10, "area": i % 500 / 50, "time": i.wrapping_mul(7919) % points, "text": "some words" });
        let vectors = v.into_iter().collect();
        let payload = serde_json::from_value(payload).unwrap();
        c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors }));
    }
    c
}

fn build(c: &mut Inner) {
    while c.dense[""].indexed < c.slots.len() || !c.dense[""].open.is_empty() {
        c.index_reserve();
        let done = c.index_step(4);
        c.index_commit(done, 4);
    }
}

/// Prints time and accuracy for each way through a filtered search.
fn compare(points: u64, size: usize, queries: u64) {
    let c = filled(points, size, vector);
    // The values of `area` belong to similar vectors, those of `tenth` to any.
    for (key, tenths) in
        [("tenth", 1), ("tenth", 2), ("tenth", 5), ("area", 1), ("area", 2), ("time", 2), ("time", 5)]
    {
        let any: Vec<u64> = (0..tenths).collect();
        let test = if key == "time" {
            json!({"key": key, "range": {"lt": points * tenths / 10}})
        } else {
            json!({"key": key, "match": {"any": any}})
        };
        let f = Filter::parse(Some(&json!({ "must": [test] }))).unwrap().unwrap();
        let (f, none, no) = ([&f], HashSet::new(), Indexes(HashMap::new(), HashMap::new()));
        let run = |way: &str| {
            let (mut found, start) = (Vec::new(), Instant::now());
            for q in 0..queries {
                let q = Vector::Dense(vector(points + q * 7, size));
                let total = c.slots.len();
                let allowed = match way {
                    "payload" => {
                        let plans = vec![f[0].plan(&no, 0, &mut 0)];
                        let test = Test { filters: &f, plans, only: false, reads: true, steps: 1 };
                        Allowed::Check(Some(test), &none, None)
                    }
                    "now" => c.allowed(Some(&f), &none, None),
                    _ => Allowed::Few(c.narrow(&f, total).unwrap()),
                };
                let p = SearchParams::default();
                let hits = c.search("", &q, 10, &allowed, p).unwrap();
                found.push(hits.into_iter().map(|h| h.0).collect::<HashSet<_>>());
            }
            (found, start.elapsed().as_secs_f64() * 1000.0 / queries as f64)
        };
        let (right, all) = run("all");
        for way in ["payload", "now"] {
            let (found, ms) = run(way);
            let same: usize = found.iter().zip(&right).map(|(a, b)| a.intersection(b).count()).sum();
            let recall = same as f64 / (queries * 10) as f64;
            println!("{key} {tenths} of 10 {way:8} {ms:7.2} ms, recall {recall:.3}, complete {all:.2} ms");
            assert!(recall > 0.9);
        }
    }
}

#[test]
fn filtered_searches_find_the_nearest() {
    compare(6000, 32, 50);
}

/// Whatever the indexes answer on the way, a search finds the points whose payload passes.
#[test]
fn searches_find_what_the_payloads_say() {
    use crate::filter::tests::{filter, payload, pick};
    let (s, size) = (&mut 5u64, 8);
    let mut c = Inner::new(&[(String::new(), plain(size))].into(), &BTreeMap::new());
    for (f, kind) in [("n", "integer"), ("x", "float"), ("k", "keyword"), ("b", "bool")] {
        c.set_schema(f, Some(Field::new(&json!(kind)).unwrap()));
    }
    for step in 0..60_000 {
        if step == 57_000 {
            // The points that come now are not in the graph.
            build(&mut c);
        }
        let id = if step < 45_000 { step } else { pick(s, 45_000) as u64 };
        if step % 5 == 0 && step > 45_000 {
            c.apply(Change::Delete(PointId::Num(id)));
            continue;
        }
        // Every third change only replaces the payload.
        let mut v = vector(if step % 3 == 0 { id } else { step }, size);
        Distance::Cosine.prepare(&mut v);
        let vectors = vec![(String::new(), Vector::Dense(v))];
        c.apply(Change::Put(Point { id: PointId::Num(id), payload: payload(s), vectors }));
    }
    let (none, total) = (HashSet::new(), c.slots.len());
    assert!(c.ids.len() < total - 8000 && c.dense[""].indexed < total - 1000);
    let (mut ways, mut found, mut of) = ([0; 4], 0, 0);
    for round in 0..400 {
        let sent = filter(s, 2);
        let parsed = Filter::parse(Some(&sent)).unwrap().unwrap();
        let f = [&parsed];
        let right: HashSet<u32> = (0..total as u32).filter(|s| c.matches(*s, Some(&f))).collect();
        let allowed = c.allowed(Some(&f), &none, None);
        ways[match &allowed {
            Allowed::Few(_) => 0,
            Allowed::Check(_, _, None) => 1,
            Allowed::Check(_, _, Some(l)) if l.exact => 2,
            Allowed::Check(..) => 3,
        }] += 1;
        let q = Vector::Dense(vector(100_000 + round, size));
        let search = |k, exact| {
            let p = SearchParams { exact, ..SearchParams::default() };
            c.search("", &q, k, &allowed, p).unwrap().into_iter().map(|h| h.0).collect::<Vec<_>>()
        };
        let all = search(total, true);
        assert!(all.len() == right.len() && all.iter().all(|s| right.contains(s)), "{sent}");
        let near = search(10, false);
        assert!(near.len() == right.len().min(10) && near.iter().all(|s| right.contains(s)), "{sent}");
        found += near.iter().filter(|s| all[..near.len()].contains(s)).count();
        of += near.len();
    }
    assert!(ways.iter().all(|n| *n >= 10), "{ways:?}");
    assert!(found * 100 >= of * 98, "{found} of {of}");
}

/// What the indexes say has to be the same as reading every payload.
#[test]
fn indexes_agree_with_payloads() {
    agree(None);
    let dir = tempfile::tempdir().unwrap();
    agree(Some(dir.path().to_path_buf()));
}

fn agree(cache: Option<PathBuf>) {
    let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
    c.keep_payloads(cache.clone());
    for (f, kind) in [("n", "integer"), ("x", "float"), ("k", "keyword"), ("b", "bool"), ("t", "datetime")] {
        c.set_schema(f, Some(Field::new(&json!(kind)).unwrap()));
    }
    let mut seed = 7u64;
    let mut pick = |n: usize| ((random(&mut seed) + 0.5) * n as f32) as usize % n;
    let numbers = [json!(-2), json!(-1), json!(-0.0), json!(0), json!(0.0), json!(1), json!(1.5), json!(2)];
    let others = [json!(null), json!("1"), json!([]), json!([0, 2]), json!([-1, "a", 1.5]), json!({"a": 1})];
    let words = [json!("a"), json!("b"), json!(["a", "b"]), json!(1), json!(null)];
    let day = |d: usize| json!(format!("2026-01-0{}T00:00:00Z", d + 1));
    for step in 0..6000 {
        // Many of these replace the payload of a point or bring back a deleted one.
        let id = PointId::Num(pick(1500) as u64);
        if step % 7 == 0 {
            c.apply(Change::Delete(id));
            continue;
        }
        let mut number = || if pick(4) > 0 { numbers[pick(8)].clone() } else { others[pick(6)].clone() };
        let (n, x) = (number(), number());
        let payload = json!({"n": n, "x": x, "k": words[pick(5)], "b": pick(2) == 0, "t": day(pick(5))});
        let point = Point { id, payload: serde_json::from_value(payload).unwrap(), vectors: vec![] };
        c.apply(if step % 3 == 0 { Change::Payload(point) } else { Change::Put(point) });
    }
    assert!(c.slots.len() > c.ids.len());
    assert_eq!(c.payloads.any_in_files(), cache.is_some());
    let parse = |f: Value| Filter::parse(Some(&f)).unwrap().unwrap();
    let ids = json!({"must": [{"has_id": [1, 2, 3, 700]}, {"key": "b", "match": {"value": true}}]});
    for f in [
        ids,
        json!({"must": [{"key": "missing", "match": {"value": 1}}]}),
        json!({"must_not": [{"is_empty": {"key": "x"}}]}),
    ] {
        let f = parse(f);
        let right: HashSet<u32> = c.ids.from(None).filter(|s| c.matches(*s, Some(&[&f]))).collect();
        assert_eq!(c.scan(None, Some(&[&f])).collect::<HashSet<_>>(), right);
        let found = c.passing(0..c.slots.len() as u32, &c.test(&[&f]), false);
        assert_eq!(found.into_iter().collect::<HashSet<_>>(), right);
    }
    let (mut some, mut trusted) = (0, 0);
    for _ in 0..4000 {
        let mut one = || match pick(5) {
            0 => json!({"key": "k", "match": {"any": [words[pick(2)]]}}),
            1 => json!({"key": "b", "match": {"value": pick(2) == 0}}),
            2 => json!({"key": "n", "match": {"any": [pick(4) as i64 - 2, 0]}}),
            time => {
                let mut range = serde_json::Map::new();
                for side in ["gt", "gte", "lt", "lte"] {
                    if pick(3) == 0 {
                        range.insert(
                            side.into(),
                            if time == 3 { day(pick(5)) } else { numbers[pick(8)].clone() },
                        );
                    }
                }
                json!({"key": if time == 3 { "t" } else { ["n", "x"][pick(2)] }, "range": range})
            }
        };
        let (a, b, d) = (one(), one(), one());
        let f = match pick(5) {
            0 => json!({"must": [a, b]}),
            1 => json!({"should": [a, b]}),
            2 => json!({"must": [a], "must_not": [b]}),
            3 => json!({"must": [{"should": [a, b]}], "should": [d]}),
            _ => json!({"must": [a]}),
        };
        let parsed = Filter::parse(Some(&f)).unwrap().unwrap();
        let all = [&parsed];
        let right: Vec<u32> = (0..c.slots.len() as u32).filter(|s| c.matches(*s, Some(&all))).collect();
        let test = c.test(&all);
        let checked: Vec<u32> = (0..c.slots.len() as u32).filter(|s| c.check(*s, &test)).collect();
        assert_eq!(checked, right, "{f}");
        let found = c.narrow(&all, usize::MAX);
        assert!(found.is_some() || c.exact(&all).is_none(), "{f}");
        assert!(found.is_none_or(|x| x == right), "{f}");
        some += !right.is_empty() as usize;
        trusted += c.exact(&all).is_some() as usize;
    }
    assert!(some > 2000 && trusted > 1000, "{some} {trusted}");
    // What was found out before a change counts only for points that are still the same.
    let lock = RwLock::new(c);
    let mut used = 0;
    for round in 0..300 {
        let one = json!({"key": "x", "match": {"any": [pick(3), 1.5]}});
        let other = json!({"key": "k", "match": {"any": ["a", 1]}});
        let f = [
            json!({"must": [one.clone()]}),
            json!({"should": [one.clone(), other.clone()]}),
            json!({"must": [other], "must_not": [one]}),
        ];
        let body = json!({"query": [1], "filter": f[round % 3], "prefetch": {"filter": f[1]}});
        let prepared = prepare(std::slice::from_ref(&lock), &body, round % 2 == 0).unwrap();
        let (known, again) = (parse(body["filter"].clone()), parse(json!({"must": [body["filter"]]})));
        used += known.known.len();
        let mut c = lock.write();
        for _ in 0..40 {
            let id = PointId::Num(pick(1700) as u64);
            let payload = json!({"x": pick(3), "k": words[pick(5)]});
            let point = Point { id, payload: serde_json::from_value(payload).unwrap(), vectors: vec![] };
            c.apply(if pick(5) == 0 { Change::Delete(id) } else { Change::Put(point) });
        }
        if round % 3 == 0 {
            while let Some(job) = c.payload_job() {
                c.payloads_moved(job.run());
            }
        }
        let c = &*c;
        let right: Vec<u32> = (0..c.slots.len() as u32).filter(|s| c.matches(*s, Some(&[&again]))).collect();
        assert_eq!(c.passing(0..c.slots.len() as u32, &c.test(&[&known]), false), right);
        let found: HashSet<u32> = c.scan(None, Some(&[&known])).collect();
        assert_eq!(found, right.into_iter().collect());
        drop(prepared);
        assert!(parse(body["filter"].clone()).known.is_empty());
    }
    assert_eq!(used > 50, cache.is_some(), "{used}");
}

/// How many entries each payload index has.
fn entries(c: &Inner) -> BTreeMap<String, usize> {
    c.indexes.0.iter().map(|(path, i)| (path.clone(), i.entries())).collect()
}

/// Payloads in memory or in files, and whether the text index counts words. Without that,
/// payloads in files are not read for a change.
fn ways(dir: &std::path::Path) -> [(Option<PathBuf>, bool); 4] {
    [(None, true), (None, false), (Some(dir.join("a")), true), (Some(dir.join("b")), false)]
}

/// Writing the same points again adds nothing to the payload indexes.
#[test]
fn equal_payloads_leave_the_indexes_alone() {
    let dir = tempfile::tempdir().unwrap();
    for (cache, scoring) in ways(dir.path()) {
        let mut c = Inner::new(&[(String::new(), plain(4))].into(), &BTreeMap::new());
        let files = cache.is_some();
        c.keep_payloads(cache);
        let words = json!({"type": "text", "scoring": scoring});
        for (f, kind) in
            [("n", json!("integer")), ("x", json!("float")), ("k", json!("keyword")), ("words", words)]
        {
            c.set_schema(f, Some(Field::new(&kind).unwrap()));
        }
        let point = |i: u64| {
            let (k, words) =
                (["red", "green", "blue"][i as usize % 3], format!("point {i} of group {}", i % 5));
            let payload = json!({"n": i % 7, "x": i as f64 / 4.0, "k": k, "words": words});
            let vectors = vec![(String::new(), Vector::Dense(vec![i as f32, 1.0, 0.0, 0.0]))];
            Point { id: PointId::Num(i), payload: serde_json::from_value(payload).unwrap(), vectors }
        };
        (0..300).for_each(|i| c.apply(Change::Put(point(i))));
        let (first, places) = (entries(&c), c.slots.clone());
        assert!(first.values().all(|n| *n >= 300), "{first:?}");
        assert_eq!(c.payloads.any_in_files(), files);
        for round in 0..20 {
            for i in 0..300 {
                // An upsert, `set_payload`, and a change that a standby takes over.
                c.apply(match round % 3 {
                    0 => Change::Put(point(i)),
                    1 => Change::Payload(point(i)),
                    _ => Change::Follow(point(i)),
                });
            }
        }
        assert_eq!(entries(&c), first, "payloads in files: {files}, words are counted: {scoring}");
        assert!(c.slots == places, "the payloads were stored again");
    }
}

/// Old values of changed payloads stay in the indexes, but only until a quarter as many
/// payloads were replaced as there are points. Filters find what the payloads say.
#[test]
fn changed_payloads_keep_the_indexes_small_and_right() {
    let dir = tempfile::tempdir().unwrap();
    for (cache, scoring) in ways(dir.path()) {
        let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
        c.keep_payloads(cache);
        let words = json!({"type": "text", "scoring": scoring});
        let keyword = json!("keyword");
        let fields = [
            ("n", json!("integer")),
            ("x", json!("float")),
            ("k", keyword.clone()),
            ("tags", keyword),
            ("words", words),
        ];
        for (f, kind) in &fields {
            c.set_schema(f, Some(Field::new(kind).unwrap()));
        }
        let mut seed = 11u64;
        let mut pick = |n: usize| ((random(&mut seed) + 0.5) * n as f32) as usize % n;
        let colours = ["red", "green", "blue", "black", "white"];
        let things = ["bolt", "nut", "gear", "belt", "pump", "valve"];
        let (mut narrowed, mut most) = (0, 0.0f64);
        // The first round makes the points, each of the others changes all of them.
        for round in 0..=20 {
            for i in 0..400 {
                // Every point has as many entries in an index as any other.
                let (k, tag) = (pick(5), pick(5));
                let payload = json!({
                    "n": pick(40), "x": pick(1000) as f64 / 8.0, "k": colours[k], "round": round,
                    "tags": [colours[tag], colours[(tag + 1 + pick(4)) % 5]],
                    "words": format!("{} {}", things[pick(6)], colours[pick(5)]),
                });
                let payload = serde_json::from_value(payload).unwrap();
                let p = Point { id: PointId::Num(i), payload, vectors: vec![] };
                c.apply(if round > 0 && pick(2) == 0 { Change::Payload(p) } else { Change::Put(p) });
                if i % 30 != 29 {
                    continue;
                }
                // What follows every change of a collection.
                if let Some(plan) = c.plan(false) {
                    c.leave_out(plan);
                }
                for (path, kind) in &fields {
                    let new = c.build_index(path, Field::new(kind).unwrap()).unwrap().1.entries();
                    let now = c.indexes.0[*path].entries();
                    assert!(
                        now * 4 <= new * 5,
                        "`{path}` in round {round}: {now} entries, a new index has {new}"
                    );
                    most = most.max(now as f64 / new as f64);
                }
            }
            assert_eq!((c.slots.len(), c.ids.len(), c.generation), (400, 400, 0));
            for _ in 0..40 {
                let mut one = || match pick(6) {
                    0 => json!({"key": "k", "match": {"any": [colours[pick(5)], colours[pick(5)]]}}),
                    1 => json!({"key": "tags", "match": {"value": colours[pick(5)]}}),
                    2 => json!({"key": "n", "match": {"value": pick(40)}}),
                    3 => json!({"key": "n", "range": {"gte": pick(20), "lt": 20 + pick(20)}}),
                    4 => json!({"key": "x", "range": {"gt": pick(60), "lte": 60 + pick(65)}}),
                    _ => {
                        let text = format!("{} {}", things[pick(6)], colours[pick(5)]);
                        json!({"key": "words", "match": {"text": text}})
                    }
                };
                let (a, b) = (one(), one());
                let f = match pick(4) {
                    0 => json!({"must": [a, b]}),
                    1 => json!({"should": [a, b]}),
                    2 => json!({"must": [a], "must_not": [b]}),
                    _ => json!({"must": [a]}),
                };
                let parsed = Filter::parse(Some(&f)).unwrap().unwrap();
                let all = [&parsed];
                let right: Vec<u32> = (0..400).filter(|s| c.matches(*s, Some(&all))).collect();
                let found = c.narrow(&all, usize::MAX);
                narrowed += found.is_some() as usize;
                assert!(found.is_none_or(|x| x == right), "{f}");
                let scanned: HashSet<u32> = c.scan(None, Some(&all)).collect();
                assert_eq!(scanned, right.into_iter().collect(), "{f}");
            }
            if scoring {
                // Scores count every point once, with the words it has now.
                let word = things[pick(6)];
                let has = |s: &u32| c.payload(*s)["words"].as_str().unwrap().starts_with(word);
                let counts = c.word_counts("words", word, None).unwrap();
                let having = (0..400).filter(has).count() as u64;
                assert_eq!((counts.points, counts.having), (400, vec![having]));
            }
        }
        assert!(narrowed > 400, "{narrowed}");
        println!("an index had at most {most:.3} times the entries of a new one");
    }
}

/// Two long texts that are changed often, among many short ones, do not fill the indexes.
#[test]
fn long_texts_that_change_keep_the_indexes_small() {
    for scoring in [true, false] {
        let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
        let words = json!({"type": "text", "scoring": scoring});
        c.set_schema("words", Some(Field::new(&words).unwrap()));
        c.set_schema("rare", Some(Field::new(&json!("keyword")).unwrap()));
        let point = |i: u64, payload: Value| {
            let payload = serde_json::from_value(payload).unwrap();
            Point { id: PointId::Num(i), payload, vectors: vec![] }
        };
        (0..2000).for_each(|i| c.apply(Change::Put(point(i, json!({"words": format!("point {i}")})))));
        let (first, mut built, mut most) = (entries(&c)["words"], 0, 0);
        for n in 0..600u64 {
            let long: Vec<String> = (0..200).map(|w| format!("w{}", w + n / 2 % 2 * 100)).collect();
            let payload = json!({"words": long.join(" "), "rare": n.to_string()});
            c.apply(Change::Payload(point(7 + n % 2, payload)));
            if let Some(plan) = c.plan(false) {
                built += 1;
                c.leave_out(plan);
            }
            most = most.max(entries(&c)["words"]);
            assert!(entries(&c)["rare"] <= 2 + 2000 / 4);
        }
        let live = c.build_index("words", Field::new(&words).unwrap()).unwrap().1.entries();
        println!("{first} entries at first, at most {most}, {live} in a new index, built {built} times");
        assert!(most * 4 <= live * 5, "{most} entries, a new index has {live}");
        // Each of them adds less than a twentieth, so that the work is worth it.
        assert!((50..=120).contains(&built), "built {built} times");
        for (word, there) in [("w150", true), ("w10", false), ("w250", true)] {
            let f = Filter::parse(Some(&json!({"must": [{"key": "words", "match": {"text": word}}]})));
            let found: Vec<u32> = c.scan(None, Some(&[&f.unwrap().unwrap()])).collect();
            assert_eq!(found, if there { vec![7, 8] } else { vec![] }, "{word}");
        }
    }
}

/// The numbers of the slots change, the payloads and what the indexes say do not.
#[test]
fn deleted_points_give_their_room_back() {
    let dir = tempfile::tempdir().unwrap();
    for cache in [None, Some(dir.path().to_path_buf())] {
        let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
        c.keep_payloads(cache);
        c.set_schema("k", Some(Field::new(&json!("integer")).unwrap()));
        let put = |c: &mut Inner, i: u64| {
            let payload = serde_json::from_value(json!({"k": i % 7, "i": i})).unwrap();
            c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors: vec![] }));
        };
        (0..12_000).for_each(|i| put(&mut c, i));
        (0..12_000).filter(|i| i % 5 > 0).for_each(|i| c.apply(Change::Delete(PointId::Num(i))));
        let plan = c.plan(false).unwrap();
        c.leave_out(plan);
        assert_eq!((c.slots.len(), c.generation), (2400, 1));
        (12_000..12_100).for_each(|i| put(&mut c, i));
        for slot in c.ids.from(None) {
            let PointId::Num(i) = c.id(slot) else { panic!() };
            assert_eq!(Value::Object(c.payload(slot)), json!({"k": i % 7, "i": i}));
        }
        let f =
            Filter::parse(Some(&json!({"must": [{"key": "k", "match": {"value": 3}}]}))).unwrap().unwrap();
        let right: Vec<u32> = c.ids.from(None).filter(|s| c.matches(*s, Some(&[&f]))).collect();
        assert_eq!(c.narrow(&[&f], usize::MAX).unwrap(), right);
    }
}

/// Searches find as much as before at once. The index stays if most of it is left.
#[test]
fn searches_find_the_same_when_deleted_points_are_left_out() {
    for (bits, left) in [(0, 8), (8, 8), (0, 3), (8, 3)] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = filled(12_000, 32, vector);
        let p = c.dense[""].params.clone();
        let new = [(String::new(), Params { bits, cache: dir.path().into(), ..p })].into();
        c.change_index(&new, Vec::new());
        build(&mut c);
        let none = HashSet::new();
        let recall = |c: &Inner| {
            let mut found = 0;
            for q in 0..100 {
                let q = Vector::Dense(vector(20_000 + q * 7, 32));
                let ids = |p: SearchParams| -> HashSet<PointId> {
                    let hits = c.search("", &q, 10, &c.allowed(None, &none, None), p).unwrap();
                    hits.into_iter().map(|h| c.id(h.0)).collect()
                };
                let exact = ids(SearchParams { exact: true, ..Default::default() });
                found += ids(SearchParams::default()).intersection(&exact).count();
            }
            found as f64 / 1000.0
        };
        assert!(recall(&c) > 0.97);
        let stays = |i: &u64| i.wrapping_mul(7919) / 5 % 10 < left;
        (0..12_000).filter(|i| !stays(i)).for_each(|i| c.apply(Change::Delete(PointId::Num(i))));
        // If memory is short, fewer deleted points are enough.
        assert_eq!(c.plan(false).is_some(), left < 5);
        let plan = c.plan(true).unwrap();
        c.leave_out(plan);
        assert!(c.plan(true).is_none());
        let live = (0..12_000).filter(stays).count();
        assert_eq!(c.slots.len(), live);
        assert_eq!(c.dense[""].indexed, if left > 5 { live } else { 0 });
        assert!(recall(&c) > 0.97, "{bits} bits, {left} of 10 are left: {}", recall(&c));
        build(&mut c);
        assert!(recall(&c) > 0.97, "{bits} bits, {left} of 10 are left: {}", recall(&c));
        for i in (0..12_000).filter(stays) {
            let mut v = vector(i, 32);
            Distance::Cosine.prepare(&mut v);
            assert_eq!(c.vector(c.slot(PointId::Num(i)).unwrap(), ""), Some(Vector::Dense(v)));
        }
    }
}

fn delete(c: &mut Inner, ids: impl Iterator<Item = u64>) {
    ids.for_each(|i| c.apply(Change::Delete(PointId::Num(i))));
    let plan = c.plan(true).expect("enough points are deleted");
    c.leave_out(plan);
}

fn found(c: &Inner, q: Vec<f32>, k: usize, p: SearchParams) -> Vec<PointId> {
    let none = HashSet::new();
    let hits = c.search("", &Vector::Dense(q), k, &c.allowed(None, &none, None), p).unwrap();
    hits.into_iter().map(|h| c.id(h.0)).collect()
}

/// The share of the ten nearest that searches find.
fn recall(c: &Inner, vector: impl Fn(u64) -> Vec<f32>) -> f64 {
    let exact = SearchParams { exact: true, ..Default::default() };
    let one = |q: u64| {
        let right = found(c, vector(20_000 + q * 7), 10, exact);
        found(c, vector(20_000 + q * 7), 10, Default::default()).iter().filter(|i| right.contains(i)).count()
    };
    (0..100).map(one).sum::<usize>() as f64 / 1000.0
}

fn store(c: Inner, dir: &std::path::Path) -> Inner {
    let lock = RwLock::new(c);
    assert!(crate::stored::save(dir, "1", &lock, "", &|| true).unwrap());
    lock.into_inner()
}

/// Reads the graph from the file as after a start. False if it was not used.
fn restore(c: &mut Inner, dir: &std::path::Path) -> bool {
    let lock = RwLock::new(std::mem::replace(c, Inner::new(&BTreeMap::new(), &BTreeMap::new())));
    let read = crate::stored::load(dir, "1", &lock, "");
    *c = lock.into_inner();
    read.is_some_and(|(g, generation)| c.graph_restore("", g, generation))
}

#[test]
fn a_stored_index_that_lost_too_much_is_not_used() {
    for (left, used) in [(8, true), (3, false)] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = store(filled(12_000, 32, vector), dir.path());
        let stays = |i: &u64| i.wrapping_mul(7919) / 5 % 10 < left;
        delete(&mut c, (0..12_000).filter(|i| !stays(i)));
        assert_eq!(c.dense[""].indexed > 0, used);
        if !used {
            assert!(!restore(&mut c, dir.path()), "the same graph came back from the file");
        }
        // After a restart, only what is left is there.
        let mut c = put_all(plain(32), (0..12_000).filter(stays), |i| Some(vector(i, 32)));
        assert_eq!(restore(&mut c, dir.path()), used, "{left} of 10 are left");
        assert!(recall(&c, |i| vector(i, 32)) > 0.97);
        build(&mut c);
        assert!(recall(&c, |i| vector(i, 32)) > 0.97);
    }
}

/// The leader may store a newer graph while a standby reads the old one.
#[test]
fn a_file_that_changes_while_it_is_read_gives_no_wrong_links() {
    let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    store(filled(5000, 16, vector), dir.path());
    let mut turned = put_all(plain(16), (0..5000).rev(), |i| Some(vector(i, 16)));
    build(&mut turned);
    store(turned, other.path());
    let one = |dir: &std::path::Path| {
        let mut all = std::fs::read_dir(crate::stored::folder(dir)).unwrap();
        all.next().unwrap().unwrap().path()
    };
    let (file, newer) = (one(dir.path()), one(other.path()));
    let first = std::fs::read(&file).unwrap();
    for in_place in [false, true] {
        std::fs::write(&file, &first).unwrap();
        let mut right = put_all(plain(16), 0..5000, |i| Some(vector(i, 16)));
        assert!(restore(&mut right, dir.path()));
        let (from, to) = (newer.clone(), file.clone());
        crate::stored::BETWEEN.set(Some(Box::new(move || {
            let new = std::fs::read(from).unwrap();
            if in_place {
                return std::fs::write(to, new).unwrap();
            }
            std::fs::write(to.with_extension("new"), new).unwrap();
            std::fs::rename(to.with_extension("new"), to).unwrap();
        })));
        let mut c = put_all(plain(16), 0..5000, |i| Some(vector(i, 16)));
        let used = restore(&mut c, dir.path());
        assert!(crate::stored::BETWEEN.take().is_none(), "the file was not replaced");
        let same = |s: usize| c.dense[""].graph.node(s) == right.dense[""].graph.node(s);
        assert!(!used || (0..5000).all(same), "links were given to the wrong points");
        assert_eq!(used, !in_place);
    }
}

#[test]
fn a_vector_that_cannot_be_read_is_found_by_its_code() {
    let (dir, cache) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    store(filled(5000, 32, vector), dir.path());
    let params = Params { bits: 8, cache: cache.path().into(), ..plain(32) };
    let mut c = put_all(params, 0..5000, |i| Some(vector(i, 32)));
    let file = std::fs::read_dir(cache.path()).unwrap().next().unwrap().unwrap().path();
    let mut raw = std::fs::read(&file).unwrap();
    raw[33 * 4 * 77 + 5] ^= 1;
    std::fs::write(&file, raw).unwrap();
    assert!(restore(&mut c, dir.path()));
    assert_eq!(c.dense[""].open, [(77, true)]);
    let raw = SearchParams { raw_codes: true, ..Default::default() };
    for _ in 0..2 {
        assert_eq!(found(&c, vector(77, 32), 1, raw), [PointId::Num(77)]);
        build(&mut c);
    }
}

/// A restart would read it again, but until then one bad row must not cost the memory of
/// all deleted points.
#[test]
fn a_damaged_vector_moves_with_the_others() {
    let cache = tempfile::tempdir().unwrap();
    let params = Params { bits: 8, cache: cache.path().into(), ..plain(32) };
    let mut c = put_all(params, 0..9000, |i| Some(vector(i, 32)));
    build(&mut c);
    let file = std::fs::read_dir(cache.path()).unwrap().next().unwrap().unwrap().path();
    let mut raw = std::fs::read(&file).unwrap();
    raw[33 * 4 * 4000 + 5] ^= 1;
    std::fs::write(&file, raw).unwrap();
    // The second time, there is no file any more that could tell.
    for left in [3000..9000, 3900..4100] {
        let gone: Vec<u64> =
            (0..9000).filter(|i| !left.contains(i) && c.slot(PointId::Num(*i)).is_some()).collect();
        gone.into_iter().for_each(|i| c.apply(Change::Delete(PointId::Num(i))));
        let plan = c.plan(true).unwrap();
        assert!(plan.is_ok(), "{:?}", plan.err());
        c.leave_out(plan);
        for i in left {
            let slot = c.slot(PointId::Num(i)).unwrap();
            let own = c.dense[""].try_at(slot).ok().map(|v| v.to_vec());
            let mut right = vector(i, 32);
            Distance::Cosine.prepare(&mut right);
            assert_eq!(own, (i != 4000).then_some(right), "{i}");
        }
        let raw = SearchParams { raw_codes: true, ..Default::default() };
        assert_eq!(found(&c, vector(4000, 32), 1, raw), [PointId::Num(4000)]);
    }
    // Writing the point repairs it.
    let vectors = vec![(String::new(), Vector::Dense(vec![1.0; 32]))];
    c.apply(Change::Put(Point { id: PointId::Num(4000), payload: Default::default(), vectors }));
    let slot = c.slot(PointId::Num(4000)).unwrap();
    assert_eq!(c.vector(slot, ""), Some(Vector::Dense(vec![1.0; 32])));
}

/// The new file of an index must not be removed for what was wrong with the last one.
#[test]
fn a_new_stored_index_is_not_outdated() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = filled(12_000, 16, vector);
    delete(&mut c, (0..12_000).filter(|i| i % 10 > 2));
    assert!(c.any_outdated());
    build(&mut c);
    let mut c = store(c, dir.path());
    c.graph_is_stored("");
    assert!(!c.any_outdated());
}

/// Payloads that still have to move from files to memory will need it.
#[test]
fn payloads_on_their_way_to_memory_are_expected() {
    let cache = tempfile::tempdir().unwrap();
    let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
    c.keep_payloads(Some(cache.path().into()));
    for i in 0..100 {
        let payload = serde_json::from_value(json!({"t": "x".repeat(10_000)})).unwrap();
        c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors: vec![] }));
    }
    assert_eq!(c.expected(), 0);
    let (more, _) = c.index_cost(&BTreeMap::new(), true);
    assert!(more > 900_000);
    c.keep_payloads(None);
    assert!(c.expected() > 900_000, "{}", c.expected());
    // They are not counted twice if the setting is stored again.
    assert_eq!(c.index_cost(&BTreeMap::new(), true), (0, 0));
    while let Some(job) = c.payload_job() {
        c.payloads_moved(job.run());
    }
    assert_eq!(c.expected(), 0);
}

/// Slots without this vector must not hide that most nodes lost their links.
#[test]
fn points_without_the_vector_do_not_count() {
    let some = |i: u64| i.is_multiple_of(4).then(|| vector(i, 32));
    let mut c = put_all(plain(32), 0..12_000, some);
    build(&mut c);
    delete(&mut c, (0..12_000).filter(|i| i % 8 == 0));
    assert_eq!(c.dense[""].indexed, 0);
    assert!(recall(&c, |i| vector(i, 32)) > 0.97);
}

#[test]
fn a_single_vector_is_found() {
    let dir = tempfile::tempdir().unwrap();
    let some = |i: u64| (i == 5).then(|| vector(i, 32));
    let mut c = put_all(plain(32), 0..5000, some);
    build(&mut c);
    let mut c = store(c, dir.path());
    let there = |c: &Inner| assert_eq!(found(c, vector(9, 32), 10, Default::default()), [PointId::Num(5)]);
    there(&c);
    delete(&mut c, 3000..5000);
    there(&c);
    build(&mut c);
    there(&c);
    let mut c = put_all(plain(32), 0..5000, some);
    restore(&mut c, dir.path());
    there(&c);
}

/// With such numbers, neither its code nor the product with the query is finite.
#[test]
fn a_huge_vector_does_not_spoil_other_searches() {
    let hard = |i: u64| {
        let (mut a, mut b) =
            ((i % 3 + 1) * 0x9e37_79b9_7f4a_7c15, (i + 1).wrapping_mul(0xbf58_476d_1ce4_e5b9));
        (0..128).map(|_| random(&mut a) + random(&mut b)).collect::<Vec<f32>>()
    };
    let cache = tempfile::tempdir().unwrap();
    let params =
        Params { bits: 2, small: true, distance: Distance::Dot, cache: cache.path().into(), ..plain(128) };
    let mut c = put_all(params, 0..6000, |i| Some(hard(i)));
    build(&mut c);
    let huge = PointId::Num(100_000);
    // How many of the ten nearest other points are found.
    let others = |c: &Inner| {
        let ten = |q: u64, exact| {
            let q = hard(20_000 + q * 7).into_iter().map(|x| x * -1000.0).collect();
            let mut ids = found(c, q, 11, SearchParams { exact, ..Default::default() });
            ids.retain(|i| *i != huge);
            ids.truncate(10);
            ids
        };
        let one = |q| ten(q, false).iter().filter(|i| ten(q, true).contains(i)).count();
        (0..100).map(one).sum::<usize>()
    };
    let before = others(&c);
    for x in [1e30, 1e35, 1e36, 3e38] {
        let vectors = vec![(String::new(), Vector::Dense(vec![x; 128]))];
        c.apply(Change::Put(Point { id: huge, payload: Default::default(), vectors }));
        let after = others(&c);
        assert!(after + 10 > before, "{x:e}: {after} instead of {before} of 1000");
    }
}

/// What a change of settings needs is known before it is stored.
#[test]
fn settings_have_a_price() {
    let cache = tempfile::tempdir().unwrap();
    let with = |bits, m| Params { bits, m, cache: cache.path().into(), ..plain(100) };
    let c = put_all(with(8, 0), 0..3000, |i| Some(vector(i, 100)));
    let price = |bits, m| c.index_cost(&[(String::new(), with(bits, m))].into(), false);
    assert_eq!(price(8, 0), (0, 0));
    assert_eq!(price(0, 0), (3000 * (400 - 104), 3000 * 400));
    assert_eq!(price(4, 0), (0, 3000 * 54));
    assert_eq!(price(8, 16).0, Hnsw::estimate(16, 3000));
}

/// Nodes that the indexes reject are no steps for a search, so it looks further. Others are.
#[test]
fn a_search_looks_further_if_the_indexes_reject() {
    let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
    for f in ["n", "x"] {
        c.set_schema(f, Some(Field::new(&json!("integer")).unwrap()));
    }
    for i in 0..60_000 {
        let payload = serde_json::from_value(json!({"n": i % 5, "x": i % 4, "m": i % 4})).unwrap();
        c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors: Vec::new() }));
    }
    let wide = |key: &str| {
        let value = json!({"key": "n", "match": {"value": 3}});
        let sent = json!({"must": [value, {"key": key, "range": {"lt": 2}}]});
        let (f, none) = (Filter::parse(Some(&sent)).unwrap().unwrap(), HashSet::new());
        let filters = [&f];
        let allowed = c.allowed(Some(&filters), &none, None);
        let Allowed::Check(_, _, Some(l)) = &allowed else { panic!("{sent}") };
        assert!(l.rare && !l.exact, "{sent}");
        l.wide
    };
    assert!((1.6..2.5).contains(&wide("x")), "{}", wide("x"));
    assert_eq!(wide("m"), 1.0);
}

/// A filter can have very many conditions, so the clock is also looked at while the indexes
/// answer for them.
#[test]
fn asking_the_indexes_takes_time() {
    let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
    c.set_schema("n", Some(Field::new(&json!("integer")).unwrap()));
    for i in 0..100 {
        let payload = serde_json::from_value(json!({"n": i})).unwrap();
        c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors: Vec::new() }));
    }
    let none = json!({"key": "n", "range": {"lt": 0}});
    let sent = json!({"must_not": vec![&none; 3200], "must": [{"must_not": vec![&none; 3200]}]});
    let f = Filter::parse(Some(&sent)).unwrap().unwrap();
    let run = || {
        let (filters, before) = ([&f], crate::limits::ticks());
        let test = c.test(&filters);
        assert!((0..100).all(|slot| c.known(slot, &test) == Some(true)));
        Ok(crate::limits::ticks() - before)
    };
    assert!(crate::limits::run(true, run).0.unwrap() >= 100 * 100);
}

/// A query can name very many terms, so the clock is looked at while they are counted.
#[test]
fn counting_terms_takes_time() {
    let mut c = Inner::new(&BTreeMap::new(), &[("s".to_string(), true)].into());
    c.set_schema("t", Some(Field::new(&json!({"type": "text", "scoring": true})).unwrap()));
    let words: Vec<String> = (0..40).map(|w| format!("word{w}")).collect();
    for i in 0..100 {
        let vectors = vec![("s".to_string(), Vector::Sparse((0..40).collect(), vec![1.0; 40]))];
        let payload = serde_json::from_value(json!({"t": words.join(" ")})).unwrap();
        c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors }));
    }
    let corpus: HashSet<u32> = (0..50).collect();
    let steps = |f: &dyn Fn() -> Counts| {
        let run = || {
            let before = crate::limits::ticks();
            assert_eq!(f().having, vec![50; 40]);
            Ok(crate::limits::ticks() - before)
        };
        crate::limits::run(true, run).0.unwrap()
    };
    // 40 lists of 100 points.
    let terms: Vec<u32> = (0..40).collect();
    assert!(steps(&|| c.term_counts("s", &terms, Some(&corpus))) >= 1000);
    assert!(steps(&|| c.word_counts("t", &words.join(" "), Some(&corpus)).unwrap()) >= 1000);
}

/// Everything around the query is rejected, and what may be found is far away.
#[test]
fn filtered_searches_reach_far_groups() {
    let far = |i: u64, size: usize| {
        let mut v: Vec<f32> = vector(i, size).iter().map(|x| x * 0.1).collect();
        v[usize::from(i % 500 / 50 == 0)] += 1.0;
        v
    };
    let c = filled(6000, 32, far);
    let f = Filter::parse(Some(&json!({"must": [{"key": "area", "match": {"value": 0}}]}))).unwrap().unwrap();
    let (f, none) = ([&f], HashSet::new());
    for q in 6050..6450 {
        let mask = Arc::new(Mask::new(6000, &c.lists(&f, 6000).unwrap()));
        let listed = Listed { mask, exact: true, rare: true, wide: 1.0 };
        let allowed = Allowed::Check(Some(c.test(&f)), &none, Some(listed));
        let hits = c.search("", &Vector::Dense(far(q, 32)), 10, &allowed, SearchParams::default()).unwrap();
        assert_eq!(hits.len(), 10, "query {q}");
    }
}

#[test]
#[ignore = "a measurement"]
fn filtered_searches_speed() {
    compare(100_000, 384, 200);
}
