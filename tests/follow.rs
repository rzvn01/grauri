use grauri::follow::{Beat, Follower, Takeover};
use grauri::{Engine, Error, Op, Options};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;

type Map = BTreeMap<Vec<u8>, Vec<u8>>;

fn put(k: u32, v: &str) -> Op {
    Op::Put(k.to_be_bytes().to_vec(), v.into())
}

fn open(dir: &Path) -> (Follower, Map) {
    let mut map = Map::new();
    let f = Follower::open(dir, &mut |k, v| {
        map.insert(k, v);
        Ok(())
    });
    (f.unwrap(), map)
}

fn apply(map: &mut Map, batches: Vec<Vec<Op>>) {
    for op in batches.into_iter().flatten() {
        match op {
            Op::Put(k, v) => map.insert(k, v),
            Op::Delete(k) => map.remove(&k),
        };
    }
}

/// Newest manifest version, as a beat would tell it.
fn version(dir: &Path) -> u64 {
    let names = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap());
    names.filter_map(|n| n.strip_prefix("manifest-")?.parse().ok()).max().unwrap()
}

fn contents(dir: &Path) -> Map {
    Engine::open(dir, Options::default()).unwrap().take_values()
}

#[test]
fn a_standby_sees_every_change_across_logs_and_merges() {
    let dir = tempfile::tempdir().unwrap();
    let leader = Engine::open(dir.path(), Options { max_segments: 3, ..Options::default() }).unwrap();
    leader.write(vec![put(0, "first")]).unwrap();
    let (mut f, mut map) = open(dir.path());
    let mut real = map.clone();
    for i in 0..400u32 {
        let ops = vec![put(i % 37, &format!("v{i}")), Op::Delete(((i * 7) % 41).to_be_bytes().to_vec())];
        leader.write(ops.clone()).unwrap();
        apply(&mut real, vec![ops]);
        if i % 9 == 0 {
            leader.flush().unwrap();
        }
        if i % 4 == 0 {
            apply(&mut map, f.poll(version(dir.path())).unwrap());
            assert_eq!(map, real, "after change {i}");
        }
    }
}

#[test]
fn a_standby_takes_over_without_losing_anything() {
    let dir = tempfile::tempdir().unwrap();
    let mut old = Engine::open(dir.path(), Options::default()).unwrap();
    let mut real = Map::new();
    for round in 0..12u32 {
        let (mut f, mut map) = open(dir.path());
        for i in 0..20 {
            let op = vec![put(round * 100 + i, "x")];
            old.write(op.clone()).unwrap();
            apply(&mut real, vec![op]);
            if round % 3 == 1 && i == 10 {
                old.flush().unwrap();
            }
            if round % 2 == 0 && i == 5 {
                apply(&mut map, f.poll(version(dir.path())).unwrap());
            }
        }
        if round % 4 == 3 {
            // A new log that no beat has announced.
            old.flush().unwrap();
        }
        let Takeover::Done(new, rest) = f.take_over().unwrap() else { panic!("lost against nobody") };
        apply(&mut map, rest);
        assert_eq!(map, real, "round {round}");
        assert!(matches!(old.write(vec![put(9999, "late")]), Err(Error::Fenced)));
        new.write(vec![put(round, "new")]).unwrap();
        apply(&mut real, vec![vec![put(round, "new")]]);
        old = new;
    }
    drop(old);
    assert_eq!(contents(dir.path()), real);
}

#[test]
fn lines_of_a_replaced_leader_are_noticed() {
    let dir = tempfile::tempdir().unwrap();
    let old = Engine::open(dir.path(), Options::default()).unwrap();
    old.write(vec![put(1, "a")]).unwrap();
    let log = |n: usize| {
        let mut logs: Vec<_> = std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().path()).collect();
        logs.retain(|p| p.file_name().unwrap().to_str().unwrap().starts_with("log-"));
        logs.sort();
        logs[logs.len() - n].clone()
    };
    let (mut f, _) = open(dir.path());
    let line = std::fs::read(log(1)).unwrap();
    let new = Engine::open(dir.path(), Options::default()).unwrap();
    // The old leader was cut off and still adds a complete line to its log.
    std::fs::OpenOptions::new().append(true).open(log(2)).unwrap().write_all(&line).unwrap();
    assert_eq!(f.poll(0).unwrap().len(), 1, "without a beat it cannot know");
    assert!(matches!(f.poll(version(dir.path())), Err(Error::Behind)));
    drop((old, new));
    assert_eq!(contents(dir.path()).len(), 1);
}

#[test]
fn a_standby_that_slept_too_long_must_load_again() {
    let dir = tempfile::tempdir().unwrap();
    let leader = Engine::open(dir.path(), Options::default()).unwrap();
    leader.write(vec![put(0, "a")]).unwrap();
    let (mut f, _) = open(dir.path());
    for i in 0..8 {
        leader.write(vec![put(i, "b")]).unwrap();
        leader.flush().unwrap();
    }
    assert!(matches!(f.poll(version(dir.path())), Err(Error::Behind)));
}

#[test]
fn only_one_of_two_standbys_wins() {
    let dir = tempfile::tempdir().unwrap();
    let old = Engine::open(dir.path(), Options::default()).unwrap();
    old.write(vec![put(1, "a")]).unwrap();
    let ((mut a, _), (mut b, mut seen)) = (open(dir.path()), open(dir.path()));
    let Takeover::Done(new, _) = a.take_over().unwrap() else { panic!("the first must win") };
    assert!(matches!(b.take_over().unwrap(), Takeover::Lost));
    new.write(vec![put(2, "b")]).unwrap();
    apply(&mut seen, b.poll(version(dir.path())).unwrap());
    assert_eq!(seen.len(), 2, "the loser keeps following");
}

/// The winner ends before its first beat, so nobody tells the other one about it.
#[test]
fn whoever_lost_goes_on_from_the_claim_that_it_found() {
    let dir = tempfile::tempdir().unwrap();
    let old = Engine::open(dir.path(), Options::default()).unwrap();
    old.write(vec![put(1, "a")]).unwrap();
    let ((mut a, _), (mut b, mut seen)) = (open(dir.path()), open(dir.path()));
    old.write(vec![put(2, "b")]).unwrap();
    let Takeover::Done(new, _) = a.take_over().unwrap() else { panic!("the first must win") };
    new.write(vec![put(3, "c")]).unwrap();
    drop(new);
    assert!(matches!(b.take_over().unwrap(), Takeover::Lost));
    apply(&mut seen, b.poll(0).unwrap());
    let Takeover::Done(last, rest) = b.take_over().unwrap() else { panic!("it loses against nobody") };
    apply(&mut seen, rest);
    assert!(matches!(old.write(vec![put(9, "late")]), Err(Error::Fenced)));
    last.write(vec![put(4, "d")]).unwrap();
    apply(&mut seen, vec![vec![put(4, "d")]]);
    drop((old, last));
    assert_eq!(seen.len(), 4);
    assert_eq!(contents(dir.path()), seen);
}

#[test]
fn beats_are_read_back() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(Beat::read(dir.path()), None);
    let long =
        Beat { epoch: 9, version: 12, count: 100, address: "pod-1.grauri:6333".into(), ..Beat::default() };
    long.write(dir.path()).unwrap();
    assert_eq!(Beat::read(dir.path()), Some(long.clone()));
    let short = Beat { address: "a:1".into(), released: true, ..long };
    short.write(dir.path()).unwrap();
    assert_eq!(Beat::read(dir.path()), Some(short));
}
