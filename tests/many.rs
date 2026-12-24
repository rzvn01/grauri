//! Many data directories in one process, as a collection in several parts would have them.
//! Measurements, so they run only by hand. `MANY` has the numbers of directories, `MANY_ROOTS`
//! one or two places for them, for example two NFS clients with the same files:
//!
//! MANY=1,8 MANY_ROOTS=/mnt/node1,/mnt/node2 cargo test --release --test many -- --ignored --nocapture --test-threads 1
use grauri::follow::{Beat, Follower, Takeover};
use grauri::{Engine, Error, Op, Options};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A point with 384 dimensions and a small payload.
const POINT: usize = 1600;

fn numbers() -> Vec<usize> {
    let given = std::env::var("MANY").unwrap_or("1,8,32,128".into());
    given.split(',').map(|n| n.parse().unwrap()).collect()
}

struct Place {
    roots: Vec<PathBuf>,
    name: String,
}

impl Place {
    fn new(what: &str) -> Place {
        let given =
            std::env::var("MANY_ROOTS").unwrap_or_else(|_| std::env::temp_dir().display().to_string());
        let roots: Vec<PathBuf> = given.split(',').map(PathBuf::from).collect();
        Place { roots, name: format!("many-{what}-{}", std::process::id()) }
    }

    /// Directory `i` as the client number `client` sees it.
    fn dir(&self, client: usize, i: usize) -> PathBuf {
        self.roots[client % self.roots.len()].join(&self.name).join(format!("{i:03}"))
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.roots[0].join(&self.name));
    }
}

/// Requests to the file server so far, by kind.
fn requests() -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    let all = std::fs::read_to_string("/proc/self/mountstats").unwrap_or_default();
    for part in all.split("device ").filter(|p| p.contains("fstype nfs4")) {
        for line in part.split("per-op statistics").nth(1).unwrap_or("").lines() {
            let mut words = line.split_whitespace();
            let (Some(kind), Some(n)) = (words.next(), words.next()) else { continue };
            *out.entry(kind.trim_end_matches(':').to_string()).or_default() += n.parse().unwrap_or(0);
        }
    }
    out
}

fn since(before: &BTreeMap<String, u64>) -> (u64, String) {
    let now = requests();
    let mut more: Vec<_> = now.iter().map(|(k, n)| (n - before.get(k).unwrap_or(&0), k)).collect();
    more.sort_by(|a, b| b.cmp(a));
    let text = more.iter().take(5).filter(|m| m.0 > 0).map(|(n, k)| format!("{k} {n}")).collect::<Vec<_>>();
    (more.iter().map(|m| m.0).sum(), text.join(", "))
}

fn memory() -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = s.lines().find(|l| l.starts_with("VmRSS")).unwrap();
    line.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() / 1024
}

/// Processor time of this process in ms.
fn busy() -> u64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap();
    let f: Vec<&str> = s.rsplit(')').next().unwrap().split_whitespace().collect();
    (f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap()) * 10
}

/// Runs `f` for 0..n, `at_once` at a time.
fn each<T: Send>(n: usize, at_once: usize, f: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let next = AtomicUsize::new(0);
    let mut all: Vec<(usize, T)> = std::thread::scope(|s| {
        let run = || {
            let mut out = Vec::new();
            loop {
                let i = next.fetch_add(1, Ordering::SeqCst);
                if i >= n {
                    return out;
                }
                out.push((i, f(i)));
            }
        };
        let all: Vec<_> = (0..at_once.min(n)).map(|_| s.spawn(run)).collect();
        all.into_iter().flat_map(|t| t.join().unwrap()).collect()
    });
    all.sort_by_key(|a| a.0);
    all.into_iter().map(|a| a.1).collect()
}

fn point(i: u64) -> Op {
    let mut v = vec![0u8; POINT];
    v.chunks_mut(8).enumerate().for_each(|(n, c)| c.copy_from_slice(&(i ^ (n as u64) << 32).to_le_bytes()));
    Op::Put(i.to_be_bytes().to_vec(), v)
}

/// Splits points over the directories.
fn part_of(i: u64, n: usize) -> usize {
    (i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 33) as usize % n
}

fn spread(mut times: Vec<Duration>) -> String {
    times.sort();
    let at = |p: usize| times[(times.len() * p / 100).min(times.len() - 1)].as_secs_f64() * 1e3;
    format!("median {:.1} ms, 99 % {:.1} ms", at(50), at(99))
}

type Job = (Vec<Op>, Sender<Result<(), Error>>);

#[test]
#[ignore]
fn writes() {
    let time = Duration::from_secs(8);
    for n in numbers() {
        let place = Place::new("writes");
        let empty = memory();
        let open = |i| Arc::new(Engine::open(place.dir(i, i), Options::default()).unwrap());
        let all = each(n, 16, open);
        all.iter().for_each(|e| drop(e.take_values()));
        println!("{n} directories: {} MB of memory while empty", memory().saturating_sub(empty));
        for (what, clients, size) in [("100 points", 4, 100), ("1 point", 16, 1)] {
            let (before, cpu, stop) = (requests(), busy(), AtomicBool::new(false));
            let run = |client: usize| {
                // One thread per directory, as asynchronous code would wait for all parts.
                let send: Vec<Sender<Job>> = all
                    .iter()
                    .filter(|_| size > 1)
                    .map(|e| {
                        let ((tx, rx), e) = (channel::<Job>(), e.clone());
                        std::thread::spawn(move || {
                            rx.iter().for_each(|(ops, done)| drop(done.send(e.write(ops))))
                        });
                        tx
                    })
                    .collect();
                let (mut i, mut times) = ((client as u64) << 40, Vec::new());
                while !stop.load(Ordering::Relaxed) {
                    let mut parts: BTreeMap<usize, Vec<Op>> = BTreeMap::new();
                    (0..size).for_each(|k| parts.entry(part_of(i + k, n)).or_default().push(point(i + k)));
                    i += size;
                    let start = Instant::now();
                    if size == 1 {
                        let (to, ops) = parts.pop_first().unwrap();
                        all[to].write(ops).unwrap();
                    } else {
                        let (done, wait) = channel();
                        parts.into_iter().for_each(|(to, ops)| send[to].send((ops, done.clone())).unwrap());
                        drop(done);
                        wait.iter().for_each(|r| r.unwrap());
                    }
                    times.push(start.elapsed());
                }
                times
            };
            let times: Vec<Vec<Duration>> = std::thread::scope(|s| {
                let run = &run;
                let all: Vec<_> = (0..clients).map(|c| s.spawn(move || run(c))).collect();
                std::thread::sleep(time);
                stop.store(true, Ordering::Relaxed);
                all.into_iter().map(|t| t.join().unwrap()).collect()
            });
            let times: Vec<Duration> = times.into_iter().flatten().collect();
            let (count, kinds) = since(&before);
            let points = times.len() as u64 * size;
            println!(
                "  {clients} clients, {what} each: {} points/s, {}; {:.1} requests per write ({kinds}); {} % of a processor",
                points / time.as_secs(),
                spread(times.clone()),
                count as f64 / times.len() as f64,
                (busy() - cpu) / 10 / time.as_secs(),
            );
        }
    }
}

#[test]
#[ignore]
fn start_and_change_of_the_leader() {
    let points = 100_000u64;
    for n in numbers() {
        let place = Place::new("start");
        let old = each(n, 8, |i| {
            let e = Engine::open(place.dir(0, i), Options::default()).unwrap();
            drop(e.take_values());
            let mut own = (0..points).filter(|p| part_of(*p, n) == i).peekable();
            while own.peek().is_some() {
                e.write(own.by_ref().take(500).map(point).collect()).unwrap();
            }
            e.flush().unwrap();
            // What is only in the log.
            e.write((0..20).map(|k| point(1 << 50 | k)).collect()).unwrap();
            e
        });
        let (before, start) = (requests(), Instant::now());
        let load = |i| {
            let mut count = 0u64;
            let f = Follower::open(&place.dir(1, i), &mut |_, _| {
                count += 1;
                Ok(())
            });
            (f.unwrap(), count)
        };
        let loaded = each(n, 4, load);
        assert_eq!(loaded.iter().map(|l| l.1).sum::<u64>(), points + 20 * n as u64);
        println!("{n} directories: {points} points read in {:.0?}, {:?}", start.elapsed(), since(&before));
        let mut standbys: Vec<_> = loaded.into_iter().map(|l| l.0).collect();

        // As a standby polls today, every 15 ms and each directory by itself.
        let (before, cpu, start, mut rounds) = (requests(), busy(), Instant::now(), 0);
        while start.elapsed() < Duration::from_secs(5) {
            let round = Instant::now();
            for (i, f) in standbys.iter_mut().enumerate() {
                Beat::read(&place.dir(1, i));
                assert!(f.poll(0).unwrap().is_empty());
            }
            rounds += 1;
            std::thread::sleep(Duration::from_millis(15).saturating_sub(round.elapsed()));
        }
        let (count, kinds) = since(&before);
        println!(
            "  idle standby: {} rounds/s, {} requests/s ({kinds}), {} % of a processor",
            rounds / 5,
            count / 5,
            (busy() - cpu) / 50
        );
        let (before, start) = (requests(), Instant::now());
        for (i, e) in old.iter().enumerate() {
            Beat::default().write(&place.dir(0, i)).unwrap();
            assert!(e.is_owner());
        }
        println!("  one sign of life for each: {:.1?}, {:?}", start.elapsed(), since(&before));

        // The old leaders are not told, as if they were frozen.
        let standbys: Vec<_> = standbys.into_iter().map(|f| std::sync::Mutex::new(Some(f))).collect();
        let (before, start) = (requests(), Instant::now());
        let new = each(n, 16, |i| {
            let start = Instant::now();
            match standbys[i].lock().unwrap().take().unwrap().take_over().unwrap() {
                Takeover::Done(e, _) => (e, start.elapsed()),
                Takeover::Lost => panic!("nobody else is there"),
            }
        });
        let all = start.elapsed();
        println!("  took over all in {all:.0?}, {:?}", since(&before));
        println!("  each: {}", spread(new.iter().map(|x| x.1).collect()));
        for (e, _) in &new {
            e.write(vec![point(1 << 51)]).unwrap();
        }
        assert!(old.iter().all(|e| matches!(e.write(vec![point(1 << 52)]), Err(Error::Fenced))));
    }
}

fn files(dir: &Path) -> BTreeSet<String> {
    let names = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap());
    names.collect()
}

/// A standby decides to take over, stands still, and goes on after others have led for a
/// while. The version that it wants to publish existed, but was removed since.
#[test]
#[ignore = "fails: a claim does not notice that newer versions exist"]
fn a_claim_that_comes_very_late_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let leader = Engine::open(dir.path(), Options::default()).unwrap();
    leader.write(vec![point(1)]).unwrap();
    let mut late = Follower::open(dir.path(), &mut |_, _| Ok(())).unwrap();
    // Logs stay, as they do while the backup storage cannot be reached.
    leader.record().unwrap();
    for i in 2..14 {
        leader.write(vec![point(i)]).unwrap();
        leader.flush().unwrap();
    }
    let before = files(dir.path());
    let Ok(Takeover::Done(e, _)) = late.take_over() else {
        // The leader goes on as if nothing had happened.
        return leader.write(vec![point(100)]).unwrap();
    };
    let gone: Vec<_> = before.difference(&files(dir.path())).cloned().collect();
    let written = e.write(vec![point(100)]);
    println!("the late one writes: {written:?}, the leader: {:?}", leader.write(vec![point(101)]));
    println!("removed by the late one: {gone:?}");
    drop((e, leader));
    let found = Engine::open(dir.path(), Options::default());
    let there = found.is_ok_and(|f| (1..14).chain([100]).all(|i: u64| f.get(&i.to_be_bytes()).is_some()));
    assert!(there, "acknowledged writes are lost");
}

/// How many syncs the storage does at the same time, without the engine, and what a look at
/// many files `OWNER` costs.
#[test]
#[ignore]
fn syncs() {
    use std::io::Write;
    let time = Duration::from_secs(4);
    for n in numbers() {
        let place = Place::new("syncs");
        for i in 0..n {
            std::fs::create_dir_all(place.dir(0, i)).unwrap();
            Beat::default().write(&place.dir(0, i)).unwrap();
        }
        let start = Instant::now();
        let times = each(n, n, |i| {
            let mut f = std::fs::File::create(place.dir(i, 0).join(format!("{i}"))).unwrap();
            let mut times = Vec::new();
            while start.elapsed() < time {
                let one = Instant::now();
                f.write_all(&[7; 4096]).unwrap();
                f.sync_data().unwrap();
                times.push(one.elapsed());
            }
            times
        });
        let times: Vec<Duration> = times.into_iter().flatten().collect();
        println!("{n} files: {} syncs/s, {}", times.len() / 4, spread(times));
        let looks = (0..20).map(|_| {
            let start = Instant::now();
            each(n, 16, |i| assert!(Beat::read(&place.dir(0, i)).is_some()));
            start.elapsed()
        });
        println!("  a look at {n} files, 16 at a time: {}", spread(looks.collect()));
    }
}
