//! The work in the background: search indexes, payloads in files, and the room of deleted points.
use super::*;

/// Moves payloads between memory and files, and saves room. Searches and changes go on.
pub(super) fn payloads(part: &RwLock<Inner>) {
    loop {
        let (job, generation) = {
            let inner = part.read();
            (inner.payload_job(), inner.generation)
        };
        let Some(job) = job else { return };
        let moved = job.run();
        let mut inner = write_soon(part);
        if inner.generation == generation {
            inner.payloads_moved(moved);
        }
    }
}

/// Reads the stored search indexes of one part. The files of indexes that were given up go.
pub(super) fn restore(db: &Weak<Db>, c: &Collection, number: usize, dir: &Path, tried: &mut Tried) {
    let (part, owner) = (&c.parts[number], &c.owner(number));
    let (wanted, generation, outdated) = {
        let inner = part.read();
        (inner.graphs_wanted(), inner.generation, inner.any_outdated())
    };
    if outdated {
        let names = write_soon(part).graphs_outdated();
        // Standbys read the files of the leader and leave them alone.
        if db.upgrade().is_some_and(|db| db.owns_files()) {
            names.iter().for_each(|name| stored::remove(dir, owner, name));
        }
    }
    for name in wanted {
        if tried.insert((owner.clone(), generation, name.clone())) {
            let start = std::time::Instant::now();
            if let Some((g, generation)) = stored::load(dir, owner, part, &name) {
                let (all, open) = (g.slots, g.open.len());
                let used = write_soon(part).graph_restore(&name, g, generation);
                if used {
                    println!("search index of {all} points read in {:.1?}, {open} to add", start.elapsed());
                }
                memory::give_back();
            }
        }
    }
}

/// Work on the indexes and caches of one part, with some steps for its search index. None if
/// the storage was closed, else whether more steps are left.
pub(super) fn index_part(
    db: &Weak<Db>,
    c: &Collection,
    number: usize,
    dir: &Path,
    tried: &mut Tried,
    threads: usize,
) -> Option<bool> {
    restore(db, c, number, dir, tried);
    let (part, owner) = (&c.parts[number], &c.owner(number));
    let grown = {
        let inner = part.read();
        // An index in the middle of its steps is stored when they are done.
        if inner.index_begun() {
            Vec::new()
        } else {
            inner.graphs_grown()
        }
    };
    for name in grown {
        let db = db.upgrade()?;
        if !db.leads_now() && !db.is_alone_here() {
            break;
        }
        if db.tight().is_some() {
            // It can be built again; the points cannot.
            write_soon(part).graph_is_left(&name);
            continue;
        }
        let leads = || db.owns_files();
        match stored::save(dir, owner, part, &name, &leads) {
            Ok(true) => write_soon(part).graph_is_stored(&name),
            Ok(false) => {}
            Err(e) => {
                eprintln!("search index: {e}; it will be built again after a restart");
                write_soon(part).graph_is_left(&name);
            }
        }
    }
    payloads(part);
    let short = memory::short(0).is_some();
    for _ in 0..STEPS {
        // Changes wait for one step at a time.
        let _hold = c.gate.hold();
        let inner = part.read();
        if short || c.gate.is_closed() || !inner.needs_mending() {
            break;
        }
        inner.mend(threads);
    }
    if number == 0 && (short || c.outdated() || c.can_leave()) {
        let _hold = c.gate.hold();
        if !c.gate.is_closed() {
            c.compact(short, true);
        }
    }
    let (begun, due) = {
        let inner = part.read();
        (inner.index_begun(), inner.index_due())
    };
    // While points are added all the time, the steps still come to an end: nodes for the next
    // ones are reserved after the index was stored.
    if !begun {
        if !due {
            return Some(false);
        }
        // Searches that overlap all the time never leave the lock free, so a try is not enough.
        write_soon(part).index_reserve();
    }
    for _ in 0..STEPS {
        // Changes would shift the slots, so hold them off for one step.
        let _hold = c.gate.hold();
        let done = part.read().index_step(threads);
        if c.gate.is_closed() || done.is_empty() {
            return Some(false);
        }
        write_soon(part).index_commit(done, threads);
    }
    Some(true)
}

/// A turn for every part of all collections. None if the storage was closed, else whether steps
/// are left for any of them.
pub(super) fn index_all_parts(
    db: &Weak<Db>,
    all: &[Arc<Collection>],
    dir: &Path,
    tried: &mut Tried,
    threads: usize,
) -> Option<bool> {
    // Reading a stored index takes moments, so none of them waits while another one is built.
    for c in all {
        (0..c.parts.len()).for_each(|part| restore(db, c, part, dir, tried));
    }
    let mut left = false;
    for c in all {
        for part in 0..c.parts.len() {
            left |= index_part(db, c, part, dir, tried, threads)?;
        }
    }
    Some(left)
}

pub(super) fn index_loop(db: Weak<Db>) {
    let threads = std::thread::available_parallelism().map_or(1, |n| (n.get() / 2).clamp(1, 16));
    let mut tried = Tried::new();
    let mut told: Option<Instant> = None;
    while let Some(strong) = db.upgrade() {
        if let Some((used, limit)) = memory::short(0) {
            // A standby takes over every change however little is left, so somebody has to know.
            if told.is_none_or(|at| at.elapsed() > Duration::from_secs(600)) {
                eprintln!("memory is short: {} of {} MB are in use", used >> 20, limit >> 20);
                told = Some(Instant::now());
            }
        }
        let all: Vec<_> = strong.collections.read().values().cloned().collect();
        let dir = strong.dir.clone();
        drop(strong);
        match index_all_parts(&db, &all, &dir, &mut tried, threads) {
            None => return,
            Some(true) => {}
            Some(false) => std::thread::sleep(Duration::from_millis(100)),
        }
    }
}

/// Parts, generations and vector names whose files were looked at.
pub(super) type Tried = HashSet<(String, u64, String)>;

/// So many steps a part gets for its search index before the next part has its turn.
pub(super) const STEPS: usize = 8;

impl Db {
    pub(super) fn start_indexing(self: &Arc<Db>) -> Result<(), Error> {
        let weak = Arc::downgrade(self);
        std::thread::Builder::new().name("indexer".into()).spawn(move || {
            // One damaged collection must not stop the index of all others.
            let run = || index_loop(weak.clone());
            while std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)).is_err() {
                eprintln!("the indexer failed; starting it again");
                std::thread::sleep(Duration::from_secs(5));
            }
        })?;
        Ok(())
    }
}
