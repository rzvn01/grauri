//! Test helper. `write <dir> <threads>` writes numbered batches forever and
//! prints `S <thread> <n>` before and `A <thread> <n>` after each acknowledged
//! one. `check <dir>` recovers and prints the last batch of every thread.
use std::io::Write;
use std::sync::Arc;
use vecstore::{Engine, Op, Options};

fn options() -> Options {
    Options { flush_bytes: 64 << 10, max_segments: 4, ..Options::default() }
}

fn say(line: String) {
    let mut out = std::io::stdout().lock();
    let _ = out.write_all(line.as_bytes());
    let _ = out.flush();
}

fn body(n: u64) -> Vec<u8> {
    let mut v = n.to_le_bytes().to_vec();
    v.extend((0..500 + n % 700).map(|i| (n.wrapping_mul(31).wrapping_add(i)) as u8));
    v
}

fn last(e: &Engine, t: u64) -> u64 {
    let read = |part: &str| {
        let v = e.get(format!("{part}/{t}").as_bytes());
        v.map(|v| {
            let n = u64::from_le_bytes(v[..8].try_into().unwrap());
            assert_eq!(v, body(n), "value content is wrong");
            n
        })
    };
    // Both keys are written in one batch and must never differ.
    assert_eq!(read("a"), read("b"), "batch of thread {t} is not atomic");
    read("a").unwrap_or(0)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let engine = match Engine::open(&args[2], options()) {
        Ok(e) => Arc::new(e),
        Err(e) => {
            eprintln!("open failed: {e}");
            std::process::exit(3);
        }
    };
    if args[1] == "check" {
        for t in 0..64 {
            let n = last(&engine, t);
            // Every recent history entry up to the last batch must exist.
            for i in n.saturating_sub(19).max(1)..=n {
                let v = engine.get(format!("h/{t}/{i}").as_bytes());
                assert_eq!(v, Some(body(i)), "missing history {t}/{i}");
            }
            if n > 20 {
                let gone = engine.get(format!("h/{t}/{}", n - 20).as_bytes());
                assert!(gone.is_none(), "deleted key {t}/{} came back", n - 20);
            }
            say(format!("L {t} {n}\n"));
        }
        return;
    }
    say("READY\n".into());
    let threads: u64 = args[3].parse().unwrap();
    let starts: Vec<u64> = (0..threads).map(|t| last(&engine, t)).collect();
    // From here on merges have to read the segments back from disk.
    engine.take_values();
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let e = engine.clone();
            let mut n = starts[t as usize];
            std::thread::spawn(move || loop {
                n += 1;
                let mut ops = vec![
                    Op::Put(format!("a/{t}").into(), body(n)),
                    Op::Put(format!("h/{t}/{n}").into(), body(n)),
                    Op::Put(format!("b/{t}").into(), body(n)),
                ];
                if n > 20 {
                    ops.push(Op::Delete(format!("h/{t}/{}", n - 20).into()));
                }
                say(format!("S {t} {n}\n"));
                if let Err(e) = e.write(ops) {
                    say(format!("E {t} {n} {e}\n"));
                    return;
                }
                say(format!("A {t} {n}\n"));
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}
