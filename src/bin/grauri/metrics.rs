//! The metrics for Prometheus.
use super::*;

pub(super) static REQUESTS: AtomicU64 = AtomicU64::new(0);

pub(super) static FAILURES: AtomicU64 = AtomicU64::new(0);

/// Counts a finished gRPC request.
pub(super) fn count(failed: bool) {
    REQUESTS.fetch_add(1, Ordering::Relaxed);
    FAILURES.fetch_add(failed as u64, Ordering::Relaxed);
}

pub(super) fn metrics(app: &App) -> String {
    let mut out = format!(
        "# TYPE grauri_requests_total counter\ngrauri_requests_total {}\n# TYPE grauri_request_failures_total counter\ngrauri_request_failures_total {}\n# TYPE grauri_points gauge\n# TYPE grauri_indexed_vectors gauge\n",
        REQUESTS.load(Ordering::Relaxed), FAILURES.load(Ordering::Relaxed));
    out += &format!(
        "# TYPE grauri_refused_requests_total counter\ngrauri_refused_requests_total {}\n# TYPE grauri_wrong_passwords_total counter\ngrauri_wrong_passwords_total {}\n",
        grauri::access::REFUSED.load(Ordering::Relaxed),
        grauri::access::WRONG.load(Ordering::Relaxed)
    );
    let pages = std::fs::read_to_string("/proc/self/statm").ok();
    if let Some(n) = pages.and_then(|s| s.split(' ').nth(1)?.parse::<u64>().ok()) {
        out += &format!(
            "# TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes {}\n",
            n * 4096
        );
    }
    if let Some(limit) = memory::limit() {
        out += &format!(
            "# TYPE grauri_memory_used_bytes gauge\ngrauri_memory_used_bytes {}\n# TYPE grauri_memory_limit_bytes gauge\ngrauri_memory_limit_bytes {limit}\n# TYPE grauri_memory_reserve_bytes gauge\ngrauri_memory_reserve_bytes {}\n",
            memory::used(),
            memory::reserve(limit)
        );
    }
    let silent = app.storage.silent().as_secs();
    out += &format!("# TYPE grauri_storage_silent_seconds gauge\ngrauri_storage_silent_seconds {silent}\n");
    if let Some((free, total)) = app.storage.room() {
        let reserve = grauri::storage::reserve(total);
        out += &format!(
            "# TYPE grauri_disk_free_bytes gauge\ngrauri_disk_free_bytes {free}\n# TYPE grauri_disk_size_bytes gauge\ngrauri_disk_size_bytes {total}\n# TYPE grauri_disk_reserve_bytes gauge\ngrauri_disk_reserve_bytes {reserve}\n"
        );
    }
    let stopped = app.db.writes_stopped().is_some() as u8;
    out += &format!("# TYPE grauri_writes_stopped gauge\ngrauri_writes_stopped {stopped}\n");
    if let Some(ha) = &app.db.ha {
        out += &format!(
            "# TYPE grauri_leader gauge\ngrauri_leader {}\n",
            (ha.state().leading && !app.storage.is_behind()) as u8
        );
        if let Some(m) = ha.group().and_then(|g| g.metrics()) {
            let config = m.membership_config.membership();
            let (voters, learners) = (config.voter_ids().count(), config.non_write_voter_ids().count());
            for (name, v) in
                [("voters", voters as u64), ("learners", learners as u64), ("term", m.current_term)]
            {
                out += &format!("# TYPE grauri_group_{name} gauge\ngrauri_group_{name} {v}\n");
            }
        }
    }
    if let Some(b) = app.db.backup.get().filter(|_| !app.storage.hangs() && app.db.still_leads()) {
        for (name, kind, v) in [
            ("backup_last_success_timestamp_seconds", "gauge", b.last.load(Ordering::Relaxed).max(0) as u64),
            ("backup_failures_total", "counter", b.failures.load(Ordering::Relaxed)),
            ("backup_size_bytes", "gauge", b.size.load(Ordering::Relaxed)),
            ("backup_uploaded_bytes", "gauge", b.uploaded.load(Ordering::Relaxed)),
            ("backup_check_last_success_timestamp_seconds", "gauge", b.proven.load(Ordering::Relaxed) as u64),
            ("backup_check_failures_total", "counter", b.check_failures.load(Ordering::Relaxed)),
            ("backup_log_last_success_timestamp_seconds", "gauge", b.log_last.load(Ordering::Relaxed) as u64),
            ("backup_log_failures_total", "counter", b.log_failures.load(Ordering::Relaxed)),
        ] {
            if name.starts_with("backup_log") && !b.copies_logs() {
                continue;
            }
            // A new leader knows these times only after it has asked the bucket or copied a log:
            // 0 is no answer yet, and 1 a bucket without a backup.
            if name.ends_with("timestamp_seconds") && v <= 1 {
                continue;
            }
            out += &format!("# TYPE grauri_{name} {kind}\ngrauri_{name} {v}\n");
        }
    }
    let parts = app.db.parts_held();
    out += &format!("# TYPE grauri_parts gauge\ngrauri_parts {parts}\n");
    for (name, _) in recall::NAMES {
        out += &format!("# TYPE grauri_{name} counter\n");
    }
    for name in app.db.names() {
        if let Ok(c) = app.db.get(&name) {
            // Parts in other cells may not answer, and nobody waits for long.
            let ask = || {
                let parts = c.read();
                Ok((parts.count(None), parts.state().indexed))
            };
            let time = std::time::Duration::from_secs(3);
            let Ok((points, indexed)) = limits::run_for(time, ask).0 else { continue };
            let label = name.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
            out += &format!("grauri_points{{collection=\"{label}\"}} {}\ngrauri_indexed_vectors{{collection=\"{label}\"}} {}\n", points, indexed);
            for (name, count) in recall::NAMES {
                out += &format!(
                    "grauri_{name}{{collection=\"{label}\"}} {}\n",
                    count(&c.recall).load(Ordering::Relaxed)
                );
            }
        }
    }
    out
}
