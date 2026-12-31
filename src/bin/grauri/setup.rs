//! Reads the settings and starts what they ask for. A setting that cannot be used ends the program.
use super::*;

/// The port in an address.
pub(super) fn port(address: &str) -> String {
    address.rsplit(':').next().unwrap_or("").to_string()
}

/// What an instance with others needs to know about itself.
pub(super) struct Shared<'a> {
    pub(super) dir: &'a str,
    pub(super) address: &'a str,
    pub(super) grpc: &'a str,
    pub(super) tls: &'a Option<Tls>,
    pub(super) made: &'a Option<Arc<Own>>,
    pub(super) storage: &'a Arc<Storage>,
}

/// The keys of the server, and whether tokens count.
pub(super) fn keys_from_settings() -> Keys {
    let tokens = match env("GRAURI_TOKENS").as_deref() {
        None | Some("false") => false,
        Some("true") => true,
        Some(_) => exit_with("GRAURI_TOKENS must be true or false", 2),
    };
    for name in ["GRAURI_API_KEY", "GRAURI_READ_ONLY_API_KEY"] {
        if std::env::var(name).is_ok_and(|v| v.is_empty()) {
            exit_with(format!("{name} is set but empty. Remove it if everybody may have access"), 2);
        }
    }
    let keys = Keys { full: env("GRAURI_API_KEY"), read_only: env("GRAURI_READ_ONLY_API_KEY"), tokens };
    if tokens && keys.full.is_none() {
        exit_with("GRAURI_TOKENS needs a GRAURI_API_KEY", 2);
    }
    if keys.read_only.is_some() && (keys.full.is_none() || keys.full == keys.read_only) {
        exit_with("GRAURI_READ_ONLY_API_KEY needs a different GRAURI_API_KEY", 2);
    }
    keys
}

/// The certificate of the operator, if there is one.
pub(super) fn tls_from_settings() -> Option<Tls> {
    match (env("GRAURI_TLS_CERT"), env("GRAURI_TLS_KEY")) {
        (None, None) => None,
        (Some(c), Some(k)) => Some(Tls::new(c.into(), k.into()).unwrap_or_else(|e| exit_with(e, 2))),
        _ => exit_with("GRAURI_TLS_CERT and GRAURI_TLS_KEY must be set together", 2),
    }
}

/// Backups to S3.
pub(super) fn backup_from_settings() -> Option<Backup> {
    env("GRAURI_BACKUP_URL").map(|url| {
        let need = |n: &str| env(n).unwrap_or_else(|| exit_with(format!("GRAURI_BACKUP_URL needs {n}"), 2));
        let number = |n: &str, default: u64, max: u64| match env(n).map(|v| v.parse::<u64>()) {
            None => default,
            Some(Ok(v)) if (1..=max).contains(&v) => v,
            Some(_) => exit_with(format!("{n} must be a number from 1 to {max}"), 2),
        };
        let settings = s3::Settings {
            url,
            region: env("GRAURI_BACKUP_REGION").unwrap_or_else(|| "us-east-1".into()),
            access_key: need("GRAURI_BACKUP_ACCESS_KEY"),
            secret_key: need("GRAURI_BACKUP_SECRET_KEY"),
            ca: env("GRAURI_BACKUP_CA"),
        };
        // 0 turns these off.
        let optional = |n: &str, default: u64, least: u64, max: u64| match env(n).map(|v| v.parse::<u64>()) {
            None => default,
            Some(Ok(v)) if v == 0 || (least..=max).contains(&v) => v,
            Some(_) => exit_with(format!("{n} must be 0 or a number from {least} to {max}"), 2),
        };
        let seconds = std::time::Duration::from_secs;
        let plan = Plan {
            every: seconds(3600 * number("GRAURI_BACKUP_HOURS", 24, 744)),
            keep_days: number("GRAURI_BACKUP_KEEP_DAYS", 14, 3650) as i64,
            check: seconds(3600 * optional("GRAURI_BACKUP_CHECK_HOURS", 168, 1, 744)),
            logs: seconds(optional("GRAURI_BACKUP_LOG_SECONDS", 0, 5, 3600)),
        };
        let s3 = s3::S3::new(settings).unwrap_or_else(|e| exit_with(format!("GRAURI_BACKUP_URL: {e}"), 2));
        Backup::new(s3, plan, tokio::runtime::Handle::current())
    })
}

/// Finds the models that turn texts into vectors.
pub(super) fn load_models() {
    if let Some(models) = env("GRAURI_MODELS") {
        match models::set_directory(models.clone().into()) {
            Ok(names) => {
                println!("models: {}", names.join(", "));
                models::warm();
            }
            Err(e) => exit_with(format!("GRAURI_MODELS: {models}: {e}"), 2),
        }
    }
}

/// Starts checking the accuracy of searches, and says how long a move may take.
pub(super) fn set_times() {
    match env("GRAURI_RECALL_SECONDS").map(|v| v.parse::<u64>()) {
        None => recall::start(10),
        Some(Ok(0)) => {}
        Some(Ok(n)) if (2..=86400).contains(&n) => recall::start(n),
        Some(_) => exit_with("GRAURI_RECALL_SECONDS must be 0 or a number from 2 to 86400", 2),
    }
    match env("GRAURI_MOVE_SECONDS").map(|v| v.parse::<u64>()) {
        None => {}
        Some(Ok(n)) if (1..=3600).contains(&n) => far::set_move_time(n),
        Some(_) => exit_with("GRAURI_MOVE_SECONDS must be a number from 1 to 3600", 2),
    }
}

/// With several instances: how the others reach this one. Returns its host as well.
pub(super) fn join_others(host: String, shared: &Shared) -> (Arc<Ha>, String) {
    let host = if host.contains(':') && !host.starts_with('[') { format!("[{host}]") } else { host };
    let seconds = match env("GRAURI_TAKEOVER_SECONDS").map(|v| v.parse::<u64>()) {
        None => 5,
        Some(Ok(n)) if (2..=300).contains(&n) => n,
        Some(_) => exit_with("GRAURI_TAKEOVER_SECONDS must be a number from 2 to 300", 2),
    };
    let ha = Arc::new(Ha::new(Settings {
        address: format!("{host}:{}", port(shared.address)),
        grpc: format!("{host}:{}", port(shared.grpc)),
        timeout: std::time::Duration::from_secs(seconds),
    }));
    if let Some(tls) = shared.tls {
        *ha.fingerprint.lock() = tls.fingerprint();
        if ha.fingerprint.lock().is_empty() {
            exit_with("the certificate cannot be read again", 2);
        }
        ha.strict.store(true, Ordering::Relaxed);
    } else if let Some(made) = shared.made {
        ha.fingerprint.lock().clone_from(&made.fingerprint);
    }
    if let Some(all) = env("GRAURI_GROUP") {
        ha.join(open_group(all, &host, seconds, shared));
    }
    (ha, host)
}

/// A group, in which every instance has a volume of its own.
fn open_group(all: String, host: &str, seconds: u64, shared: &Shared) -> Arc<Group> {
    let need = |n: &str| env(n).unwrap_or_else(|| exit_with(format!("GRAURI_GROUP needs {n}"), 2));
    let all: Vec<String> = all.split(',').map(|a| a.trim().to_string()).collect();
    if all.len() < 3 || all.len().is_multiple_of(2) || all.iter().any(|a| !a.contains(':')) {
        exit_with("GRAURI_GROUP must name an odd number of pods, 3 or more, each as name.service:port", 2);
    }
    if env("GRAURI_BACKUP_LOG_SECONDS").is_some_and(|n| n != "0") {
        exit_with("GRAURI_BACKUP_LOG_SECONDS does not work with GRAURI_GROUP", 2);
    }
    let own = group::Member {
        name: need("HOSTNAME"),
        address: format!("{host}:{}", port(shared.address)),
        grpc: format!("{host}:{}", port(shared.grpc)),
    };
    let settings = group::Settings {
        own,
        all,
        secret: need("GRAURI_API_KEY"),
        timeout: std::time::Duration::from_secs(seconds),
        fingerprint: shared.tls.as_ref().map(Tls::fingerprint).unwrap_or_default(),
        made: shared.made.as_ref().map(|o| o.fingerprint.clone()).unwrap_or_default(),
        storage: shared.storage.clone(),
    };
    let runtime = tokio::runtime::Handle::current();
    let group = Group::open(shared.dir.as_ref(), settings, runtime);
    group.unwrap_or_else(|e| exit_with(format!("GRAURI_GROUP: {e}"), 3))
}

/// The other cells, for the front.
pub(super) fn cells_from_settings() -> Option<Vec<String>> {
    env("GRAURI_CELLS").map(|all| {
        let all: Vec<String> = all.split(',').map(|a| a.trim().to_string()).collect();
        if all.iter().any(|a| !a.contains(':') || a.contains('/')) {
            exit_with("GRAURI_CELLS must name the other cells, each as name:port", 2);
        }
        grauri::filter::KEEP.store(true, Ordering::Relaxed);
        all
    })
}

/// Lets the front ask the other cells, and keeps their parts in line.
pub(super) fn connect_cells(
    db: &Arc<Db>,
    others: &[String],
    key: Option<String>,
    expected: Option<Arc<std::sync::Mutex<String>>>,
) {
    let runtime = tokio::runtime::Handle::current();
    let _ = db.cells.set(far::Cells::connect(db, others, key, expected, runtime));
    let weak = Arc::downgrade(db);
    let tend = move || {
        while let Some(db) = weak.upgrade() {
            db.tend_cells();
            drop(db);
            std::thread::sleep(std::time::Duration::from_secs(10));
        }
    };
    std::thread::Builder::new().name("cells".into()).spawn(tend).expect("thread starts");
}

/// Reads the certificate again from time to time, and tells everybody who has to know.
pub(super) fn renew_certificates(
    tls: Tls,
    shown: Option<Arc<std::sync::Mutex<String>>>,
    ha: Option<Arc<Ha>>,
    with_cells: bool,
) {
    let notice = Box::new(move |f: String| {
        if let Some(shown) = &shown {
            let mut own = shown.lock().unwrap();
            let last = own.split(',').next().unwrap_or_default().to_string();
            if last != f {
                *own = format!("{f},{last}");
            }
        }
        if let Some(h) = &ha {
            h.fingerprint.lock().clone_from(&f);
            h.group().iter().for_each(|g| g.renew_certificate(&f));
        }
    });
    // Other cells can show a new certificate before this server has read it.
    let every = if with_cells { 5 } else { 60 };
    tokio::spawn(tls.renew(std::time::Duration::from_secs(every), notice));
}
