use flate2::{write::GzEncoder, Compression};
use std::fmt::Write;
use std::io::Write as _;
use std::path::{Path, PathBuf};

fn files(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for f in std::fs::read_dir(dir)? {
        let p = f?.path();
        if p.is_dir() {
            files(&p, out)?;
        } else {
            out.push(p);
        }
    }
    Ok(())
}

fn packed(file: &Path, name: &str) -> std::io::Result<Option<PathBuf>> {
    if name.ends_with(".woff2") {
        return Ok(None);
    }
    let mut to = GzEncoder::new(Vec::new(), Compression::best());
    to.write_all(&std::fs::read(file)?)?;
    let out = std::env::var("OUT_DIR").map_err(std::io::Error::other)?;
    let path = PathBuf::from(out).join(name.replace('/', "-") + ".gz");
    std::fs::write(&path, to.finish()?)?;
    Ok(Some(path))
}

/// Puts the files of the dashboard into the program.
fn pages() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=web");
    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("web");
    let mut all = Vec::new();
    files(&root, &mut all)?;
    all.sort();
    let mut out = String::from(
        "type Page = (&'static str, &'static [u8], Option<&'static [u8]>);\nstatic PAGES: &[Page] = &[\n",
    );
    for p in all {
        let name = p.strip_prefix(&root)?.to_string_lossy().replace('\\', "/");
        let packed = packed(&p, &name)?.map(|p| format!("include_bytes!({:?})", p.to_string_lossy()));
        let packed = packed.map_or("None".into(), |p| format!("Some({p})"));
        writeln!(out, "    ({name:?}, include_bytes!({:?}), {packed}),", p.to_string_lossy())?;
    }
    out += "];\n";
    std::fs::write(PathBuf::from(std::env::var("OUT_DIR")?).join("pages.rs"), out)?;
    Ok(())
}

/// Names the commit of the sources: `GRAURI_COMMIT`, or what git says where a `.git` is, or "unknown".
/// From git, sources with changes that no commit has get the ending "-dirty".
fn commit() -> String {
    println!("cargo::rerun-if-env-changed=GRAURI_COMMIT");
    let given = std::env::var("GRAURI_COMMIT").unwrap_or_default();
    if let Some(name) = given.split_whitespace().next() {
        return name.to_string();
    }
    if !Path::new(".git").exists() {
        return "unknown".into();
    }
    let git = |args: &[&str]| {
        // The folder may belong to another user, as in a container.
        let first = ["--no-optional-locks", "-c", "safe.directory=*"];
        let out = std::process::Command::new("git").args(first).args(args).output().ok()?;
        let text = String::from_utf8(out.stdout).ok()?.trim().to_string();
        (out.status.success() && !text.is_empty()).then_some(text)
    };
    // The head and its record change with every commit and with every change of the branch.
    for file in ["HEAD", "logs/HEAD"] {
        if let Some(path) = git(&["rev-parse", "--git-path", file]).filter(|p| Path::new(p).exists()) {
            println!("cargo::rerun-if-changed={path}");
        }
    }
    let mut changes = vec!["status", "--porcelain", "--"];
    for part in ["src", "web", "proto", "build.rs", "Cargo.toml", "Cargo.lock"] {
        println!("cargo::rerun-if-changed={part}");
        changes.push(part);
    }
    let Some(head) = git(&["rev-parse", "HEAD"]) else { return "unknown".into() };
    head + if git(&changes).is_some() { "-dirty" } else { "" }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    pages()?;
    println!("cargo::rustc-env=GRAURI_COMMIT={}", commit());
    println!("cargo::rerun-if-changed=proto");
    let files =
        ["collections_service.proto", "points_service.proto", "snapshots_service.proto", "health.proto"];
    let set = protox::compile(files, ["proto"])?;
    tonic_prost_build::configure().build_client(false).compile_fds(set)?;
    Ok(())
}
