# Contributing

Questions, faults and ideas are welcome as issues. Please report [security problems](SECURITY.md) privately.

For a fault, say which version you use (`GET /` shows it), how it is installed, what you did, what happened and what you expected. A request that shows the fault is worth more than a long description.

## Build and test

You need Rust (stable) on Linux, and Node 24 only for the dashboard.

```sh
cargo build --release
cargo fmt --check && cargo clippy --all-targets -- -D warnings
cargo test --release
```

The Python tests ask a running program over REST and gRPC. `tests/run.sh --list` shows them with what they need, and `tests/run.sh <test> ...` runs some of them:

```sh
pip install -r tests/requirements.txt
GRAURI_BIN=target/release/grauri tests/run.sh names documents explain
```

The [technical notes](docs/technical.md#tests) describe every test. After a change in `ui/`, run `npm ci && npm run build` there on Linux and commit the files in `web/`: on other systems, colours are rounded differently, and the check of the workflow fails. After a change of `Cargo.lock`, run `python3 licenses.py` before that.

## Where things are

| Folder or file | What is in it |
| --- | --- |
| `src/engine/` | Storage: the log, segments, the manifest, who may write |
| `src/ha.rs`, `src/follow.rs`, `src/group/` | Leader and standbys on one volume, and groups with a volume for each pod |
| `src/storage.rs` | Watches whether the storage still answers |
| `src/db/` | Collections, changes, snapshots, restores, and the work in the background |
| `src/collection/`, `src/column.rs`, `src/hnsw.rs` | Points in memory, vectors and the search index |
| `src/query.rs`, `src/filter.rs`, `src/parts.rs` | Queries and filters |
| `src/far/` | Collections that are divided over several installations |
| `src/api.rs`, `src/grpc.rs` | The two interfaces. gRPC turns its messages into the requests of REST |
| `src/rights.rs`, `src/access.rs`, `src/accounts.rs` | Who may do what |
| `src/backup/`, `src/s3.rs` | Backups |
| `src/bin/grauri/` | The program: settings, the HTTP server, the dashboard |
| `ui/`, `web/` | The dashboard and what is built from it |
| `charts/grauri/` | The Helm chart |

## Changes

- A change that repairs a fault comes with a test that fails without it.
- Nothing may lose an acknowledged write. Changes of storage, takeover, backup or rights need the tests in `tests/nfs`, `tests/group` or `tests/cells` as well.
- Answers follow Qdrant. If something differs on purpose, [docs/compatibility.md](docs/compatibility.md) says so.
- Documentation changes together with the code. [CHANGES.md](CHANGES.md) names what users notice.
- Code of others needs a licence that fits Apache 2.0, and goes into [NOTICE](NOTICE).

Numbers like `GR-12` in the history belong to an internal list of tasks.

By sending a change, you agree that it is published under the [Apache License 2.0](LICENSE).
