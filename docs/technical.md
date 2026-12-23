# Technical notes

All settings are in [settings.md](settings.md), differences to Qdrant in [compatibility.md](compatibility.md).

## Storage

NFS differs from a local disk in three ways: writes can be lost between the client's memory and the server, two machines can open the same files, and writing through memory maps fails without an error. Grauri is built around these.

1. A write goes to an append-only log and is synced. Writes that arrive together are synced together.
2. After the sync, Grauri reads the file `OWNER` again, directly from the server: a copy in the memory of the NFS client can be outdated. If another instance has taken over, the write is refused and the process stops. Only then is the write acknowledged.
3. When the log reaches 64 MiB, its changes are written as an immutable, sorted segment. Segments of similar size are merged.
4. A manifest lists the current segments and the log. Each version is created with a hard link, which fails on the server if that version exists, so two instances can never both publish.

At start, an instance claims the directory with a new manifest version, writes its token to `OWNER` and then reads the log. Everything the previous instance acknowledged was synced before, so it is found.

All files have checksums. An incomplete end of the log is dropped, because it was never acknowledged. Damage to acknowledged data stops the start with the name of the file.

After a failed write or sync, the process accepts no more writes, because the state of the file is unknown. A single instance has to be restarted; searches keep working until then. With several instances, one of them reads the data again and takes the lead without a restart. 

New data is refused before the disk is full: when less than 5 % is free, at most 512 MB, and on small volumes 160 MB or a quarter. Refused requests get status 507 with the reason. Searches, deletions, restarts and a change of the leader go on, and writes start again as soon as there is room. Deleted data leaves the files when they are merged; if room is short, Grauri does that before it refuses anything. The merge itself needs room for what is left, so enlarge the volume if little was deleted.

If something else fills the disk completely, a write can fail. Then free some space first, a single instance does not start without it.

## High availability

Several instances use the same directory. One leads, the others are standbys.

- The leader writes. A standby reads the leader's log from the shared directory, a few milliseconds behind, and answers searches from its own memory.
- A standby sends writes to the leader and passes the answer on. Clients can use any instance.
- The leader writes a sign of life to the file `LEADER` twice a second. After `GRAURI_TAKEOVER_SECONDS` without one, a standby takes over. It reads the rest of the log, so every acknowledged write is there.
- A leader that is told to stop hands over at once.
- The sign of life is only a hint. Who may write is decided by the manifest and `OWNER`, so a leader that was frozen or cut off cannot have a write acknowledged after it was replaced. It checks this before every answer to a write.

Reads on a standby can be slightly behind. After a write, the instance that passed on its answer does not show older data: until its own copy has caught up, it sends reads to the leader. Add `consistency=all` to a REST request to have the leader answer.

When a pod or its node fails without warning, new connections through a Kubernetes service can still be sent to the address that is gone. Linux tries again after 1, 3, 7, 15, 31 and 63 seconds, so single connections hang although another pod answers. This is the same for every service. Give clients a connection timeout of a few seconds and let them try again. Upgrades and planned stops are not affected.

While the lead changes, writes wait for up to 20 seconds and are sent again. Requests that create, change or delete collections, aliases, indexes, snapshots or backups are not repeated if the connection broke in between; the client gets an error and has to check.

Measured on Kubernetes with NFS storage and clients that wrote and searched all the time:

| Event | Effect |
| --- | --- |
| Upgrade or planned stop | No write took longer than one second |
| Leader killed | Writes paused for 5 to 8 seconds, searches continued on the other pod |

All instances depend on the one volume. High availability does not replace backups.

## Running it

- With `GRAURI_ADVERTISE` unset, run one instance per data directory. A second one takes over, and the first one stops with exit code 4 at its next write.
- Exit code 2 means that a setting is wrong or an address cannot be used, 3 that the data could not be opened. With high availability, an instance that cannot open the data tries again instead.
- `/readyz` answers when all data is loaded. Searches are complete from the first moment. The search index is read from the folder `index` in the data directory; only what is missing there is built, and until then searches take longer.
- On SIGTERM, open requests are finished first. Nothing is lost if the process is killed instead.
- `/metrics` has `grauri_requests_total`, `grauri_request_failures_total`, `process_resident_memory_bytes`, `grauri_disk_free_bytes`, `grauri_disk_size_bytes` and `grauri_disk_reserve_bytes` (below that, new data is refused), `grauri_leader` (1 on the leader), on the leader `grauri_backup_last_success_timestamp_seconds`, `grauri_backup_failures_total`, `grauri_backup_size_bytes` and `grauri_backup_uploaded_bytes`, and per collection `grauri_points` and `grauri_indexed_vectors`.

## Memory

Vectors, the index and payloads are in memory. Measured with one million points of 384 dimensions and four small payload fields:

| | Memory of the process |
| --- | --- |
| Normal | 2.8 GB |
| Quantized | 1.5 GB |

Long texts in the payload come on top. Set the memory limit well above the measured value: merging segments and loading need room.

A quantized collection keeps 8, 4, 2 or 1 bits per dimension in memory, see [Compatibility](compatibility.md#differences). Its original vectors are copied to the cache directory at start, so the data directory needs that space again for every instance, unless `GRAURI_CACHE` is somewhere else.

## Speed

Measured on Kubernetes with NFS storage, 4 CPU cores, one million points of 384 dimensions, one client and 10 results per search. Times are the median seen by the client.

| Search | Normal | Quantized | Found of the true top 10 |
| --- | --- | --- | --- |
| No filter | 3.6 ms | 3.4 ms | 99.8 % or more |
| Filter that matches 0.1 % | 1.7 ms | 1.8 ms | 100 % |
| The same without a payload index | 172 ms | 229 ms | 100 % |
| Filter that matches 1 % | 18 ms | 13 ms | 100 % |
| Filter that matches 10 % | 20 ms | 17 ms | 99.8 % or more |
| Filter that matches 50 % | 6.0 ms | 5.0 ms | 99.9 % |

Loading took about two minutes. The index was complete after 7 to 11 minutes; until then, searches are complete but slower. The process was ready 27 seconds after its pod was deleted.

After a start, the first searches of a quantized collection are slower, because original vectors are read from the cache directory for the first time. A local disk for `GRAURI_CACHE` helps.

Create a payload index for the fields you filter on. Without one, a filter that matches few points has to look at every payload. An index only suggests candidates; each is checked against the stored payload.

## Backups

With `GRAURI_BACKUP_URL` set, the leader backs up everything to S3 on a schedule: all collections, their settings and the aliases, as they were at one moment. Writes and searches continue meanwhile.

Segments never change, so only those that the bucket does not have are uploaded. Each upload is read back and compared. Every backup also checks one older file and stores it again if it is damaged. Large files are uploaded in parts; set a rule in the bucket that removes unfinished uploads after a few days.

| Request | Effect |
| --- | --- |
| `POST /backups` | Makes a backup now |
| `GET /backups` | Lists the backups with their collections and number of points |
| `POST /backups/restore` with `{"backup": "latest"}` | Restores everything, for example into a new, empty installation |
| the same with `"collection": "docs"` | Restores one collection |
| `"as": "docs-old"` in addition | Restores it under another name, next to the current one |
| `"replace": true` | Replaces collections that exist. Without it, the request is refused |

Instead of `latest`, use a name from the list. All files are downloaded and checked before anything is changed. A collection becomes visible when it is complete. A restore needs free space in the cache directory for the whole backup.

To move to a new installation, start it with the same `GRAURI_BACKUP_*` settings, restore, and stop the old one. Two installations must not keep using the same folder.

Watch `grauri_backup_last_success_timestamp_seconds` on the leader, for example with the alert `time() - max(grauri_backup_last_success_timestamp_seconds) > 2 * 86400`.

### Snapshots of single collections

Create a snapshot of a collection with `POST /collections/{name}/snapshots`. The file is in the data directory under `snapshots/{name}` and can be downloaded with `GET /collections/{name}/snapshots/{file}`. Copy it to another system.

Restore it with `PUT /collections/{name}/snapshots/recover` and `{"location": "file:///data/snapshots/{name}/{file}"}`, or upload a file to `POST /collections/{name}/snapshots/upload` as the form field `snapshot`. The collection is replaced only when the whole file has been checked and stored.

A storage snapshot of the whole volume works as well. Copying the directory with `cp` while Grauri runs does not.

## Upgrades

Take a snapshot, then change the version. Data written by an older version is read without a separate step. Going back to an older version is only safe with the snapshot.

## Tests

| Test | What it checks |
| --- | --- |
| `cargo test` | Units, damaged and incomplete files |
| `tests/nfs/setup.sh` | Sets up an NFS 4.1 server and two separate clients on one Linux machine (needs root) |
| `tests/nfs/torture.py` | Kills the writer at random and at every critical step, cuts a client from the network while the other takes over, fills the disk. Every acknowledged write must be there afterwards |
| `tests/nfs/failover.py` | Two servers on two NFS clients. Kills, stops, freezes and disconnects the leader while clients write and search |
| `tests/compat/ha_load.py` | Load for a failover test on Kubernetes |
| `tests/compat/compare.py` | Sends the same requests to Qdrant and Grauri and compares the answers. `GRPC=1` uses gRPC, `QUANTIZED=1` saves memory in Grauri |
| `tests/compat/crash.py` | Kills the server, or its pod, while clients write |
| `tests/compat/secure.py` | TLS, keys and certificate renewal |
| `tests/compat/documents.py` | Keys, users and tokens that see only some points: every request must give the same as for a collection that has only these points, over REST and gRPC, on the leader and a standby |
| `tests/compat/backup.py` | Backup to an S3 server and restore: changes during a backup, damaged files, old backups, files of others, outages |
| `tests/compat/full.py` | Fills the disk, starts again, makes room by deleting |
| `tests/compat/versions.py` | Two versions take turns on the same data, alone and as leader and standby |
| `tests/compat/snapshots.py` | Backup, restore and damaged snapshots |
| `tests/compat/soak.py` | Changes and checks data for hours or days |
| `tests/compat/million.py` | Speed and accuracy with many points |
| `tests/integrations/frameworks.py` | LangChain, LlamaIndex, Haystack and Mem0. The other files there run inside the containers of Dify, Flowise, n8n and Open WebUI |
| `tests/clients` | The official clients for Go, Rust and JavaScript |

The Python packages are in `tests/requirements.txt`. The GitHub workflow runs the unit tests, the comparison, the framework tests and the crash tests on NFS for every version tag, or when it is started by hand.

## The stored search index

The leader stores the search index of collections with 10,000 points or more, and again whenever it has grown by 5 %. The files need about 130 bytes per point. They are only a shortcut: every entry has a checksum of its vector, so changed points are added again, and a missing or damaged file means that the index is built from the data. Files can be deleted at any time while Grauri is stopped. Backups do not contain them.

## Moving data

`grauri copy` moves collections with their settings, indexes, points and aliases between two servers, each of them Grauri or Qdrant:

```sh
docker run --rm -e TO_API_KEY=... ghcr.io/rzvn01/grauri:0.9.8 copy http://qdrant:6333 http://grauri:6333
```

Collections that exist at the target are left alone unless `--continue` is given. The number of points is compared at the end. Stop changes at the source before the last run. `grauri copy` without arguments shows all options.

A snapshot of Qdrant can be moved the same way: start a temporary Qdrant with it (`qdrant --snapshot <file>:<collection>`) and copy from there.

## Models in the server

Grauri can turn texts into vectors itself. Put each model into its own folder in the directory `GRAURI_MODELS`, for example `multilingual-minilm` or `intfloat/multilingual-e5-small`. The folder needs `config.json`, `tokenizer.json` and `model.safetensors`, as published on Hugging Face. `sentence_bert_config.json`, `1_Pooling/config.json` and `config_sentence_transformers.json` are used if they exist: they set the longest text, how words are combined, and texts such as `query: ` that some models expect.

Then send texts in place of vectors:

```python
from qdrant_client import QdrantClient, models

client = QdrantClient(url="http://localhost:6333", cloud_inference=True)
text = lambda t: models.Document(text=t, model="multilingual-minilm")
client.create_collection("docs", vectors_config=models.VectorParams(size=384, distance=models.Distance.COSINE))
client.upsert("docs", [models.PointStruct(id=1, vector=text("The machine stopped without warning"))])
client.query_points("docs", query=text("Utilajul s-a oprit brusc"))
```

BERT, RoBERTa and XLM-RoBERTa models work, with mean or first token pooling. A model is loaded when it is first used. Computing uses all processors; requests take turns after every 16 texts; a graphics card is not used. Longer texts are cut at the limit of the model, so split documents into passages first.

## Rules for documents

[Rules](../SECURITY.md#only-some-documents-of-a-collection) are applied in one place, `src/rights.rs`, and not by each kind of query:

- A list has every route of the REST interface with a decision: the answer has nothing from points, hidden points are left out, only for collections without a rule, or never. gRPC calls use the same routes. Requests that are not in the list are refused, and a unit test fails when `src/api.rs` has a route without a decision.
- While a request of a limited key runs, its thread has a view. Whenever a collection is taken by its name, the view notes which rules apply, also for collections of `lookup_from` and `with_lookup` and behind an alias. A collection that the key does not name is refused there as well.
- The functions that find points (by id, by a filter, for a search, for statistics) ask the view. A collection that reached them in another way shows nothing.
- Searches choose their candidates with the payload index where it is exact, and every result is checked against its stored payload before it is returned.

The rule is checked before the filter of the request, so the time that a filter takes does not depend on the contents of hidden points. Indexes and lists of words have entries for all points, and reading them takes longer if there are more.

Limited collections of a user or key are stored apart from the open ones, so that a version that does not know rules gives no access to them.

IDF and BM25 statistics are counted from the visible points for every request, which takes time in proportion to their number.

## Dashboard

`http://<address>:6333/dashboard` shows collections and points, searches by meaning, by words or by a similar point, and handles snapshots, backups, users and API keys. It loads nothing from other servers. The source is in `ui/`; `npm ci && npm run build` there writes the files in `web/`, which become part of the program.

The first sign-in uses the API key of the server. Then add users: each gets a role and a temporary password. See [Security](../SECURITY.md#users-and-api-keys).

## Alerts

With `serviceMonitor.enabled`, Prometheus reads the metrics of every pod. These are worth an alert:

| Problem | Expression |
| --- | --- |
| No pod leads, so nothing can be written | `max(grauri_leader) < 1` for 2 minutes |
| A pod is missing | `count(up{job="grauri"} == 1)` below the number of pods for 10 minutes |
| The last backup is too old | `time() - max(grauri_backup_last_success_timestamp_seconds) > 108000` |
| The volume is nearly full | `min(grauri_disk_free_bytes) < 3 * max(grauri_disk_reserve_bytes)` |
