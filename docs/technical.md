# Technical notes

All settings are in [settings.md](settings.md), differences to Qdrant in [compatibility.md](compatibility.md).

## Storage

NFS differs from a local disk in three ways: writes can be lost between the client's memory and the server, two machines can open the same files, and writing through memory maps fails without an error. Grauri is built around these.

1. A write goes to an append-only log and is synced. Writes that arrive together are synced together, also those of one collection. They become visible in the order of the log, each once it is durable. A change that depends on stored points (changes of payloads and vectors, deletions, conditional writes) waits until those before it are visible; writing whole points does not wait. At most 256 changes are carried out at the same time, the others wait in front of them, so searches always go on.
2. After the sync, Grauri reads the file `OWNER` again, directly from the server: a copy in the memory of the NFS client can be outdated. If another instance has taken over, the write is refused and the process stops. Only then is the write acknowledged.
3. When the log reaches 64 MiB, its changes are written as an immutable, sorted segment. Segments of similar size are merged in the background while writes go on; the result then takes their place in one step.
4. A manifest lists the current segments and the log. Each version is created with a hard link, which fails on the server if that version exists, so two instances can never both publish. The versions before the last eight are removed, so an instance that publishes also checks that no later version exists. Otherwise one that stood still for long could publish an old version again.

At start, an instance claims the directory with a new manifest version, writes its token to `OWNER` and then reads the log. Everything the previous instance acknowledged was synced before, so it is found. What a crash left behind is removed then: files and manifest drafts of earlier owners, and snapshots that were never finished.

All files have checksums. An incomplete end of the log is dropped, because it was never acknowledged. Damage to acknowledged data stops the start with the name of the file. An entry of a kind that this version does not know was written by a newer one: it stops the start as well, and nothing is deleted.

After a failed write or sync, the process accepts no more writes, because the state of the file is unknown. A single instance has to be restarted; searches keep working until then. `grauri_writes_stopped` is 1 from the failure on, and once the writes have been stopped for 60 seconds `/livez` answers 503, so that Kubernetes restarts the pod, with the chart about three minutes after the failure. Before that, Grauri reads all files as a start does. As long as one of them is damaged, missing or cannot be read, `/livez` goes on answering 200, because the process may have the last complete copy. With several instances, one of them reads the data again and takes the lead without a restart. 

A damaged file can also turn up while an instance runs: when files are merged, which stops the writes too, or when a snapshot is made. A single instance could not start again with that file, while every point is still complete in its memory. So the log and the refused requests say what helps: copy all collections to another server with `grauri copy` before any restart. Collections that are divided over several installations are copied from the front. Users and API keys that were made in the dashboard are not copied. A snapshot cannot be made in that state.

New data is refused before the disk is full: when less than 5 % is free, at most 512 MB, and on small volumes 160 MB or a quarter. Refused requests get status 507 with the reason. Searches, deletions, restarts and a change of the leader go on, and writes start again as soon as there is room. Deleted and replaced data leaves the files when they are merged. If room gets short, Grauri merges all files while they still fit next to each other, and once more before it refuses anything. The merge itself needs room for what is left, so enlarge the volume if little was deleted.

If something else fills the disk completely, a write can fail. Then free some space first, a single instance does not start without it.

## High availability

Several instances use the same directory. One leads, the others are standbys.

- The leader writes. A standby reads the leader's log from the shared directory, a few milliseconds behind, and answers searches from its own memory.
- A standby sends writes to the leader and passes the answer on. Clients can use any instance.
- The leader writes a sign of life to the file `LEADER` twice a second. After `GRAURI_TAKEOVER_SECONDS` without one, a standby takes over. It reads the rest of the log, so every acknowledged write is there.
- A leader that is told to stop hands over at once.
- A standby that finds something in the log that it cannot read, for example because the leader is of a newer version, loads its data again. As long as that fails too, it is not ready and does not take over. It tries again after pauses that grow to 10 seconds.
- The sign of life is only a hint. Who may write is decided by the manifest and `OWNER`, so a leader that was frozen or cut off cannot have a write acknowledged after it was replaced. It checks this before every answer to a write.

Reads on a standby can be slightly behind. After a write, the instance that passed on its answer does not show older data: until its own copy has caught up, it sends reads to the leader. Add `consistency=all` to a REST request to have the leader answer.

When a pod or its node fails without warning, new connections through a Kubernetes service can still be sent to the address that is gone. Linux tries again after 1, 3, 7, 15, 31 and 63 seconds, so single connections hang although another pod answers. This is the same for every service. A request that was already sent to that address gets no answer at all and ends only with the timeout of the client. The same happens if a pod is deleted by force (`--force`, or a grace period of 0), because its network is removed at once. Give clients a connection timeout of a few seconds and an answer timeout that fits the longest request, and let them try again. Upgrades and planned stops are not affected.

While the lead changes, writes wait for up to 20 seconds and are sent again. If writing to the storage failed, it is unknown whether a write is in the log. It is sent again if it names its points; with a filter, or in a batch whose operations depend on each other, a second time could change other points, so the client gets an error and has to check. Requests that create, change or delete collections, aliases, indexes, snapshots or backups are not repeated if the connection broke in between; the client gets an error and has to check. Requests between the instances name the leader that they are for, so a copy that was held up in the network is refused by every later one. A request that got no answer can still be carried out after newer ones of the same client, as long as its connection keeps it.

Measured on Kubernetes with NFS storage and clients that wrote and searched all the time:

| Event | Effect |
| --- | --- |
| Upgrade or planned stop | No write took longer than one second |
| Leader killed | Writes paused for 5 to 8 seconds, searches continued on the other pod |

All instances depend on the one volume. High availability does not replace backups.

### Collections over several machines

One Grauri holds all points in the memory of one pod. If they do not fit, or a comparison of all points takes too long, a collection can be divided over several installations. Each one is a complete Grauri of its own and is called a cell. The first one is the front: clients talk only to it, and it splits each request, asks the cells and puts their answers together. The answers are the same as those of an undivided collection.

- Start the other cells as usual, all with the same API key, and with the same certificate if there is one. Then start the front with `GRAURI_CELLS` (Helm: `cells`), which names the others.
- A collection with a `shard_number` above 1 is divided when it is created. Its parts go to the front and the other cells in turn, so choose the number of cells or a multiple of it. All other collections stay undivided in the front.
- High availability works in each cell as usual, with a shared volume or a volume for each pod. Every cell needs its own pods: 3 cells with 2 pods each are 6 pods.
- A cell belongs to one front and to one place in its list, and refuses anything else. So a wrong list stops changes, but nothing is deleted because of it. Set `GRAURI_CELLS` only in the front, and do not name the front itself.

Measured with 256 dimensions and 2 processors for each server, median of a search:

| | Points | 1 client | 16 clients | Compare all points |
| --- | --- | --- | --- | --- |
| One server | 150,000 | 0.8 ms | 4,500 in a second | 15.5 ms |
| 3 cells | 150,000 | 1.4 ms | 3,800 in a second | 6.0 ms |
| 3 cells | 450,000 | 1.8 ms | 2,900 in a second | 18.1 ms |

What is different:

- A write is stored by each cell for itself. If one of them fails, others may have stored their points, and the answer says so. Sending the request again is safe.
- A search that needs a cell which does not answer fails and names it. Nothing is left out silently. It waits up to 20 seconds before that, so a change of the leader in a cell is only a pause.
- A single request can see one part of a write a moment before the others.
- While a part is busy with a change of its settings, for example with a new index, writes to this collection wait for up to a minute and then get an error. Build indexes before many programs write.
- Settings, indexes and vector names are changed in all parts. If that is interrupted, the client gets an error, and the front brings all parts into line with its own settings within seconds. So a removal is finished, and an addition is taken back. Parts of deleted collections that are left are removed after 15 minutes.
- Snapshots are made at the front, of one collection or of everything. The file has the points of all parts and looks like that of any other collection, so a server without cells reads it as well. With cells, the collection is divided again if its `shard_number` is above 1. The other cells refuse a snapshot of everything, because they have only parts.
- A snapshot reads the parts one after the other while others go on writing, so it is not from a single moment. It has every point that was there all the time, each one as it was at some moment of the call, and none that was deleted before. Of a write in between, it can have some points and lack others. Changes of the settings of this collection wait until the file is complete. Another snapshot of the same collection waits for a minute and is then refused with 409.
- If a divided collection is deleted or recovered while it is read, a snapshot of this collection fails with 404. A snapshot of everything begins again, three times at most, and fails after that.
- If a cell does not answer for 20 seconds, the snapshot fails, names the cell and leaves no file. Cells of version 0.16.0 cannot give or take points for snapshots, so update the other cells before the front.
- Every cell keeps its backups in a folder of its own. A backup that the front makes is one of all cells and shows the same moment everywhere, see [below](#a-backup-of-all-cells).
- New collections use all cells. Those that exist stay where they are until you move their parts, see below.

#### Adding a cell and moving parts to it

1. Start the new cell like the others: with the same API key and certificate, and empty.
2. Add it at the end of `GRAURI_CELLS` in the front, and restart the front. The order of the others must stay as it is.
3. Look where the parts are: `GET /collections/<name>/cluster`. The peer 0 is the front, 1 the first cell in `GRAURI_CELLS`, and so on.
4. Move one part after the other. The answer comes when the part is there:

```
POST /collections/<name>/cluster
{"move_shard": {"shard_id": 4, "from_peer_id": 1, "to_peer_id": 3}}
```

- Searches go on all the time. Writes to this collection wait while the points are copied, and go on by themselves. If they would have to wait for more than 60 seconds (`GRAURI_MOVE_SECONDS`), the move is given up, not the writes: the part stays where it was, and the answer says so.
- At most 64 writes wait for a move, and none of them for more than 70 seconds. The others get an error that says so: they have changed nothing and can be sent again. So writes to other collections go on.
- Give clients a longer timeout than a move takes. A write that its client has given up while it waited is still carried out after the move, and can then be stored after a newer one.
- The new cell is checked as for a new collection: its leader answers, it belongs to this front or to none, and it has this place in the list. It also needs room for the part in memory and on the volume.
- Settings and indexes of the collection can be changed when the move is over. One part of a collection is moved at a time.
- Whatever fails on the way, one cell has the complete part and all requests go there. If the front, or one of the two cells, changes its leader during a move, look at step 3 where the part is, and ask for the move again if it is still in the old cell. A copy that is not needed is removed after 15 minutes, but only while the right one is there.
- `GET /collections/<name>/cluster` shows a running move under `shard_transfers`, with what is done right now in `comment`.
- The index for searches is built anew in the new cell. Until it is ready, searches there compare all points.
- Version 0.16.0 cannot move parts. Update all pods of the front and all cells before the first move: a pod of the front with that version would go on with the old place.
- The backups of all cells fit together only if no part was moved between the first and the last of them. Make a backup in every cell after a move.

### A volume for each pod

With `GRAURI_GROUP` (Helm: `storage.perPod: true`, `replicas: 3`), every pod has its own volume with a full copy of the data. This needs no shared storage: local disks and block storage work too.

| | One shared volume | A volume for each pod |
| --- | --- | --- |
| Pods | 1 or more | 3, 5 or 7 |
| Storage | ReadWriteMany (NFS) for several pods | Any |
| Survives the loss of | All pods but one, not of the volume | One of 3 pods with its volume, two of 5 |
| Room | The data once | The data on every volume, up to 320 MB for the common log, and the data a second time while a pod gets everything anew |
| A write waits for | One sync of the volume | A sync on most of the volumes, and the network between them |

How it works:

- The pods agree on one common log with the protocol Raft, through the library [openraft](https://github.com/databendlabs/openraft). A write is acknowledged once most of the pods have synced it. So every leader that can be chosen later has it.
- Each pod puts what is final into its own engine, whose files are the same as those on a shared volume.
- Without a majority, nothing is acknowledged. The pods that are left still answer searches. If the pod is restarted then, it answers again once there is a leader, because it cannot know what it has missed.
- A read with `consistency` asks a majority whether the leader still leads.
- The messages between the pods are signed with a key made from the API key, and encrypted if the pods have a certificate. Requests of clients that a pod passes on to the leader are always encrypted, see [Security](access.md#inside-a-cluster).
- To set or remove `tlsSecret`, scale the StatefulSet to 0 first. Pods with and without it do not understand each other, so an update of one pod after the other would stop at the first one.

A pod whose volume is empty is a new member, with a new number. It gets everything from the leader first, and votes only after that, in the place of the old volume. So a broken volume is replaced like this: delete the volume claim and the pod.

A pod that was away for so long that the common log does not reach back gets everything as well. Its old contents stay until the new ones are complete, so its volume needs room for both. If there is too little, its log says so, and it tries again every minute: make the volume larger, or replace it as above.

- More or fewer pods: change `replicas` to 3, 5 or 7. New pods get everything first, and pods that are gone lose their vote. Remove two at a time, and only while all are running: until all pods know the new list, the missing ones count as failed, so writes can pause for half a minute.
- Another API key: change the secret, then delete all pods at the same time. Pods with different keys do not understand each other, so a change of one pod after the other stops at the first one.
- **Never set back a single volume** to an older copy, for example with a snapshot of the storage. It has forgotten what it acknowledged, and nobody can notice that. Delete it instead.
- If most of the volumes are lost, the rest does not go on by itself, because acknowledged writes may be missing there. Restore a backup into a new installation.
- An installation with a shared volume cannot be changed into one with a volume for each pod. Move the data with a backup or `grauri copy`.
- Snapshots of single collections are files on the volume of the pod that leads at that time. Use backups for everything that has to last.
- Copying the logs to the backup storage does not work, so a restore brings back the time of a backup.

## Running it

- With `GRAURI_ADVERTISE` unset, run one instance per data directory. A second one takes over, and the first one stops with exit code 4 at its next write.
- Exit code 2 means that a setting is wrong or an address cannot be used, 3 that the data could not be opened. With high availability, an instance that cannot open the data tries again instead. 5 means that the part that follows the leader and takes over had a fault, or that the storage failed at the end of a move, so that only a new start can tell where the part is: such an instance ends, so that it is started again, instead of answering with old data.
- `GET /` names the version of Grauri in `build` and the commit of its sources in `commit`, and the first line that the program prints has both. The commit is the value of `GRAURI_COMMIT` at the build, in a checkout what git says, with the ending `-dirty` if the sources have changes that are in no commit, and otherwise `unknown`. For the image it is the build argument `GRAURI_COMMIT`.
- If the volume of one instance does not answer any more, but that of another one does, `/readyz` answers 503 after 10 to 15 seconds and until the volume answers again: searches would show old data. Instances on a shared volume ask each other for that every 3 seconds, over the way that standbys use for writes. `/storage` gives that answer without a key. If the volume answers nobody, nothing can have changed, and all instances go on answering searches from memory. In a group, a leader with such a volume lets another one lead. `grauri_storage_silent_seconds` in the metrics says for how long the volume has not answered.
- `/readyz` answers `ok` when all data is loaded. Alone and on a shared volume, no address answers before that. With a volume for each pod, the addresses answer as soon as the own volume is read, because the pods need each other to begin: until a pod has what the others wrote meanwhile, `/readyz` answers 503 and searches go to the leader. So searches are complete from the first moment. The search index is read from the folder `index` in the data directory; only what is missing there is built, and until then searches take longer. What is stored is read first, and collections take turns while their indexes are built, so a large one does not keep the others waiting.
- On SIGTERM, open requests are finished first. Nothing is lost if the process is killed instead.
- `/metrics` has `grauri_requests_total`, `grauri_request_failures_total`, `grauri_refused_requests_total` (requests without a key, or with one that is not valid), `grauri_wrong_passwords_total` (sign-ins with a wrong name, password or key, and wrong passwords when somebody sets a new one), `process_resident_memory_bytes`, `grauri_storage_silent_seconds` (for how long the volume has not answered), `grauri_disk_free_bytes`, `grauri_disk_size_bytes` and `grauri_disk_reserve_bytes` (below that, new data is refused), the same for memory as `grauri_memory_used_bytes`, `grauri_memory_limit_bytes` and `grauri_memory_reserve_bytes`, `grauri_leader` (1 on the leader), `grauri_writes_stopped` (1 while the writer of this instance has failed, see [above](#storage)), with a volume for each pod `grauri_group_voters`, `grauri_group_learners` (pods that have no vote yet) and `grauri_group_term` (rises with every vote for a leader), `grauri_parts` (parts of divided collections that are here), on the leader `grauri_backup_last_success_timestamp_seconds`, `grauri_backup_failures_total`, `grauri_backup_size_bytes`, `grauri_backup_uploaded_bytes`, `grauri_backup_check_last_success_timestamp_seconds` and `grauri_backup_check_failures_total`, with copied logs also `grauri_backup_log_last_success_timestamp_seconds` and `grauri_backup_log_failures_total` (the three times are missing until the leader knows them, see [Alerts](#alerts)), and per collection `grauri_points`, `grauri_indexed_vectors`, `grauri_recall_checks_total`, `grauri_recall_expected_total` and `grauri_recall_found_total` (see [Accuracy](#accuracy)).

## Memory

Vectors, the index and payloads are in memory, payloads in a compact form of about the size of their JSON. Measured after a restart with 200,000 points of 384 dimensions and four small payload fields:

| | In memory | Payloads in files |
| --- | --- | --- |
| With the search index | 400 MB | 386 MB |
| Without the index | 375 MB | |
| Without the index, with a text of 1.2 KB per point in addition | 661 MB | 367 MB |
| Quantized with 8 bits, with the index | 140 MB | |
| Quantized with 8 bits, without the index | 113 MB | 103 MB |
| `on_disk: true` for the vectors, with the index | 85 MB | |

These values vary by about 10 % from one start to the next.

Long texts in the payload come on top. Set the memory limit well above the measured value: merging segments and loading need room.

A quantized collection keeps 8, 4, 2 or 1 bits per dimension in memory, see [Compatibility](compatibility.md#differences). Its original vectors are copied to the cache directory at start, so the data directory needs that space again for every instance, unless `GRAURI_CACHE` is somewhere else. Each has a checksum there: a damaged one makes the request fail, and a restart fills the cache again. A standby that needs a damaged one to carry out a change loads its data again by itself. When deleted points are left out, a damaged vector stays as it is and the log names its point; writing the point again repairs it.

What a point needs besides its payload, with the default `m` of 16:

| Part | Bytes |
| --- | --- |
| Vector | 4 per dimension; quantized: the bits, and 4 bytes, or 8 to 12 if the distance is not Cosine |
| Search index | 107; 142 in a collection with more than 16 million points |
| Id | 20 for a number, 36 for a UUID, a few more if ids arrive in random order |
| Place of the payload | 16 |
| Payload index of a number that no other point has | about 100, much less if many points share it |
| Sparse vector | About 20 for each of its terms. A search reads the lists of its terms and not these vectors |
| Multi-vector | 4, 2 or 1 per number for `float32`, `float16` or `uint8`, and 16. A search compares all of them |

Sparse vectors and multi-vectors are always in memory: `on_disk` and quantization have no effect on them. Every search in multi-vectors compares all points that pass the filter, so in files each one would read everything.

The room of deleted points is used again once there are more of them than others, and at least 5,000, or 1,000 and a tenth when memory is short. The points that are left get new places while searches go on. Before that, points of the search index whose neighbours are gone get new ones, a few at a time, so the index stays complete. Then everything is made without the deleted points beside the old data, which needs room in memory for the points that are left, and takes its place in a moment. When memory is short, this is done in place: searches of the collection wait meanwhile, and an index that lost too much is built again.

A changed payload leaves its old values in the payload indexes, and filters read the payloads of such points. The payload indexes of the collection are built again once a quarter as many payloads were changed as there are points, or once changes made one of the indexes a quarter larger, or larger by a quarter of the points if that is more. For that, every payload is read once. Searches go on meanwhile, changes of the collection wait, and the old indexes keep their room until the new ones are ready. On a standby, following the log waits as well if a change of the same collection comes meanwhile.

A payload that is written again and is the same as before changes nothing in the indexes. If it is in a file, it is read to be sure of that, one read for each point while searches of the collection wait, so loading the same points again takes longer when the cache directory is on a slow file system. A point with quantized or `on_disk` vectors is always stored anew when it is written with its vectors.

### Payloads in files

With `on_disk_payload: true`, a collection keeps its payloads in files in the cache directory. In memory are their places, about 36 bytes per point with the id, and the payload indexes. This is worth it for long texts; four small fields take hardly more room than their place.

- The files are filled at every start, like those of quantized vectors, and are never synced. The data is in the log and the segments.
- Payloads are appended. When more than half of a file is no longer used, what is left moves to a new one. Until then, replaced and deleted payloads take up room.
- Every payload has a checksum. If a file is damaged or cannot be read, requests that need it fail with status 500 and nothing wrong is stored; a restart fills the cache again.
- If the cache directory cannot be written or is nearly full, new payloads stay in memory. The log says so, and the collection info has a warning. Writing is tried again after a minute.
- A filter without a payload index has to read payloads. If it needs many, they are read before the search begins, so that changes do not wait. An order by a field, and a search that checks payloads on its way through the index, hold changes up while they read.
- Reads count against the same limits as everything else.

### Vectors on disk

With `on_disk: true` and no `quantization_config`, vectors keep 2 bits per dimension in memory, 4 bits below 128 dimensions and 8 below 64. A search takes more candidates from the index than with other codes, at least 300. It reads the originals of the best 40 first. They show how far the codes are off, and only those of the others are read that can still be among the results. All reads of a round are sent at once, so slow storage is waited for twice and not once per vector.

Share of the true nearest that searches find, measured with 384 dimensions and the Cosine distance:

| Vectors | Results | 2 bits | 8 bits | Not quantized |
| --- | --- | --- | --- | --- |
| 40,000 sentences, vectors of a language model | 10 | 100 % | 100 % | 100 % |
| | 100 | 99.8 % | 99.0 % | 99.0 % |
| 100,000 random ones in 300 groups | 10 | 99.8 % | 100 % | |
| | 100 | 99.8 % | 100 % | |
| 100,000 random ones in 30 groups, where thousands are nearly as close | 10 | 99.0 % | 98.6 % | 98.6 % |
| | 100 | 96.0 % | 96.0 % | 95.9 % |

In the last case, the index is what limits all of them; a higher `hnsw_ef` helps. [Accuracy](#accuracy) tells how to watch this with your own data.

On NFS with 1 ms per request, a search for 10 results whose originals nobody had read before sent 41 requests and took about 6 ms, and 2 ms once they were in the memory of the system. With the 40,000 sentences, searches took 2.0 ms, and 1.2 ms with 8 bits, because fewer candidates are enough there.

Codes alone find much less, so do not set `rescore` to `false` here. `oversampling` sets the number of candidates, and then all of them are compared.

Collections that were made by version 0.11 or older keep 8 bits, and the collection info says so. Setting `on_disk: true` for one of their vectors again changes all vectors with `on_disk` in that collection. To go back, set `quantization_config` to `scalar`.

### Memory while loading

The memory of a start is not higher than afterwards. An upload needs more: every request in progress holds its body and the values read from it, and up to 64 MiB of new changes stay in memory until they are written as a segment. Measured with 200,000 points of 384 dimensions, without an index, as the highest value above the memory after a restart:

| Upload | Much memory | `GRAURI_MEMORY_MB=640` |
| --- | --- | --- |
| 1 client, 100 points per request, gRPC | 62 MB | 76 MB |
| 4 clients, 1,000 points, gRPC | 154 MB | 115 MB |
| 8 clients, 2,000 points, gRPC | 200 MB | 137 MB |
| 4 clients, 1,000 points, REST | 277 MB | 143 MB |

With the small limit, the last upload took more than twice as long.

Uploads are counted by the memory they are expected to need. Those that are being read may take 128 MB together, less with a small limit. The others wait, for up to 30 seconds; after that they get status 503. One that needs more than this share runs alone. What large uploads needed is given back to the system when they are done, except for some memory that is kept for the next ones. When memory is short, that is given back too.

### When memory is short

Grauri knows how much memory it may use: `GRAURI_MEMORY_MB`, or the limit of the container, or the memory of the machine. A sixth of it is kept free, at least 64 MB and at most 1 GB. As memory gets short, this happens in turn:

1. Changes that wait in memory are written as a segment from 8 MB on instead of 64.
2. The room of deleted points is used again earlier, see above.
3. New data that would need the reserve is refused with status 507 (`RESOURCE_EXHAUSTED` over gRPC) and the reason. The memory that the search index will need for points that it does not have yet counts as used.

Searches, deletions, requests that make points smaller, restarts and a change of the leader go on. Writes start again as soon as there is room. Creating a payload index is refused as well, and so are settings that would need more memory, for example turning `on_disk` off or adding a vector name to very many points, and answers that would not fit. A single request that alone needs more than there is gets the same status, with the advice to send it in parts. A limit below 256 MB leaves little for data. Up to a limit of 1 GB, the process does without memory pages of 2 MB, which saves room and makes searches slightly slower.

**Standbys** must take over everything that the leader has acknowledged, so they never refuse a change, and use their reserve for it. The leader decides by its own memory and does not know that of the others. Give all instances the same limit: a standby with less can be ended by the system although the leader still accepts data. It then starts again and reads everything, and the leader goes on. A standby with less than its reserve says so in its log. If it takes the lead, it refuses new data itself.

Watch `grauri_memory_used_bytes`, which leaves out files that the system can drop, together with `grauri_memory_limit_bytes` and `grauri_memory_reserve_bytes`. They are missing if there is no limit (`GRAURI_MEMORY_MB=0`).

## Speed

One million points of 384 dimensions with four payload fields, 10 results per search, one client. Server on 4 threads of an Intel Core i7-1360P with a local disk, client on other threads of the same machine, version 0.16.0. Payload indexes were created before the points were loaded, and searches began when all points were indexed. Each cell has the median time seen by the client and how much of the true top 10 was found. Each server ran alone, with its default settings. The test is `tests/compat/million.py`, with `INDEX_FIRST=1`.

| Search | Grauri | Grauri, quantized | Qdrant 1.20.3 |
| --- | --- | --- | --- |
| No filter | 2.3 ms, 99.8 % | 2.1 ms, 98.8 % | 3.3 ms, 100 % |
| Filter that matches 0.1 % | 1.3 ms, 100 % | 1.2 ms, 100 % | 1.5 ms, 100 % |
| Range that matches 1 % | 4.2 ms, 100 % | 3.1 ms, 100 % | 3.7 ms, 90.7 % |
| Filter that matches 10 % | 4.3 ms, 99.5 % | 3.8 ms, 99.8 % | 3.9 ms, 100 % |
| Range that matches 50 % | 2.6 ms, 99.9 % | 2.4 ms, 99.8 % | 4.0 ms, 100 % |
| The filters for 10 % and 50 % together | 7.7 ms, 99.6 % | 6.8 ms, 99.7 % | 4.0 ms, 99.0 % |

Without a payload index, the filter that matches 0.1 % takes 64 ms, and the one that matches 10 % takes 9 ms.

Loading took two minutes in Grauri, with the index complete about five minutes after the start. The process used at most 2.0 GB, quantized 0.8 GB. Until the index is complete, searches find everything but are slower. On Kubernetes with NFS storage, a process with as many points was ready 27 seconds after its pod was deleted.

After a start, the first searches of a quantized collection are slower, because original vectors are read from the cache directory for the first time. A local disk for `GRAURI_CACHE` helps.

Many searches with `exact` at the same time in quantized collections with long vectors can be refused with status 429 and `Retry-After` (`RESOURCE_EXHAUSTED` over gRPC): they read the originals from the cache directory, and all readers together may use 256 MB for that and for large answers. Try again in a moment, or send fewer at a time.

The same 256 MB hold the lists of requests that go through very many points: groups by a field that has fewer values than `limit`, and searches with an offset over nearly all points. They need at least 12 bytes for each point, so about 21 of them fit at the same time with one million points, and 4 with five million.

Create a payload index for the fields you filter on. Without one, a filter that matches few points has to look at every payload. The index suggests candidates, and each is checked against the stored payload. If it suggests more than 10,000, a search checks values and ranges by the index first, also if several conditions are joined with `must`, `should`, `must_not` and `min_should`, and reads the payload only if that is not enough: for other conditions, such as words and places, for a point with several numbers in the field of a range, for a point whose payload was replaced, and for a value that more than half of the points have. With very many points this is also so for rarer values: from about six million points in one part of the collection on for a value that a tenth of them have.

## Why a point is missing

`POST /collections/{name}/points/explain` takes the body of `/points/query` and the `id` of one point:

```json
{"id": 42, "query": [0.1, 0.9], "limit": 10, "filter": {"must": [{"key": "city", "match": {"value": "Paris"}}]}}
```

```json
{"id": 42, "exists": true, "returned": false, "place": null, "score": 0.71, "rank": 14, "ties": 0, "compared": 5210,
 "failed": [{"at": "filter.must[0]", "rule": "must", "condition": {"key": "city", "match": {"value": "Paris"}}, "values": ["Rome"]}],
 "reason": "filter", "message": "it does not pass the filter, see `failed`"}
```

| Field | Meaning |
| --- | --- |
| `returned`, `place` | Whether the normal search returns the point, and at which place. `place` starts at 1 and counts the results that `offset` skips |
| `score`, `rank` | The score with the original vectors, and the exact place among the points that pass the filter. A point that does not pass gets the place it would have |
| `ties` | Other points with the same score. They share one `rank` |
| `compared` | Number of points in this ranking. In sparse and `text` queries, only points with one of the terms are ranked |
| `failed` | The conditions that the point fails, at most 100, with their position in the request and the values in the payload. For `should` and `min_should`: how many conditions `needs` to hold, how many `matched`, and in `conditions` those that failed. Conditions and values above 4 KB are left out. A `nested` condition is named as a whole |
| `reason`, `message` | One reason, as a word and as a sentence. `null` if the point is returned |
| `prefetch` | The same for every branch. `rank` and `score` above it are then the ones after combining the branches |

| `reason` | Meaning |
| --- | --- |
| `missing` | There is no such point |
| `filter` | It does not pass the filter |
| `example` | The query names it as an example |
| `no_vector`, `no_match` | It has no such vector, or no term, word or value in common with the query |
| `prefetch` | No branch returned it |
| `score_threshold` | Its score does not reach the limit |
| `rank` | Others are closer |
| `offset` | It is on an earlier page |
| `ties` | Others with the same score took the last places |
| `mmr` | It was a candidate, but others differ more from each other |
| `index` | It is close enough, but the search in the index missed it: the same search without the index finds it |
| `compression` | It is close enough, but not by its short code, so it was not compared with its original vector |
| `unexplained` | The query returns random points (`sample`), or the cause is not known |

The request only reads, needs the same rights as a query, and has the same limits of time and memory. It compares all points that pass the filter, so it takes about as long as a search with `exact`: with 200,000 points of 384 dimensions, 27 ms (21 ms for the exact search, 3 ms for a normal one), quantized 65 ms (64 and 2). Every branch of a prefetch takes that long again. Groups cannot be explained.

## Accuracy

The index and short codes are quick because they do not look at everything, so a search can miss a point. Every instance compares a few of its own searches with the exact answer and counts the result for each collection:

| Metric | Meaning |
| --- | --- |
| `grauri_recall_checks_total` | Searches that were checked |
| `grauri_recall_expected_total` | Points that they should have found |
| `grauri_recall_found_total` | Points that they did find |

The share that was found is `sum by (collection) (increase(grauri_recall_found_total[1d])) / sum by (collection) (increase(grauri_recall_expected_total[1d]))`. If it falls, raise `hnsw_ef` in searches or `m` and `ef_construct` of the collection, or use more bits.

One search in 10 seconds is taken, at most (`GRAURI_RECALL_SECONDS`). Only searches among dense vectors count, also inside of a prefetch, with up to 1,000 results and without `mmr`. Searches that compare everything anyway are left out, so small collections have no checks. The comparison runs in the background after the answer was sent. It reads the vectors in parts of about 2 ms and rests four times as long after each. After a check that was busy for a second, the next one waits 100 seconds, so this takes about 1 % of one processor at most: with 100,000 points of 384 dimensions, a check took about 50 ms of it. It is on by default because it costs so little: a loss of accuracy gives no error, and nobody sees it otherwise.

The originals of a quantized collection are read from the cache directory for a check, all of them if there is no filter. Turn the check off if that directory is slow and shared with others.

Queries are kept in memory until they were compared. They are never written to disk or to the log, and the metrics contain only numbers and names of collections.

## Backups

With `GRAURI_BACKUP_URL` set, the leader backs up everything to S3 on a schedule: all collections, their settings and the aliases, as they were at one moment. Writes and searches continue meanwhile.

Segments never change, so only those that the bucket does not have are uploaded. Each upload is read back and compared. Every backup also checks one older file and stores it again if it is damaged. Large files are uploaded in parts; set a rule in the bucket that removes unfinished uploads after a few days.

| Request | Effect |
| --- | --- |
| `POST /backups` | Makes a backup now |
| `GET /backups` | Lists the backups with their collections and number of points, the last check, and from when (`moment`) to when (`until`) a time can be restored |
| `GET /backups/running` | Tells whether a backup, a check or a restore is running now |
| `POST /backups/check` | Checks the newest backup now, or another one with `{"backup": "<name>"}` |
| `POST /backups/restore` with `{"backup": "latest"}` | Restores everything, for example into a new, empty installation |
| the same with `"collection": "docs"` | Restores one collection |
| `{"time": "2026-01-31T10:00:00Z"}` instead of `backup` | Restores that time, see [below](#restoring-a-chosen-time) |
| `"as": "docs-old"` in addition | Restores it under another name, next to the current one |
| `"replace": true` | Replaces collections that exist. Without it, the request is refused |
| `"accounts": true` with a restore of everything | Also brings back the users and API keys of the backup, see below |
| `{"set": "<name>"}` instead of `backup` | Restores a backup of all cells, see [below](#a-backup-of-all-cells) |
| `POST /backups/restore/preview` with `backup` or `time` | Changes nothing. Names the backup that would be used and the `collections` it would bring back, or says why it cannot be done, with the nearest possible times |

`latest` is the newest backup that holds a collection, or the newest of all if none does. Instead of it, use a name from the list. A backup without collections can be restored by its name, and the answer says in `note` that it is empty. A restore needs free space in the cache directory for the whole backup, and is refused before the download if there is too little. All files are downloaded and checked before anything is changed. A collection becomes visible when it is complete. If the data directory gets full in the middle, the collections that are complete stay, and what was written of the next one is removed. Only one restore runs at a time, and no backup is made on time meanwhile.

If only a part of a backup is back, because the restore failed in the middle, was for one collection while others of the backup are missing here, or left out users and API keys that this installation does not have either, then no backup is made on time for one interval (`GRAURI_BACKUP_HOURS`). So `latest` does not become a backup with only this part, and the same request can be sent again. The log says until when, and so does `note` in the answer. A complete restore of everything ends the pause, and `POST /backups` makes a backup at any time. Copied logs lead on only from a backup, so make one when everything is back. Only the running leader knows of the pause: after a restart or a change of the leader, choose the backup by its name instead of `latest`.

Users and API keys are in every backup, but a restore leaves them out unless it is sent with `"accounts": true`. Then they come back as they were in the backup, with their passwords, keys, roles and end dates, and the answer counts them under `accounts`. This works only for a restore of everything, only with `GRAURI_API_KEY` and not with any other key, token or session, and only while this installation has no users and no keys of its own; otherwise the request is refused before anything is changed. A backup that holds no users and no keys is refused as well: choose an older one by its name. The accounts come back before the collections and are valid at once, so stop the applications until the restore is done. If a collection fails after that, the accounts are already there, and the second request needs no `accounts`. A restore that leaves them out says in `note` how many the backup holds. Sessions of the old installation are not valid in the new one, so everybody signs in again. See [Security](access.md#users-and-api-keys) for what this means.

The dashboard does the same under **Backups**: it lists the backups with the result of their last check, makes and checks backups, and shows which times can be restored. A restore takes a backup or a time and then shows which collections it has and which of them exist now. Those are kept, and a copy with another name is restored next to them, unless you choose to replace them. Then a second step names what will be deleted and has to be confirmed. Aliases come back only with a restore of all collections under their own names. Editors can make and check backups there, administrators can restore.

To move to a new installation, start it with the same `GRAURI_BACKUP_*` settings, restore, and stop the old one. Two installations must not keep using the same folder.

An installation without collections makes no backup on time while the bucket has a backup with collections, and one whose collections have no points makes none while the bucket has a backup with points. So a new one puts nothing in front of the real backups before the restore, also if an application has already created its collection. As soon as there is a point, backups are made: stop the applications before a new installation starts at the old address, or choose the backup by its name. `POST /backups` still makes one. Nothing is checked on time meanwhile. The three newest backups with a collection and the three newest with points are kept regardless of their age.

Watch `grauri_backup_last_success_timestamp_seconds` on the leader. [Alerts](#alerts) has the rules for it.

### A backup of all cells

With `GRAURI_CELLS`, `POST /backups` on the front and its schedule make a **set**: one backup of each cell, all of the same moment. Every cell needs `GRAURI_BACKUP_*` settings with a folder of its own, and the same `GRAURI_BACKUP_KEEP_DAYS`.

1. The front holds back changes of divided collections and waits for those that are on their way.
2. Every cell keeps its present state. Then the changes go on, and if all cells have kept theirs, they begin to store it. A write is in all of its cells or in none of them, and everything that was acknowledged before the request is there. Only a write that has failed in some of its cells is there in part, as in the data itself.
3. When all cells have stored their part, the front writes down in `sets/` which backups belong together. Only then the set exists.

The answer has the name of the set in `set`, and in `backups` the backup of each cell, the front first. `GET /backups` of the front shows `set` for each backup that belongs to one. The `moment` of the parts differs by the time between the first and the last cell, but no change that a client makes to a divided collection happens in between. If the front is just bringing parts into line after an interrupted change of settings, a set can show some parts with the new settings and others with the old ones. After a restore the front brings them into line again.

To restore a set, start new servers with the same settings and send `POST /backups/restore` with `{"set": "<name>"}` to every one of them: the front first, then the other cells. Each one takes its own part. `replace` works as usual.

- The front refuses a set that was not completed, and a cell refuses a set for which it has no complete backup. Restore the front first: a cell that has stored its part cannot know that another one has not.
- A set is restored whole and has only one moment. `backup`, `time`, `collection` and `as` are refused together with `set`.

What can happen:

- **The changes do not end within 5 seconds**, for example because a write waits for a cell that is away, or because an index is being built for a divided collection. Then there is no set, and the changes go on. So a write waits for about 5 seconds at most.
- **A cell is away, fails, has no backup settings or changes its leader meanwhile.** Then there is no set. The answer names the cell.
- **The leader of the front ends or changes.** Then there is no set, and nothing is held back any more.

Without a set, `POST /backups` gives an error, but the front still makes a backup of its own data, and the answer names it. On the schedule, the set is tried again every 5 minutes, and the front makes a backup of its own data when the last one is older than `GRAURI_BACKUP_HOURS`. If a cell cannot keep its state, the other cells store nothing. If a cell fails later, the parts that others have stored stay as ordinary backups of these cells. They can be restored by their name and are removed by age.

The parts of a set are removed by age too, and the newest three backups of a cell, which always stay, need not belong to a set. So if no set is completed for longer than `GRAURI_BACKUP_KEEP_DAYS`, the last complete one can be removed as well.

`grauri_backup_last_success_timestamp_seconds` of the front is the time of the last set, so the alert above also tells when a cell cannot take part. The other cells keep their own schedule. A part of a set counts as a backup of its cell, so while sets are made on time, they rarely make one of their own: only if theirs is due a moment before the set. Two backups that cells have made by themselves are from different moments.

All cells must have a version that knows sets. An older one makes the front say so, and nothing changes in that cell.

### Checks

A backup counts as proven only after it has been restored. When a backup is made, Grauri reads the segments and records the number of points and a SHA-256 over the contents of every collection, and one more for aliases and accounts. For a check, the leader downloads all files of the backup into the cache directory, joins them as a restore does and compares these values. It also reads the copied logs that follow the backup, and compares how far they go with the later backups and with what the leader has copied.

The newest backup is checked right after it was made if the last check is at least `GRAURI_BACKUP_CHECK_HOURS` old, and otherwise when that time is over. The result is in the log, in the metrics and in `GET /backups` under `check`:

| `result` | Meaning |
| --- | --- |
| `proven` | Everything is there, with the recorded contents |
| `damaged` | A file is missing or damaged, or the contents are different; `problem` says what. A new backup is made at once and stores damaged files again, as long as the data still has them |
| `not comparable` | The files are intact, but the backup was made by a version that recorded nothing to compare |

A check that could not be finished, for example because the storage did not answer, counts as a failure in the metrics but says nothing about the backup, so the last result stays. `check` is empty for a backup that was never checked.

The running data is not changed or locked. The check works through the files as a stream, with a few MB of memory for each segment, in a thread with low priority. It does not start without room for the backup in addition to the reserve of the disk, and stops if others use that room up. Its files are removed at the end, or at the next start after a crash.

The time of the last proof is `grauri_backup_check_last_success_timestamp_seconds`. [Alerts](#alerts) has the rules for it.

### Restoring a chosen time

With `GRAURI_BACKUP_LOG_SECONDS` set, the leader also copies the log to the bucket, every so many seconds and sooner when much is written. Then `POST /backups/restore` with `{"time": "2026-01-31T10:00:00Z"}` restores the newest backup from before that time and applies the changes from the logs up to it. `collection`, `as` and `replace` work as above; `backup` in addition starts from an older backup. The time needs its zone and may have milliseconds.

- **What a time means.** The leader notes when each group of writes was acknowledged, in milliseconds of its own clock. A restore has every write that was acknowledged at that time or before, and none that was sent later. A write that was on its way at that time can be in it or not. Differences between the clocks of the leader and the client come on top.
- **Largest loss.** If the data directory is lost, changes since the last copy are lost: the interval, plus the time of the upload. After a change of the leader, copying starts again 10 seconds later. If the storage cannot be reached, it is the time of the outage.
- **After a crash.** The next leader copies the rest of the log, so nothing is missing, but it does not know when these writes were made. A time between the last copy and the change of the leader is refused, with the two nearest times that can be restored. After a planned stop there is no such gap.
- **One history.** Each log is stored under its random number and names the one that follows, so a restore either finds an unbroken chain or refuses and says up to which time it can go. If the chain breaks, for example because the data directory was set back to an older copy, a new backup is made at once and starts a new one.
- **Outages.** Logs that are not copied yet stay in the data directory, at most 16 finished ones of about 64 MB, and fewer when the disk is short of room. After that they are given up. At most 100,000 times of writes are kept meanwhile. When there are more, one per second stays, so a restore to a time in that part can lack writes of the last second before it. If even these are too many, after more than a day, the logs are given up as well. The time until the next backup, which is made as soon as the storage answers, cannot be restored then.
- **Cost.** What is written is uploaded once more, and read back once. A quiet interval costs one small request.

Logs are kept as long as a backup needs them, so any time since the oldest backup can be restored. Watch `time() - max(grauri_backup_log_last_success_timestamp_seconds)`. After a change of the leader, this time is missing until the new one has copied a log.

In the bucket, `files/` has the segments, `backups/` what belongs to each backup, `sets/` which backups of all cells belong together, `checks/` the results and `logs/` the logs. Nothing outside of the configured folder is touched.

### Snapshots of single collections

Create a snapshot of a collection with `POST /collections/{name}/snapshots`. The file is in the data directory under `snapshots/{name}` and can be downloaded with `GET /collections/{name}/snapshots/{file}`. Copy it to another system.

Restore it with `PUT /collections/{name}/snapshots/recover` and `{"location": "file:///data/snapshots/{name}/{file}"}`, or upload a file to `POST /collections/{name}/snapshots/upload` as the form field `snapshot`. The collection is replaced only when the whole file has been checked and stored.

The files stay when the collection is deleted. `GET /deleted/snapshots` lists those of collections that do not exist any more, each with its `collection`. They can be downloaded, restored and deleted at the same addresses as before. Only keys and users that can read all collections get this list.

A collection in several cells is read part by part, see [Collections over several machines](#collections-over-several-machines).

A storage snapshot of the whole volume works as well. Copying the directory with `cp` while Grauri runs does not.

## Upgrades

Take a snapshot, then change the version. Data written by an older version is read without a separate step. Going back to an older version is only safe with the snapshot.

## Tests

| Test | What it checks |
| --- | --- |
| `cargo test` | Units, damaged and incomplete files, memory of large requests, reading while points change. Many clients that change the same points at the same time (`tests/order.rs`), also while leaders end or stand still at every step (`tests/leaders.rs`). More writes than threads at a storage that stands still (`tests/waiting.rs`). The last two use the ports 8500 to 8511, or twelve others from `ORDER_PORT` on. Servers whose storage fails or whose files are damaged while they run, and what a crash leaves behind (`tests/aftermath.rs`), with ports from 8710 to 8753. What clients are told when the server has too much to do or a request takes too long (`tests/limits.rs`) |
| `src/bin/writes` | Speed of writes through the server for several numbers of clients, points and collections, also while others search, with two versions in turns. `GRAURI_SYNC_DELAY_MS` makes each sync of a server so much slower, as on a remote storage |
| `tests/nfs/setup.sh` | Sets up an NFS 4.1 server and two separate clients on one Linux machine (needs root) |
| `tests/nfs/torture.py` | Kills the writer at random and at every critical step, cuts a client from the network while the other takes over, fills the disk. Every acknowledged write must be there afterwards |
| `tests/nfs/failover.py` | Two servers on two NFS clients. Kills, stops, freezes and disconnects the leader while clients write and search, and takes the volume away from one of them or from both |
| `tests/compat/ha_load.py` | Load for a failover test on Kubernetes |
| `tests/compat/compare.py` | Sends the same requests to Qdrant and Grauri and compares the answers. `GRPC=1` uses gRPC, `QUANTIZED=1` and `ON_DISK=1` save memory in Grauri |
| `tests/compat/crash.py` | Kills the server, or its pod, while clients write |
| `tests/compat/explain.py` | Explanations for missing points and the check of the accuracy, compared with a calculation of its own |
| `tests/compat/secure.py` | TLS, keys and certificate renewal |
| `tests/compat/stranger.py` | Somebody else gets the address of a failed leader and must not learn a key |
| `tests/compat/documents.py` | Keys, users and tokens that see only some points: every request must give the same as for a collection that has only these points, over REST and gRPC, on the leader and a standby |
| `tests/compat/backup.py` | Backup to an S3 server and restore: changes during a backup, damaged files, old backups, files of others, outages |
| `tests/compat/restore.py` | Checks of backups, and restores to a time: damaged and missing files, changes of the leader, a data directory that is set back, outages, a full disk, crashes, removal of old backups, backups of an older version |
| `tests/compat/full.py` | Fills the disk, starts again, makes room by deleting |
| `tests/compat/memory.py` | Servers in containers with little memory, alone and as a pair: loads until new data is refused, deletes, loads again, restarts and changes the leader. Nothing may be lost, and the system must never end the process (needs root) |
| `tests/compat/slow_clients.py` | Clients that ask for large answers over gRPC and read nothing |
| `tests/cells/faults.py` | Collections in several cells: leaders are killed or frozen, a cell is away, changes arrive late, collections are made and deleted meanwhile. No acknowledged write may be missing, and nothing that was deleted may come back |
| `tests/cells/life.py` | Wrong lists of cells, a setting that takes long, a new certificate, snapshots of divided collections, also while clients write or a cell is away, and backups of all cells restored into new servers: every write must be there as a whole or not at all, and without one of the cells there is no such backup |
| `tests/group/faults.py` | Three servers with their own volumes: kill, freeze, cut off, stop, remove a volume, two failures at once, and a crash at each step of writing. No acknowledged write may be missing, no server may show an older value after a newer one, and the last of three still answers searches |
| `tests/compat/zoo.py` | Models of nine kinds give the same vectors as the official libraries |
| `tests/compat/company.py` | Sign-in through a provider that also cheats |
| `tests/compat/versions.py` | Two versions take turns on the same data, alone and as leader and standby |
| `tests/compat/snapshots.py` | Backup, restore and damaged snapshots |
| `tests/compat/regress.py` | The same random requests to two versions of Grauri |
| `tests/compat/overwrite.py` | The same points written again and again on a small disk |
| `tests/compat/payloads.py` | Payloads in files: the same answers as from memory, also after changes, crashes and a change of the setting; unused room, damaged and full caches |
| `tests/compat/soak.py` | Changes and checks data for hours or days |
| `tests/compat/crowd.py` | Many clients write and search at once, also while leaders are stopped, killed and frozen. No acknowledged change may be missing, no point may show an older state after a newer one, and every instance must show the same in the end |
| `tests/compat/leaving.py` | Deletes most points of a large collection while others search it and write to it: no search may stand still, and the search index must stay |
| `tests/compat/million.py` | Speed and accuracy with many points |
| `tests/integrations/frameworks.py` | LangChain, LlamaIndex, Haystack and Mem0. The other files there run inside the containers of Dify, Flowise, n8n and Open WebUI |
| `tests/clients` | The official clients for Go, Rust and JavaScript |

The Python packages are in `tests/requirements.txt`. Without root, `payloads.py` leaves out the full cache, and without an older program, `restore.py` leaves out the backups of an older version. Both then print a line that begins with `SKIPPED`. The GitHub workflow runs most of the tests of `tests/run.sh` for every change in a public repository. It leaves out those that need model files, an S3 server, an older program or a second Qdrant server.

### The complete run

`tests/run.sh` is the run before a release. It runs `cargo fmt --check`, `cargo clippy`, `cargo test --release --no-fail-fast` and the Python tests one after another, on Linux and as root, because some tests mount file systems and make network namespaces. It leaves out what measures speed (`src/bin/writes`, `million.py`, `scale.py`, `speed.py`), what runs for hours or needs Kubernetes (`soak.py`, `ha_load.py`, `chaos.py`), the tests inside Dify, Flowise, n8n and Open WebUI, and `tests/clients`.

```sh
cargo build --release
GRAURI_BIN=target/release/grauri OLD_BIN=/older/grauri QDRANT_URL=http://127.0.0.1:6333 tests/run.sh
```

| Variable | What it is |
| --- | --- |
| `GRAURI_BIN` | The program to test |
| `TORTURE_BIN` | The program of `src/bin/torture.rs`. Without it, `torture` beside `GRAURI_BIN` |
| `OLD_BIN` | An older program, for the tests of upgrades |
| `QDRANT_URL` | A Qdrant server for the comparisons, with gRPC on the next port. Its collections are deleted |
| `QDRANT_TOKENS_URL`, `QDRANT_TOKENS_KEY` | A second Qdrant server with tokens turned on, and its API key |
| `S3_URL`, `S3_KEY`, `S3_SECRET`, `S3_CA` | An empty bucket on an S3 server (`https://address/bucket`), its keys, and the certificate of its authority. That has to be a private one, because `backup.py` checks that an unknown authority is refused |
| `NFS_DIR` | A directory on NFS, like `/mnt/node2` after `tests/nfs/setup.sh`. `torture.py` and `failover.py` use both directories of that script |
| `MODELS_DIR`, `MODEL_NAME`, `MODEL_REFERENCE`, `ZOO_REFERENCES` | Model files, one model and its reference for `models.py`, and the folder with the files of `zoo-reference.py` |
| `GRAURI_COMMIT` | The commit of the sources, as in the build. Without it, what git says |
| `PYTHON` | The Python that has the packages, for `company.py` also `cryptography`. Without it, `python3` |
| `RESULTS` | The folder for the outputs. Without it, a new one in the temporary folder |

Every test writes its whole output to a file of its own in `RESULTS`, and only its exit code decides. `stranger.py` and `overwrite.py` depend on the moment at which things happen, so each of them runs three times, as `stranger-1` to `stranger-3`, and all three runs must pass. The Rust tests also fail when a file under `tests/*.rs` did not run or ran no test. Where the script starts the server for a test, that server must also end with 0 and without a panic. Settings of Grauri and of the tests in the environment of the caller do not reach the tests. A test is stopped after a time of its own, and what it left running is ended before the next one starts. No test starts while a program of an earlier test or run is still there, because its server would be tested instead.

The Rust tests test the sources and the others test the program, so the row `program` compares the two: the program must name the commit of the sources, and the sources must have no change that no commit has. The commit of the sources comes from `GRAURI_COMMIT` or from git, like in the build. Where neither is there, or for a program from another commit, `--allow program` accepts that.

At the end comes one table with the exit code and the seconds of every test. The run ends with 0 if every test ran and ended with 0, otherwise with 1. A test that lacks what it needs does not run and stands in the table with the reason, and so does a Python file under `tests` that the script does not know. `--allow` accepts a missing need for the tests it names. Names as arguments run only these tests, and the end of the output says that it was a part. `--list` prints every name with what it needs:

```sh
tests/run.sh --list
GRAURI_BIN=target/release/grauri tests/run.sh --allow nfs-crash,zoo
GRAURI_BIN=target/release/grauri tests/run.sh explain stranger
```

## The stored search index

The leader stores the search index of collections with 10,000 points or more, and again whenever it has grown by 5 %. The files need about 130 bytes per point. They are only a shortcut: every entry has a checksum of its vector, so changed points are added again, and a missing or damaged file means that the index is built from the data. Files can be deleted at any time while Grauri is stopped. Backups do not contain them.

## Moving data

`grauri copy` moves collections with their settings, indexes, points and aliases between two servers, each of them Grauri or Qdrant:

```sh
docker run --rm -e TO_API_KEY=... ghcr.io/rzvn01/grauri:0.18.1 copy http://qdrant:6333 http://grauri:6333
```

Collections that exist at the target are left alone unless `--continue` is given. The number of points is compared at the end. Stop changes at the source before the last run. `grauri copy` without arguments shows all options.

A snapshot of Qdrant can be moved the same way: start a temporary Qdrant with it (`qdrant --snapshot <file>:<collection>`) and copy from there.

## Models in the server

Grauri can turn texts and pictures into vectors itself. Put each model into its own folder in the directory `GRAURI_MODELS`, for example `multilingual-minilm` or `intfloat/multilingual-e5-small`. The folder needs `config.json`, `tokenizer.json` and `model.safetensors` (or its parts with `model.safetensors.index.json`), as published on Hugging Face. `modules.json`, `sentence_bert_config.json`, `1_Pooling/config.json`, `2_Dense` and `config_sentence_transformers.json` are used if they exist: they set the longest text, how words are combined, and texts such as `query: ` that some models expect.

Then send texts in place of vectors:

```python
from qdrant_client import QdrantClient, models

client = QdrantClient(url="http://localhost:6333", cloud_inference=True)
text = lambda t: models.Document(text=t, model="multilingual-minilm")
client.create_collection("docs", vectors_config=models.VectorParams(size=384, distance=models.Distance.COSINE))
client.upsert("docs", [models.PointStruct(id=1, vector=text("The machine stopped without warning"))])
client.query_points("docs", query=text("Utilajul s-a oprit brusc"))
```

These kinds of models work. Each was compared with the official libraries, with short and long texts:

| `model_type` | For example | Compared |
| --- | --- | --- |
| `bert`, `roberta`, `xlm-roberta` | `paraphrase-multilingual-MiniLM-L12-v2`, `bge-m3`, `multilingual-e5` | the first |
| `mpnet` | `all-mpnet-base-v2` | yes |
| `distilbert` | `multi-qa-distilbert-cos-v1`, `distiluse-base-multilingual-cased-v2` | both |
| `modernbert` | `gte-modernbert-base`, `granite-embedding-97m-multilingual-r2` | both |
| `nomic_bert` | `nomic-embed-text-v1.5` | yes |
| `qwen3` | `Qwen3-Embedding-0.6B` | yes |
| `clip`, `siglip` | `clip-vit-base-patch32`, `siglip2-base-patch16-224` | both, texts and pictures |

The numbers differ from those of the official libraries by less than 0.001 %. With pooling of the mean, the first or the last token. A model that needs something else is refused with a reason, and never computed wrongly without a word. Mind the licence of a model before you use it.

With `clip` and `siglip`, pictures and texts can be compared with each other: search pictures with words, or with another picture. These models also need `preprocessor_config.json`. Send the picture itself as Base64, PNG, JPEG or WebP; the server never fetches an address:

```python
import base64

picture = lambda file: models.Image(image=base64.b64encode(open(file, "rb").read()).decode(), model="openai/clip-vit-base-patch32")
client.upsert("photos", [models.PointStruct(id=1, vector=picture("pump.jpg"))])
client.query_points("photos", query=models.Document(text="a photo of a pump", model="openai/clip-vit-base-patch32"))
```

The vectors are not brought to the length 1, so use the distance Cosine. In memory, a model takes 4 bytes for each of its numbers: about 0.4 GB for `all-mpnet-base-v2`, 2.4 GB for `Qwen3-Embedding-0.6B`. A model is loaded when it is first used. Computing uses all processors; requests take turns after every 16 texts; a graphics card is not used. Longer texts are cut at the limit of the model, so split documents into passages first.

## Rules for documents

[Rules](access.md#only-some-documents-of-a-collection) are applied in one place, `src/rights.rs`, and not by each kind of query:

- A list has every route of the REST interface with a decision: the answer has nothing from points, hidden points are left out, only for collections without a rule, or never. gRPC calls use the same routes. Requests that are not in the list are refused, and a unit test fails when `src/api.rs` has a route without a decision.
- While a request of a limited key runs, its thread has a view. Whenever a collection is taken by its name, the view notes which rules apply, also for collections of `lookup_from` and `with_lookup` and behind an alias. A collection that the key does not name is refused there as well.
- The functions that find points (by id, by a filter, for a search, for statistics) ask the view. A collection that reached them in another way shows nothing.
- Searches choose their candidates with the payload index where it is exact, and every result is checked against its stored payload before it is returned.

The rule is checked before the filter of the request, so the time that a filter takes does not depend on the contents of hidden points. Indexes and lists of words have entries for all points, and reading them takes longer if there are more.

Limited collections of a user or key are stored apart from the open ones, so that a version that does not know rules gives no access to them.

IDF and BM25 statistics are counted from the visible points for every request, which takes time in proportion to their number.

## Dashboard

`http://<address>:6333/dashboard` shows collections and points, searches by meaning, by words or by a similar point, tells why a point is missing from a result, and handles snapshots, [backups](#backups), users and API keys with their [rules for documents](access.md#only-some-documents-of-a-collection). It loads nothing from other servers. The source is in `ui/`; `npm ci && npm run build` there writes the files in `web/`, which become part of the program.

The first sign-in uses the API key of the server. Then add users: each gets a role and a temporary password. See [Security](access.md#users-and-api-keys).

## Alerts

With `serviceMonitor.enabled`, Prometheus reads the metrics of every pod. With `prometheusRule.enabled` in addition, the chart installs these rules for the Prometheus Operator. A rule fires when its expression has been true for the whole waiting time:

| Alert | Problem | Expression | Waiting time |
| --- | --- | --- | --- |
| `GrauriNoLeader` | No pod reports that it leads. Nothing can be written, or Prometheus cannot read the pods | `(max(grauri_leader) or vector(0)) < 1` | 2 minutes |
| `GrauriPodMissing` | A pod is missing or does not answer | `(sum(up{job="grauri"}) or vector(0)) < 2` | 10 minutes |
| `GrauriWritesStopped` | Writing has ended after an error of the storage, see [Storage](#storage) | `max(grauri_writes_stopped) > 0` | 30 seconds |
| `GrauriStorageSilent` | The volume of a pod does not answer | `grauri_storage_silent_seconds > 20` | 1 minute |
| `GrauriBackupTooOld` | The last backup is too old | `time() - max(max_over_time(grauri_backup_last_success_timestamp_seconds[370m])) > 108000` | 15 minutes |
| `GrauriBackupUnknown` | No pod reports a backup | `absent(grauri_backup_last_success_timestamp_seconds)` | 6 hours |
| `GrauriBackupNotProven` | No backup was proven lately | `time() - max(max_over_time(grauri_backup_check_last_success_timestamp_seconds[25h])) > 691200` | 15 minutes |
| `GrauriProofUnknown` | No pod reports a proven backup | `absent(grauri_backup_check_last_success_timestamp_seconds)` | 1 day |
| `GrauriRecallLow` | Searches find less than 95 % | `sum by (collection) (increase(grauri_recall_found_total[1d])) < 0.95 * sum by (collection) (increase(grauri_recall_expected_total[1d]))` | 1 hour |
| `GrauriDiskNearlyFull` | The volume is nearly full | `min(grauri_disk_free_bytes) < 3 * max(grauri_disk_reserve_bytes)` | 10 minutes |
| `GrauriMemoryNearlyFull` | Memory is nearly full on a pod | `grauri_memory_used_bytes > grauri_memory_limit_bytes - 1.2 * grauri_memory_reserve_bytes` | 10 minutes |

These are the rules of a release `grauri` with the default settings. The chart fits them to the installation:

- Every metric gets `{job="<release>",namespace="<namespace>"}`, so that several installations in one Prometheus stay apart. The ServiceMonitor gives the metrics the name of the service as `job`. If your Prometheus reads the pods in another way, use the same name there.
- `GrauriPodMissing` compares with `replicas`: `sum(up)` counts the pods that answer Prometheus. When no pod is up, there is nothing to count, and `or vector(0)` puts 0 there. So this rule and `GrauriNoLeader` fire then as well. They also fire when the pods work but Prometheus cannot read them, for example because the secret has no entry with the name in `serviceMonitor.keyName`.
- `GrauriNoLeader` is there with more than one pod, the four rules about backups with `backup.url`, the two about proofs only if `backup.checkHours` is not 0, and `GrauriRecallLow` if `recallSeconds` is not 0.
- A backup may be late by a quarter of `backup.hours`, at most by six hours: 108000 seconds are 24 hours and six more. A proof may be late by a day: 691200 seconds are the 168 hours of `backup.checkHours` and 24 more.
- Only the leader reports backups, and the times of the last backup and of the last proof are missing from the metrics until it knows them. A new leader asks the bucket within a minute. If a backup is due then, it makes that one before it asks for the last proof. A bucket without a backup, or without a proven one, has no time. `GrauriBackupUnknown` and `GrauriProofUnknown` fire if the time stays missing for as long as a backup or a proof may be late. Until then, the rules about the age go on with the last time that Prometheus has read: `max_over_time` looks back ten minutes longer than `GrauriBackupUnknown` waits, and an hour longer than `GrauriProofUnknown`. So a restart does not end an alert about an old backup.
