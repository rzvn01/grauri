# Settings

Every setting is an environment variable. The Helm column names the chart value that sets it. Keys, TLS files, backup settings, `GRAURI_MEMORY_MB`, `GRAURI_RECALL_SECONDS` and the request size are checked at start; a wrong value stops the process with a message.

| Variable | Helm value | Default | Meaning |
| --- | --- | --- | --- |
| `GRAURI_DATA` | fixed `/data` | `./data` (image: `/data`) | Directory for all data and snapshots |
| `GRAURI_API_KEY` | Secret, `api-key` | empty | Key for all requests, sent as `api-key` or `Authorization: Bearer`. Without it, everyone has full access |
| `GRAURI_READ_ONLY_API_KEY` | Secret, `read-only-api-key` | empty | A second key that can search and read but not change anything. Needs `GRAURI_API_KEY` |
| `GRAURI_TOKENS` | `tokens` | `false` | `true` also accepts signed tokens with rights for single collections, see [Security](../SECURITY.md#tokens). Needs `GRAURI_API_KEY` |
| `GRAURI_OIDC_ISSUER` | `oidc.issuer` | empty | Turns on signing in to the dashboard with accounts of a company, see [Security](../SECURITY.md#accounts-of-a-company). The address of the OpenID Connect provider, exactly as it names itself. Needs `GRAURI_API_KEY` and the next three |
| `GRAURI_OIDC_CLIENT_ID` | `oidc.clientId` | empty | Name of Grauri at the provider |
| `GRAURI_OIDC_URL` | `oidc.url` | empty | Address of Grauri in the browser. The provider has to allow `<this address>/auth/company/callback` |
| `GRAURI_OIDC_ROLES` | `oidc.roles` | empty | What the groups may do, as JSON: `{"admins": "admin", "team": {"role": "reader", "collections": ["docs"]}}` |
| `GRAURI_OIDC_CLIENT_SECRET` | `oidc.existingSecret` | empty | Secret of the client. Empty for a public client |
| `GRAURI_OIDC_GROUPS` | `oidc.groups` | `groups` | Claim of the ID token with the groups. Dots lead into objects: `realm_access.roles` |
| `GRAURI_OIDC_USERNAME` | `oidc.username` | `preferred_username` | Claim with the user name. If it is missing, `email` is taken, then `sub` |
| `GRAURI_OIDC_SCOPES` | `oidc.scopes` | `openid profile email` | What is asked for |
| `GRAURI_OIDC_LABEL` | `oidc.label` | `company account` | The button says "Sign in with" and this |
| `GRAURI_OIDC_PROXY` | `oidc.proxy` | empty | `http://server:port`, if the provider is only reached through a proxy |
| `GRAURI_OIDC_CA` | `oidc.caConfigMap` | empty | Certificate authority of the provider (PEM), in addition to the public ones |
| `GRAURI_TLS_CERT` | `tlsSecret` | empty | Certificate chain (PEM). Turns on TLS for REST and gRPC, together with `GRAURI_TLS_KEY`. Without it, only requests from a standby to the leader are encrypted |
| `GRAURI_TLS_KEY` | `tlsSecret` | empty | Private key (PEM) |
| `GRAURI_ADVERTISE` | set for `replicas` above 1 | empty | Address where other instances reach this one, without a port. Turns on high availability: all instances use the same `GRAURI_DATA` |
| `GRAURI_CELLS` | `cells` | empty | Collections with a `shard_number` are divided over several installations, see [Collections over several machines](technical.md#collections-over-several-machines). The other ones, as `grauri-cell-1:6333,grauri-cell-2:6333`. New ones go to the end, none is ever removed |
| `GRAURI_MOVE_SECONDS` | | `60` | A move of a part to another cell keeps the writes to its collection waiting for at most so long, 1 to 3600. If that is not enough, the move is given up. No write waits for more than 70 seconds, see [Adding a cell](technical.md#adding-a-cell-and-moving-parts-to-it) |
| `GRAURI_GROUP` | `storage.perPod` | empty | Every pod has its own volume, see [High availability](technical.md#a-volume-for-each-pod). The fixed names of all pods with their port, the same list everywhere: `grauri-0.pods:6333,grauri-1.pods:6333,grauri-2.pods:6333`. Needs 3, 5 or 7 pods, `GRAURI_ADVERTISE`, `GRAURI_API_KEY`, and the name of the own pod in `HOSTNAME` |
| `GRAURI_TAKEOVER_SECONDS` | `takeoverSeconds` | `5` | Silence of the leader after which a standby takes over, 2 to 300 |
| `GRAURI_CACHE` | `cache.nodeDiskSize` | `cache` in the data directory | Directory for the original vectors of quantized collections and for payloads with `on_disk_payload`. It is emptied and filled again at every start, so a local disk is a good place. Every instance needs its own space. Grauri does not start if this is the data directory, or holds a file `OWNER`, one that begins with `manifest-` or a snapshot: emptying it would delete data |
| `GRAURI_MODELS` | `models.existingClaim` | empty | Directory with embedding models, see [Technical notes](technical.md#models-in-the-server) |
| `GRAURI_BACKUP_URL` | `backup.url` | empty | Turns on backups: `https://server/bucket/folder`, or `http://` in a trusted network. The folder is required and must belong to this installation alone |
| `GRAURI_BACKUP_ACCESS_KEY` | Secret | empty | S3 access key. It needs to read, write, list and delete objects in the folder |
| `GRAURI_BACKUP_SECRET_KEY` | Secret | empty | S3 secret key |
| `GRAURI_BACKUP_REGION` | `backup.region` | `us-east-1` | Region for the signature |
| `GRAURI_BACKUP_HOURS` | `backup.hours` | `24` | Hours between two backups, 1 to 744 |
| `GRAURI_BACKUP_KEEP_DAYS` | `backup.keepDays` | `14` | 1 to 3650. Older backups are removed, except the newest three that hold a collection and the newest three that hold points |
| `GRAURI_BACKUP_CHECK_HOURS` | `backup.checkHours` | `168` | The newest backup is restored for a check when the last check is this many hours old, 1 to 744. `0` turns it off. It downloads the whole backup and needs that much free space in the cache directory, see [Technical notes](technical.md#checks) |
| `GRAURI_BACKUP_LOG_SECONDS` | `backup.logSeconds` | `0` | Not with `GRAURI_GROUP`. The logs are copied to the backup storage this often, 5 to 3600 seconds, so that any time can be restored, see [Technical notes](technical.md#restoring-a-chosen-time). `0` turns it off |
| `GRAURI_BACKUP_CA` | `backup.caConfigMap` | empty | Certificate authority of the S3 server (PEM), in addition to the public ones |
| `GRAURI_MAX_BODY_MB` | `maxBodyMb` | `64` | Largest request in MiB, 1 to 4096. Requests that only read may have 8 MiB. Uploaded snapshots are not limited |
| `GRAURI_MEMORY_MB` | `memoryMb` | empty | Memory in MiB that the process may use, at least 64. Close to it, new data is refused with status 507, see [Technical notes](technical.md#when-memory-is-short). Empty takes the limit of the container, or the memory of the machine if there is none. `0` turns this off |
| `GRAURI_RECALL_SECONDS` | `recallSeconds` | `10` | Seconds between two searches whose result is compared with the exact answer in the background, 2 to 86400, see [Technical notes](technical.md#accuracy). `0` turns this off |
| `GRAURI_ADDRESS` | fixed | `0.0.0.0:6333` | Address of the REST interface |
| `GRAURI_GRPC_ADDRESS` | fixed | `0.0.0.0:6334` | Address of the gRPC interface |

Certificate files are checked every minute. A renewed certificate is used for new connections without a restart; incomplete files are ignored and logged.

`/healthz`, `/livez`, `/readyz` and `/` need no key. `/metrics` needs a key that is not limited to collections. `/readyz` answers 503 while an instance loads its data again. `/livez` of a single instance answers 503 once its writes have been stopped for 60 seconds by a failure of the storage, see [Storage](technical.md#storage).

## Collections

These settings of a collection have an effect. Other settings of Qdrant are accepted and listed under `warnings` in the collection info where they make a difference.

| Setting | Effect |
| --- | --- |
| `quantization_config` | Short codes stay in memory (8 bits per dimension for `scalar`, down to 1 for `binary`), originals go to the cache directory. Results are re-scored with the originals unless `rescore` is `false` |
| `on_disk: true` on a vector | The same with the shortest codes that find as much as 8 bits: 2 bits per dimension from 128 dimensions on, 4 bits from 64 on, otherwise 8. With `quantization_config`, that one decides. Collections made by version 0.11 or older keep 8 bits until `on_disk: true` is set again. See [Memory](technical.md#vectors-on-disk) |
| `on_disk_payload: true`, or `payload: {"memory": "cold"}` | Payloads go to files in the cache directory, memory keeps their places and the payload indexes. Can be changed later under `params`; the payloads then move in the background while everything goes on. Default: `false`. See [Memory](technical.md#payloads-in-files) |
| `hnsw_config.m`, `hnsw_config.ef_construct` | Size and quality of the index. Defaults 16 and 100. `m: 0` turns the index off, for example during a large import; a later change builds it. With `m: 0`, `payload_m` is used as `m` |
| `hnsw_config.full_scan_threshold` | Vector data up to this many KiB is compared completely instead of using the index. Default 65536 |
| `params.hnsw_ef` in a search | Higher finds more of the true neighbours and takes longer. Default: `ef_construct`, but at least 200 |
