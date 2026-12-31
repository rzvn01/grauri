# Compatibility with Qdrant

Grauri is a database of its own, not a fork of Qdrant. Its REST and gRPC API is compatible with clients for Qdrant 1.20. The test suite sends the same requests to Qdrant 1.20.3 and to Grauri, over REST and gRPC, and compares the answers.

Tested unchanged: the official clients for Python, JavaScript, Go and Rust, and LangChain, LlamaIndex, Haystack and Mem0, and the Qdrant connections of Dify, Flowise, n8n and Open WebUI.

## Supported

| Area | Details |
| --- | --- |
| Collections | Create, change settings (also of single vectors), delete, aliases, exists, info |
| Vectors | Dense (Cosine, Dot, Euclid, Manhattan), named, sparse with IDF, multi-vectors with MaxSim; named vectors can be added and removed later |
| Data types and quantization | `float32`, `float16`, `uint8`; scalar, product, binary and turbo |
| Points | Upsert (also insert only, update only and with a filter), delete, retrieve, scroll, count, facets, batches |
| Payload | Set, overwrite, delete keys, clear; indexes for keyword, integer, float, bool, datetime, uuid, geo and text |
| Snapshots | Of one collection and of the whole storage: create, list, delete, download |
| Queries | Nearest, recommend (all strategies), discover, context, order by, random sample, MMR, formula, relevance feedback, `text` (BM25), prefetch at any depth; examples from another collection (`lookup_from`), IDF statistics of a part of the points (`idf`), batches in which a query can fail alone (`on_error`) |
| Groups | By a payload field, with data from another collection (`with_lookup`) |
| Older requests | `points/search` and `points/recommend`, also in batches and groups, and `points/discover`, also in batches |
| Distance matrix | Pairs and offsets |
| Fusion | RRF with `k` and weights, DBSF with weights |
| Filters | must, should, must_not, min_should, nested, match (value, any, except, text, phrase, prefix, substring), ranges, dates, geo, values count, is empty, is null (both also with `true` or `false` in a condition on a field), has id, has vector, slice |
| Text | The tokenizers word, whitespace, prefix, multilingual and code; stop words, stemming, removing accents (`ascii_folding`) |
| Access | API key, read-only key, and tokens (JWT) with the same claims; Grauri adds the claim `grauri_documents` for [some documents of a collection](access.md#only-some-documents-of-a-collection) |
| Texts and pictures to vectors | `qdrant/bm25`, and [embedding models of many kinds](technical.md#models-in-the-server), computed by the server. Pictures as Base64, not as an address |
| State of the server | `GET /cluster`, `/telemetry` and `/issues` answer like a single node: no cluster, the name and the version, no issues. Every key that can list the collections can ask for them, and `/telemetry` counts only the collections that the key can see |

## Added by Grauri

These have no counterpart in Qdrant, and none of them changes an answer that Qdrant would give.

| Request | Effect |
| --- | --- |
| `POST /collections/{name}/points/explain` | Tells why one point is or is not in the result of a query, see [Technical notes](technical.md#why-a-point-is-missing). Only over REST |

## Not supported

These requests get an error that names the feature:

- Shard keys, replicas, and changing the number of shards. A `shard_number` divides a collection over several installations, and its parts can be moved, see [Collections over several machines](technical.md#collections-over-several-machines). It has no effect without them
- Computing vectors from other objects than texts and pictures
- Strict mode: a `strict_mode_config` with `enabled` set to `true`. With `false`, or without `enabled`, it is accepted and has no effect

## Differences

- A snapshot of the whole storage is restored while Grauri runs: `PUT /snapshots/recover` with `{"location": "file:///data/snapshots/<name>"}`, or as an upload to `POST /snapshots/upload`. Existing collections are only overwritten with `"replace": true` or `?replace=true`.
- Snapshots have their own format. Snapshots of Qdrant cannot be restored, and the other way round. To move data in either direction, use `grauri copy <from> <to>`, see [Technical notes](technical.md#moving-data).
- Writes are always durable when the answer arrives, also without `wait=true`.
- `consistency` in the query of a REST request, as gRPC metadata, or `read_consistency` in a gRPC message, with any value: the leader answers.
- All quantization methods use the same kind of codes, with 8, 4, 2 or 1 bits per dimension: scalar 8, binary 1 or 2, turbo 1 to 8, product the size that was asked for, at most x32. With the distance Manhattan, always 8. Searches compare the best candidates again with the original vectors unless `rescore` is `false`.
- `on_disk` for vectors keeps short codes in memory: 2 bits per dimension from 128 dimensions on, 4 from 64 on, otherwise 8. Collections made by version 0.11 or older keep 8 bits until it is set again, see [Technical notes](technical.md#vectors-on-disk). It has no effect on sparse vectors and multi-vectors.
- When memory gets short, new data is refused with status 507, like for a full disk.
- A request that only reads has 30 seconds. `timeout`, in the query of a REST request or in a gRPC message, makes that shorter but never longer. When the time is over, the answer is 408 (`DEADLINE_EXCEEDED` over gRPC).
- When too many large answers are made at the same time, further ones wait for up to 10 seconds and then get 429 with `Retry-After` (`RESOURCE_EXHAUSTED` over gRPC). An answer that would be too large gets 400: one that needs more than a single request may have, or more than the memory that is left while no other large answer has a part of it.
- `on_disk_payload` is `false` unless it is set; in Qdrant the default is `true`. The collection info reports what is used. `grauri copy` takes the setting over from the source. `payload.memory` is `cold` for files and `cached` for memory.
- Term statistics for IDF leave deleted points out at once. Qdrant keeps counting them until it rebuilds a segment.
- The tokenizer `multilingual` splits Chinese and Japanese into characters, while Qdrant finds words. A text filter can therefore match more points.
- A token without `access` that has a claim Grauri does not know is refused. Qdrant gives it full access.
- A token with the claim `payload` inside `access`, which older versions of Qdrant had for filters, is refused. Use `grauri_documents`, which has another form and also covers lookups, statistics and points that are named by their id.
- After a named vector is removed, its values stay in the files until the point is written again. Snapshots do not contain them, and memory is free at once.
- `version` in search results is always 0.
