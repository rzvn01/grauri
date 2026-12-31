# Grauri

[![Build](https://github.com/rzvn01/grauri/actions/workflows/build.yml/badge.svg)](https://github.com/rzvn01/grauri/actions/workflows/build.yml) [![License](https://img.shields.io/badge/license-Apache%202.0-6d3fc8)](LICENSE)

A vector database that keeps its data safe on network file systems (NFS). It is an independent database written in Rust, with a REST and a gRPC API. The API is compatible with Qdrant clients, so you can use the client libraries and frameworks that exist already.

*Grauri* is Romanian for starlings. In a flock, each bird follows its nearest neighbours.

## Features

- Runs on NFS, on block storage and on local disks, with one small container
- Every acknowledged write is on the server's disk
- High availability in two ways: two or more pods on one shared volume, or three pods with a volume each, where one can fail together with its volume. A standby answers searches and takes over within seconds, and upgrades need no downtime
- Vector search (HNSW), sparse vectors, multi-vectors (ColBERT), BM25 text search and hybrid queries
- Filters on payload fields, grouping, facets, recommendations, MMR and score formulas
- Compression to 8, 4, 2 or 1 bits per dimension for large collections, with originals on disk
- Embedding models inside the server: send texts instead of vectors
- `grauri copy` moves collections from Qdrant and back
- Scheduled backups to S3 that upload only new data
- A dashboard in the browser with users, roles and API keys, at `/dashboard`
- TLS, a second API key that can only read, tokens with rights for single collections, snapshots and Prometheus metrics

Every pod of an installation serves all of its data. A collection with a `shard_number` can be divided over [several installations](docs/technical.md#collections-over-several-machines). Vectors and payloads are in memory, or [in files](docs/technical.md#vectors-on-disk) with short codes in memory.

## Quickstart

With Docker:

```sh
git clone https://github.com/rzvn01/grauri.git
cd grauri
docker compose up
```

Then use any client for Qdrant, here the one for Python (`pip install qdrant-client`):

```python
from qdrant_client import QdrantClient, models

client = QdrantClient("http://localhost:6333")
client.create_collection("test", vectors_config=models.VectorParams(size=3, distance=models.Distance.COSINE))
client.upsert("test", [models.PointStruct(id=1, vector=[0.1, 0.9, 0.2], payload={"city": "Cluj"})], wait=True)
print(client.query_points("test", query=[0.2, 0.8, 0.1]).points)
```

This setup has no API key, so keep it on your own computer.

## Installation

- Kubernetes: `helm install grauri charts/grauri --wait` starts two pods on one shared volume. Several pods need storage that several nodes can mount at the same time (ReadWriteMany, for example NFS); on other storage, add `--set replicas=1`. With `--wait`, helm says so if the pods do not get ready, for example because the volume cannot be mounted
- With `--set storage.perPod=true,replicas=3,existingSecret=grauri-keys`, three pods have a volume each, on any storage; make the secret first, with an entry `api-key`. Options are in [values.yaml](charts/grauri/values.yaml)
- Without `existingSecret`, the chart makes an API key. It is in the secret with the name of the release, in the entry `api-key`: `kubectl get secret grauri -o jsonpath='{.data.api-key}' | base64 -d`. `helm install` prints this command at the end

## Documentation

The full documentation is at **[grauri.com](https://grauri.com/docs/about)**. In this repository:

- [Settings](docs/settings.md)
- [Compatibility with Qdrant](docs/compatibility.md)
- [Access and encryption](docs/access.md)
- [Technical notes](docs/technical.md): storage, memory, backups, limits and tests
- [Changelog](CHANGELOG.md)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for how to report a bug, build and test. Please report vulnerabilities privately, as [SECURITY.md](SECURITY.md) describes.

## License

[Apache License 2.0](LICENSE). Grauri is an independent project: it is not a fork of Qdrant and not affiliated with Qdrant Solutions GmbH. [NOTICE](NOTICE) lists the files that come from Qdrant.
