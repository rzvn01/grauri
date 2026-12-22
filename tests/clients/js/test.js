// Official JavaScript client (REST). usage: node test.js <url> [api key]
import assert from "node:assert";
import { QdrantClient } from "@qdrant/js-client-rest";

const c = new QdrantClient({ url: process.argv[2], apiKey: process.argv[3] });
const name = "js_client";
await c.deleteCollection(name);
await c.createCollection(name, { vectors: { size: 2, distance: "Dot" }, sparse_vectors: { s: {} } });
const points = Array.from({ length: 10 }, (_, i) => ({ id: i, vector: { "": [i, 1], s: { indices: [i], values: [1] } }, payload: { n: i } }));
await c.upsert(name, { wait: true, points });
const r = await c.query(name, { query: [1, 0], limit: 2, filter: { must: [{ key: "n", range: { lt: 8 } }] }, with_payload: true });
assert.deepEqual(r.points.map((p) => p.payload.n), [7, 6]);
const h = await c.query(name, { prefetch: [{ query: [1, 0], limit: 5 }, { query: { indices: [3], values: [1] }, using: "s", limit: 5 }], query: { fusion: "rrf" }, limit: 2 });
assert.deepEqual(h.points.map((p) => p.id).sort(), [3, 9]);
assert.equal((await c.count(name)).count, 10);
await assert.rejects(c.query("missing", { query: [1, 0] }));
await c.deleteCollection(name);
console.log("javascript client ok");
