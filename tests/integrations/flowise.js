// The Qdrant node of Flowise, run inside its container:
//   docker run --rm --network host -v ./tests/integrations:/t --entrypoint node flowiseai/flowise /t/flowise.js <url>
const assert = require("node:assert");
const crypto = require("node:crypto");
const root = "/usr/local/lib/node_modules/flowise/node_modules/flowise-components/dist/nodes/vectorstores/Qdrant/Qdrant.js";
const { nodeClass } = require(root);

const embed = (text) => {
  const v = new Array(64).fill(0);
  for (const w of text.toLowerCase().split(/\s+/)) v[crypto.createHash("md5").update(w).digest()[0] % 64] += 1;
  return v;
};
const embeddings = { embedDocuments: async (l) => l.map(embed), embedQuery: async (t) => embed(t) };
const texts = ["the robot arm moves fast", "a belt carries the parts", "the sensor measures heat"];
const document = texts.map((t, n) => ({ pageContent: t, metadata: { n } }));

(async () => {
  const url = process.argv[2];
  await fetch(`${url}/collections/flowise`, { method: "DELETE" });
  const inputs = { qdrantServerUrl: url, qdrantCollection: "flowise", qdrantVectorDimension: 64, qdrantSimilarity: "Cosine", document, embeddings, topK: "2" };
  const node = new nodeClass();
  const options = { getDatabaseEntities: async () => ({}), appDataSource: {}, databaseEntities: {} };
  await node.vectorStoreMethods.upsert({ inputs }, options);
  const store = await node.init({ inputs, outputs: { output: "vectorStore" } }, "", options);
  const found = await store.similaritySearch("heat sensor", 1);
  assert.equal(found[0].metadata.n, 2);
  const filter = { must: [{ key: "metadata.n", match: { value: 1 } }] };
  const retriever = await node.init({ inputs: { ...inputs, qdrantFilter: filter }, outputs: { output: "retriever" } }, "", options);
  const got = await retriever.invoke("robot arm");
  assert.deepEqual(got.map((d) => d.metadata.n), [1]);
  console.log("flowise ok");
})().catch((e) => {
  console.log("FAILED", e);
  process.exit(1);
});
