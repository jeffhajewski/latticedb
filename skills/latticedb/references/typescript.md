# LatticeDB TypeScript / Node.js SDK Reference (`@hajewski/latticedb`)

- **Install:** `npm install @hajewski/latticedb` (Node.js 18+, bundles `liblattice` + `latticedb` CLI across Linux/macOS/Windows x64+arm64).
- **Core imports:**
  ```typescript
  import { Database, Span, ChangefeedWorker, createAgentMemoryToolkit, SnapshotSession, syncSnapshot } from "@hajewski/latticedb";
  import { LocalEmbedder, hashEmbed, nativeEmbed, nativeEmbedBatch, nativeEmbedInfo, nativeRerank } from "@hajewski/latticedb/embedding";
  import { LatticeChatMemory, LatticeRetriever, createVercelAiTools } from "@hajewski/latticedb/integrations";
  ```
- **Gotchas:**
  1. Almost all `Database` and `Transaction` methods are **`async`** (`await db.open()`, `await db.write(async (txn) => { ... })`, `await db.query(...)`, `await db.close()`). `db.write(...)` auto-commits on resolve and rolls back on throw.
  2. Node and edge IDs in TypeScript are **`bigint`** (e.g. `1n`), while Cypher query integers up to `Number.MAX_SAFE_INTEGER` decode as `number`.
  3. `db.autoEmbed({ label, sourceProperty, embedder })` and `txn.resolveEntity({ label, name })` each take a single options object.

## Core API Contract

| Task | Exact TypeScript Call | Notes |
|---|---|---|
| Open & close | `const db = new Database("app.ltdb", { create: true }); await db.open(); ... await db.close();` | Pass `readOnly: true` for cross-process WAL snapshot readers; `encryptionKey: "..."` for AEAD encrypted vaults |
| Declare indexes | `await db.createNodePropertyIndex("Entity", "name");`<br>`await db.createNodeFtsIndex("Note", "body");`<br>`await db.createNodeVectorIndex("Note", "embedding", 384);` | Declare via SDK, never Cypher `CREATE INDEX` |
| Write & batch | `await db.write(async (txn) => { const ids = await txn.batchInsertNodes([{ labels: ["Note"], properties: { body: "..." } }]); await txn.batchInsertEdges([{ sourceId: ids[0]!, targetId: ids[1]!, type: "RELATES_TO" }]); });` | Single FFI round-trip (`ids` are `bigint[]`) |
| Keyed upsert & vector probe | `const u = await txn.upsertNodeByKey("Entity", "slug", "pg", { title: "Postgres" });`<br>`const has = await txn.hasVector(u.nodeId);` | O(1) create-or-update (requires declared `(Label, key)` property index) & zero-copy vector check |
| Temporal & provenance | `await txn.assertTemporalEdge({ sourceId, targetId, edgeType: "WORKS_AT", validFromMs });`<br>`await txn.forgetClosure([msgId], { mode: "tombstone" });` | SQL:2011 `[valid_from, valid_to)` supersession & transitive provenance DAG cascade purge |
| Entity resolution | `const ent = await txn.resolveEntity({ label: "Entity", name: "Postgre-SQL" });` | Returns `{ found, created, nodeId, matchKind, confidence }` |
| Cypher query | `const res = await db.query("MATCH (n:Note) WHERE n.id = $id RETURN n.body AS b", { id: 1 });` | Rows are in `res.rows` (`Record<string, PropertyValue>[]`) |
| Local GGUF embed | `const embedder = new LocalEmbedder({ model: "bge-small" });`<br>`const auto = await db.autoEmbed({ label: "Note", sourceProperty: ["title", "body"], embedder });`<br>`await auto.syncOnce();` | Uses built-in Apple AMX / Metal / SIMD GGUF engine |
| GraphRAG context & hierarchy | `await db.refreshHierarchy({ levels: 2 }); await db.setCommunitySummary(cid, "...");`<br>`const ctx = await db.retrieveContext({ query: "...", useLocalEmbed: true, embedModel: "bge-small", maxHops: 2, maxTokens: 1500 });` | Returns `{ text, nodes, edges, estimatedTokens, truncated }`; blends Global `:Community` themes + Local PPR |
| Snapshot deltas | `const m = await db.snapshotManifest(); const d = await db.snapshotDiff(m); Database.snapshotApplyBytes(d, baseBytes);` | Zero-knowledge `LSM1`/`LSD1` incremental page deltas |
| Zero-copy Spans & BLOBS | `const sp = await txn.putBlob(buf, true); const sub = sp.slice(off, len); const txt = await db.readSpanText(sub); await db.blobsGc();` | 16B `Span` over content-addressed 32 KiB LZ4 `BLOBS` + node-free online chunk compaction |
| Index directory | `const stats = await db.indexDirectory("./docs", { embedModel: "bge-small", useLocalEmbed: true });` | Incremental Markdown + 11-language code graph indexer |
| Chat & Vercel AI | `const chat = new LatticeChatMemory(db, { sessionId: "s1" });`<br>`const tools = createVercelAiTools(db);` | Drop-in tools for Vercel AI SDK `generateText` / `streamText` |
| CoW fork & merge | `const fork = await db.fork(); const diff = await fork.diff(db); await db.mergeFork(fork); await fork.close();` | Instant Copy-on-Write sandbox |

## Canonical End-to-End Recipe

```typescript
import { Database } from "@hajewski/latticedb";
import { LocalEmbedder } from "@hajewski/latticedb/embedding";

const db = new Database("knowledge.ltdb", { create: true });
await db.open();
try {
  await db.createNodeFtsIndex("Note", "body");
  await db.createNodePropertyIndex("Entity", "name");
  await db.createNodeFtsIndex("Entity", "name");

  const embedder = new LocalEmbedder({ model: "bge-small" });
  const auto = await db.autoEmbed({ label: "Note", sourceProperty: ["title", "body"], embedder });

  await db.write(async (txn) => {
    const ids = await txn.batchInsertNodes([
      { labels: ["Note"], properties: { title: "Personalized PageRank", body: "Spreading activation over graph neighbors." } },
      { labels: ["Note"], properties: { title: "CoW Forking", body: "Instant in-memory sandboxes with mergeFork." } },
    ]);
    const canonical = await txn.resolveEntity({ label: "Entity", name: "LatticeDB" });
    await txn.batchInsertEdges([
      { sourceId: ids[0]!, targetId: ids[1]!, type: "RELATES_TO" },
      { sourceId: ids[0]!, targetId: canonical.nodeId, type: "ABOUT" },
    ]);
  });

  await auto.syncOnce();

  const ctx = await db.retrieveContext({
    query: "how does spreading activation rank neighbors?",
    useLocalEmbed: true,
    embedModel: "bge-small",
    maxHops: 2,
    maxTokens: 1500,
  });
  console.log(ctx.text);
} finally {
  await db.close();
}
```
