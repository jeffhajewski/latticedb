# LatticeDB — Agent Quick Reference & Guardrails

LatticeDB is an **embedded, single-file (`.ltdb` or `:memory:`) ACID database** combining a labeled property graph, zero-copy 16-byte `Span` slices over BLAKE3 content-addressed LZ4 `BLOBS`, two-tier `VSQ8` + exact `f32` HNSW vector search, BM25 + fuzzy/trigram full-text search (with Porter stemming, `snake_case`/`camelCase` sub-tokens, `*infix*` wildcards, and inline `<= 128 B` dictionary postings), Personalized PageRank & CSR GraphRAG analytics (`algo.leiden`, `algo.pageRank`), Copy-on-Write branching (`fork`/`diff`/`merge`), optional `XChaCha20-Poly1305` encrypted-at-rest vaults, and durable event streams in one engine (no daemon, no Docker, single-writer + concurrent multi-thread and cross-process WAL snapshot readers).

## Critical Guardrails: LatticeDB vs Neo4j / SQL (DO vs DON'T)

Do **not** guess Neo4j server DDL, APOC/GDS procedures, or DIY RAG loops. Use LatticeDB's native primitives:

| Mistake (Hallucinated Neo4j / SQL) | Correct LatticeDB Idiom |
|---|---|
| `CREATE INDEX FOR (n:Person) ON (n.name)` (Cypher DDL) | Create indexes via SDK API: `create_node_property_index`, `create_node_fts_index`, `create_node_vector_index` |
| `CALL db.index.vector.queryNodes(...)` or `cosineSimilarity()` | Use `<=>` vector distance operator (smaller = closer): `WHERE n.embedding <=> $vec < 0.35 ORDER BY n.embedding <=> $vec LIMIT 10` |
| External OpenAI/PyTorch setup just for local embeddings | Use built-in zero-dep GGUF engine: `LocalEmbedder("bge-small")` or inline Cypher `WHERE n.embedding <=> embed($q) < 0.35` |
| `CALL db.index.fulltext.queryNodes(...)` | Declare FTS index on `(Label, prop)` first (`preset="code"` / `trigrams=True` for unseparated code substrings), then `WHERE n.text @@ "phrase OR prefix* OR *infix* -excluded"` |
| `CALL gds.pageRank.stream(...)` / `gds.louvain.*` / `apoc.*` | Use built-in zero-setup CSR procedures: `CALL algo.pageRank()`, `CALL algo.leiden()`, `CALL algo.louvain()`, `CALL algo.wcc()`, `CALL algo.degree()`, `CALL algo.ppr()`, `CALL algo.shortestPath()` |
| `elementId(n)` | Use `id(n)` (returns 64-bit integer node/edge ID) |
| `'a' \|\| 'b'` or `len(s)` / `char_length(s)` | Use `'a' + 'b'` for string/list concatenation and `size(x)` for string/list length (`length(p)` is path hop count) |
| `datetime()` / Neo4j temporal types | Store Unix millisecond `i64` timestamps (`valid_from` / `valid_to`), assert facts via `assert_temporal_edge`, and query point-in-time with `MATCH (a)-[r]->(b) AS OF $ts_ms` |
| Looping `create_node` 10,000 times | Use single-call `batch_insert_nodes` / `batchInsertNodes` & `batch_insert_edges` / `batchInsertEdges` (~2.09M nodes/s) |
| Hand-rolling BM25 + vector RRF + BFS in application code | Call `retrieve_context` / `retrieveContext` (one-call BM25 + HNSW + RRF + Forward-Push Personalized PageRank + pre-filtering + token budget) |
| Duplicate entity nodes (`"Postgre-SQL"` vs `"PostgreSQL"`) | Call `resolve_entity` / `resolveEntity` (4-tier folded exact -> `aliases` -> Levenshtein fuzzy -> HNSW semantic) or `upsert_node_by_key` for deterministic keys |
| Inlining 10–100 KB source files, tool logs, or repeated prompts directly inside node strings | Store immutable, BLAKE3-deduplicated `BLOBS` via `txn.put_blob` / `blob($src)` + zero-copy `Span.slice` / `subspan(f.content, $off, $len)` and hydrate lazily via `text(n.body)` or `db.read_span_text(span)` |

## Package Coordinates & Offline Reference Commands

- **Zig (`0.16.0+`, zero-FFI native module):** `zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz` (`@import("lattice")`)
- **Python (`3.9+`):** `pip install latticedb` (`uvx latticedb docs python`)
- **TypeScript / Node (`18+`):** `npm install @hajewski/latticedb` (`npx @hajewski/latticedb docs typescript`)
- **Browser / Edge WASM:** `npm install @hajewski/latticedb-wasm` (2.1 MB `wasm32-wasi` + SIMD128 with Memory, IndexedDB & OPFS persistence)
- **Java / Kotlin (`JDK 17+`):** Maven/Gradle `org.latticedb:latticedb:0.25.0` (bundles Linux/macOS/Windows x64+arm64 JNI)
- **.NET (`net8.0+`, C# & F#):** `dotnet add package LatticeDB` (bundles Linux/macOS/Windows x64+arm64 native RID libraries)
- **Swift (`Swift 6`, macOS 13+ / iOS 16+):** `.package(url: "https://github.com/jeffhajewski/latticedb-swift.git", from: "0.25.0")`
- **Go (`cgo`):** `go get github.com/jeffhajewski/latticedb/bindings/go@v0.25.0`
- **Rust (`edition 2021`, zero external deps):** `latticedb = "0.25.0"` (`bindings/rust`, links `liblattice` for CLI/Tauri/desktop apps)
- **CLI / MCP / Studio / Snapshots / Blobs:** `lattice docs [cypher|zig|python|typescript|java|go|swift|dotnet]`, `lattice mcp --memory --watch . --embed-model=bge-small --studio`, `lattice mcp --memory --watch . --print-config claude`, `lattice snapshot manifest|diff|apply|inspect`, `lattice blobs gc app.ltdb`, `lattice query app.ltdb --read-only`

---

# LatticeDB TypeScript / Node.js SDK Reference (`@hajewski/latticedb`)

- **Install:** `npm install @hajewski/latticedb` (Node.js 18+, bundles `liblattice` + `latticedb` CLI across Linux/macOS/Windows x64+arm64).
- **Core imports:**
  ```typescript
  import { Database, ChangefeedWorker, createAgentMemoryToolkit, SnapshotSession, syncSnapshot } from "@hajewski/latticedb";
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
| Declare indexes | `await db.createNodePropertyIndex("Entity", "name");`<br>`await db.createNodeFtsIndex("Note", "body");`<br>`await db.createNodeFtsIndex("Symbol", "name", { preset: "code" });`<br>`await db.createNodeVectorIndex("Note", "embedding", 384);` | Declare via SDK (`{ preset: "code" }` / `{ trigrams: true }` enables unseparated substring trigrams), never Cypher `CREATE INDEX` |
| Write & batch | `await db.write(async (txn) => { const ids = await txn.batchInsertNodes([{ labels: ["Note"], properties: { body: "..." } }]); await txn.batchInsertEdges([{ sourceId: ids[0]!, targetId: ids[1]!, type: "RELATES_TO" }]); });` | Single FFI round-trip (`ids` are `bigint[]`) |
| Keyed upsert & vector probe | `const u = await txn.upsertNodeByKey("Entity", "slug", "pg", { title: "Postgres" });`<br>`const has = await txn.hasVector(u.nodeId);` | O(1) create-or-update (requires declared `(Label, key)` property index) & zero-copy vector check |
| Temporal & provenance | `await txn.assertTemporalEdge({ sourceId, targetId, edgeType: "WORKS_AT", validFromMs });`<br>`await txn.forgetClosure([msgId], { mode: "tombstone" });` | SQL:2011 `[valid_from, valid_to)` supersession & transitive provenance DAG cascade purge |
| Entity resolution | `const ent = await txn.resolveEntity({ label: "Entity", name: "Postgre-SQL" });` | Returns `{ found, created, nodeId, matchKind, confidence }` |
| Cypher query | `const res = await db.query("MATCH (n:Note) WHERE n.id = $id RETURN n.body AS b", { id: 1 });` | Rows are in `res.rows` (`Record<string, PropertyValue>[]`) |
| Local GGUF embed | `const embedder = new LocalEmbedder({ model: "bge-small" });`<br>`const auto = await db.autoEmbed({ label: "Note", sourceProperty: ["title", "body"], embedder });`<br>`await auto.syncOnce();` | Uses built-in Apple AMX / Metal / SIMD GGUF engine |
| GraphRAG context & hierarchy | `await db.refreshHierarchy({ levels: 2 }); await db.setCommunitySummary(cid, "...");`<br>`const ctx = await db.retrieveContext({ query: "...", useLocalEmbed: true, embedModel: "bge-small", maxHops: 2, maxTokens: 1500 });` | Returns `{ text, nodes, edges, estimatedTokens, truncated }`; blends Global `:Community` themes + Local PPR |
| Snapshot deltas | `const m = await db.snapshotManifest(); const d = await db.snapshotDiff(m); Database.snapshotApplyBytes(d, baseBytes);` | Zero-knowledge `LSM1`/`LSD1` incremental page deltas |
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

---

# LatticeDB Cypher Reference

## Supported Clauses
- Reading: `MATCH`, `OPTIONAL MATCH`, `MATCH ... AS OF <ms_or_iso8601>`, `WHERE`, `WITH`, `UNWIND`, `RETURN [DISTINCT]`, `ORDER BY ... [ASC|DESC] [NULLS FIRST|LAST]`, `SKIP`, `LIMIT`, `UNION [ALL]`, `CALL { ... }`
- Writing: `CREATE`, `MERGE ... [ON CREATE SET ...] [ON MATCH SET ...]`, `SET n.k = v`, `SET n += $map`, `SET n:Label`, `REMOVE n.k`, `REMOVE n:Label`, `DELETE`, `DETACH DELETE`, `FOREACH (x IN list | ...)`
- Diagnostics: Prefix any query with `EXPLAIN` (physical plan without mutating) or `PROFILE` (executes and returns `operator`, `details`, `rows`, `elapsed_us`).
- Note: A mutation query without `RETURN` returns 0 columns and 0 rows. Add `RETURN` when you need created IDs or properties back.

## LatticeDB Search & Temporal Extensions

```cypher
// 1. Vector similarity (<=> returns distance: smaller = more similar)
MATCH (c:Chunk)-[:PART_OF]->(d:Document)
WHERE c.embedding <=> $query_vec < 0.35
RETURN d.title, c.text, c.embedding <=> $query_vec AS dist
ORDER BY dist ASC LIMIT 10

// 2. Inline native GGUF embedding + cross-encoder reranking (no external ML service)
MATCH (c:Chunk)
WHERE c.embedding <=> embed($question, 'bge-small') < 0.45
WITH c LIMIT 25
RETURN c.text, rerank($question, c.text, 'ms-marco-minilm') AS score
ORDER BY score DESC LIMIT 5

// 3. BM25 full-text search (requires declared FTS index on (Chunk, text))
// Supports: Porter stemming, snake_case/camelCase sub-tokens, "exact phrases", OR, -exclusions, prefix*, *infix*, fuzzy~
MATCH (c:Chunk)
WHERE c.text @@ '"write-ahead log" OR recovery* OR *chaseord* -deprecated'
RETURN id(c) AS id, c.text LIMIT 10

// 4. Temporal point-in-time query over [valid_from, valid_to) intervals
MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF $timestamp_ms
RETURN c.name

// 5. Zero-copy 16-byte Spans over BLAKE3-deduplicated LZ4 BLOBS (hydrated only on text()/bytes())
CREATE (f:File {path: $path, content: blob($source)})
WITH f
CREATE (f)-[:DEFINES]->(:Symbol {qname: $qname, body: subspan(f.content, $offset, $length)});

MATCH (c:Symbol)-[:CALLS]->(s:Symbol {qname: $qname})
WHERE c.body @@ 'checkpoint'
RETURN c.qname, byte_size(c.body) AS bytes, text(c.body) AS code
ORDER BY c.qname LIMIT 20
```

## Built-in `CALL` Procedures

| Procedure | Yielded Columns | Notes |
|---|---|---|
| `CALL db.labels()` | `label` | Active node labels |
| `CALL db.relationshipTypes()` | `relationshipType` | Active edge types |
| `CALL db.propertyKeys()` | `propertyKey` | Known property keys |
| `CALL db.indexes()` | `type`, `entityType`, `labelOrType`, `property`, `encoding` | Declared property, fulltext, and HNSW vector indexes |
| `CALL db.metrics()` | `name`, `category`, `value` | Storage, cache, WAL, and latency telemetry |
| `CALL algo.ppr(seeds[, opts])` | `node`, `nodeId`, `score`, `hop`, `isSeed` | Forward-Push Local Personalized PageRank (`{damping, epsilon, maxHops, maxResults, penalizeHubs}`) |
| `CALL algo.shortestPath(src, dst[, opts])` | `step`, `node`, `nodeId`, `edge`, `edgeId`, `relationshipType` | Unweighted BFS shortest path (`{maxHops, direction, relationshipType}`) |
| `CALL algo.pageRank([opts])` | `node`, `nodeId`, `score` | Sub-10ms CSR global PageRank (`{damping, iterations, tolerance, label, relationshipType}`) |
| `CALL algo.leiden([opts])` | `node`, `nodeId`, `communityId`, `modularity` | Leiden community detection with connectivity refinement (`{resolution, maxPasses, label, relationshipType}`) |
| `CALL algo.hierarchy.refresh([opts])` | `levelsBuilt`, `communitiesCreated`, `communitiesUpdated`, `communitiesUnchanged`, `communitiesRemoved`, `modularity` | Materialize/incrementally refresh multi-level `:Community` hierarchy for Global GraphRAG (`{levels, baseResolution, resolutionScale, label, relationshipType, incremental, summaryMaxEntities}`) |
| `CALL algo.hierarchy.dirty([opts])` | `node`, `nodeId`, `communityKey`, `level`, `memberCount`, `summary` | List `:Community` nodes needing custom LLM summarization (`{level}`) |
| `CALL algo.louvain([opts])` | `node`, `nodeId`, `communityId`, `modularity` | Multi-level Louvain modularity community detection (`{resolution, maxPasses, label, relationshipType}`) |
| `CALL algo.wcc([opts])` | `node`, `nodeId`, `componentId` | Weakly Connected Components (`{label, relationshipType}`) |
| `CALL algo.degree([opts])` | `node`, `nodeId`, `inDegree`, `outDegree`, `degree` | In/out/total degree centrality (`{label, relationshipType}`) |
| `CALL db.retrieveContext(query[, opts])` | `rank`, `node`, `nodeId`, `score`, `hop`, `isSeed`, `renderedText`, `estimatedTokens` | One-call BM25 + HNSW + RRF + Local PPR GraphRAG (`{maxHops, maxNodes, maxTokens, useLocalEmbed, embedModel, useLocalRerank, rerankModel, asOfMs, windowStartMs, windowEndMs, windowStrict, filterProperty, filterValue}`) |

`YIELD node` and `YIELD edge` bind real graph entities (`node.title`, `labels(node)`, `id(node)` work downstream).

## Key Built-in Functions
- Entities & paths: `id(n)`, `labels(n)`, `type(r)`, `properties(x)`, `keys(x)`, `startNode(r)`, `endNode(r)`, `nodes(p)`, `relationships(p)`, `length(p)`
- Zero-copy Spans & BLOBS: `blob(str_or_bytes)`, `subspan(span, offset, length)`, `byte_size(span)`, `text(span)`, `bytes(span)` (hydrate lazily; FTS `@@` indexes `Span` properties natively)
- Embedding & fusion: `embed(text[, model])`, `hashEmbed(text[, dims])`, `rerank(query, doc[, model])`, `rrf(rank1, rank2, ...)`
- Strings & lists: `toLower(s)`, `toUpper(s)`, `trim(s)`, `substring(s, start[, len])`, `split(s, delim)`, `replace(s, find, repl)`, `size(x)`, `head(list)`, `last(list)`, `tail(list)`, `range(a, b[, step])`
- Math & types: `coalesce(a, b, ...)`, `toInteger(x)`, `toFloat(x)`, `toString(x)`, `toBoolean(x)`, `abs(x)`, `ceil(x)`, `floor(x)`, `round(x)`, `sqrt(x)`, `sign(x)`
- Aggregations: `count(x)`, `count(*)`, `sum(x)`, `avg(x)`, `min(x)`, `max(x)`, `collect(x)`

## Unsupported in Cypher (Do Not Generate)
- Schema/admin DDL: `CREATE INDEX`, `DROP INDEX`, `CREATE CONSTRAINT`, `SHOW INDEXES`, `USE`, `GRANT` (create/drop indexes via SDK methods; inspect via `CALL db.indexes()`).
- `LOAD CSV` (use `lattice import` or SDK `batch_insert_nodes`), `apoc.*`, `gds.*`, `elementId()` (use `id()`), `datetime()`/`date()`/`point()`, `'a' || 'b'` (use `+`), quantified path patterns `((a)-->(b)){1,3}` (use `-[:R*1..3]->`).
