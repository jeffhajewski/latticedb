# LatticeDB Java 17+ SDK Reference (`org.latticedb:latticedb`)

- **Install (Maven Central, JDK 17+, zero native setup — bundles Linux/macOS/Windows x64+arm64 JNI):**
  - Maven: `<groupId>org.latticedb</groupId><artifactId>latticedb</artifactId><version>0.25.0</version>`
  - Gradle: `implementation("org.latticedb:latticedb:0.25.0")`
- **Package:** `import io.latticedb.*;` *(Maven groupId is `org.latticedb`, Java package is `io.latticedb` — do not write `import org.latticedb.*`)*
- **Gotchas:**
  1. `Database`, `Transaction`, `AutoEmbedder`, and `Embedding.Client` implement `AutoCloseable` — always wrap in `try (...)`.
  2. `db.write(tx -> { ... return result; })` takes a `TransactionFunction<T>` (return `null` when void); it auto-commits on return and rolls back on exception.
  3. `ContextOptions` uses `new ContextOptions().query("...")` (builder methods on `new ContextOptions()`, **not** `ContextOptions.defaults().queryText(...)`).
  4. `db.query(cypher, params)` always takes two arguments (`Map.of()` when there are no parameters).

## Core API Contract

| Task | Exact Java Call | Notes |
|---|---|---|
| Open file / memory | `try (Database db = Database.open("app.ltdb", OpenOptions.defaults().create(true)))` | Also accepts `Path`, `":memory:"`, or `.encryptionKey("...")` |
| Declare indexes | `db.createNodePropertyIndex("Entity", "name");`<br>`db.createNodeFtsIndex("Note", "body");`<br>`db.createNodeVectorIndex("Note", "vec", 384, VectorIndexOptions.defaults());` | Declare via `Database`, never Cypher DDL |
| Bulk insert & upsert | `List<Long> ids = tx.batchInsertNodes(List.of(NodeSpec.of("Note", Map.of("body", "..."))));`<br>`tx.batchInsertEdges(List.of(EdgeSpec.of(ids.get(0), ids.get(1), "RELATES_TO")));`<br>`UpsertNodeResult up = tx.upsertNodeByKey("Entity", "name", "Alice", Map.of("role", "Lead"));` | Single JNI round-trip; `tx.hasVector(nodeId)` probes vector in O(1) |
| Temporal & provenance | `tx.assertTemporalEdge(TemporalEdgeOptions.of(a, b, "WORKS_AT", 1000L));`<br>`tx.forgetClosure(List.of(docId), ForgetClosureOptions.defaults().mode(ForgetMode.TOMBSTONE));` | SQL:2011 `valid_to` supersession & provenance invalidation |
| Entity resolution | `ResolveEntityResult ent = tx.resolveEntity("Entity", "Postgre-SQL");` | `ent.nodeId()`, `ent.created()`, `ent.matchKind()` |
| Cypher & filtered search | `QueryResult res = db.query("MATCH (n:Note) WHERE n.id = $id RETURN n.body AS b", Map.of("id", 1L));`<br>`db.vectorSearchFiltered(null, null, qVec, 10, 64, "tenant", "acme");`<br>`db.ftsSearchFiltered("Note", "body", "graph", 10, "tenant", "acme");` | `res.rows()` is `List<Map<String, Object>>`; `float[]` binds as vector |
| Local GGUF embed | `var embedder = new Embedding.LocalEmbedder("bge-small");`<br>`try (AutoEmbedder auto = db.autoEmbedLocal("Note", "body", embedder).build()) { auto.backfill(); }` | Static helpers: `Embedding.localEmbed`, `localEmbedBatch`, `localRerank` |
| GraphRAG & hierarchy | `db.refreshHierarchy(HierarchyOptions.defaults().levels(2)); db.setCommunitySummary(cid, "...");`<br>`ContextResult ctx = db.retrieveContext(new ContextOptions().query("...").embedModel("bge-small").filter("tenant", "acme").maxHops(2).maxTokens(1500));` | Blends Global `:Community` themes + Local PPR; also `db.snapshotManifest()`, `db.snapshotDiff(m)` |
| Index directory | `IndexStats st = db.indexDirectory(Path.of("./docs"), IndexOptions.defaults().embedModel("bge-small").useLocalEmbed(true));` | Incremental repo & Markdown graph indexer |
| Chat memory | `var chat = new LatticeChatMemory(db, "s1"); chat.addUserMessage("...", List.of("LatticeDB"), null); chat.recall("...");` | `chat.messages(limit, asOfMs)` runs `MATCH ... AS OF` |
| CoW fork & CLI | `try (Database fork = db.fork()) { ... db.mergeFork(fork); }` / `LatticeCLI.run("info", "app.ltdb");` | Instant in-memory branch & embedded CLI |
| Zero-copy Spans & BLOBS | `Span sp = tx.putTextBlob(source); Span sub = sp.slice(off, len); String s = db.readSpanText(sub); db.blobsGc();` | 16B `Span` over BLAKE3-deduplicated 32 KiB LZ4 `BLOBS` |

## Canonical End-to-End Recipe

```java
import io.latticedb.*;
import java.util.List;
import java.util.Map;

Embedding.LocalEmbedder embedder = new Embedding.LocalEmbedder("bge-small");

try (Database db = Database.open("knowledge.ltdb", OpenOptions.defaults().create(true));
     AutoEmbedder auto = db.autoEmbedLocal("Note", "body", embedder).build()) {

    db.createNodeFtsIndex("Note", "body");
    db.createNodePropertyIndex("Entity", "name");
    db.createNodeFtsIndex("Entity", "name");

    db.write(tx -> {
        List<Long> ids = tx.batchInsertNodes(List.of(
                NodeSpec.of("Note", Map.of("title", "Personalized PageRank", "body", "Spreading activation over graph neighbors.")),
                NodeSpec.of("Note", Map.of("title", "CoW Forking", "body", "Instant in-memory sandboxes with mergeFork."))));
        ResolveEntityResult canonical = tx.resolveEntity("Entity", "LatticeDB");
        tx.batchInsertEdges(List.of(
                EdgeSpec.of(ids.get(0), ids.get(1), "RELATES_TO"),
                EdgeSpec.of(ids.get(0), canonical.nodeId(), "ABOUT")));
        return null;
    });

    auto.backfill();

    ContextResult ctx = db.retrieveContext(new ContextOptions()
            .query("how does spreading activation rank neighbors?")
            .embedModel("bge-small")
            .maxHops(2)
            .maxTokens(1500));
    System.out.println(ctx.text());
}
```
