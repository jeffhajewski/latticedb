# LatticeDB Java Bindings (`org.latticedb:latticedb`)

Java 17+ bindings for LatticeDB via a single self-contained Zig-compiled JNI binary (`lattice_jni`), supporting Linux (`x86_64`, `aarch64`), macOS (`x86_64`, `aarch64`), and Windows (`x86_64`, `aarch64`) with zero external native library setup.

## Installation (Maven & Gradle)

### Maven (`pom.xml`)
```xml
<dependency>
  <groupId>org.latticedb</groupId>
  <artifactId>latticedb</artifactId>
  <version>0.25.0</version>
</dependency>
```

### Gradle (`build.gradle.kts`)
```kotlin
dependencies {
    implementation("org.latticedb:latticedb:0.25.0")
}
```

Published release JARs bundle prebuilt native binaries for all 6 supported platforms under `/META-INF/native/<os>-<arch>/` and extract them automatically into a content-addressed cache directory on first load.

## Local Build & Test (from repository checkout)

Prerequisites: JDK 17+, Maven, `zig` (`0.16.0`).

```bash
# 1. From the repository root: build the self-contained JNI library
zig build jni -Doptimize=ReleaseSafe

# 2. (Optional) Stage the native binary into JAR resources, or let NativeLoader pick up ../../zig-out/lib automatically
python3 bindings/java/scripts/stage_native.py --current zig-out/lib

# 3. Build and test the Java client
cd bindings/java
mvn test
```

## Usage

```java
import io.latticedb.*;
import java.util.List;
import java.util.Map;

try (Database db = Database.open("knowledge.db",
        OpenOptions.defaults().create(true).enableVectors(true).vectorDimensions(128))) {

    // Full-text search reads a declared index over the property holding the text.
    db.createNodeFtsIndex("Person", "bio");

    try (Transaction txn = db.beginWrite()) {
        Node alice = txn.createNode(List.of("Person"), Map.of("name", "Alice"));
        Node bob = txn.createNode(List.of("Person"),
                Map.of("name", "Bob", "bio", "some document text"));
        txn.createEdge(alice.id(), bob.id(), "KNOWS");
        txn.setVector(alice.id(), "embedding", Embedding.hashEmbed("text", 128));
        txn.commit();
    }

    // Auto-selects read/write transaction mode from the query itself.
    QueryResult rows = db.query(
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.name AS name",
            Map.of());
    rows.rows().forEach(row -> System.out.println(row.get("name")));

    List<FTSSearchResult> hits = db.ftsSearch("Person", "bio", "document", FTSSearchOptions.defaults());
    List<VectorSearchResult> near = db.vectorSearch(Embedding.hashEmbed("text", 128),
            VectorSearchOptions.defaults().k(5));
}

// A snapshot can be stored anywhere and reopened without a file path.
byte[] snapshot;
try (Database db = Database.open("knowledge.db")) {
    snapshot = db.serialize();
}
try (Database restored = Database.deserialize(snapshot)) {
    // use the independent in-memory database
}
```

Run the complete knowledge-graph example from a repository checkout after building `zig build jni`:

```bash
mvn -q compile exec:java@run-example -Dexec.args=/tmp/knowledge.db
```

## Examples

### On-Device Neural Embeddings & GraphRAG (`LocalEmbedder` + `retrieveContext`)

Run local GGUF BERT embeddings (`bge-small`, `minilm`, `hf://...`, or a `.gguf` file) and cross-encoder reranking (`ms-marco-minilm`) in-process with zero external services, then retrieve token-budgeted GraphRAG context via Personalized PageRank:

```java
Embedding.LocalEmbedder localEmbedder = new Embedding.LocalEmbedder("bge-small");

try (Database db = Database.open("notes.ltdb", OpenOptions.defaults().create(true));
     AutoEmbedder autoEmbed = db.autoEmbedLocal("Note", "body", localEmbedder).build()) {

    db.createNodeFtsIndex("Note", "body");

    db.write(tx -> {
        List<Long> ids = tx.batchInsertNodes(List.of(
                NodeSpec.of("Note", Map.of(
                        "title", "Personalized PageRank",
                        "body", "Spreading activation ranks multi-hop graph neighbors around seed hits.",
                        "importance", 2.0)),
                NodeSpec.of("Note", Map.of(
                        "title", "Copy-on-Write Forking",
                        "body", "Instant in-memory branches let agents test changes before merging.",
                        "importance", 1.5))));
        tx.batchInsertEdges(List.of(EdgeSpec.of(ids.get(0), ids.get(1), "RELATES_TO")));
        return null;
    });

    autoEmbed.backfill();

    ContextResult ctx = db.retrieveContext(new ContextOptions()
            .query("how do we rank multi-hop graph context?")
            .embedModel("bge-small")
            .maxHops(2)
            .maxTokens(1500)
            .importanceProperty("importance")
            .importanceWeight(0.5));
    System.out.println(ctx.text());
}
```

### 4-Tier Entity Resolution, Directory Indexing & Temporal `LatticeChatMemory`

```java
import java.nio.file.Path;

try (Database db = Database.open("agent.ltdb", OpenOptions.defaults().create(true))) {
    // 1. Incrementally index a codebase or Markdown vault (O(1) SHA-256 unchanged-file skip)
    IndexStats stats = db.indexDirectory(
            Path.of("./docs"),
            IndexOptions.defaults().embedModel("bge-small").useLocalEmbed(true));
    System.out.println("Indexed " + stats.filesAdded() + " files, " + stats.linksCreated() + " links");

    // 2. Multi-turn conversation memory with automatic entity resolution & Temporal AS OF
    LatticeChatMemory chat = new LatticeChatMemory(db, "thread-1");
    chat.addUserMessage("Migrating local search from Postgre-SQL to LatticeDB.",
            List.of("Postgre-SQL", "LatticeDB"), 1_000L);
    chat.addAssistantMessage("Merged onto canonical PostgreSQL and LatticeDB entities.",
            List.of("PostgreSQL", "LatticeDB"), 2_000L);

    List<ChatMessage> asOfTurn1 = chat.messages(null, 1_500L); // Temporal MATCH ... AS OF
    ContextResult recalled = chat.recall("local search migration", 15, 1000, null);

    // 3. Copy-on-Write sandbox fork -> diff -> merge
    try (Database fork = db.fork()) {
        fork.query("CREATE (:Hypothesis {status: 'verified'})", Map.of());
        MergeStats merged = db.mergeFork(fork);
    }
}
```

### Encrypted Vaults, Temporal Assertions, Provenance Closure & Filtered Search (`0.24.0`)

```java
try (Database db = Database.open("vault.ltdb",
        OpenOptions.defaults()
                .create(true)
                .encryptionKey("vault-passphrase") // or set LATTICE_ENCRYPTION_KEY
                .enableVectors(true)
                .vectorDimensions(128))) {

    db.createNodePropertyIndex("Entity", "slug");
    db.createNodePropertyIndex("Memory", "tenant_id");
    db.createNodeFtsIndex("Memory", "text");

    db.write(tx -> {
        // O(1) keyed node upsert + O(1) zero-copy vector probe
        UpsertNodeResult alice = tx.upsertNodeByKey("Entity", "slug", "alice", Map.of("name", "Alice"));
        UpsertNodeResult corp = tx.upsertNodeByKey("Entity", "slug", "acme", Map.of("name", "Acme"));
        if (!tx.hasVector(alice.nodeId())) {
            tx.setVector(alice.nodeId(), "embedding", Embedding.hashEmbed("Alice", 128));
        }

        // SQL:2011 temporal relationship supersession & same-target coalescing
        tx.assertTemporalEdge(TemporalEdgeOptions.of(alice.nodeId(), corp.nodeId(), "WORKS_AT", 1_700_000_000_000L)
                .properties(Map.of("role", "Staff Engineer")));

        // Transitive provenance cascade invalidation (TOMBSTONE or HARD_DELETE)
        ForgetClosureStats forgotten = tx.forgetClosure(List.of(),
                ForgetClosureOptions.of(ForgetMode.TOMBSTONE).preserveProperty("slug"));
        return null;
    });

    // Multi-tenant pre-filtered vector, BM25 FTS, and numeric-window GraphRAG retrieval
    List<VectorSearchResult> vecHits = db.vectorSearchFiltered(
            null, null, Embedding.hashEmbed("billing", 128), 5, 64, "tenant_id", "acme");
    List<FTSSearchResult> ftsHits = db.ftsSearchFiltered(
            "Memory", "text", "billing", 5, "tenant_id", "acme");
    ContextResult ctx = db.retrieveContext(new ContextOptions()
            .query("quarterly billing")
            .windowStartMs(1_700_000_000_000L)
            .windowEndMs(1_710_000_000_000L)
            .windowStrict(true)
            .filter("tenant_id", "acme"));
}
```

## API overview

- `Database`: open/close (`String` or `Path`, with optional XChaCha20-Poly1305 encrypted-at-rest vaults via `OpenOptions.encryptionKey(...)` or `LATTICE_ENCRYPTION_KEY`), serialize/deserialize, online `backup` (`BackupStats`, preserving encryption with a fresh salt), instant Copy-on-Write `fork`, structural `diffJson`, atomic `mergeFork` (`MergeStats`), observability (`metricsJson`, `metricsPrometheus`, `resetMetrics`, `setSlowQueryThresholdMicros`, `clearSlowQueries`), `personalizedPageRank` / `retrieveContext` v4 (`PprNode`, `ContextResult`, Ebbinghaus recency decay, importance weighting, local GGUF embed & cross-encoder reranking, numeric temporal window `[windowStartMs, windowEndMs]` with `windowStrict`, and `filter(property, value)` multi-tenant pushdown), 4-tier `resolveEntity` (`ResolveEntityOptions`, `ResolveEntityResult`), incremental directory/codebase/Markdown vault `indexDirectory` (`IndexOptions`, `IndexStats`), reactive `autoEmbed` / `autoEmbedLocal` (`AutoEmbedder`), `beginRead`/`beginWrite`, `read`/`write` (auto-managed
  transactions), `query` (packed `LPR1` batch FFI with parallel multi-thread read execution, Temporal Cypher `MATCH ... AS OF`, CSR graph analytics `CALL algo.pageRank()` / `CALL algo.leiden()` / `CALL algo.louvain()` / `CALL algo.wcc()` / `CALL algo.degree()`, inline `embed()`/`rerank()`, and `EXPLAIN`/`PROFILE`/`rrf()` support), `vectorSearch` and pre-filtered `vectorSearchFiltered` plus scoped per-`(label, property)` `createNodeVectorIndex`/`dropNodeVectorIndex`/`hasNodeVectorIndex`, full-text index create/drop/exists for node and
  edge properties, `ftsSearch`/`ftsSearchFuzzy`/`ftsSearchFiltered`,
  `getNodesByLabel`, property-index create/drop, durable streams
  (`readStream`, `getLastSequence`, `getStreamOffset`, `changes`), changefeed
  retention (`changefeedStatus`, `trimChangefeed`),
  query-cache stats/clear, `checkpoint`/`setAutoCheckpoint`.
- `LatticeChatMemory` & `LatticeCLI`: multi-turn graph-backed conversation memory (`addUserMessage`, `addAssistantMessage`, `messages(limit, asOfMs)`, `recall`, `clear`) and embedded `LatticeCLI.run(...)` runner.
- `ChangefeedWorker`: durable, batch-atomic reactive worker (`ChangefeedWorker.builder(db, consumer, handler)`)
  with declarative `kinds`, `labels`, `edgeTypes`, `properties`, and `ignoreProperties` filtering,
  `OnTrimmedPolicy` (`ERROR` or `RESET`), synchronous `step()`/`drain()`, and daemon-thread `start()`/`stop()`.
- `Transaction`: node/edge CRUD with properties (nested `List`/`Map` values,
  `byte[]`, `float[]` supported), O(1) keyed `upsertNodeByKey` (`UpsertNodeResult`), SQL:2011 temporal `assertTemporalEdge` (`TemporalEdgeOptions`, `TemporalEdgeResult`), transitive provenance `forgetClosure` (`ForgetMode`, `ForgetClosureOptions`, `ForgetClosureStats`), high-throughput `batchInsertNodes` (`NodeSpec`) and `batchInsertEdges` (`EdgeSpec`), 4-tier `resolveEntity`, labels, vectors (`setVector`, `getVector`,
  `removeVector`, `hasVector`), equality-index
  lookups, batch vector insert, stream publish/offsets/trim, Cypher queries,
  transaction-scoped search (`queryVector`, `vectorSearchFiltered`, `ftsSearch`, `ftsSearchFuzzy`, `ftsSearchFiltered`, `retrieveContext`).
- `Embedding`: deterministic `hashEmbed`, native local GGUF BERT embeddings & cross-encoder reranking (`localEmbed`, `localEmbedBatch`, `localModelInfo`, `localRerank`, `LocalEmbedder`), plus native HTTP embedding `Client`
  (Ollama/OpenAI wire formats).
- Errors: unchecked `LatticeException` (with `ErrorCode`) and `QueryException`
  carrying stage/diagnostic-code/location diagnostics.
- `OpenOptions` also takes `syncMode(SyncMode.FULL | NORMAL)`, `fullFsync(Boolean)`,
  `vectorMetric(VectorMetric.COSINE | EUCLIDEAN | DOT_PRODUCT)`, `vectorM(int)`,
  `vectorEfConstruction(int)` and `changefeedRetention(String)`, all unset by
  default (`null` or 0), passed through `lattice_open_v5`. `SyncMode.NORMAL` returns from a commit once the operating
  system has it: it survives the process being killed, but a power cut or OS crash
  can lose the most recent commits. Unset sync settings defer to the
  `LATTICE_SYNC_MODE` and `LATTICE_FULL_FSYNC` environment variables, else a full
  sync without `F_FULLFSYNC`. `Database.deserialize(bytes, options)` takes the
  same options through `lattice_deserialize_v5`, with the same meaning, apart from
  `create` and `readOnly`, which it ignores: bytes that hold a vector index open
  with the configuration they record, any vector option that is set must match it
  (`ErrorCode.CONFIG_MISMATCH`), and `enableVectors(true)` with the vector options
  creates and configures an index in bytes that have none.
- A database file records its vector index (dimensions, metric, M,
  ef_construction), and a database that has one opens with it whether or not
  `enableVectors` is set, so reopening needs no vector options. Any vector option
  that is set, and `vectorDimensions` when `enableVectors(true)` is set (it
  defaults to 128), must match the file or opening throws
  `ErrorCode.CONFIG_MISMATCH`. `vectorDimensions(0)` with `enableVectors(true)`
  means the file's: it opens a database that has an index whatever its size, and
  throws `ErrorCode.INVALID_ARG` where an index would have to be created. A file that a newer release has marked as not
  writable by this one opens with `readOnly(true)`; a writable open throws
  `ErrorCode.NEEDS_NEWER_WRITER` and writes nothing. A file in a format too new
  for this release to read at all throws `ErrorCode.VERSION_MISMATCH`, read-only
  or not. Cosine stores vectors at unit length and returns
  cosine distance; Euclidean returns the L2 distance and dot product the negative
  dot product, both over vectors stored as given; results come smallest first.
- A commit is durable once it is in the log (the `-wal` file beside the
  database); a checkpoint writes the pages the log's commits changed into the
  database file. `Database.checkpoint(CheckpointMode)` does it now and returns
  `CheckpointStats` (`pagesFlushed`, `durationNs`, `checkpointLsn`,
  `walTruncated`); `checkpoint()` means `TRUNCATE`. `PASSIVE` writes the changed
  pages unless one is in use (then nothing, 0 pages) and leaves the log in place;
  `FULL` writes every changed page and leaves the log in place; `TRUNCATE` does
  what `FULL` does and then empties the log, the only mode that bounds its size.
  A read-only database throws `ErrorCode.READ_ONLY`, and a transaction that
  already has records in the log `ErrorCode.LOCK_TIMEOUT`. By default a commit
  checkpoints once the log reaches an eighth of the page cache, never less than
  1000 frames (one frame per page, 4096 bytes) and never more than 64 MB: 3,200
  frames with the default 100 MB cache, 16,384 with 512 MB or more. The
  `LATTICE_AUTO_CHECKPOINT_FRAMES` environment variable sets a fixed frame count
  instead (`0` for none), and `setAutoCheckpoint(maxWalFrames, minIntervalMs)` wins over
  it from then on: a commit checkpoints once the log holds `maxWalFrames` frames
  and no sooner than `minIntervalMs` after the last automatic one; 0 frames
  switches automatic checkpoints off, and `close` still folds the log into the
  file. It has no effect on a read-only database, and a negative argument throws
  `IllegalArgumentException`. A larger interval means fewer checkpoints, each a
  longer pause for the commit that runs it, a longer `-wal` file and more to
  replay after a crash; a smaller one means shorter pauses, more often.
- `cacheSizeMB` unset (0) leaves the cache size to the `LATTICE_BUFFER_POOL_MB`
  environment variable if it is set, else 100 MB; a size set here wins.
  `enableWal(false)` logs nothing: transactions, rollback, streams and the
  changefeed work as with the log, but a commit reaches the file at the next
  flush (`close()`, or when half the page cache holds changes) rather than when
  it returns. `enableAdjacencyCache` is accepted for compatibility and changes
  neither the speed nor the results of queries.
- `changefeedRetention` sets how much of the changefeed the file keeps: `"all"`
  (the default), `"off"`, `"last:N"` or `"age:7d"`; unset keeps the file's
  policy. `db.changefeedStatus()` reports the policy and the range of events
  held, and `db.trimChangefeed()` applies the policy in full now. `changes(...)`
  throws `ChangesTrimmedException` (`NOT_FOUND`) when retention has dropped the
  events after the sequence it is given, and `ErrorCode.UNSUPPORTED` when the
  policy is `"off"`. A transaction's events are its net effect (a property set
  several times is one event), in an order that can be replayed as it comes: the
  edges it deletes, the nodes that exist after it, the edges that exist after
  it, then the nodes it deletes, each group by ascending id.
- `Transaction.deleteNode` refuses a node that still has relationships with
  `ErrorCode.HAS_RELATIONSHIPS` and deletes nothing, as Cypher's `DELETE` does;
  `detachDeleteNode` deletes the node with all its relationships, as
  `DETACH DELETE` does. `createEdge` throws `ErrorCode.NOT_FOUND` if either end
  does not exist as the transaction sees it.
- A `commit()` that throws `ErrorCode.TXN_ABORTED` has ended the transaction;
  closing or rolling it back afterwards does nothing. Any other commit failure
  leaves it open, and closing it rolls it back.
- `readOnly(true)` on a database that was not closed cleanly recovers it in
  memory: the handle sees every committed transaction and nothing is written to
  the files. A recovery that needs more than 64 MB plus four times the size of
  the log and journal throws `ErrorCode.FULL`; open the database read-write once
  to recover it on disk.
- A failed query throws `QueryException` with the code the call returned, the
  stage, the diagnostic code and the location: `RETURN 1/0` gives
  `Division by zero: 1 / 0`, `ERROR`, `EXECUTION`, `DivisionByZero`, line 1,
  column 9. Parse and semantic failures have `INVALID_ARG`; a `DELETE` of a node
  with relationships has `HAS_RELATIONSHIPS` and a relationship created to a
  node deleted earlier in the query `NOT_FOUND`; a storage failure under a query
  has `IO` and an allocation failure `OUT_OF_MEMORY`.

Property values map to Java types as follows: null ↔ `null`, bool ↔ `Boolean`,
int ↔ `Long`, float ↔ `Double`, string ↔ `String`, bytes ↔ `byte[]`,
vector ↔ `float[]`, list ↔ `List<Object>`, map ↔ `Map<String,Object>`
(any `Number`, `List`, or `Map` is accepted on input; the fixed-width integer
types and a `BigInteger` that fits in 64 bits are stored as int, every other
`Number`, `BigDecimal` included, as float).

A `null` property value stores nothing, as in Cypher: `createNode` and
`createEdge` leave it out, and `setProperty` and `setEdgeProperty` remove the
property. Before 0.18.1 these stored the `null`.
