# Java

The Java binding (`org.latticedb:latticedb`, package `io.latticedb`) wraps the
native engine through a self-contained Zig-compiled JNI binary (`lattice_jni`).
It requires **Java 17 or newer** (tested on JDK 17+ across Linux, macOS, and
Windows).

## Installing

Add `org.latticedb:latticedb` from Maven Central to your Maven or Gradle build:

**Maven (`pom.xml`):**

```xml
<dependency>
  <groupId>org.latticedb</groupId>
  <artifactId>latticedb</artifactId>
  <version>0.25.0</version>
</dependency>
```

**Gradle (`build.gradle.kts`):**

```kotlin
dependencies {
    implementation("org.latticedb:latticedb:0.25.0")
}
```

The published JAR bundles prebuilt native binaries for all six supported
platforms (`linux-x86_64`, `linux-aarch64`, `macos-x86_64`, `macos-aarch64`,
`windows-x86_64`, `windows-aarch64`) under `/META-INF/native/<os>-<arch>/` and
extracts the matching binary into a SHA-256 content-addressed cache directory on
first load — no separate native library download or `-Djava.library.path` flag
is required.

To build and test from a repository checkout instead (requires JDK 17+, Maven,
and Zig 0.16.0):

```bash
# 1. From the repository root: build the self-contained JNI library
zig build jni -Doptimize=ReleaseSafe

# 2. (Optional) Stage into JAR resources, or let NativeLoader pick up ../../zig-out/lib
python3 bindings/java/scripts/stage_native.py --current zig-out/lib

# 3. Run the Java test suite
cd bindings/java
mvn test
```

You can also point the loader at an external directory containing `[lib]lattice_jni`
with `-Dlatticedb.native.dir=/path/to/lib`.

## Quick API Contract & Agent Guardrails

- **Package vs Maven groupId:** Maven coordinate is `org.latticedb:latticedb`, while the Java package is `import io.latticedb.*;` (do **not** write `import org.latticedb.*`).
- **`AutoCloseable` lifetimes:** `Database`, `Transaction`, `AutoEmbedder`, and `Embedding.Client` implement `AutoCloseable` — always manage them with `try (...)`.
- **Write lambdas:** `db.write(tx -> { ... return null; })` takes a `TransactionFunction<T>`, auto-commits on return, and rolls back on uncaught exceptions.
- **Query & GraphRAG signatures:** `db.query(cypher, params)` always takes two arguments (`Map.of()` when parameterless); `ContextOptions` uses fluent methods on `new ContextOptions().query("...")`.

| Task | Exact Java 17+ Call |
|------|---------------------|
| Open file / `:memory:` | `try (Database db = Database.open("app.ltdb", OpenOptions.defaults().create(true)))` (or `.encryptionKey("...")`) |
| Declare indexes | `db.createNodePropertyIndex("Entity", "name");`<br>`db.createNodeFtsIndex("Note", "body");`<br>`db.createNodeVectorIndex("Note", "vec", 384, VectorIndexOptions.defaults());` |
| Bulk insert & keyed upsert | `List<Long> ids = tx.batchInsertNodes(List.of(NodeSpec.of("Note", Map.of("body", "..."))));`<br>`tx.batchInsertEdges(List.of(EdgeSpec.of(ids.get(0), ids.get(1), "RELATES_TO")));`<br>`UpsertNodeResult up = tx.upsertNodeByKey("Entity", "name", "Alice", Map.of("role", "Lead"));` |
| Temporal & provenance | `tx.assertTemporalEdge(TemporalEdgeOptions.of(a, b, "WORKS_AT", 1000L));`<br>`tx.forgetClosure(List.of(docId), ForgetClosureOptions.defaults().mode(ForgetMode.TOMBSTONE));` |
| Entity resolution | `ResolveEntityResult ent = tx.resolveEntity("Entity", "Postgre-SQL");` (`ent.nodeId()`) |
| Cypher & filtered search | `QueryResult res = db.query("MATCH (n:Note) WHERE n.k = $k RETURN n.body AS b", Map.of("k", "v"));`<br>`db.vectorSearchFiltered(null, null, qVec, 10, 64, "tenant", "acme");`<br>`db.ftsSearchFiltered("Note", "body", "graph", 10, "tenant", "acme");` |
| On-device GGUF auto-embed | `try (AutoEmbedder auto = db.autoEmbedLocal("Note", "body", new Embedding.LocalEmbedder("bge-small")).build()) { auto.backfill(); }` |
| One-call GraphRAG context | `ContextResult ctx = db.retrieveContext(new ContextOptions().query("...").embedModel("bge-small").filter("tenant", "acme").windowStartMs(1000L).maxHops(2).maxTokens(1500));` |
| Index repo / Markdown folder | `IndexStats st = db.indexDirectory(Path.of("./docs"), IndexOptions.defaults().embedModel("bge-small").useLocalEmbed(true));` |
| Temporal chat memory | `var chat = new LatticeChatMemory(db, "s1"); chat.addUserMessage("...", List.of("LatticeDB"), null);` |
| Copy-on-Write branch | `try (Database fork = db.fork()) { ... db.mergeFork(fork); }` |

## Opening a database

```java
import io.latticedb.*;

try (Database db = Database.open("graph.lattice",
        OpenOptions.defaults().create(true).enableVectors(true).vectorDimensions(128))) {
    // ...
}
```

`OpenOptions` has `create`, `readOnly`, `cacheSizeMB` (unset by default: the
`LATTICE_BUFFER_POOL_MB` environment variable if it is set, else 100), `pageSize`
(default 4096), `enableVectors`, `vectorDimensions` (default 128), `enableWal`
(default true), `enableAdjacencyCache` (accepted for compatibility; it changes
neither the speed nor the results of queries) and `lock` (default true), and,
passed through `lattice_open_v5`, `syncMode(SyncMode.FULL | NORMAL)`,
`fullFsync(Boolean)`, `vectorMetric(VectorMetric.COSINE | EUCLIDEAN |
DOT_PRODUCT)`, `vectorM(int)`, `vectorEfConstruction(int)` and
`changefeedRetention(String)`, all unset by default (`null` or 0). `:memory:`
opens an in-memory database, and `Database.deserialize(bytes, options)` opens one
from the bytes `db.serialize()` returned, taking the same options through
`lattice_deserialize_v5` (`create` and `readOnly` are ignored).

`enableWal(false)` logs nothing. Transactions, rollback, streams and the
changefeed work as with the log, but a commit reaches the file at the next
flush (`close()`, or when half the page cache holds changes) rather than when it
returns; see
[Running without the log](../configuration/durability.md#running-without-the-log).

```java
try (Database db = Database.open("vectors.lattice",
        OpenOptions.defaults().create(true).enableVectors(true).vectorDimensions(2)
                .vectorMetric(VectorMetric.EUCLIDEAN).syncMode(SyncMode.NORMAL))) {
    // ...
}
```

A database file records its vector index: the dimensions, the metric, M and
ef_construction. A database that has one opens with it whether or not
`enableVectors` is set, so reopening needs no vector options, also after a
crash. `vectorMetric`, `vectorM` and `vectorEfConstruction` configure a new
index and are fixed once it exists; any of them that is set, and
`vectorDimensions` when `enableVectors(true)` is set (it defaults to 128), must
match the file, or opening throws `ErrorCode.CONFIG_MISMATCH`. `vectorDimensions(0)`
means the file's dimensions: it opens a database that has an index whatever its
size, and throws `ErrorCode.INVALID_ARG` where an index would have to be created.
Cosine stores vectors at unit length and returns the cosine distance; Euclidean
returns the L2 distance and dot product the negative dot product, both over
vectors stored as given; results come smallest first.

`SyncMode.NORMAL` returns from a commit once the operating system has it: it
survives the process being killed, but a power cut or OS crash can lose the most
recent commits. `fullFsync(true)` makes each sync on macOS ask the drive to
flush its cache. Unset, they defer to the `LATTICE_SYNC_MODE` and
`LATTICE_FULL_FSYNC` environment variables, else a full sync without
`F_FULLFSYNC`; a value you set wins over them.

`readOnly(true)` on a database that was not closed cleanly recovers it in
memory: the handle sees every committed transaction and nothing is written to
the files. A recovery that needs more than 64 MB plus four times the size of the
log and journal throws `ErrorCode.FULL`; open the database read-write once to
recover it on disk. A file that a newer release has marked as not writable by
this one opens only with `readOnly(true)`; a writable open throws
`ErrorCode.NEEDS_NEWER_WRITER` and writes nothing. A file in a format only a
newer release can read throws `ErrorCode.VERSION_MISMATCH`, read-only or not.

`changefeedRetention` sets how much of the changefeed the file keeps: `"all"`,
`"off"`, `"last:N"` or `"age:7d"`; unset keeps the file's policy (see
[The Changefeed](../guides/changefeed.md)). `db.changefeedStatus()` reports the
policy and the range of events held, `db.trimChangefeed()` applies the policy
in full now, and `db.changes(...)` throws `ChangesTrimmedException` (error code
`NOT_FOUND`) when retention has dropped the events after the sequence it is
given, and a `LatticeException` with `ErrorCode.UNSUPPORTED` when the policy is
`"off"`. Each transaction's events are its net effect, in an order that can be
replayed as it comes: the edges it deletes, the nodes that exist after it, the
edges that exist after it, then the nodes it deletes, each group by ascending
id. `ChangefeedWorker.builder(db, consumer, handler)` builds a durable,
batch-atomic reactive worker over `__lattice_changes` with `kinds`, `labels`,
`edgeTypes`, `properties`, and `ignoreProperties` filtering, `OnTrimmedPolicy`
(`ERROR` or `RESET`), synchronous `step()` / `drain()`, and background
`start()` / `stop()`.

`close()` is refused with `ErrorCode.INVALID_ARG` while a transaction or result
from the database is still open. The `Database` then keeps its handle, so you can
finish what is open and call `close()` again. A close that fails with
`ErrorCode.IO` has still closed the database.

`db.checkpoint(CheckpointMode.TRUNCATE)` (or `checkpoint()`) folds the log into
the database file now and returns `CheckpointStats` (`pagesFlushed`,
`durationNs`, `checkpointLsn`, `walTruncated`); `PASSIVE` gives way if a changed
page is in use, `FULL` leaves the log in place. `db.setAutoCheckpoint(maxWalFrames,
minIntervalMs)` sets when commits checkpoint from then on, 0 frames for never.
Without the setter, the `LATTICE_AUTO_CHECKPOINT_FRAMES` environment variable sets the frame count; without either, the log may grow to an eighth of the page cache, from 1000 frames up to 64 MB (3,200 frames with the default 100 MB cache). A larger interval means fewer pauses, each longer, a longer `-wal` file and more to replay after a crash; see [Checkpointing](../configuration/durability.md#checkpointing).

`db.backup(Path)` (or `db.backup(String)`) writes a consistent, standalone copy
of the database (with no `-wal` sidecar) to `destPath` without closing the
database or blocking concurrent read queries and `beginRead()` transactions,
returning `BackupStats(bytesCopied, pagesCopied, pagesFlushed, durationNs)`. It
throws `ErrorCode.LOCK_TIMEOUT` if a read-write transaction is active and
`ErrorCode.INVALID_ARG` if `destPath` is empty or resolves to the live database.

## Transactions

`read` and `write` run a function in a transaction; `write` commits when the
function returns and rolls back if it throws:

```java
long aliceId = db.write(txn -> {
    Node alice = txn.createNode(List.of("Person"), Map.of("name", "Alice"));
    Node bob = txn.createNode(List.of("Person"), Map.of("name", "Bob"));
    txn.createEdge(alice.id(), bob.id(), "KNOWS");
    return alice.id();
});
```

For manual control, `beginRead()` and `beginWrite()` return a `Transaction`,
which is `AutoCloseable`: closing it without `commit()` rolls it back. Only one
write transaction can be open at a time; beginning a second one fails at once with
`ErrorCode.LOCK_TIMEOUT`. A `commit()` that throws `ErrorCode.TXN_ABORTED` has
ended the transaction, and closing or rolling it back afterwards does nothing;
after any other failure it stays open, and closing it rolls it back.

For high-throughput bulk mutations, `tx.batchInsertNodes(List<NodeSpec>)` and
`tx.batchInsertEdges(List<EdgeSpec>)` insert thousands of labeled,
property-bearing nodes and relationships in a single JNI round-trip, and
`tx.resolveEntity(label, name, ResolveEntityOptions)` (or `db.resolveEntity(...)`)
resolves surface forms across case/accent-folded exact matches, recorded
`aliases`, Levenshtein fuzzy search, and scoped HNSW vector similarity:

```java
db.createNodePropertyIndex("Entity", "name");
db.createNodeFtsIndex("Entity", "name");

db.write(tx -> {
    List<Long> ids = tx.batchInsertNodes(List.of(
            NodeSpec.of("Memory", Map.of("title", "WAL", "importance", 2.0)),
            NodeSpec.of("Memory", Map.of("title", "HNSW", "importance", 1.5))));

    ResolveEntityResult canonical = tx.resolveEntity("Entity", "LatticeDB");
    tx.batchInsertEdges(List.of(
            EdgeSpec.of(ids.get(0), ids.get(1), "RELATES_TO"),
            EdgeSpec.of(ids.get(0), canonical.nodeId(), "ABOUT")));
    return null;
});
```

`Transaction.deleteNode` refuses a node that still has relationships with
`ErrorCode.HAS_RELATIONSHIPS` and deletes nothing, as Cypher's `DELETE` does;
`detachDeleteNode` deletes the node with all its relationships, as
`DETACH DELETE` does. `createEdge` throws `ErrorCode.NOT_FOUND` if either end
does not exist as the transaction sees it.

A `null` value stores no property, as in Cypher. `createNode` and `createEdge`
leave a `null` property out, of the stored node and of the one they return;
`setProperty` and `setEdgeProperty` with `null` remove the property, and
removing one that is not there does nothing. A `null` inside a list or a map is
kept. Before 0.18.1 these stored the `null` as a property.

## Queries and search

```java
QueryResult rows = db.query(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.name AS name",
        Map.of());
rows.rows().forEach(row -> System.out.println(row.get("name")));

db.createNodeFtsIndex("Person", "bio");
List<FTSSearchResult> hits =
        db.ftsSearch("Person", "bio", "graph retrieval", FTSSearchOptions.defaults().limit(5));

List<VectorSearchResult> near =
        db.vectorSearch(Embedding.hashEmbed("graph retrieval", 128),
                VectorSearchOptions.defaults().k(5));
```

`Database.query` picks a read or write mode from the query itself through packed
`LPR1` batch JNI execution, running read-only queries concurrently across
threads under a shared `RwLock` and mutating queries atomically in a write
transaction.
`Transaction` has its own `query`, `ftsSearch`, `ftsSearchFuzzy` and `queryVector`
for searching inside a transaction, including its uncommitted writes.

Declare, inspect, drop, and search scoped per-`(label, property)` two-tier HNSW
vector indexes (each with independent dimensions, metric, `m`, and
`efConstruction`) with `db.createNodeVectorIndex(label, property, dimensions,
VectorIndexOptions)`, `db.hasNodeVectorIndex(label, property)`,
`db.dropNodeVectorIndex(label, property)`, `db.vectorSearch(label, property,
vector, opts)`, and transactional `tx.queryVector(label, property, vector,
opts)`.

`setVector(nodeId, key, vector)` accepts either a declared scoped vector
property `key` on one of the node's labels or `"embedding"` (or `""`) for the
database-wide vector index; any undeclared key fails with
`ErrorCode.UNSUPPORTED`, and a vector with NaN or infinite components with
`ErrorCode.INVALID_ARG`.

`getVector(nodeId, key)` returns the node's vector as an `Optional<float[]>`,
empty when it has none. Under the cosine metric, the default, a committed vector
reads back normalised to unit length (`{3, 4}` reads back as `{0.6, 0.8}`); an
uncommitted one reads back as written. `removeVector(nodeId, key)` takes it away:
the node keeps its labels and properties, and vector search no longer returns it.
Removing a vector the node does not have does nothing. Both fail with
`ErrorCode.NOT_FOUND` for a node that does not exist.

## Local GGUF Embeddings, GraphRAG, Forking, Directory Indexing, and Chat Memory

```java
import java.nio.file.Path;

// 1. Built-in local GGUF BERT embeddings & cross-encoder reranking (zero external services)
Embedding.LocalEmbedder localEmbedder = new Embedding.LocalEmbedder("bge-small");
float[] queryVec = localEmbedder.embed("graph memory architecture");
float[] rerankScores = Embedding.localRerank(
        "graph memory architecture",
        List.of("Spreading activation over knowledge graphs.", "Unrelated UI styling."));

// 2. Reactive AutoEmbedder pipeline over __lattice_changes (local GGUF or hash/custom)
try (AutoEmbedder auto = db.autoEmbedLocal("Doc", "body", localEmbedder)
        .vectorProperty("body_vec")
        .build()) {
    auto.backfill();
}

// 3. Hybrid BM25 + Vector + RRF + Forward-Push Local PPR context retrieval
ContextResult ctx = db.retrieveContext(new ContextOptions()
        .query("graph memory architecture")
        .embedModel("bge-small")
        .maxHops(2)
        .maxTokens(1500)
        .recencyHalfLifeMs(7L * 86_400_000L)
        .importanceProperty("importance")
        .importanceWeight(0.5));

// 4. Incremental directory, codebase, and Markdown vault graph indexing
IndexStats stats = db.indexDirectory(
        Path.of("./docs"),
        IndexOptions.defaults().embedModel("bge-small").useLocalEmbed(true));

// 5. Multi-turn conversation memory with 4-tier entity resolution & Temporal AS OF
LatticeChatMemory chat = new LatticeChatMemory(db, "session-1");
chat.addUserMessage("Migrating from Postgre-SQL to LatticeDB.",
        List.of("Postgre-SQL", "LatticeDB"), 1_000L);
chat.addAssistantMessage("Merged onto canonical PostgreSQL entity.",
        List.of("PostgreSQL"), 2_000L);
List<ChatMessage> pastTurns = chat.messages(null, 1_500L); // MATCH ... AS OF
ContextResult recalled = chat.recall("Migrating");

// 6. Instant Copy-on-Write writable fork, diff, and atomic merge
try (Database branch = db.fork()) {
    branch.query("CREATE (:Experiment {status: 'candidate'})", Map.of());
    String deltaJson = branch.diffJson(db);
    MergeStats merged = db.mergeFork(branch);
}

// 7. Engine observability, Prometheus export, slow-query recorder, and embedded CLI
db.setSlowQueryThresholdMicros(1_000L);
String metricsJson = db.metricsJson();
String promText = db.metricsPrometheus();
db.clearSlowQueries();
db.resetMetrics();
int exitCode = LatticeCLI.run("--version");
```

## Values

| LatticeDB | Java |
|-----------|------|
| null | `null` |
| bool | `Boolean` |
| int | `Long` |
| float | `Double` |
| string | `String` |
| bytes | `byte[]` |
| vector | `float[]` |
| list | `List<Object>` |
| map | `Map<String, Object>` |

Any `Number`, `List` or `Map` is accepted on input. `Long`, `Integer`, `Short`,
`Byte`, `AtomicInteger`, `AtomicLong` and a `BigInteger` that fits in 64 bits
are stored as int (a larger `BigInteger` throws `ArithmeticException`); every
other `Number`, `BigDecimal` included, is stored as float.

## Errors

Errors are unchecked. `LatticeException` carries an `ErrorCode` (`getErrorCode()`)
and the native code (`getNativeCode()`). A failed query throws `QueryException`
(also unchecked) with the error code the call returned, the stage, the
diagnostic code and the source location; when the query has no diagnostic
message, the message is that code's. `DATABASE_LOCKED` means
another process holds the file; `LOCK_TIMEOUT` means another write transaction is
open in this one.

For `RETURN 1/0`, `getMessage()` is `Division by zero: 1 / 0`, `getCode()`
`ERROR`, `getStage()` `EXECUTION`, `getDiagnosticCode()` `DivisionByZero` and the
location line 1, column 9, length 1. Parse and semantic failures have
`INVALID_ARG` and execution failures `ERROR`, except that a `DELETE` of a node
with relationships has `HAS_RELATIONSHIPS` and a relationship created to a node
deleted earlier in the query `NOT_FOUND`, as `deleteNode` and `createEdge`
report them; a storage failure under a query has `IO` and an allocation failure
`OUT_OF_MEMORY`. `hasLocation()` is false when the failure does not belong to
one place in the query.

## More

[bindings/java/README.md](https://github.com/jeffhajewski/latticedb/blob/main/bindings/java/README.md)
has the full API overview, and
`bindings/java/src/main/java/io/latticedb/examples` a runnable knowledge-graph
example (`mvn -q compile exec:java@run-example -Dexec.args=/tmp/knowledge.db`).
