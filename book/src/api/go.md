# Go

The Go binding wraps the C API through cgo. Everything is a normal Go value:
properties are `any`, errors are ordinary errors you can compare with
`errors.Is`, and transactions are closures so you cannot forget to finish one.

## Installing

```bash
go get github.com/jeffhajewski/latticedb/bindings/go
```

Because it uses cgo, building needs the LatticeDB shared library, the header,
and the `lattice.pc` pkg-config file, which is what the default build looks up.
The `install.sh` script installs only the CLI and the shared library, so it is not
enough on its own. Either unpack a release archive (it carries `include/`, `lib/`
and `lib/pkgconfig/lattice.pc`) or install from a checkout, then point pkg-config
at it:

```bash
zig build install --prefix /tmp/lattice-install   # or unpack a release archive
export PKG_CONFIG_PATH=/tmp/lattice-install/lib/pkgconfig
```

If you are working inside a checkout of the repository, build the library first
and use the `repolocal` build tag instead, which points the compiler and linker at
`include/` and `zig-out/lib`:

```bash
zig build
go run -tags repolocal .
```

## Quick API Contract & Agent Guardrails

```go
import (
    latticedb "github.com/jeffhajewski/latticedb/bindings/go"
    latticeembedding "github.com/jeffhajewski/latticedb/bindings/go/embedding"
)
```

- **64-bit integers:** Pass integer property values explicitly as `int64(...)` when constructing property maps.
- **Opt-out booleans:** WAL and file locking are **on** by default; `OpenOptions.DisableWAL` and `OpenOptions.DisableLock` turn them off.
- **Closure transactions:** Prefer `db.Update(func(tx *latticedb.Tx) error { ... })` and `db.View(...)` over manual `BeginWrite`/`Commit` so early returns always roll back cleanly.

| Task | Exact Go Call |
|------|---------------|
| Open & close | `db, err := latticedb.Open("app.ltdb", latticedb.OpenOptions{Create: true}); defer db.Close()` (or `EncryptionKey: "..."`) |
| Declare indexes | `db.CreateNodePropertyIndex("Entity", "name")`<br>`db.CreateNodeFTSIndex("Note", "body")`<br>`db.CreateNodeVectorIndex("Note", "embedding", 384, latticedb.VectorIndexOptions{})` |
| Bulk insert & keyed upsert | `ids, err := tx.BatchInsertNodes([]latticedb.CreateNodeOptions{{Labels: []string{"Note"}, Properties: map[string]latticedb.Value{"body": "..."}}})`<br>`tx.BatchInsertEdges([]latticedb.BatchEdgeSpec{{SourceID: ids[0], TargetID: ids[1], Type: "RELATES_TO"}})`<br>`up, err := tx.UpsertNodeByKey("Entity", "name", "Alice", props)` |
| Temporal & provenance | `tx.AssertTemporalEdge(latticedb.TemporalEdgeOptions{SourceID: a, TargetID: b, Type: "WORKS_AT", ValidFromMS: 1000})`<br>`tx.ForgetClosure([]latticedb.NodeID{docID}, latticedb.ForgetClosureOptions{})` |
| Entity resolution | `ent, err := tx.ResolveEntity(latticedb.ResolveEntityOptions{Label: "Entity", Name: "Postgre-SQL"})` (`ent.NodeID`) |
| Cypher & filtered search | `res, err := db.Query("MATCH (n:Note) WHERE n.k = $k RETURN n.body AS b", map[string]latticedb.Value{"k": "v"})`<br>`db.VectorSearchFiltered("", "", qVec, 10, 64, "tenant", "acme")`<br>`db.FTSSearchFiltered("Note", "body", "graph", 10, "tenant", "acme")` |
| On-device GGUF embedding | `vec, err := latticeembedding.Native("text", "bge-small")` / `latticeembedding.NativeRerank("q", docs, "ms-marco-minilm")` |
| One-call GraphRAG context | `ctx, err := db.RetrieveContext(latticedb.ContextOptions{Query: "...", UseLocalEmbed: true, EmbedModel: "bge-small", FilterProperty: "tenant", FilterValue: "acme", MaxHops: 2, MaxTokens: 1500})` |
| Index repo / Markdown folder | `st, err := db.IndexDirectory("./docs", latticedb.IndexOptions{EmbedModel: "bge-small", UseLocalEmbed: true})` |
| Temporal chat memory | `chat, err := latticedb.NewChatMemory(db, latticedb.ChatMemoryOptions{SessionID: "s1"})` |
| Copy-on-Write branch | `fork, err := db.Fork(); defer fork.Close()` → `delta, err := fork.Diff(db)` → `db.MergeFork(fork)` |

## Opening a database

```go
import latticedb "github.com/jeffhajewski/latticedb/bindings/go"

db, err := latticedb.Open("graph.lattice", latticedb.OpenOptions{Create: true})
if err != nil {
    log.Fatal(err)
}
defer db.Close()
```

`OpenOptions` covers the things you have to decide when the file is created:

| Field | What it does |
|-------|--------------|
| `Create` | Create the file if it is not there |
| `ReadOnly` | Open without the ability to write |
| `CacheSizeMB` | How much memory to keep pages in (0: `LATTICE_BUFFER_POOL_MB` if set, else 100 MB) |
| `PageSize` | Page size in bytes |
| `EnableVectors` | Create a vector index if the database has none |
| `VectorDimensions` | How many numbers are in each vector, when `EnableVectors` is set (0 means the file's; creating an index needs it set) |
| `VectorMetric` | How a new index measures distance: `VectorMetricCosine` (the default), `VectorMetricEuclidean` or `VectorMetricDotProduct` |
| `VectorM` | HNSW connections per node for a new index, 2..32 (0 means 16) |
| `VectorEfConstruction` | HNSW candidate list size while building a new index, 1..4096 (0 means 200) |
| `SyncMode` | When a commit waits for the disk: `SyncModeFull` or `SyncModeNormal` |
| `FullFsync` | On macOS, whether syncs ask the drive to flush its cache: `FullFsyncOn` or `FullFsyncOff` |
| `EnableAdjacencyCache` | Accepted for compatibility. Queries and edge calls do not read it, so it changes neither their speed nor their results |
| `DisableWAL` | Open without write-ahead logging: transactions work as with the log, and a commit reaches the file at the next flush. See [Running without the log](../configuration/durability.md#running-without-the-log) |
| `DisableLock` | Open without taking a lock on the file |
| `ChangefeedRetention` | How much of the changefeed to keep: `"all"`, `"off"`, `"last:N"`, `"age:7d"`; empty keeps the file's. See [The Changefeed](../guides/changefeed.md) |
| `EncryptionKey` | Secret or passphrase enabling `XChaCha20-Poly1305` AEAD encryption at rest across `.ltdb` pages, `-wal` frames, journals, and backups (`LATTICE_ENCRYPTION_KEY` fallback when unset) |

Three of these need a word of explanation. `DisableWAL` and `DisableLock` are
phrased as negatives because a Go `bool` cannot tell "the caller left this alone"
apart from "the caller set it to false", and both of those features default to
on. Set them when you genuinely want them off. There is also an older
`EnableVector` field kept for compatibility; new code should use `EnableVectors`.

### In-memory databases

```go
db, err := latticedb.Open(":memory:", latticedb.OpenOptions{})
```

Pass `:memory:` as the path and the database has no files behind it. Nothing is
written to disk and nothing survives closing it, which suits a scratch database, a
test, or one you pulled out of object storage and will hand back as bytes.

It behaves like any other database — transactions, the write-ahead log, and
serialization all work. The differences are that it disappears when closed, and
that nothing locks it, since no other process can reach it.

A database can only be open in one process at a time. Opening takes a lock on the
file, so a second process gets an error whose `Code` is `ErrorDatabaseLocked`
rather than quietly corrupting your data. A read-only handle shares the lock with
other readers, but is still refused while a writer holds the database, because
what it would read is a stale file that a checkpoint may be rewriting underneath
it. Set `DisableLock` only on filesystems where locking does not work; it does not
make concurrent access safe, it removes the thing that was going to tell you it
was not.

### The vector index

A database file records its vector index: the dimensions, the metric,
`VectorM` and `VectorEfConstruction`. A database that has an index opens with it
whether or not `EnableVectors` is set, so reopening needs no vector options at
all, also after a crash. The metric and the two HNSW settings configure a new
index and are fixed once it exists. Any of them that is set, and
`VectorDimensions` when `EnableVectors` is set, must match the file, or `Open`
returns an error whose `Code` is `ErrorConfigMismatch`. `VectorDimensions` 0
with `EnableVectors` means the file's dimensions: it opens a database that has an
index whatever its size, and returns `ErrorInvalidArg` where an index would have
to be created.

```go
db, err := latticedb.Open("vectors.lattice", latticedb.OpenOptions{
    Create:           true,
    EnableVectors:    true,
    VectorDimensions: 2,
    VectorMetric:     latticedb.VectorMetricEuclidean,
})
// ... store vectors, close ...

db, err = latticedb.Open("vectors.lattice", latticedb.OpenOptions{})
results, err := db.VectorSearch([]float32{1, 0}, latticedb.VectorSearchOptions{K: 2})
// [{1 0} {2 2.236068}]
```

Cosine stores vectors at unit length and returns the cosine distance; Euclidean
returns the L2 distance and dot product the negative dot product, both over
vectors stored as given. Results come smallest first.

### Durability settings

`SyncModeFull`, the default, syncs the log on every commit, so a commit that has
returned survives a power cut. `SyncModeNormal` returns once the operating
system has the commit: it survives the process being killed, but a power cut or
OS crash can lose the most recent commits. `FullFsyncOn` makes each sync on
macOS ask the drive to flush its cache. The zero values defer to the
`LATTICE_SYNC_MODE` and `LATTICE_FULL_FSYNC` environment variables, else a full
sync without `F_FULLFSYNC`; a value you set wins over them. See
[Durability and the Log](../configuration/durability.md).

`Open` goes through `lattice_open_v5`, so the binding needs a native library
that has it, as does `Deserialize`, which takes the same options.

### Read-only opens

`ReadOnly: true` on a database that was not closed cleanly recovers it in
memory: the handle sees every committed transaction and nothing is written to
the files. A recovery that needs more than 64 MB plus four times the size of the
log and journal fails with `ErrorFull`; open the database read-write once to
recover it on disk. A file that a newer release has marked as not writable by
this one opens only with `ReadOnly: true`; a writable `Open` returns
`ErrorNeedsNewerWriter` and writes nothing. A file in a format only a newer
release can read is refused by every open with `ErrorVersionMismatch`.

### Checkpoints

```go
stats, err := db.Checkpoint(latticedb.CheckpointTruncate) // fold the log into the file now
err = db.SetAutoCheckpoint(10000, 0)                       // commits checkpoint every 10,000 frames
err = db.SetAutoCheckpoint(0, 0)                           // commits never checkpoint
```

`CheckpointPassive` gives way if a changed page is in use, `CheckpointFull`
writes every changed page, and `CheckpointTruncate` does that and empties the
log. `CheckpointStats` reports `PagesFlushed`, `Duration`, `CheckpointLSN` and
`WALTruncated`. Without the setter, the `LATTICE_AUTO_CHECKPOINT_FRAMES` environment variable sets the frame count; without either, the log may grow to an eighth of the page cache, from 1000 frames up to 64 MB (3,200 frames with the default 100 MB cache). A larger interval means fewer pauses, each longer, a longer `-wal` file and more to replay after a crash; see [Checkpointing](../configuration/durability.md#checkpointing).

### Online hot backup

```go
stats, err := db.Backup("/backups/graph-snapshot.lattice")
```

`Backup` writes a complete, standalone copy of the database (with no `-wal`
sidecar) to `destPath` without closing the database or blocking concurrent
goroutine read queries and `View` / `BeginRead` transactions. `BackupStats`
reports `BytesCopied`, `PagesCopied`, `PagesFlushed`, and `Duration`. It returns
`ErrorLockTimeout` if a write transaction is open and `ErrorInvalidArg` if
`destPath` is empty or resolves to the live database file.

## Writing

`Update` runs a function inside a write transaction. Return `nil` and it
commits; return an error and it rolls back and hands you the error:

```go
err = db.Update(func(tx *latticedb.Tx) error {
    alice, err := tx.CreateNode(latticedb.CreateNodeOptions{
        Labels:     []string{"Person"},
        Properties: map[string]latticedb.Value{"name": "Alice", "email": "alice@example.com"},
    })
    if err != nil {
        return err
    }

    bob, err := tx.CreateNode(latticedb.CreateNodeOptions{
        Labels:     []string{"Person"},
        Properties: map[string]latticedb.Value{"name": "Bob"},
    })
    if err != nil {
        return err
    }

    _, err = tx.CreateEdge(alice.ID, bob.ID, "KNOWS", latticedb.CreateEdgeOptions{
        Properties: map[string]latticedb.Value{"since": int64(2020)},
    })
    return err
})
```

`Value` is an alias for `any`, so you pass Go values straight through. Strings,
`int64`, `float64`, `bool`, `[]byte`, and `[]float32` for vectors all work. Note
`int64` rather than `int`, since the stored type is explicitly 64-bit.

A `nil` value stores no property, as null does in Cypher. `CreateNode` and
`CreateEdge` leave a `nil` property out, of the stored node and of the one they
return; `SetProperty` and `SetEdgeProperty` with `nil` remove the property, and
removing one that is not there does nothing. A `nil` inside a slice or a map is
kept. Before 0.18.1 these stored the `nil` as a null property.

`CreateEdge` returns `ErrorNotFound` unless both ends exist as the transaction
sees them. `DeleteNode` refuses a node that still has relationships with
`ErrorHasRelationships` and deletes nothing, as Cypher's `DELETE` does;
`DetachDeleteNode` deletes the node and all its relationships, as
`DETACH DELETE` does:

```go
err = db.Update(func(tx *latticedb.Tx) error {
    return tx.DeleteNode(aliceID)
})
var latticeErr *latticedb.Error
if errors.As(err, &latticeErr) && latticeErr.Code == latticedb.ErrorHasRelationships {
    err = db.Update(func(tx *latticedb.Tx) error {
        return tx.DetachDeleteNode(aliceID)
    })
}
```

Only one write transaction can be open at a time. A second one fails
immediately with `ErrorLockTimeout` rather than waiting, so if several
goroutines write, they need to take turns. See
[One writer at a time](../guides/transactions.md#one-writer-at-a-time).

## Reading

`View` is the read-only counterpart:

```go
err = db.View(func(tx *latticedb.Tx) error {
    name, ok, err := tx.GetProperty(nodeID, "name")
    if err != nil {
        return err
    }
    if ok {
        fmt.Println(name)   // Alice
    }
    return nil
})
```

Property reads return a value, whether it was there, and an error. The middle
return is what separates "this property is not set" from "this property is set
to something empty", which a zero value alone could not tell you.

If you would rather manage the transaction yourself, `BeginRead`, `BeginWrite`,
`Commit`, and `Rollback` are available. `Update` and `View` are safer, because
they cannot leave a transaction open on an early return. `Update` also rolls
back when the commit itself fails; a manual `Commit` that returns an error leaves
the transaction open, holding the writer slot, until you call `Rollback`. The
exception is `ErrorTxnAborted`: the native transaction is already gone, so the
`Tx` is no longer active and `Rollback` does nothing.

## Queries

```go
result, err := db.Query(`MATCH (p:Person) WHERE p.email = "bob@example.com" RETURN p.name`, nil)
```

The second argument is parameters, and using them is better than building query
strings:

```go
result, err := db.Query(
    "MATCH (p:Person) WHERE p.email = $email RETURN p.name",
    map[string]latticedb.Value{"email": "bob@example.com"},
)
```

`Tx.Query` runs a query inside a transaction you already have open, so it sees
that transaction's own uncommitted changes. Both `DB.Query` and `Tx.Query`
decode results from a single packed `LPR1` batch buffer without per-cell cgo
round-trips, and read-only `DB.Query` calls execute concurrently across
goroutines under a shared `RwLock`.

## Traversal

```go
edges, err := tx.GetOutgoingEdges(nodeID)
edges, err := tx.GetIncomingEdges(nodeID)
```

When you only care about one kind of relationship, filter by type and bound the
result, which stops collection early instead of gathering everything and
discarding most of it:

```go
edges, err := tx.GetOutgoingEdgesByType(nodeID, "KNOWS", 100)
```

## Property indexes

```go
err := db.CreateNodePropertyIndex("Person", "email")

err = db.View(func(tx *latticedb.Tx) error {
    ids, err := tx.FindNodesByLabelProperty("Person", "email", "alice@example.com", 10)
    // ids -> [1]
    return err
})
```

The limit is required and has to be greater than zero. Looking up a property
with no index behind it returns an error rather than quietly scanning. See
[Property Indexes](../guides/property-indexes.md).

Edges use `CreateEdgePropertyIndex` and `FindEdgesByTypeProperty`.

## Vector search

```go
results, err := db.VectorSearch(queryVector, latticedb.VectorSearchOptions{
    K:        10,
    EfSearch: 64,
})
```

`K` is how many neighbours you want. `EfSearch` trades speed for accuracy: higher
values search more of the index and find more of the true nearest neighbours.
[Benchmarks](../performance/benchmarks.md) shows the measured effect at
different settings.

Store a vector on a node with `tx.SetVector(nodeID, key, vector)`, and load many
at once with `tx.BatchInsertVectors`. `key` names either a declared scoped
`(label, property)` vector index on one of the node's labels, or `"embedding"`
(or `""`) for the database-wide vector index; any undeclared key returns
`ErrorUnsupported`, and a vector with NaN or infinite components
`ErrorInvalidArg`. A `K` larger than `EfSearch` widens the search to `K`.

Declare, check, drop, and search scoped per-`(label, property)` vector indexes
(each with independent dimensions, metric, `M`, and `EfConstruction`) with:

```go
err := db.CreateNodeVectorIndex("Document", "title_vec", 384, latticedb.VectorIndexOptions{
    Metric:         latticedb.VectorMetricCosine,
    M:              16,
    EfConstruction: 200,
})
exists, err := db.HasNodeVectorIndex("Document", "title_vec")
hits, err := db.VectorSearchIndex("Document", "title_vec", queryVec, latticedb.VectorSearchOptions{K: 10})
// Or pass Label and Property in VectorSearchOptions to db.VectorSearch / tx.VectorSearch.
```

`tx.GetVector(nodeID, "embedding")` returns the node's vector, with `ok` false
when it has none. Under the cosine metric, the default, a committed vector reads
back normalised to unit length (`{3, 4}` reads back as `{0.6, 0.8}`); an
uncommitted one reads back as written. `tx.RemoveVector(nodeID, "embedding")`
takes it away: the node keeps its labels and properties, and vector search no
longer returns it. Removing a vector the node does not have does nothing. Both
return `ErrorNotFound` for a node that does not exist.

## Full-text search

```go
results, err := db.FTSSearch("Document", "text", "graph database", latticedb.FTSSearchOptions{Limit: 20})

results, err = db.FTSSearchFuzzy("Document", "text", "databse", latticedb.FTSSearchOptions{
    Limit:         20,
    MaxDistance:   2,
    MinTermLength: 4,
})
```

Declare an index over the property holding the text with
`db.CreateNodeFTSIndex(label, property)`, or `db.CreateEdgeFTSIndex(edgeType,
property)` for a relationship. Writing that property keeps it current,
and searching a label and property with no declared index is an error rather than
an empty result.

Fuzzy search tolerates misspellings. `MaxDistance` is how many single-character
edits away a word may be, and `MinTermLength` stops short words being matched
loosely, where one edit can turn any three-letter word into any other.

## Durable streams

```go
err = db.Update(func(tx *latticedb.Tx) error {
    return tx.PublishStream("events", "signup", "alice joined")
})

records, err := db.ReadStream("events", 0, 10, 0)
for _, r := range records {
    fmt.Println(r.Sequence, r.Kind, r.Payload)
    // 1 signup alice joined
}
```

The arguments to `ReadStream` are the stream name, the sequence you last saw,
how many records you want, and how long to wait in milliseconds when there is
nothing new.

Reading does not record your position, on purpose: if it did, a crash between
reading and handling a record would lose it. Save the position yourself once the
work is done, inside the transaction that did the work:

```go
err = db.Update(func(tx *latticedb.Tx) error {
    // ... handle the records ...
    return tx.SetStreamOffset("events", "billing-worker", lastSequence)
})

sequence, exists, err := db.GetStreamOffset("events", "billing-worker")
```

`Changes` reads the built-in stream of graph mutations, so you can react to
writes without publishing anything yourself. It returns an error matching
`ErrChangesTrimmed` when retention has dropped the events after the sequence
you pass, and `ErrorUnsupported` when the policy is `"off"`; `ChangefeedStatus`
reports the policy and the range held, and `TrimChangefeed` applies the policy
in full now. Each transaction's events are its net effect, in an order that can
be replayed as it comes: the edges it deletes, the nodes that exist after it,
the edges that exist after it, then the nodes it deletes, each group by
ascending id. `TrimStream` discards records every
consumer has passed; nothing trims automatically.

`NewChangefeedWorker` wraps `__lattice_changes` polling, durable consumer offset
updates, declarative filtering (`Kinds`, `Labels`, `EdgeTypes`, `Properties`,
and `IgnoreProperties` for feedback-loop prevention), and atomic write
transactions into one worker (`Step`, `Drain`, or `Run(ctx)`):

```go
worker, err := latticedb.NewChangefeedWorker(db, latticedb.ChangefeedWorkerOptions{
    Consumer:         "article-enricher",
    Labels:           []string{"Article"},
    Properties:       []string{"body"},
    IgnoreProperties: []string{"summary"},
    OnTrimmed:        latticedb.OnTrimmedReset,
}, func(events []latticedb.StreamRecord, tx *latticedb.Tx) error {
    for _, ev := range events {
        payload := ev.Payload.(map[string]latticedb.Value)
        nid := latticedb.NodeID(uint64(payload["node_id"].(int64)))
        if err := tx.SetProperty(nid, "summary", "done"); err != nil {
            return err
        }
    }
    return nil
})
_, err = worker.Drain(0)
```

## GraphRAG Context Retrieval, Copy-on-Write Forking, and AutoEmbedder

```go
// 1. Hybrid BM25 + Vector + RRF + Forward-Push Local PPR context retrieval
ctxRes, err := db.RetrieveContext(latticedb.ContextOptions{
    QueryText:    "graph memory architecture",
    UseHashEmbed: true,
    MaxHops:      2,
    MaxTokens:    1500,
})

// 2. Instant Copy-on-Write writable fork
branch, err := db.Fork()
defer branch.Close()

// 3. Reactive AutoEmbedder pipeline over __lattice_changes
auto, err := db.AutoEmbed(latticedb.AutoEmbedOptions{
    Label:          "Doc",
    TextProperty:   "body",
    VectorProperty: "body_vec",
    Dimensions:     64,
})
_, err = auto.Backfill(0)
_, err = auto.Drain(0)

// 4. Fork diff / atomic merge & engine observability
branch, err := db.Fork()
defer branch.Close()
_, _ = branch.Query("CREATE (:Experiment {status: 'candidate'})", nil)
delta, err := branch.Diff(db)
if !delta.IsEmpty {
    stats, _ := db.MergeFork(branch)
    _ = stats.NodesAdded
}
_ = db.SetSlowQueryThresholdMicros(1000)
metricsSnap, err := db.Metrics()
promText, err := db.MetricsPrometheus()
_, _ = metricsSnap, promText
```

## Errors

```go
var latticeErr *latticedb.Error
if errors.As(err, &latticeErr) {
    if latticeErr.Code == latticedb.ErrorLockTimeout {
        // somebody else is writing
    }
}
```

Query failures come back as `QueryError`, which carries where in the query text
the problem is, so you can point at it rather than just reporting that something
was wrong:

```go
_, err := db.Query("RETURN 1/0", nil)
var queryErr *latticedb.QueryError
if errors.As(err, &queryErr) {
    fmt.Println(err)                       // Division by zero: 1 / 0 (DivisionByZero)
    fmt.Println(queryErr.Code)             // -1
    fmt.Println(queryErr.Stage)            // 4, QueryErrorStageExecution
    fmt.Println(queryErr.DiagnosticCode)   // DivisionByZero
    fmt.Println(*queryErr.Location)        // {1 9 1}
}
```

`Location` is nil when the failure does not belong to one place in the text.
Parse and semantic failures have `Code` `ErrorInvalidArg` and execution failures
`ErrorGeneric`, except that a `DELETE` of a node with relationships has
`ErrorHasRelationships` and a relationship created to a node deleted earlier in
the query `ErrorNotFound`, as `DeleteNode` and `CreateEdge` report them. A
storage failure under a query has `ErrorIO` and an allocation failure
`ErrorOutOfMemory`.

## Where to go next

- [Quick Start](../getting-started/quickstart.md) for the same ideas in other languages
- [Cypher Overview](../cypher/overview.md) for the query language
- [Transactions and Durability](../guides/transactions.md) for the one-writer rule
