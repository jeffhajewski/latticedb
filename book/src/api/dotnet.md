# .NET / C# API Reference

The official `LatticeDB` .NET library (`net8.0+`) wraps the native `liblattice` C ABI with zero external runtime dependencies across **Windows (`win-x64`, `win-arm64`)**, **macOS (`osx-arm64`, `osx-x64`)**, and **Linux (`linux-x64`, `linux-arm64`)**.

## Installation

```bash
dotnet add package LatticeDB
```

When developing from a repository checkout, build the shared library once (`zig build shared -Doptimize=ReleaseSafe`) and run `dotnet test`; the built-in native resolver automatically locates `zig-out/lib/` (or honors `LATTICE_LIB_PATH`).

## Quick Start (Encrypted Vault + Hybrid Search)

```csharp
using LatticeDB;

using var db = Database.Open("vault.ltdb", new OpenOptions
{
    Create = true,
    EncryptionKey = Environment.GetEnvironmentVariable("LATTICE_ENCRYPTION_KEY"),
});

db.CreateNodePropertyIndex("Service", "key");
db.CreateNodeFtsIndex("Note", "body");
db.CreateNodeVectorIndex("Note", "vec", dimensions: 128);

db.Write(tx =>
{
    var svc = tx.UpsertNodeByKey("Service", "key", "svc:checkout", new Dictionary<string, Value>
    {
        ["name"] = "Checkout Service",
        ["tier"] = 1,
    });

    ulong noteId = tx.CreateNode("Note", new Dictionary<string, Value>
    {
        ["tenant"] = "enterprise",
        ["body"] = "Retry storm saturated the primary connection pool",
    });
    tx.SetVector(noteId, Embedding.HashEmbed("checkout connection pool retry storm", 128), "vec");
    tx.AssertTemporalEdge(noteId, svc.NodeId, "IMPACTS", validFromMs: 1_735_000_000_000L);
});

var result = db.Query(
    @"MATCH (n:Note)-[:IMPACTS]->(s:Service)
      WHERE n.body @@ 'retry OR pool'
      RETURN s.name AS service, n.body AS summary",
    new Dictionary<string, Value>());

foreach (var row in result.Rows)
{
    Console.WriteLine($"{row["service"].AsString()}: {row["summary"].AsString()}");
}
```

## Core Types

### `Database`

- `Database.Open(string path, OpenOptions? options = null)`: Opens or creates a file-backed or XChaCha20-Poly1305 encrypted `.ltdb` vault.
- `Database.OpenMemory(OpenOptions? options = null)`: Opens an isolated `:memory:` instance.
- `Database.Deserialize(ReadOnlySpan<byte> bytes, OpenOptions? options = null)` / `db.Serialize()`: Zero-file portable `.ltdb` byte round-tripping.
- `db.Write(Action<Transaction>)` / `db.Write<T>(Func<Transaction, T>)`: Runs an ACID read-write transaction and commits automatically (rolling back on exception).
- `db.Read<T>(Func<Transaction, T>)`: Runs a snapshot-isolated read-only transaction.
- `db.Query(string cypher, IReadOnlyDictionary<string, Value>? parameters = null)`: Executes Cypher via the single-call packed `LPR1` wire protocol, throwing `LatticeQueryException` (with `Stage`, `Line`, `Column`) on parse/plan/execution errors.

### Indexes, Vector Search & BM25 Full-Text

- `db.CreateNodePropertyIndex(label, property)`
- `db.CreateNodeFtsIndex(label, property)` / `db.CreateEdgeFtsIndex(edgeType, property)`
- `db.CreateNodeVectorIndex(label, property, dimensions, metric, m, efConstruction)`
- `db.VectorSearchIndex(label, property, queryVector, k, efSearch)`
- `db.VectorSearchFiltered(label, vectorProperty, queryVector, filterProperty, filterValue, k, efSearch)`: Index-level predicate pushdown preventing multi-tenant top-K starvation.
- `db.FtsSearch(label, property, query, limit)`

### Local & Global GraphRAG (`RetrieveContext` & Hierarchical Leiden)

```csharp
HierarchyStats hStats = db.RefreshHierarchy(new HierarchyOptions
{
    Levels = 2,
    BaseResolution = 1.0,
});

ContextResult ctx = db.RetrieveContext(new ContextOptions("what impacted checkout?")
{
    FtsLabel = "Note",
    FtsProperty = "body",
    MaxHops = 2,
    MaxTokens = 1500,
    FilterProperty = "tenant",
    FilterValue = "enterprise",
});
Console.WriteLine(ctx.Text);
```

### Copy-on-Write Speculative Branching & Zero-Knowledge Snapshot Deltas

```csharp
// Instant O(1) Copy-on-Write fork, diff, and 3-way ACID merge:
using (Database sandbox = db.Fork())
{
    sandbox.Query("CREATE (:Hypothesis {title: 'Test schema migration'})");
    string deltaJson = sandbox.DiffJson(db);
    MergeStats merged = db.MergeFork(sandbox);
}

// Zero-knowledge encrypted (`LENC`) or plaintext (`.ltdb`) LSD1 page deltas:
byte[] manifest = db.SnapshotManifest();
// ... after further writes and Checkpoint() ...
byte[] delta = db.SnapshotDiff(manifest);
SnapshotDeltaInfo info = Database.SnapshotInspectDelta(delta);
byte[] replicaBytes = Database.SnapshotApplyBytes(baseVaultBytes, delta);
```
