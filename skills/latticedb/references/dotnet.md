# LatticeDB .NET / C# SDK Reference (`LatticeDB`)

Target framework: `net8.0+` across Windows (`win-x64`, `win-arm64`), macOS (`osx-arm64`, `osx-x64`), and Linux (`linux-x64`, `linux-arm64`).

## Guardrails for AI Coding Agents

1. **Always dispose `Database` and explicit `Transaction` handles** (`using var db = ...`) or prefer `db.Write(tx => ...)` / `db.Read(tx => ...)`.
2. **Declare indexes through methods, never Cypher DDL**:
   - `db.CreateNodePropertyIndex("Entity", "key")`
   - `db.CreateNodeFtsIndex("Note", "body")`
   - `db.CreateNodeVectorIndex("Note", "vec", dimensions: 384)`
3. **Cypher operators**:
   - Vector distance: `WHERE n.vec <=> $q < 0.35 ORDER BY n.vec <=> $q`
   - BM25 full-text: `WHERE n.body @@ 'encryption OR HNSW'`
   - Node primary ID: `id(n)` (never Neo4j `elementId(n)`)
   - Temporal point-in-time: `MATCH (a)-[:WORKS_AT]->(b) AS OF $ts RETURN b`

## Canonical Usage Pattern

```csharp
using LatticeDB;

using var db = Database.Open("vault.ltdb", new OpenOptions
{
    Create = true,
    EncryptionKey = secretKey, // XChaCha20-Poly1305 page + WAL AEAD
});

db.CreateNodePropertyIndex("Entity", "key");
db.CreateNodeFtsIndex("Memory", "text");
db.CreateNodeVectorIndex("Memory", "vec", 128);

db.Write(tx =>
{
    var ent = tx.UpsertNodeByKey("Entity", "key", "svc:auth", new Dictionary<string, Value>
    {
        ["name"] = "AuthGateway",
    });

    ulong[] ids = tx.BatchInsertNodes([
        new NodeSpec(["Memory"], new Dictionary<string, Value>
        {
            ["tenant"] = "prod",
            ["text"] = "Rotated Ed25519 signing keys inside XChaCha20 vault",
        }),
    ]);
    tx.SetVector(ids[0], Embedding.HashEmbed("rotated signing keys vault", 128), "vec");
    tx.AssertTemporalEdge(ids[0], ent.NodeId, "ABOUT", validFromMs: 1_735_000_000_000L);
});

// Pre-filtered HNSW search:
VectorSearchHit[] hits = db.VectorSearchFiltered(
    "Memory", "vec", Embedding.HashEmbed("signing keys", 128),
    filterProperty: "tenant", filterValue: "prod", k: 5);

// Incremental hierarchical Leiden + one-call GraphRAG:
HierarchyStats h = db.RefreshHierarchy(new HierarchyOptions { Levels = 2 });
ContextResult ctx = db.RetrieveContext(new ContextOptions("how were signing keys rotated?")
{
    FtsLabel = "Memory",
    FtsProperty = "text",
    FilterProperty = "tenant",
    FilterValue = "prod",
});

// Zero-knowledge encrypted snapshot delta sync:
byte[] manifest = db.SnapshotManifest();
byte[] delta = db.SnapshotDiff(manifest);
SnapshotDeltaInfo info = Database.SnapshotInspectDelta(delta);

// Zero-copy 16-byte Spans over BLAKE3-deduplicated 32 KiB LZ4 BLOBS:
Span fileSpan = default;
db.Write(tx =>
{
    fileSpan = tx.PutTextBlob("pub fn check() -> bool { return true; }");
    tx.CreateNode(["Symbol"], new Dictionary<string, Value>
    {
        ["body"] = Value.FromSpan(fileSpan.Slice(0, 22)),
    });
});
string headerSlice = db.ReadSpanText(fileSpan.Slice(0, 22));
BlobsGcStats gc = db.BlobsGc();
```
