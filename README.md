# LatticeDB

**Embedded property-graph database with native vector and full-text indexing.**

LatticeDB is a single-file local database for connected, semantic, and textual data. It lets you traverse relationships, run vector similarity search, and do BM25 full-text search over the same dataset in one engine and one query layer. It is designed for relationship-heavy workloads on a single machine, with zero-config operation and an embedded single-writer model.

LatticeDB is an embedded, single-file graph database that lets local applications query the same data by relationship, semantics, and text, then consume durable graph and application events from the same file. Workloads like Graph RAG, agent memory, and local knowledge tools are examples built on those primitives, not the definition of the engine.

- **One portable file — zero-copy `16B Span` + `BLOBS`, encrypted at rest with zero-knowledge delta sync.** Your entire graph, content-addressed 32 KiB LZ4 `BLOBS` store (`blob()`, `subspan()`, `text()`), vector index, BM25 index (with `<= 128 B` inline dictionary postings), and event log live in one `.ltdb` file (or `:memory:`). Large source files, documents, and agent tool outputs stay out of node records (`82.2 B/node` at 5 million symbols, `468x` lower 8-reader `p99` tail latency under live writes). Pass an encryption key for zero-dependency **256-bit `XChaCha20-Poly1305` AEAD on-disk encryption** across every 4 KB page and WAL block — plus `LSM1`/`LSD1` incremental page deltas (`lattice snapshot`) that sync up to 97%+ smaller patches without ever revealing your key.
- **One query & Hierarchical GraphRAG layer.** Cypher traversal, two-tier `VSQ8` + `f32` HNSW vector similarity (`<=>`), BM25 full-text (`@@`), point-in-time `MATCH ... AS OF`, built-in local GGUF embeddings/reranking (`embed()`, `rerank()`), Forward-Push Personalized PageRank + incremental multi-level Leiden Global GraphRAG (`CALL algo.hierarchy.refresh()`, `retrieveContext`), and sub-10ms CSR analytics (`CALL algo.leiden()`, `CALL algo.pageRank()`).
- **Single writer + live cross-process readers & CoW forks.** One owning writer with WAL durability, multi-core shared-read buffer pool (`3.93M ops/s`), concurrent cross-process WAL snapshot readers (`--read-only`), and microsecond Copy-on-Write `fork()` / `diff()` / `mergeFork()` sandboxes.
- **One event log & turnkey agent runtime.** Durable named streams, a built-in graph changefeed, zero-config `lattice mcp --memory --watch .` (`--print-config claude|cursor|codex|zed`), drop-in LangChain / LlamaIndex / Vercel AI SDK adapters, embedded **Lattice Studio 2.0** (temporal `AS OF` scrubber, Leiden community lens, visual `PROFILE` waterfall, live vault unlock), and compiled-in AI coding agent skills (`lattice docs`, `install-skill`, `llms.txt`).
- **Fast.** 0.24 μs reads by node id, 2.5 μs indexed Cypher lookups, 2.09M nodes/s durable batch inserts, 0.12 ms top-10 search over 100K vectors, and 91.7% multi-hop GraphRAG chain recall at 0.13 ms p50 (see [Performance](#performance)).

```cypher
// Find chunks similar to a query, traverse to their document, then to the author
MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
WHERE chunk.embedding <=> $query_vector < 0.3
  AND doc.content @@ "neural networks"
RETURN doc.title, chunk.text, author.name
ORDER BY chunk.embedding <=> $query_vector
LIMIT 10
```

## Install

**CLI**

```bash
curl -fsSL https://raw.githubusercontent.com/jeffhajewski/latticedb/main/dist/install.sh | bash
```

The installer runs on Linux and macOS. On Windows, download the `.zip` archive from the [releases page](https://github.com/jeffhajewski/latticedb/releases); it holds `lattice.exe` and `lattice.dll`.

**Zig (`build.zig.zon`)**

```bash
zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz
```

Requires Zig `0.16.0+`. Consumes LatticeDB directly as a native Zig module (`@import("lattice")` via `dep.module("lattice")`) with zero C ABI marshaling overhead; see [book/src/api/zig.md](book/src/api/zig.md) and [examples/zig](examples/zig).

**Python**

```bash
pip install latticedb
```

Published wheels bundle `liblattice` for Linux (x86_64, aarch64), macOS (x86_64, arm64) and Windows (x64, ARM64), including the full embedded CLI (`latticedb` / `python -m latticedb` / `uvx latticedb mcp memory.ltdb --studio`) with no separate binary download. Source installs can also bundle a staged native library during wheel builds with `LATTICE_BUNDLE_LIB_DIR=/path/to/lib`.

**TypeScript / Node.js**

```bash
npm install @hajewski/latticedb
```

The published package bundles `liblattice` for the same six platforms and exposes the `latticedb` CLI binary directly (`npx @hajewski/latticedb mcp memory.ltdb --studio`, `npx @hajewski/latticedb studio knowledge.ltdb --open`). Source checkouts can stage the native library into the package with `LATTICE_BUNDLE_LIB_DIR=/path/to/lib npm run bundle:native`.

Electron apps run the bindings in the main process and must unpack the native library from `app.asar`; see [Electron](bindings/typescript/README.md#electron).

**Java (Maven & Gradle)**

```xml
<dependency>
  <groupId>org.latticedb</groupId>
  <artifactId>latticedb</artifactId>
  <version>0.25.0</version>
</dependency>
```

```kotlin
implementation("org.latticedb:latticedb:0.25.0")
```

Requires JDK 17+. The published JAR on Maven Central bundles prebuilt native binaries for Linux (`x86_64`, `aarch64`), macOS (`x86_64`, `aarch64`), and Windows (`x86_64`, `aarch64`) — plus the embedded CLI (`LatticeCLI.run(...)`) — and auto-extracts the matching binary on first load with zero native setup. See [bindings/java/README.md](bindings/java/README.md).

**.NET (C# & F#)**

```bash
dotnet add package LatticeDB --version 0.25.0
```

Targets `.NET 8.0+` across Windows (`win-x64`, `win-arm64`), macOS (`osx-arm64`, `osx-x64`), and Linux (`linux-x64`, `linux-arm64`) with zero third-party managed dependencies and packed `LPR1` P/Invoke query decoding. See [bindings/dotnet/README.md](bindings/dotnet/README.md).

**Go**

```bash
go get github.com/jeffhajewski/latticedb/bindings/go@v0.25.0
```

See [bindings/go/README.md](bindings/go/README.md) for the current cgo workflow (`pkg-config` for installed `liblattice`, or `-tags repolocal` against `zig-out/lib`) and [examples/go](examples/go) for a runnable retrieval example.

**Swift (macOS & iOS)**

```swift
.package(url: "https://github.com/jeffhajewski/latticedb-swift.git", from: "0.25.0")
```

Ships a prebuilt universal `LatticeDBCore.xcframework` (macOS `arm64` + `x86_64`, iOS `arm64`, and iOS Simulator `arm64` + `x86_64`) via Swift Package Manager; see [`latticedb-swift`](https://github.com/jeffhajewski/latticedb-swift).

**Rust**

```toml
[dependencies]
latticedb = "0.25.0"
```

Safe, zero-dependency (`Send + Sync`) Rust bindings for CLI, server, and Tauri v2 desktop applications; see [bindings/rust/README.md](bindings/rust/README.md).

**Browser & Edge WebAssembly**

```bash
npm install @hajewski/latticedb-wasm
```

Runs the full `wasm32-wasi` + `simd128` engine in Browsers (with OPFS and IndexedDB persistence adapters), WebWorkers, Cloudflare Workers, Deno, Bun, and Node.js with zero native addons and zero COOP/COEP headers; see [bindings/wasm/README.md](bindings/wasm/README.md).

Version 0.5 moved embedding helpers into dedicated modules and subpackages. See [docs/client_api_migration.md](docs/client_api_migration.md) for the preferred imports and current compatibility aliases.

## Start Here

- **[Full Documentation (`docs.latticedb.org`)](https://docs.latticedb.org)** — Complete guides, Cypher reference, storage architecture, and API docs for Zig, Python, TypeScript, Browser/WASM, Java, .NET / C#, Go, Swift, Rust, and C.
- **[Live Browser Playground (`latticedb.org/playground.html`)](https://latticedb.org/playground.html)** — Run Cypher, HNSW vector search, BM25, Personalized PageRank, and `EXPLAIN`/`PROFILE` client-side in your browser (`wasm32-wasi` + `simd128`, zero server).
- **[For AI Coding Agents & LLMs](#for-ai-coding-agents-skills-cli-docs-mcp--llmstxt)** — Equip Claude Code, Cursor, Codex, Windsurf, or Antigravity in one command (`npx skills add jeffhajewski/latticedb` or `lattice docs install-skill`), query offline CLI/MCP docs (`lattice docs`), or point agents at [`docs.latticedb.org/llms.txt`](https://docs.latticedb.org/llms.txt) (every docs URL also serves a raw `.md` twin).
- **[On-Disk AEAD Encryption](#on-disk-encryption-xchacha20-poly1305-vaults)** — Encrypt `.ltdb` and `-wal` files at rest with `--encryption-key` / `LATTICE_ENCRYPTION_KEY` / `encryption_key`.
- **[Getting Started](docs/getting_started.md)** & **[Examples](examples/README.md)** — Fastest copy-paste paths for CLI and every language SDK.

```bash
# Zero-to-running in 30 seconds (works with `lattice`, `uvx latticedb`, or `npx @hajewski/latticedb`):
lattice mcp --memory --watch . --print-config claude               # print zero-config MCP setup for Claude/Cursor/Codex/Zed
lattice mcp --memory --watch . --embed-model=bge-small --studio    # live repo watcher + persistent agent memory + Studio UI
lattice index ./docs knowledge.ltdb --embed-model=bge-small        # build a semantic repo/Markdown graph
lattice studio knowledge.ltdb --open                               # inspect visually at http://127.0.0.1:7474
lattice snapshot manifest knowledge.ltdb -o v1.lsm                 # zero-knowledge incremental snapshot manifest & delta sync
lattice docs install-skill                                         # install SKILL.md + SDK refs for AI agents
```

## Example

A complete example: create a small knowledge graph with documents and authors, store embeddings, index text, then query across all three search modes.

The quickstart examples below use the built-in hash embedding helper (`hash_embed` / `hashEmbed` / `Hash` / `Embedding.hashEmbed`) so they run completely offline without downloading a model file. It is a deterministic bag-of-words hash, not a semantic embedding: texts that share words get nearby vectors, while synonyms and paraphrases do not.

For real semantic retrieval with **zero external services or Python/Node ML dependencies**, LatticeDB also builds a native GGUF BERT bi-encoder and cross-encoder reranking engine directly into `liblattice` (Apple `Accelerate` AMX + `Metal` GPU compute shaders on macOS, SIMD everywhere else) with auto-downloaded presets (`bge-small`, `minilm`, `ms-marco-minilm`), inline Cypher `embed("...")` and `rerank(query, doc)`, `lattice models` / `lattice embed` / `lattice rerank`, `lattice index`, `lattice mcp --embed-model=bge-small`, and `native_embed` / `native_rerank` / `LocalEmbedder()` across SDKs — see [Working with Embeddings](https://docs.latticedb.org/guides/embeddings).

### Python

```python
from latticedb import Database
from latticedb.embedding import hash_embed

with Database("knowledge.db", create=True, enable_vectors=True, vector_dimensions=128) as db:

    # --- Build the graph ---
    db.create_node_fts_index("Chunk", "text")

    with db.write() as txn:
        # Create authors
        alice = txn.create_node(labels=["Person"], properties={"name": "Alice", "field": "ML"})
        bob = txn.create_node(labels=["Person"], properties={"name": "Bob", "field": "Systems"})
        txn.create_edge(alice.id, bob.id, "COLLABORATES_WITH")

        # Create documents with chunks
        for title, text, author in [
            ("Attention Is All You Need", "The transformer architecture uses self-attention...", alice),
            ("Scaling Laws for LLMs", "We find that model performance scales predictably...", alice),
            ("Log-Structured Merge Trees", "LSM trees optimize write-heavy workloads...", bob),
        ]:
            doc = txn.create_node(labels=["Document"], properties={"title": title})
            chunk = txn.create_node(labels=["Chunk"], properties={"text": text})

            # The chunk's text property is already indexed by the declaration above.
            txn.set_vector(chunk.id, "embedding", hash_embed(text, dimensions=128))

            txn.create_edge(chunk.id, doc.id, "PART_OF")
            txn.create_edge(doc.id, author.id, "AUTHORED_BY")

        txn.commit()

    # --- Query: vector search + text match + graph traversal ---
    results = db.query("""
        MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
        WHERE chunk.embedding <=> $query < 0.5
        RETURN doc.title, chunk.text, author.name
        ORDER BY chunk.embedding <=> $query
        LIMIT 5
    """, parameters={"query": hash_embed("transformer attention mechanism", dimensions=128)})

    for row in results:
        print(f"{row['doc.title']} by {row['author.name']}")

    # --- Full-text search ---
    for r in db.fts_search("Chunk", "text", "self-attention transformer"):
        print(f"Node {r.node_id}: score={r.score:.4f}")

    # --- Aggregations ---
    stats = db.query("""
        MATCH (doc:Document)-[:AUTHORED_BY]->(p:Person)
        RETURN p.name, count(doc) AS papers
        ORDER BY papers DESC
    """)
    for row in stats:
        print(f"{row['p.name']}: {row['papers']} papers")
```

### TypeScript

```typescript
import { Database } from "@hajewski/latticedb";
import { hashEmbed } from "@hajewski/latticedb/embedding";

const db = new Database("knowledge.db", {
  create: true,
  enableVectors: true,
  vectorDimensions: 128,
});
await db.open();

// Build a graph
await db.write(async (txn) => {
  const alice = await txn.createNode({
    labels: ["Person"],
    properties: { name: "Alice", field: "ML" },
  });
  const doc = await txn.createNode({
    labels: ["Document"],
    properties: { title: "Attention Is All You Need" },
  });
  const chunk = await txn.createNode({
    labels: ["Chunk"],
    properties: { text: "The transformer architecture uses self-attention..." },
  });

  await txn.setVector(chunk.id, "embedding", hashEmbed("transformer self-attention", 128));

  await txn.createEdge(chunk.id, doc.id, "PART_OF");
  await txn.createEdge(doc.id, alice.id, "AUTHORED_BY");
});

// Query across vector search + graph traversal
const results = await db.query(
  `MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
   WHERE chunk.embedding <=> $query < 0.5
   RETURN doc.title, chunk.text, author.name
   ORDER BY chunk.embedding <=> $query
   LIMIT 5`,
  { query: hashEmbed("attention mechanism", 128) }
);

for (const row of results.rows) {
  console.log(`${row["doc.title"]} by ${row["author.name"]}`);
}

await db.close();
```

### Go

```go
// import latticeembedding "github.com/jeffhajewski/latticedb/bindings/go/embedding"
db, err := latticedb.Open("knowledge.db", latticedb.OpenOptions{
    Create: true,
    EnableVectors: true,
    VectorDimensions: 128,
})
if err != nil {
    log.Fatal(err)
}
defer db.Close()

if err := db.CreateNodeFTSIndex("Chunk", "text"); err != nil {
    log.Fatal(err)
}

err = db.Update(func(tx *latticedb.Tx) error {
    node, err := tx.CreateNode(latticedb.CreateNodeOptions{
        Labels: []string{"Chunk"},
        Properties: map[string]latticedb.Value{"text": "The transformer architecture uses self-attention..."},
    })
    if err != nil {
        return err
    }
    embedding, err := latticeembedding.Hash("The transformer architecture uses self-attention...", 128)
    if err != nil {
        return err
    }
    if err := tx.SetVector(node.ID, "embedding", embedding); err != nil {
        return err
    }
    return tx.SetProperty(node.ID, "text", "The transformer architecture uses self-attention...")
})
if err != nil {
    log.Fatal(err)
}
```

### Java

```java
import io.latticedb.*;
import java.util.List;
import java.util.Map;

try (Database db = Database.open("knowledge.db",
        OpenOptions.defaults().create(true).enableVectors(true).vectorDimensions(128))) {

    // Index Chunk.text for BM25 full-text search
    db.createNodeFtsIndex("Chunk", "text");

    // Build a knowledge graph in an ACID write transaction
    db.write(txn -> {
        Node alice = txn.createNode(List.of("Person"), Map.of("name", "Alice", "field", "ML"));
        Node doc = txn.createNode(List.of("Document"), Map.of("title", "Attention Is All You Need"));
        String text = "The transformer architecture uses self-attention...";
        Node chunk = txn.createNode(List.of("Chunk"), Map.of("text", text));

        txn.setVector(chunk.id(), "embedding", Embedding.hashEmbed(text, 128));
        txn.createEdge(chunk.id(), doc.id(), "PART_OF");
        txn.createEdge(doc.id(), alice.id(), "AUTHORED_BY");
        return null;
    });

    // Query across vector search (<=>), full-text match (@@), and graph traversal
    QueryResult results = db.query(
            "MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person) " +
            "WHERE chunk.embedding <=> $query < 0.5 " +
            "  AND chunk.text @@ \"self-attention\" " +
            "RETURN doc.title AS title, chunk.text AS text, author.name AS author " +
            "ORDER BY chunk.embedding <=> $query LIMIT 5",
            Map.of("query", Embedding.hashEmbed("attention mechanism", 128)));

    for (Map<String, Object> row : results.rows()) {
        System.out.println(row.get("title") + " by " + row.get("author"));
    }
}
```

See [bindings/java/README.md](bindings/java/README.md) for the full Java API guide (local GGUF embeddings, GraphRAG `retrieveContext`, `batchInsertNodes`, `resolveEntity`, `indexDirectory`, `LatticeChatMemory`, and `fork`/`mergeFork`).

### .NET (C#)

```csharp
using LatticeDB;

using var db = Database.Open("knowledge.ltdb", new OpenOptions
{
    Create = true,
    EnableVector = true,
    VectorDimensions = 128,
});

db.CreateNodeFtsIndex("Chunk", "text");

db.Write(tx =>
{
    ulong alice = tx.CreateNode("Person", new Dictionary<string, Value> { ["name"] = "Alice", ["field"] = "ML" });
    ulong doc = tx.CreateNode("Document", new Dictionary<string, Value> { ["title"] = "Attention Is All You Need" });
    const string text = "The transformer architecture uses self-attention...";
    ulong chunk = tx.CreateNode("Chunk", new Dictionary<string, Value> { ["text"] = text });

    tx.SetVector(chunk, Embedding.HashEmbed(text, 128));
    tx.CreateEdge(chunk, doc, "PART_OF");
    tx.CreateEdge(doc, alice, "AUTHORED_BY");
});

var results = db.Query("""
    MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
    WHERE chunk.embedding <=> $query < 0.5
      AND chunk.text @@ "self-attention"
    RETURN doc.title AS title, author.name AS author
    ORDER BY chunk.embedding <=> $query LIMIT 5
    """,
    new Dictionary<string, Value> { ["query"] = Embedding.HashEmbed("attention mechanism", 128) });

foreach (var row in results.Rows)
{
    Console.WriteLine($"{row["title"].AsString()} by {row["author"].AsString()}");
}
```

See [bindings/dotnet/README.md](bindings/dotnet/README.md) for the full .NET / C# API guide (`EncryptionKey` vaults, temporal `AS OF`, `Fork`/`MergeFork`, `RefreshHierarchy`, `RetrieveContext`, and `SnapshotDiff`).

### Zig

```zig
const std = @import("std");
const lattice = @import("lattice");

pub fn main() !void {
    const alloc = std.heap.c_allocator;
    const db = try lattice.Database.open(alloc, "knowledge.ltdb", .{ .create = true });
    defer db.close();

    try db.createNodeFtsIndexWithOptions("Chunk", "text", .{ .trigrams = true });
    try db.createNodeVectorIndex("Chunk", "embedding", .{ .dimensions = 128, .metric = .cosine });

    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const text = "The transformer architecture uses self-attention...";
        const span = try db.putBlob(&txn, text, true);
        const chunk = try db.createNode(&txn, &.{"Chunk"});
        try db.setNodeProperty(&txn, chunk, "text", .{ .span_val = span });

        const vec = try lattice.hashEmbed(alloc, text, .{ .dimensions = 128 });
        defer alloc.free(vec);
        try db.setNodeVectorByKeyInTxn(&txn, chunk, "embedding", vec);
        try db.commitTransaction(&txn);
    }

    var res = try db.query(
        "MATCH (c:Chunk) WHERE c.text @@ 'attention' RETURN byte_size(c.text), text(c.text)",
    );
    defer res.deinit();
    for (res.rows) |row| {
        std.debug.print("{d} B: {s}\n", .{ row.values[0].int_val, row.values[1].string_val });
    }
}
```

See [book/src/api/zig.md](book/src/api/zig.md) and [examples/zig](examples/zig) for `build.zig.zon` setup and full native Zig signatures.

## On-Disk Encryption (`XChaCha20-Poly1305` Vaults)

LatticeDB builds **authenticated, page-level on-disk encryption (`EncryptedVfs`)** directly into `liblattice` with **zero external cryptographic dependencies** — no OpenSSL, no `libsodium`, and no separate SQLCipher build:

- **Full-file + WAL AEAD coverage:** Every 4 KB database page and every `-wal` block is encrypted and authenticated with **256-bit `XChaCha20-Poly1305`** (`"LENC"` header, `HKDF-SHA256` per-vault subkey derivation, fresh 192-bit CSPRNG nonces on every block write, and 32-byte AAD binding block offset and file role so swapped, spliced, or truncated blocks fail authentication immediately).
- **Drop-in everywhere:** Works transparently across graph B+Trees, two-tier HNSW vectors, BM25 postings, durable streams, hot `backup()`, and concurrent cross-process `--read-only` WAL snapshot readers. Pass an explicit key or set `LATTICE_ENCRYPTION_KEY` in the environment.
- **Quantum-resistant symmetric security at rest:** Public-key algorithms (RSA, ECDH/ECDSA) require post-quantum replacements like ML-KEM because Shor's algorithm breaks them, whereas 256-bit symmetric AEAD (`XChaCha20-Poly1305`) and `SHA-256` are immune to Shor's algorithm and retain **128-bit post-quantum security** against Grover's quadratic search bound ($\mathcal{O}(2^{128})$) when keyed with a high-entropy 256-bit secret (matching NIST Category 5 / CNSA 2.0 standards for data at rest).

```bash
# CLI — explicit flag or LATTICE_ENCRYPTION_KEY environment variable
export LATTICE_ENCRYPTION_KEY="$(openssl rand -hex 32)"
lattice create vault.ltdb
lattice exec vault.ltdb --query="CREATE (:Secret {note: 'Zero plaintext bytes on disk'})"
lattice backup vault.ltdb vault-backup.ltdb   # backup stays encrypted at rest
```

```python
# Python — pass encryption_key=... (or set LATTICE_ENCRYPTION_KEY)
from latticedb import Database

with Database("vault.ltdb", create=True, encryption_key=secret_256bit_hex) as db:
    db.query("CREATE (:Secret {owner: 'alice', token_hash: 'sha256:...'})")
```

```typescript
// TypeScript — pass encryptionKey (or set LATTICE_ENCRYPTION_KEY)
import { Database } from "@hajewski/latticedb";

const db = new Database("vault.ltdb", { create: true, encryptionKey: secret256BitHex });
await db.open();
await db.query("CREATE (:Secret {owner: 'alice'})");
await db.close();
```

See [Opening a Database — Encryption at rest](https://docs.latticedb.org/configuration/opening#encryption-at-rest-encryption_key--encryptedvfs) for full details.

## Performance

Measured on **0.21** through the public C API (`ReleaseFast`) on an Apple M5 (10 cores, 24 GB RAM, macOS 26.5, 2026-12-26) with default ACID durability (`WAL` on, `fsync` on every commit, `100 MB` page cache). Full tables, run spreads, and commands live in [Benchmarks](book/src/performance/benchmarks.md) (`zig build capi-benchmark`).

| Operation | p50 / Rate | p99 / Notes |
|---|---:|---|
| Create a node, one durable `fsync` commit | **39.8 μs** | 75 μs (`5.4 μs` / `145K/s` with `sync_mode = normal`) |
| Batch insert nodes, 1,000/txn (`changefeed = off`, WAL + `fsync`) | **2,087,000 nodes/s** | `0.42 ms`/txn (`lattice_batch_insert_nodes`) |
| Batch insert nodes, 1,000/txn (default `changefeed = all`, WAL + `fsync`) | **953,000 nodes/s** | `0.83 ms`/txn; also writes 4 durable CDC events/node |
| Batch insert edges, 10,000/txn (100K nodes present) | **543,000 edges/s** | `458,000 edges/s` at 1,000/txn |
| Bulk load 1M nodes + 2M edges + close | **20.1 s** (defaults) | **5.1 s** with the [bulk-load recipe](book/src/configuration/durability.md#bulk-loading) |
| Read a property by node id (C API, open read txn) | **0.24 μs** | 0.30 μs |
| Cypher lookup by indexed property, 100K nodes | **2.5 μs** | 3.3 μs |
| Cypher 2-hop count / `DISTINCT` end nodes, 100K nodes / 500K edges | **9.7 μs** / **8.0 μs** | 15.6 μs / 14.3 μs |
| Cypher `*1..5` path count / `DISTINCT` BFS reachability, 100K nodes | **630 μs** / **919 μs** | 3,905 paths / 3,811 distinct nodes |
| Hybrid BM25 + 128-d HNSW + RRF + 2-hop graph, 10K / 100K chunks | **119 μs** / **338 μs** | 177 μs / 926 μs (`12.1 ms` w/ Local PPR + prompt assembly) |
| Vector top-10, 100K / 1M vectors (128-d cosine, two-tier `VSQ8` + `f32`) | **122 μs** / **0.21 ms** | 98.3% / 95.6% recall@10 (`1.34 ms` @ 1M in 100 MB cache) |

### Head-to-head vs SQLite (same machine, same WAL + `fsync` durability)

Reproducible via `zig build capi-benchmark -- --suite core --suite options --suite sqlite --suite hybrid` against SQLite 3.51.0 (`journal_mode=WAL`, `synchronous=FULL`, `100 MB` cache):

| Workload (100K scale unless noted) | LatticeDB 0.21 | SQLite 3.51 | Comparison |
|---|---:|---:|---|
| Batch inserts, 1,000/txn (WAL + `fsync`, no CDC) | **2.09M nodes/s** | 1.82M rows/s | **1.15x faster** (`953K/s` with 4 CDC events/node) |
| 1–2 hop indexed joins | 5.0 μs / 9.7 μs | 3.7 μs / 9.3 μs | Tie on short relational joins |
| `*1..5` `DISTINCT` reachability (3,811 nodes) | **919 μs** | 3,168 μs | **3.45x faster** (`O(V + E)` BFS vs recursive CTE) |
| BM25 lexical top-10 | **92 μs** | 133 μs (FTS5) | **1.45x faster** |
| 128-d Vector top-10 + 1-hop graph | **160 μs** | 23.1 ms | **144x faster** (HNSW vs compiled C vector scan) |
| Hybrid BM25 + Vector + RRF + 2-hop graph | **338 μs** | 25.1 ms | **74x faster** (plus native Local PPR, CoW `fork`, and CDC) |

See [Competitive Analysis](book/src/performance/competitive-analysis.md) and the comparison guides ([Overview](book/src/comparisons/overview.md), [vs SQLite](book/src/comparisons/vs-sqlite.md), [vs Kùzu / LadybugDB](book/src/comparisons/vs-kuzu.md), [vs Neo4j](book/src/comparisons/vs-neo4j.md), [vs Vector Databases](book/src/comparisons/vs-vector-databases.md)) for full trade-offs — including where SQLite, LadybugDB, Neo4j, or a distributed vector cluster is the better tool.

## Features

**Graph**
- Nodes and edges with labels and arbitrary properties
- Durable property indexes on node and relationship properties, kept in order, so
  Cypher reads equality, ranges, `STARTS WITH` and `ORDER BY ... LIMIT` from them
- Multi-hop traversal, variable-length paths (`*1..3`), and point-in-time temporal queries (`MATCH ... AS OF <timestamp_or_iso8601>`)
- ACID transactions with commit/rollback and crash recovery
- Deleting a node that still has relationships is refused unless asked to detach
  them, and a relationship needs both of its ends
- MERGE, WITH, UNWIND, aggregations (`count`, `sum`, `avg`, `min`, `max`, `collect`)

**Vector Search**
- Two-tier HNSW vector engine: hot affine `VSQ8` quantized codes for ~4x smaller memory working set and SIMD integer graph traversal, paired with cold exact `f32` storage and analytical branch-and-bound rescoring for zero recall loss
- `ef_search` tunable per query; `PROFILE` reports hot-tier `sq8_eval` vs exact `f32_rescored` counts
- Cosine, Euclidean or dot-product distance, chosen when the index is created; the
  file records the index, so reopening needs no vector options
- Set, read and remove a node's vector from any binding, or from Cypher with
  `SET n.embedding = $vector` and `REMOVE n.embedding`
- Native zero-dependency GGUF BERT embedding and cross-encoder reranking engine inside `liblattice` (Apple `Accelerate` AMX + `Metal` GPU compute shaders on macOS, `@Vector(8, f32)` SIMD on Linux/Windows) with auto-downloaded cached presets (`bge-small`, `minilm`, `bge-small-f16`, `ms-marco-minilm`), custom self-hosted mirrors (`LATTICE_MODEL_BASE_URL`), HuggingFace `hf://...` specs, and local `.gguf` paths
- Built-in `LocalEmbedder` defaulting to the native GGUF engine (plus optional `fastembed`, `sentence-transformers`, `@huggingface/transformers`, or custom batch callables), deterministic hash embeddings, or HTTP client for Ollama/OpenAI
- Multi-core wave-parallel HNSW bulk vector construction for large transactional vector ingestion

**Full-Text Search**
- BM25-ranked inverted index with Porter stemming and compound identifier sub-tokenization (`snake_case`, `camelCase`, `ACRONYMWord`, multi-letter/digit boundaries) enabled by default, plus inline `<= 128 B` posting lists packed directly in `fts_dict` B+Tree leaves
- Opt-in 3-byte positionless trigram infix index (`trigrams = true` / `preset = "code"`) with zero-disk `fts_reverse` witness verification for sub-millisecond `*infix*` wildcards and unseparated substring queries
- One query language everywhere: `OR`, `-exclusions`, `"phrases"`, `prefix*`, `*infix*`, and `fuzzy~`
- Fuzzy search with configurable Unicode codepoint Levenshtein distance

**Cypher Query Language**
- MATCH (including temporal `MATCH ... AS OF` and `OPTIONAL MATCH ... AS OF` over `[valid_from, valid_to)` validity intervals), OPTIONAL MATCH, WHERE, RETURN, CREATE, DELETE, SET, REMOVE, MERGE, WITH, UNWIND, FOREACH
- `EXPLAIN` and `PROFILE` modes for physical operator plan inspection and per-operator row/timing telemetry
- Cost-based hybrid planner decomposing conjunctive `WHERE` clauses across vector (`<=>`), full-text (`@@`), and ordered property indexes, with bidirectional expansion and `O(V + E)` BFS `DISTINCT` variable-length reachability
- ORDER BY, LIMIT, SKIP, DETACH DELETE, UNION, CASE, `CALL { }` subqueries
- Named paths, `shortestPath`, list and pattern comprehensions, `EXISTS`, `COUNT` and `COLLECT` subqueries, map projection, label expressions
- Built-in `embed(text[, model])`, `hashEmbed(text[, dimensions])`, and `rerank(query, text[, model])` scalar functions with planner HNSW index pushdown and per-row distance caching (`WHERE n.embedding <=> embed($q) < 0.35`)
- Built-in `rrf(rank1, rank2, ...)` Reciprocal Rank Fusion function for single-query hybrid retrieval
- Vector distance operator: `<=>`
- Full-text search operator: `@@`
- Regular expressions: `=~`
- Parameters: `$name`
- Errors that give the stage, a message and the line and column

**Operations**
- Single-file storage with write-ahead log for crash recovery, tested by cutting
  the power at every sync point of a simulated disk
- Optional zero-dependency `XChaCha20-Poly1305` AEAD encrypted-at-rest `.ltdb` and `-wal` vaults (`EncryptedVfs`, `--encryption-key`, `LATTICE_ENCRYPTION_KEY`, `encryption_key` / `encryptionKey`)
- Parallel multi-core in-process readers (`RwLock`) plus concurrent cross-process POSIX WAL snapshot readers (`read_only=True` / `--read-only`) alongside a single serialized writer
- Packed `LPR1` batch query FFI and single-call `batch_insert_nodes` / `batch_insert_edges` across Python, TypeScript, Go, Java, Swift, and Rust, with non-blocking worker-thread query execution in Node.js
- Scoped per-`(Label, property)` two-tier `VSQ8` + exact `f32` HNSW vector indexes alongside declarative `AutoEmbedder` pipelines (with batched local inference via `LocalEmbedder`)
- Forward-Push Local Personalized PageRank, incremental multi-level Leiden Global GraphRAG (`refresh_hierarchy` / `CALL algo.hierarchy.refresh()` / `CALL algo.hierarchy.dirty()`), and one-call token-budgeted `retrieveContext` blending Global `:Community` themes with Local PPR neighborhoods, pre-filtered HNSW/BM25 predicate pushdown (`filter_property`/`filter_value`), numeric `[window_start_ms, window_end_ms]` windowing, optional native GGUF cross-encoder reranking (`use_local_rerank`), Ebbinghaus recency time-decay (`recency_half_life_ms`), and numeric importance weighting
- Zero-knowledge incremental binary snapshot deltas (`LSM1` manifests + `LSD1` deltas via `lattice snapshot manifest|diff|apply|inspect` and SDK `snapshot_manifest` / `snapshot_diff` / `snapshot_apply_bytes`) saving 99%+ bandwidth on both plaintext `.ltdb` files and `XChaCha20-Poly1305` `LENC` encrypted vaults without requiring the encryption key
- Language-agnostic temporal relationship supersession (`assert_temporal_edge` over `[valid_from, valid_to)`), transitive provenance cascade invalidation (`forget_closure` in `.tombstone` and `.hard_delete` modes), O(1) indexed keyed upserts (`upsert_node_by_key`), and zero-copy `has_vector` probes
- Agent-native documentation & self-repairing Cypher diagnostics: `lattice docs` & `lattice docs install-skill`, MCP `lattice://docs/*` resources and prompts, wheel/npm-bundled `LLM_REFERENCE.md`, and raw `.md` page twins + `llms-*.txt` bundles on `docs.latticedb.org`
- Incremental directory, codebase, and Markdown/Obsidian graph indexer (`lattice index ./repo knowledge.ltdb --watch --studio`, `lattice mcp memory.ltdb --watch=./docs`, `db.index_directory(...)`) extracting YAML frontmatter, heading hierarchies, `[[WikiLinks]]`, lexical source symbols across 11 languages, resolved cross-file `:IMPORTS`, and inline `:MENTIONS` with O(1) SHA-256 unchanged-file skipping
- Native 4-tier lexical & semantic entity resolution (`resolve_entity` / `resolveEntity` / `ResolveEntity` / `lattice_resolve_entity`) fusing folded exact lookup, recorded aliases, length-guarded Levenshtein fuzzy search, and HNSW vector similarity
- Instant Copy-on-Write in-memory database branching (`db.fork()`), structural `diff()`, atomic ACID `mergeFork()`, and 3-way object-store snapshot rebasing (`SnapshotSession` / `sync_snapshot` / `syncSnapshot`)
- Zero-dependency `AgentMemoryToolkit`, temporal `LatticeChatMemory` (across Python, TypeScript, Go, Java, and Swift), and drop-in framework adapters (`LatticeLangChainRetriever`, `LatticeLlamaIndexRetriever`, `createVercelAiTools`, `LatticeRetriever`) across Python and TypeScript
- Standalone 1.9 MB WebAssembly engine target (`zig build wasm`, `wasm32-wasi` + `simd128`) running in any modern browser with zero `SharedArrayBuffer` / COOP+COEP header requirements and OPFS/IndexedDB persistence
- Embedded `lattice studio` visual graph & GraphRAG workbench, `lattice models` / `lattice embed` / `lattice rerank` local GGUF CLI, `lattice index`, and zero-dependency `lattice mcp` server—runnable together in one process (`lattice mcp memory.ltdb --watch=./docs --embed-model=bge-small --studio`) and directly via `uvx latticedb` or `npx @hajewski/latticedb` with zero separate binary install
- Built-in microsecond latency histograms, stream consumer-lag tracking, and `lattice metrics` CLI exporter
- Reactive `ChangefeedWorker` in Python, TypeScript, Go, and Java with durable consumer offsets, atomic batch enrichment + checkpointing, and `ignore_properties` feedback-loop prevention
- `lattice check` verifies page checksums plus two-tier `VSQ8`, `VOF1` overflow `f32`, and HNSW vector integrity; `lattice compact` upgrades older vector databases with a `VSQ8` hot tier online
- Choose per database whether a commit waits for the disk (`sync_mode`), and on
  macOS whether syncs flush the drive's cache (`full_fsync`)
- Read-only opens of a crashed database see every committed transaction, without
  writing to it
- Continuous backup: ship changes to a directory and restore to a point in time
- Hot backup with `lattice backup`, taken without closing the database
- Serialize a database to bytes and open one from bytes, for keeping many small
  databases in object storage
- In-memory databases with `:memory:`, touching no files at all
- Durable named streams with explicit consumer offsets, manual trim, and graph changefeeds
- A compact changefeed with a retention policy (`all`, `last:N`, `age:7d` or `off`)
- Import and export JSON, JSONL, CSV and RDF (Turtle, N-Triples)
- Online freelist reuse plus `lattice compact` for safe physical tail reclamation
- Zero configuration — open a file and start working
- Embedded single-writer model for local applications
- Clean C API; Python, TypeScript, Go, Java, and Swift bindings wrap it

## Use Cases

- **Connected local data** — Notes, documents, catalogs, citation graphs, and entity graphs
- **Graph plus retrieval** — Relationship traversal, semantic search, and lexical search over the same dataset
- **Local knowledge tools** — Embedded apps that need graph structure without running a separate server
- **Agent memory and RAG pipelines** — One example class of workload built on the graph/vector/text substrate
- **Local development** — Lightweight alternative to Neo4j or Weaviate for prototyping on one machine

## When to Use Something Else

LatticeDB is fast, but speed is not the only thing that matters. Here are cases where a different tool is the better choice.

**You need multiple applications writing to the same database at the same time.**
LatticeDB is embedded with a single-writer model. One process opens the file and owns it. If you need many clients connecting over a network, use Neo4j, PostgreSQL, or another client-server database.

**Your data is fundamentally tabular.**
If your data fits naturally into rows and columns — sales records, user accounts, time series — a relational database like SQLite or PostgreSQL will be simpler and just as fast. Graph databases shine when relationships between records are the point, not an afterthought.

**You need to scale beyond a single machine.**
LatticeDB stores everything in one file on one machine. It can ship that file's changes elsewhere continuously, so a disk failure costs you seconds rather than everything, but that is backup rather than clustering. If you need sharding, multi-node replicas serving reads, or distributed queries across billions of nodes, look at Neo4j cluster, Dgraph, or a managed service like Neptune.

**You need the full Cypher language.**
LatticeDB implements most of the Cypher people write day to day, including `OPTIONAL MATCH`, `UNION`, `CASE`, `CALL { }` subqueries, list and pattern comprehensions, named paths, `shortestPath`, `EXPLAIN`, and `PROFILE`, but not all of it. Quantified path patterns, `LOAD CSV`, user-defined procedures, temporal and spatial types, and schema DDL statements are not implemented. If your queries depend on these, Neo4j is the complete implementation.

**You need a large third-party enterprise ecosystem.**
LatticeDB ships an embedded visual workbench (`lattice studio`), an MCP server (`lattice mcp`), online hot backup (`lattice backup`), and Prometheus `/metrics` inside the binary. Even so, Neo4j and PostgreSQL have decades of third-party ORMs, cloud clustering, role-based access control, and community integrations. LatticeDB is purpose-built for single-node embedded applications — a strength when you want zero operational footprint, and a limitation when you need a multi-tenant server ecosystem.

## Building from Source

Written in Zig. Building needs only Zig (the engine links the C library).

```bash
git clone https://github.com/jeffhajewski/latticedb.git
cd latticedb
zig build                  # build everything
zig build test             # run tests
zig build wasm             # build standalone 1.9 MB wasm32-wasi + simd128 engine
zig build -Doptimize=ReleaseFast   # optimized build
```

## For AI Coding Agents (Skills, CLI Docs, MCP & `llms.txt`)

LatticeDB ships version-matched, token-dense agent skills and machine-readable references so Claude Code, Cursor, Codex, Windsurf, Antigravity, and MCP-connected agents write accurate Cypher and SDK code on the first try:

```bash
# 1. Install the official agent skill (SKILL.md + Cypher/Python/TS/Java/Go/Swift/.NET references)
npx skills add jeffhajewski/latticedb
# Or offline from any installed CLI / Python wheel / npm package:
lattice docs install-skill                    # writes .agents/skills/latticedb/SKILL.md
uvx latticedb docs install-skill .claude/skills/latticedb

# 2. Query offline, version-matched SDK & Cypher contracts straight from the binary
lattice docs overview                         # Neo4j/SQL DO vs DON'T guardrails
lattice docs python                           # or: cypher | zig | typescript | java | go | swift | dotnet | all

# 3. Connect an MCP agent with live graph memory + lattice://docs/* reference resources
lattice mcp memory.ltdb --embed-model=bge-small --studio
```

- **In-repo skill & bundled package references:** [`skills/latticedb/SKILL.md`](skills/latticedb/SKILL.md) (plus `LLM_REFERENCE.md` bundled inside the `latticedb` Python wheel and `@hajewski/latticedb` npm package, and [`context7.json`](context7.json) for Context7 MCP).
- **Raw Markdown twins & single-file LLM bundles on `docs.latticedb.org`:** Append `.md` to any documentation URL (for example, `https://docs.latticedb.org/api/python.md` or `https://docs.latticedb.org/cypher/overview.md`), or fetch a single-file bundle:
  - Index & full book: [`llms.txt`](https://docs.latticedb.org/llms.txt) · [`llms-full.txt`](https://docs.latticedb.org/llms-full.txt)
  - Language-scoped bundles: [`llms-cypher.txt`](https://docs.latticedb.org/llms-cypher.txt) · [`llms-zig.txt`](https://docs.latticedb.org/llms-zig.txt) · [`llms-python.txt`](https://docs.latticedb.org/llms-python.txt) · [`llms-typescript.txt`](https://docs.latticedb.org/llms-typescript.txt) · [`llms-java.txt`](https://docs.latticedb.org/llms-java.txt) · [`llms-dotnet.txt`](https://docs.latticedb.org/llms-dotnet.txt) · [`llms-go.txt`](https://docs.latticedb.org/llms-go.txt) · [`llms-swift.txt`](https://docs.latticedb.org/llms-swift.txt)

## Documentation

The full documentation lives at **[docs.latticedb.org](https://docs.latticedb.org)** — the Cypher
reference, the C, Python, TypeScript, Go, and Java API references, guides, and the storage engine
internals. [latticedb.org](https://latticedb.org) is the project site.

The links below are the in-repo copies and design notes.

- [Getting Started](docs/getting_started.md)
- [Durable Streams and Graph Changefeeds](docs/14_durable_streams.md)
- [Property Indexes](docs/property_index_design.md)
- [Examples Overview](examples/README.md)
- [CLI Quickstart](examples/cli/README.md)
- [Architecture Overview](docs/00_introduction.md)
- [Spans and Content-Addressed BLOBS Design](docs/spans_and_blobs_design.md)
- [Multi-Hop GraphRAG Evaluation Benchmark](docs/graphrag_benchmark.md)
- [0.25.0 Release Notes](docs/release_notes_0.25.0.md)
- [0.24.0 Release Notes](docs/release_notes_0.24.0.md)
- [0.23.0 Release Notes](docs/release_notes_0.23.0.md)
- [0.22.1 Release Notes](docs/release_notes_0.22.1.md)
- [0.22.0 Release Notes](docs/release_notes_0.22.0.md)
- [0.21.0 Release Notes](docs/release_notes_0.21.0.md)
- [0.20.0 Release Notes](docs/release_notes_0.20.0.md)
- [0.19.1 Release Notes](docs/release_notes_0.19.1.md)
- [0.19.0 Release Notes](docs/release_notes_0.19.0.md)
- [0.18.1 Release Notes](docs/release_notes_0.18.1.md)
- [0.18.0 Release Notes](docs/release_notes_0.18.0.md)
- [0.17.0 Release Notes](docs/release_notes_0.17.0.md)
- [0.16.0 Release Notes](docs/release_notes_0.16.0.md)
- [0.15.0 Release Notes](docs/release_notes_0.15.0.md)
- [0.14.0 Release Notes](docs/release_notes_0.14.0.md)
- [0.13.0 Release Notes](docs/release_notes_0.13.0.md)
- [0.12.0 Release Notes](docs/release_notes_0.12.0.md)
- [0.11.1 Release Notes](docs/release_notes_0.11.1.md)
- [0.11.0 Release Notes](docs/release_notes_0.11.0.md)
- [0.10.0 Release Notes](docs/release_notes_0.10.0.md)
- [0.9.6 Release Notes](docs/release_notes_0.9.6.md)
- [0.9.5 Release Notes](docs/release_notes_0.9.5.md)
- [0.9.0 Release Notes](docs/release_notes_0.9.0.md)
- [0.8.7 Release Notes](docs/release_notes_0.8.7.md)
- [0.8.6 Release Notes](docs/release_notes_0.8.6.md)
- [0.8.5 Release Notes](docs/release_notes_0.8.5.md)
- [0.8.4 Release Notes](docs/release_notes_0.8.4.md)
- [0.8.2 Release Notes](docs/release_notes_0.8.2.md)
- [0.8.0 Release Notes](docs/release_notes_0.8.0.md)
- [Client API Migration Notes](docs/client_api_migration.md)
- [Zig API Reference](book/src/api/zig.md)
- [Python API Reference](bindings/python/README.md)
- [TypeScript API Reference](bindings/typescript/README.md)
- [WebAssembly API Reference](bindings/wasm/README.md)
- [Go API Reference](bindings/go/README.md)
- [Java API Reference](bindings/java/README.md)
- [.NET / C# API Reference](bindings/dotnet/README.md)
- [Rust API Reference](bindings/rust/README.md)
- [C API Header](include/lattice.h)

## License

[MIT](LICENSE)
