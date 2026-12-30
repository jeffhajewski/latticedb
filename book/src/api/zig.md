# Zig API (`@import("lattice")`)

LatticeDB's storage engine, Cypher query planner/executor, two-tier `VSQ8` + `f32` HNSW vector search, BM25 + trigram full-text search, content-addressed LZ4 `BLOBS`, `XChaCha20-Poly1305` `EncryptedVfs`, and native GGUF embedding/reranking runtime are written directly in **Zig 0.16+**.

Zig applications can consume LatticeDB natively through the built-in **Zig Package Manager** (`zig fetch` / `build.zig.zon`) with **zero C ABI marshaling overhead**, full compile-time type safety, and explicit `std.mem.Allocator` control.

## Installation (`build.zig.zon`)

Fetch a tagged release archive into your project's `build.zig.zon`:

```bash
zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz
```

Or depend on a local checkout during development:

```zig
.{
    .name = .my_app,
    .version = "0.1.0",
    .fingerprint = 0x...,
    .minimum_zig_version = "0.16.0",
    .dependencies = .{
        .lattice = .{
            .url = "https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz",
            .hash = "lattice-0.25.0-...",
        },
    },
    .paths = .{ "build.zig", "build.zig.zon", "src" },
}
```

Then wire the `"lattice"` module into your executable or library inside `build.zig`:

```zig
const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const lattice_dep = b.dependency("lattice", .{
        .target = target,
        .optimize = optimize,
    });

    const app_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "lattice", .module = lattice_dep.module("lattice") },
        },
    });

    const exe = b.addExecutable(.{
        .name = "my-app",
        .root_module = app_mod,
    });
    b.installArtifact(exe);
}
```

> **Note:** `lattice`'s module automatically links `libc` for POSIX/Windows file locking and dynamic runtime resolution (`dlopen`/`dlsym`) of macOS Apple `Accelerate` AMX and `Metal` GPU shaders—no extra framework flags are needed in your `build.zig`.

## Quick Start

A complete runnable project lives in [`examples/zig`](https://github.com/jeffhajewski/latticedb/tree/main/examples/zig):

```zig
const std = @import("std");
const lattice = @import("lattice");

pub fn main() !void {
    const allocator = std.heap.c_allocator;

    const db = try lattice.Database.open(allocator, "knowledge.ltdb", .{
        .create = true,
        // .encryption_key = secret_key, // Optional 256-bit XChaCha20-Poly1305 vault key
    });
    defer db.close();

    // 1. Declare property, full-text (with 3-byte code trigrams), and HNSW vector indexes
    try db.createNodePropertyIndex("File", "path");
    try db.createNodeFtsIndexWithOptions("Symbol", "qname", .{ .trigrams = true });
    try db.createNodeFtsIndex("Symbol", "body");
    try db.createNodeVectorIndex("Symbol", "embedding", .{
        .dimensions = 128,
        .metric = .cosine,
    });

    const source =
        \\pub fn api_purchaseorder_2(order_id: u64) !void {
        \\    // Persist purchase orders through WAL checkpointing.
        \\    _ = order_id;
        \\}
    ;

    // 2. Write a BLAKE3-deduplicated blob, slice a 16-byte Span, and insert graph nodes
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const file_span = try db.putBlob(&txn, source, true);
        const fn_span = try db.subspan(&txn, file_span, 0, @intCast(source.len));

        const file_id = try db.createNode(&txn, &.{"File"});
        try db.setNodeProperty(&txn, file_id, "path", .{ .string_val = "src/orders.zig" });
        try db.setNodeProperty(&txn, file_id, "content", .{ .span_val = file_span });

        const sym_id = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_id, "qname", .{ .string_val = "orders.api_purchaseorder_2" });
        try db.setNodeProperty(&txn, sym_id, "body", .{ .span_val = fn_span });

        const vec = try lattice.hashEmbed(allocator, "persist purchase orders WAL checkpoint", .{
            .dimensions = 128,
        });
        defer allocator.free(vec);
        try db.setNodeVectorByKeyInTxn(&txn, sym_id, "embedding", vec);

        try db.createEdge(&txn, file_id, sym_id, "DEFINES");
        try db.commitTransaction(&txn);
    }

    // 3. Hybrid Cypher combining trigram FTS (@@), HNSW distance (<=>), and lazy text()
    const qvec = try lattice.hashEmbed(allocator, "WAL checkpoint purchase orders", .{
        .dimensions = 128,
    });
    defer allocator.free(qvec);

    var params = std.StringHashMap(lattice.PropertyValue).init(allocator);
    defer params.deinit();
    try params.put("qvec", .{ .vector_val = qvec });

    var result = try db.queryWithParams(
        \\MATCH (f:File)-[:DEFINES]->(s:Symbol)
        \\WHERE s.qname @@ 'order' AND s.body @@ 'purchasing'
        \\RETURN s.qname, byte_size(s.body), s.embedding <=> $qvec AS dist, text(s.body)
        \\ORDER BY dist ASC LIMIT 5
    , &params);
    defer result.deinit();

    for (result.rows) |row| {
        std.debug.print("{s} ({d} B, dist={d:.3})\n", .{
            row.values[0].string_val,
            row.values[1].int_val,
            row.values[2].float_val,
        });
    }

    // 4. Instant Copy-on-Write sandbox fork and 3-way ACID merge
    const branch = try db.fork(allocator);
    defer branch.close();
    {
        var mut = try branch.query("MATCH (s:Symbol) SET s.reviewed = true RETURN count(s)");
        defer mut.deinit();
    }
    _ = try db.mergeFork(allocator, branch);
}
```

## Core Top-Level Exports (`@import("lattice")`)

| Type / Function | Purpose |
|---|---|
| `Database.open(allocator, path, OpenOptions)` | Open a `.ltdb` file or `lattice.MEMORY_PATH` (`":memory:"`); supports `.read_only = true` and `.encryption_key = "..."` |
| `db.beginTransaction(.read_write)` / `commitTransaction(&txn)` / `abortTransaction(&txn)` | Explicit ACID MVCC transactions (`errdefer db.abortTransaction(&txn) catch {}`) |
| `db.createNodePropertyIndex(label, prop)` | Declare an ordered B+Tree property index (`createEdgePropertyIndex` for relationships) |
| `db.createNodeFtsIndex(label, prop)` / `createNodeFtsIndexWithOptions(label, prop, FtsIndexOptions)` | Declare a BM25 full-text index (default Porter stemming + `snake_case`/`camelCase` sub-tokens; `.trigrams = true` for 3-byte code substring search) |
| `db.createNodeVectorIndex(label, prop, NodeVectorIndexConfig)` | Declare a scoped two-tier `VSQ8` + exact `f32` HNSW vector index (`.cosine`, `.euclidean`, `.dot_product`) |
| `db.createNode` / `setNodeProperty` / `batchCreateNodes` / `batchCreateEdges` | Direct in-process node/edge mutations without Cypher parsing overhead |
| `db.putBlob(&txn, bytes, is_text)` / `db.subspan(&txn, parent, off, len)` | Content-addressed BLAKE3 + LZ4 `BLOBS` storage returning 16-byte `Span` values |
| `db.readSpanRange(txn, span, off, buf)` / `db.materializeSpan(txn, alloc, span, utf8)` / `db.blobsGc()` | Streamed ranged reads, full span hydration, and online node-free chunk compaction |
| `db.query(cypher)` / `db.queryWithParams(cypher, &params)` / `db.queryDetailed(cypher)` | Execute Cypher queries (`defer result.deinit()`) or inspect structured `QueryFailure` diagnostics |
| `db.retrieveContext(allocator, ContextOptions)` | One-call hybrid GraphRAG (BM25 + HNSW + RRF + Forward-Push Personalized PageRank + token budget) |
| `db.fork(allocator)` / `branch.diffFrom(allocator, db)` / `db.mergeFork(allocator, branch)` | Microsecond Copy-on-Write in-memory sandboxes, structural `GraphDiff`, and 3-way ACID merges |
| `lattice.local_embed` / `lattice.hashEmbed` | Built-in GGUF BERT bi-encoder/cross-encoder runtime (`bge-small`, `minilm`, `ms-marco-minilm`) and offline hash embeddings |
| `lattice.snapshot_delta` | Zero-knowledge `LSM1`/`LSD1` incremental page manifests and binary delta sync |
