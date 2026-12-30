# LatticeDB Native Zig 0.16+ Package Reference (`@import("lattice")`)

- **Install (`build.zig.zon`, Zig 0.16.0+):**
  ```bash
  zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz
  ```
- **Wire into `build.zig`:**
  ```zig
  const lattice_dep = b.dependency("lattice", .{ .target = target, .optimize = optimize });
  exe.root_module.addImport("lattice", lattice_dep.module("lattice"));
  ```
- **Gotchas:**
  1. Import `@import("lattice")` directly — do **not** go through `@cImport(@cInclude("lattice.h"))` from Zig.
  2. Always `defer db.close()` on opened/forked databases and `defer result.deinit()` on `QueryResult` / `QueryDetailedResult` / `ContextResult`.
  3. `lattice.hashEmbed(allocator, text, .{ .dimensions = 128 })` takes 3 arguments (`HashEmbedConfig` struct), and `db.setNodeVectorByKeyInTxn(&txn, node_id, "embedding", vec)` writes vectors to scoped `(Label, property)` HNSW indexes.

## Core API Contract

| Task | Exact Zig Call | Notes |
|---|---|---|
| Open file / memory | `const db = try lattice.Database.open(alloc, "app.ltdb", .{ .create = true }); defer db.close();` | Use `lattice.MEMORY_PATH` (`":memory:"`) for RAM; `.read_only = true` for WAL snapshot readers; `.encryption_key = "..."` for XChaCha20-Poly1305 vaults |
| Declare indexes | `try db.createNodePropertyIndex("File", "path");`<br>`try db.createNodeFtsIndex("Note", "body");`<br>`try db.createNodeFtsIndexWithOptions("Symbol", "qname", .{ .trigrams = true });`<br>`try db.createNodeVectorIndex("Symbol", "embedding", .{ .dimensions = 384, .metric = .cosine });` | FTS enables Porter stemming + `snake_case`/`camelCase` sub-tokens by default; `.trigrams = true` adds 3-byte code substring postings |
| Write transaction | `var txn = try db.beginTransaction(.read_write); errdefer db.abortTransaction(&txn) catch {}; ... try db.commitTransaction(&txn);` | Atomic MVCC write overlay with WAL redo durability |
| Spans & BLOBS | `const full = try db.putBlob(&txn, src, true);`<br>`const fn_span = try db.subspan(&txn, full, off, len);`<br>`try db.setNodeProperty(&txn, id, "body", .{ .span_val = fn_span });` | Content-addressed BLAKE3 + 32 KiB LZ4 chunks; `try db.blobsGc()` compacts fragmented chunks without rewriting nodes |
| Cypher query | `var res = try db.queryWithParams(cypher, &params); defer res.deinit();` | `params` is `std.StringHashMap(lattice.PropertyValue)`; rows in `res.rows` (`row.values[i]`) |
| GraphRAG context | `var ctx = try db.retrieveContext(alloc, .{ .query = "...", .use_local_embed = true, .max_hops = 2, .max_tokens = 1500 }); defer ctx.deinit();` | Fuses BM25 + HNSW + RRF + Forward-Push Local PPR |
| CoW fork & merge | `const branch = try db.fork(alloc); defer branch.close();`<br>`const stats = try db.mergeFork(alloc, branch);` | Zero-copy Copy-on-Write page overlay (`stats.nodes_modified`) |

## Canonical End-to-End Recipe

```zig
const std = @import("std");
const lattice = @import("lattice");

pub fn main() !void {
    const allocator = std.heap.c_allocator;
    const db = try lattice.Database.open(allocator, lattice.MEMORY_PATH, .{ .create = true });
    defer db.close();

    try db.createNodeFtsIndexWithOptions("Symbol", "qname", .{ .trigrams = true });
    try db.createNodeFtsIndex("Symbol", "body");
    try db.createNodeVectorIndex("Symbol", "embedding", .{ .dimensions = 64, .metric = .cosine });

    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const blob_span = try db.putBlob(&txn, "pub fn api_purchaseorder_2() void {} // persist purchase orders", true);
        const sym = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym, "qname", .{ .string_val = "orders.api_purchaseorder_2" });
        try db.setNodeProperty(&txn, sym, "body", .{ .span_val = blob_span });

        const vec = try lattice.hashEmbed(allocator, "persist purchase orders", .{ .dimensions = 64 });
        defer allocator.free(vec);
        try db.setNodeVectorByKeyInTxn(&txn, sym, "embedding", vec);
        try db.commitTransaction(&txn);
    }

    var res = try db.query(
        "MATCH (s:Symbol) WHERE s.qname @@ 'order' AND s.body @@ 'purchasing' RETURN s.qname, text(s.body)",
    );
    defer res.deinit();
    for (res.rows) |row| {
        std.debug.print("{s}: {s}\n", .{ row.values[0].string_val, row.values[1].string_val });
    }
}
```
