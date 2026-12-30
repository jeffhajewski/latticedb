//! LatticeDB Native Zig Client Example (`@import("lattice")`)
//!
//! Demonstrates zero-FFI in-process graph storage, BLAKE3-deduplicated `BLOBS` +
//! zero-copy 16-byte `Span` slices, identifier sub-tokenization + trigram code FTS,
//! deterministic 128-d HNSW vector search, Cypher traversal, and CoW `fork()`/`mergeFork()`.

const std = @import("std");
const lattice = @import("lattice");

pub fn main() !void {
    const allocator = std.heap.c_allocator;

    const db = try lattice.Database.open(allocator, lattice.MEMORY_PATH, .{
        .create = true,
    });
    defer db.close();

    // 1. Declare property, full-text (with 3-byte code trigrams), and HNSW vector indexes.
    try db.createNodePropertyIndex("File", "path");
    try db.createNodeFtsIndexWithOptions("Symbol", "qname", .{ .trigrams = true });
    try db.createNodeFtsIndex("Symbol", "body");
    try db.createNodeVectorIndex("Symbol", "embedding", .{
        .dimensions = 64,
        .metric = .cosine,
    });

    const source_file =
        \\pub fn api_purchaseorder_2(order_id: u64) !void {
        \\    // Validate and persist purchase orders through WAL checkpointing.
        \\    _ = order_id;
        \\}
        \\
        \\pub fn parseXMLPurchaseOrders2(payload: []const u8) !usize {
        \\    // Stream XML purchase order batches and verify checksums.
        \\    return payload.len;
        \\}
    ;

    // 2. Write a content-addressed blob once, slice two zero-copy 16-byte Spans, and link nodes.
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const file_span = try db.putBlob(&txn, source_file, true);
        const fn1_end = std.mem.indexOf(u8, source_file, "\n\npub fn").?;
        const fn2_start = fn1_end + 2;

        const span_fn1 = try db.subspan(&txn, file_span, 0, @intCast(fn1_end));
        const span_fn2 = try db.subspan(
            &txn,
            file_span,
            @intCast(fn2_start),
            @intCast(source_file.len - fn2_start),
        );

        const file_id = try db.createNode(&txn, &.{"File"});
        try db.setNodeProperty(&txn, file_id, "path", .{ .string_val = "src/orders.zig" });
        try db.setNodeProperty(&txn, file_id, "content", .{ .span_val = file_span });

        const sym1 = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym1, "qname", .{ .string_val = "orders.api_purchaseorder_2" });
        try db.setNodeProperty(&txn, sym1, "body", .{ .span_val = span_fn1 });
        const vec1 = try lattice.hashEmbed(allocator, "persist purchase orders WAL checkpoint", .{ .dimensions = 64 });
        defer allocator.free(vec1);
        try db.setNodeVectorByKeyInTxn(&txn, sym1, "embedding", vec1);

        const sym2 = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym2, "qname", .{ .string_val = "orders.parseXMLPurchaseOrders2" });
        try db.setNodeProperty(&txn, sym2, "body", .{ .span_val = span_fn2 });
        const vec2 = try lattice.hashEmbed(allocator, "stream XML purchase order batches", .{ .dimensions = 64 });
        defer allocator.free(vec2);
        try db.setNodeVectorByKeyInTxn(&txn, sym2, "embedding", vec2);

        try db.createEdge(&txn, file_id, sym1, "DEFINES");
        try db.createEdge(&txn, file_id, sym2, "DEFINES");
        try db.createEdge(&txn, sym2, sym1, "CALLS");

        try db.commitTransaction(&txn);
    }

    // 3. Query unseparated substrings ("order") + Porter stems ("checkpointing" -> "checkpoint")
    //    and lazily hydrate source text via `text(s.body)`.
    const query_vec = try lattice.hashEmbed(allocator, "WAL checkpoint purchase orders", .{ .dimensions = 64 });
    defer allocator.free(query_vec);

    var params = std.StringHashMap(lattice.PropertyValue).init(allocator);
    defer params.deinit();
    try params.put("qvec", .{ .vector_val = query_vec });

    var result = try db.queryWithParams(
        \\MATCH (f:File)-[:DEFINES]->(s:Symbol)
        \\WHERE s.qname @@ 'order' AND s.body @@ 'purchasing'
        \\RETURN f.path, s.qname, byte_size(s.body), s.embedding <=> $qvec AS dist, text(s.body)
        \\ORDER BY dist ASC
    , &params);
    defer result.deinit();

    std.debug.print("LatticeDB v{s} Zig client — matched {d} symbols:\n", .{
        lattice.VERSION,
        result.rowCount(),
    });
    for (result.rows) |row| {
        const path = row.values[0].string_val;
        const qname = row.values[1].string_val;
        const span_bytes = row.values[2].int_val;
        const dist = row.values[3].float_val;
        const first_line_end = std.mem.indexOfScalar(u8, row.values[4].string_val, '\n') orelse row.values[4].string_val.len;
        std.debug.print("  - {s} ({s}, {d} B, cosine dist={d:.3}): {s}\n", .{
            qname,
            path,
            span_bytes,
            dist,
            row.values[4].string_val[0..first_line_end],
        });
    }

    // 4. Instant Copy-on-Write sandbox fork, mutation, structural diff, and merge.
    const branch = try db.fork(allocator);
    defer branch.close();
    {
        var res = try branch.query("MATCH (s:Symbol) SET s.reviewed = true RETURN count(s)");
        defer res.deinit();
    }
    const merged = try db.mergeFork(allocator, branch);
    std.debug.print("Merged CoW fork: {d} nodes modified.\n", .{merged.nodes_modified});
}
