//! Integration tests for Engine Observability, Histograms, Slow-Query Flight Recorder,
//! Stream Consumer Lag, and Prometheus/JSON Exporters.

const std = @import("std");
const lattice = @import("lattice");
const Database = lattice.storage.database.Database;
const PprSeed = lattice.graph.context.PprSeed;

test "observability tracks queries histograms slow-query flight recorder consumer lag and prometheus export" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_metrics_integration.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = true,
            .enable_fts = true,
            .enable_vector = true,
            .vector_dimensions = 4,
        },
    });
    defer db.close();

    // Capture all queries in the flight recorder (threshold = 0 us)
    db.setSlowQueryThresholdUs(0);
    try std.testing.expectEqual(@as(u64, 0), db.getSlowQueryThresholdUs());

    // 1. Write & read Cypher queries + FTS + Vector + PPR + retrieveContext
    try db.createNodeFtsIndex("Doc", "body");

    {
        var res = try db.query("CREATE (a:Doc {title: 'Observability', body: 'lock free histograms and prometheus metrics'})-[:LINKS_TO]->(b:Doc {title: 'GraphRAG', body: 'personalized pagerank context retrieval'}) RETURN id(a), id(b)");
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 1), res.rows.len);
    }

    const n1: u64 = 1;
    try db.setNodeVector(n1, &[_]f32{ 1.0, 0.0, 0.0, 0.0 });

    {
        const vhits = try db.vectorSearch(&[_]f32{ 1.0, 0.0, 0.0, 0.0 }, 5, null);
        defer db.freeVectorSearchResults(vhits);
        try std.testing.expectEqual(@as(usize, 1), vhits.len);
    }

    {
        const fhits = try db.ftsSearchIndex(.node, "Doc", "body", "prometheus", 5);
        defer db.freeFtsSearchResults(fhits);
        try std.testing.expectEqual(@as(usize, 1), fhits.len);
    }

    {
        const ranked = try db.personalizedPageRank(allocator, &[_]PprSeed{.{ .node_id = n1 }}, .{});
        defer allocator.free(ranked);
        try std.testing.expect(ranked.len >= 1);
    }

    {
        var ctx = try db.retrieveContext(allocator, .{ .query_text = "prometheus" });
        defer ctx.deinit();
        try std.testing.expect(ctx.nodes.len >= 1);
    }

    // 2. Register a changefeed consumer offset behind head to verify lag computation
    const cf = try db.changefeedStatus();
    try std.testing.expect(cf.last_sequence >= 2);
    {
        var txn = try db.beginTransaction(.read_write);
        try db.setStreamOffset(&txn, "__lattice_changes", "auto_embed:Doc.body->embedding", 1);
        try db.commitTransaction(&txn);
    }

    // 3. Fork once to verify fork counter
    {
        var forked = try db.fork(allocator);
        defer forked.close();
    }

    // 4. Checkpoint once to verify checkpoint metrics
    _ = try db.checkpoint(.full);

    // 5. Execute a read query twice to hit query AST cache + one invalid query to count failures
    {
        var r1 = try db.query("MATCH (d:Doc) RETURN d.title");
        r1.deinit();
        var r2 = try db.query("MATCH (d:Doc) RETURN d.title");
        r2.deinit();
    }
    try std.testing.expectError(lattice.storage.database.QueryError.ParseError, db.query("MATCH (broken"));

    // 6. Validate Prometheus export
    const prom = try db.formatMetricsPrometheus(allocator);
    defer allocator.free(prom);

    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_graph_nodes 2\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_graph_edges 1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_queries_total{type=\"write\"} 1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_queries_failed_total 1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_forks_total 1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_stream_consumer_lag{stream=\"__lattice_changes\",consumer=\"auto_embed:Doc.body->embedding\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_query_duration_seconds_count 4\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_vector_search_duration_seconds_count ") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_fts_search_duration_seconds_count ") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_ppr_duration_seconds_count ") != null);
    try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_context_retrieval_duration_seconds_count 1\n") != null);

    // 7. Validate JSON export parses cleanly via std.json and carries slow_queries + consumer lag
    const json_bytes = try db.formatMetricsJson(allocator);
    defer allocator.free(json_bytes);

    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();

    const root = parsed.value.object;
    try std.testing.expectEqual(@as(i64, 2), root.get("graph").?.object.get("nodes").?.integer);
    try std.testing.expectEqual(@as(i64, 1), root.get("graph").?.object.get("edges").?.integer);
    try std.testing.expect(root.get("buffer_pool").?.object.get("hits_total").?.integer > 0);
    try std.testing.expectEqual(@as(i64, 4), root.get("queries").?.object.get("total").?.integer);
    try std.testing.expectEqual(@as(i64, 1), root.get("queries").?.object.get("failed_total").?.integer);

    const consumers = root.get("streams").?.object.get("consumers").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), consumers.len);
    try std.testing.expectEqualStrings("__lattice_changes", consumers[0].object.get("stream").?.string);
    try std.testing.expect(consumers[0].object.get("lag").?.integer >= 1);

    const slow_arr = root.get("slow_queries").?.array.items;
    try std.testing.expectEqual(@as(usize, 4), slow_arr.len);
    try std.testing.expect(slow_arr[0].object.get("failed").?.bool);

    // 8. Reset metrics zeroes counters and slow queries while keeping live graph gauges
    db.resetMetrics();
    const reset_json = try db.formatMetricsJson(allocator);
    defer allocator.free(reset_json);
    var reset_parsed = try std.json.parseFromSlice(std.json.Value, allocator, reset_json, .{});
    defer reset_parsed.deinit();
    try std.testing.expectEqual(@as(i64, 2), reset_parsed.value.object.get("graph").?.object.get("nodes").?.integer);
    try std.testing.expectEqual(@as(i64, 0), reset_parsed.value.object.get("queries").?.object.get("total").?.integer);
    try std.testing.expectEqual(@as(usize, 0), reset_parsed.value.object.get("slow_queries").?.array.items.len);
}
