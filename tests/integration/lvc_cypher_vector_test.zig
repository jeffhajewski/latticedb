//! Cypher statements that write `n.embedding`, which reads a node's vector.
//!
//! Until 0.18.0 every write to `embedding` went to an ordinary property of
//! that name, which the vector shadows on read: on a node with a vector,
//! `REMOVE n.embedding` and `SET n.embedding = null` succeeded and appeared to
//! do nothing.

const std = @import("std");
const lattice = @import("lattice");

const Database = lattice.storage.database.Database;
const NodeId = lattice.core.types.NodeId;
const ResultValue = lattice.storage.database.ResultValue;

const dims = 2;

fn cleanup(path: []const u8) void {
    const cwd = @import("compat").fs.cwd();
    var buf: [256]u8 = undefined;
    cwd.deleteFile(path) catch {};
    cwd.deleteFile(std.fmt.bufPrint(&buf, "{s}-wal", .{path}) catch return) catch {};
    cwd.deleteFile(std.fmt.bufPrint(&buf, "{s}-journal", .{path}) catch return) catch {};
}

fn openDb(path: []const u8, create: bool, vectors: bool) !*Database {
    return Database.open(std.testing.allocator, path, .{ .create = create, .config = .{
        .enable_fts = false,
        .enable_vector = vectors,
        .vector_dimensions = dims,
        .vector_metric = .euclidean,
    } });
}

fn run(db: *Database, cypher: []const u8) !void {
    var result = try db.query(cypher);
    result.deinit();
}

fn runInTxn(db: *Database, txn: *lattice.transaction.manager.Transaction, cypher: []const u8) !void {
    var result = try db.queryInTxn(txn, cypher);
    result.deinit();
}

/// The kind of value `MATCH (n) WHERE id(n) = <node> RETURN n.embedding`
/// returns.
fn readEmbedding(db: *Database, node: NodeId) !std.meta.Tag(ResultValue) {
    var buf: [128]u8 = undefined;
    const cypher = try std.fmt.bufPrint(&buf, "MATCH (n) WHERE id(n) = {d} RETURN n.embedding", .{node});
    var result = try db.query(cypher);
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), result.rowCount());
    return result.rows[0].values[0];
}

fn hasVector(db: *Database, txn: ?*lattice.transaction.manager.Transaction, node: NodeId) !bool {
    const vector = (try db.getNodeVectorInTxn(txn, node)) orelse return false;
    db.allocator.free(vector);
    return true;
}

fn searchFinds(db: *Database, node: NodeId) !bool {
    const results = try db.vectorSearch(&[_]f32{ 1, 0 }, 10, 64);
    defer db.freeVectorSearchResults(results);
    for (results) |result| {
        if (result.node_id == node) return true;
    }
    return false;
}

fn addNodeWithVector(db: *Database, label: []const u8, vector: []const f32) !NodeId {
    var txn = try db.beginTransaction(.read_write);
    const node = try db.createNode(&txn, &.{label});
    try db.setNodeVectorInTxn(&txn, node, vector);
    try db.commitTransaction(&txn);
    return node;
}

test "lvc: REMOVE n.embedding and SET n.embedding = null remove the vector" {
    const path = "/tmp/lvc_cypher_vector_remove.ltdb";
    cleanup(path);
    defer cleanup(path);

    var removed: NodeId = undefined;
    var nulled: NodeId = undefined;
    var kept: NodeId = undefined;
    {
        var db = try openDb(path, true, true);
        defer db.close();
        removed = try addNodeWithVector(db, "A", &.{ 1, 0 });
        nulled = try addNodeWithVector(db, "B", &.{ 0.9, 0.1 });
        kept = try addNodeWithVector(db, "C", &.{ 0, 1 });

        try run(db, "MATCH (n:A) REMOVE n.embedding");
        try run(db, "MATCH (n:B) SET n.embedding = null");

        for ([_]NodeId{ removed, nulled }) |node| {
            try std.testing.expect((try readEmbedding(db, node)) == .null_val);
            try std.testing.expect(!try hasVector(db, null, node));
            try std.testing.expect(!try searchFinds(db, node));
            try std.testing.expect(try db.nodeExists(node));
        }
        try std.testing.expect(try searchFinds(db, kept));

        // Removing it again is not an error and changes nothing.
        try run(db, "MATCH (n:A) REMOVE n.embedding");
        try std.testing.expect(try searchFinds(db, kept));
    }

    var db = try openDb(path, false, true);
    defer db.close();
    try std.testing.expect(!try hasVector(db, null, removed));
    try std.testing.expect(!try hasVector(db, null, nulled));
    try std.testing.expect(try hasVector(db, null, kept));
}

test "lvc: REMOVE n.embedding in a transaction is visible to it before commit" {
    const path = "/tmp/lvc_cypher_vector_remove_txn.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(path, true, true);
    defer db.close();
    const node = try addNodeWithVector(db, "A", &.{ 1, 0 });

    var txn = try db.beginTransaction(.read_write);
    try runInTxn(db, &txn, "MATCH (n:A) REMOVE n.embedding");
    try std.testing.expect(!try hasVector(db, &txn, node));
    try std.testing.expect(try hasVector(db, null, node));
    try db.commitTransaction(&txn);
    try std.testing.expect(!try hasVector(db, null, node));
    try std.testing.expect(!try searchFinds(db, node));
}

test "lvc: REMOVE n.embedding also removes an ordinary property of that name" {
    const path = "/tmp/lvc_cypher_vector_remove_property.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(path, true, true);
    defer db.close();
    var txn = try db.beginTransaction(.read_write);
    const node = try db.createNode(&txn, &.{"A"});
    var items = [_]lattice.core.types.PropertyValue{ .{ .int_val = 1 }, .{ .int_val = 2 } };
    try db.setNodeProperty(&txn, node, "embedding", .{ .list_val = &items });
    try db.commitTransaction(&txn);
    // A node with no vector reads the property back...
    try std.testing.expect((try readEmbedding(db, node)) == .list_val);

    try run(db, "MATCH (n:A) REMOVE n.embedding");
    // ...until it is removed.
    try std.testing.expect((try readEmbedding(db, node)) == .null_val);
    try std.testing.expect((try db.getNodePropertyInTxn(null, node, "embedding")) == null);
}

test "lvc: without a vector index REMOVE n.embedding removes the property only" {
    const path = "/tmp/lvc_cypher_vector_remove_noindex.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(path, true, false);
    defer db.close();
    try run(db, "CREATE (:A {embedding: [1, 2], name: 'a'})");
    var result = try db.query("MATCH (n:A) RETURN n.embedding");
    try std.testing.expect(result.rows[0].values[0] == .list_val);
    result.deinit();
    try run(db, "MATCH (n:A) REMOVE n.embedding");
    result = try db.query("MATCH (n:A) RETURN n.embedding, n.name");
    defer result.deinit();
    try std.testing.expect(result.rows[0].values[0] == .null_val);
    try std.testing.expectEqualStrings("a", result.rows[0].values[1].string_val);
}

// ============================================================================
// Writing the vector from Cypher
// ============================================================================

fn vectorOf(db: *Database, txn: ?*lattice.transaction.manager.Transaction, node: NodeId) ![]f32 {
    return (try db.getNodeVectorInTxn(txn, node)) orelse error.VectorMissing;
}

fn expectVector(db: *Database, txn: ?*lattice.transaction.manager.Transaction, node: NodeId, expected: []const f32) !void {
    const vector = try vectorOf(db, txn, node);
    defer db.allocator.free(vector);
    try std.testing.expectEqualSlices(f32, expected, vector);
}

fn countNodes(db: *Database, cypher: []const u8) !i64 {
    var result = try db.query(cypher);
    defer result.deinit();
    return result.rows[0].values[0].int_val;
}

test "lvc: SET n.embedding = <list> sets the node's vector" {
    const path = "/tmp/lvc_cypher_vector_set.ltdb";
    cleanup(path);
    defer cleanup(path);

    var node: NodeId = undefined;
    {
        var db = try openDb(path, true, true);
        defer db.close();
        var txn = try db.beginTransaction(.read_write);
        node = try db.createNode(&txn, &.{"A"});
        // An ordinary property of the same name, from before vectors were set
        // from Cypher, goes too: it must not come back when the vector does.
        var items = [_]lattice.core.types.PropertyValue{ .{ .int_val = 7 }, .{ .int_val = 7 } };
        try db.setNodeProperty(&txn, node, "embedding", .{ .list_val = &items });
        try db.commitTransaction(&txn);

        txn = try db.beginTransaction(.read_write);
        try runInTxn(db, &txn, "MATCH (n:A) SET n.embedding = [1, 0]");
        try expectVector(db, &txn, node, &.{ 1, 0 });
        try std.testing.expect(!try hasVector(db, null, node));
        try db.commitTransaction(&txn);

        try expectVector(db, null, node, &.{ 1, 0 });
        try std.testing.expect(try searchFinds(db, node));
        try std.testing.expect((try db.getNodePropertyInTxn(null, node, "embedding")) == null);

        // Replaced, with floats this time.
        try run(db, "MATCH (n:A) SET n.embedding = [0.5, 0.25]");
        try expectVector(db, null, node, &.{ 0.5, 0.25 });
    }

    var db = try openDb(path, false, true);
    defer db.close();
    try expectVector(db, null, node, &.{ 0.5, 0.25 });
    try run(db, "MATCH (n:A) REMOVE n.embedding");
    try std.testing.expect((try readEmbedding(db, node)) == .null_val);
}

test "lvc: SET n.embedding = $vector takes a vector parameter" {
    const path = "/tmp/lvc_cypher_vector_set_param.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(path, true, true);
    defer db.close();
    try run(db, "CREATE (:A)");
    var params = std.StringHashMap(lattice.core.types.PropertyValue).init(std.testing.allocator);
    defer params.deinit();
    const vector = [_]f32{ 0, 2 };
    try params.put("v", .{ .vector_val = &vector });
    var result = try db.queryWithParams("MATCH (n:A) SET n.embedding = $v RETURN id(n)", &params);
    defer result.deinit();
    try expectVector(db, null, @intCast(result.rows[0].values[0].int_val), &vector);
}

test "lvc: CREATE, MERGE and SET += write the vector from a property map" {
    const path = "/tmp/lvc_cypher_vector_maps.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(path, true, true);
    defer db.close();

    var result = try db.query("CREATE (n:Doc {name: 'a', embedding: [1, 0]}) RETURN id(n)");
    const created: NodeId = @intCast(result.rows[0].values[0].int_val);
    result.deinit();
    try expectVector(db, null, created, &.{ 1, 0 });
    try std.testing.expect(try searchFinds(db, created));
    var name = (try db.getNodePropertyInTxn(null, created, "name")).?;
    name.deinit(db.allocator);
    try std.testing.expect((try db.getNodePropertyInTxn(null, created, "embedding")) == null);

    try run(db, "MATCH (n:Doc) SET n += {embedding: [0, 1], name: 'b'}");
    try expectVector(db, null, created, &.{ 0, 1 });
    try run(db, "MATCH (n:Doc) SET n += {embedding: null}");
    try std.testing.expect(!try hasVector(db, null, created));
    try std.testing.expect((try db.getNodePropertyInTxn(null, created, "embedding")) == null);

    // MERGE creates with the vector, then matches on it.
    try run(db, "MERGE (n:Item {sku: 1, embedding: [3, 4]})");
    try run(db, "MERGE (n:Item {sku: 1, embedding: [3, 4]})");
    try std.testing.expectEqual(@as(i64, 1), try countNodes(db, "MATCH (n:Item) RETURN count(n)"));
    // A different vector is a different node.
    try run(db, "MERGE (n:Item {sku: 1, embedding: [4, 3]})");
    try std.testing.expectEqual(@as(i64, 2), try countNodes(db, "MATCH (n:Item) RETURN count(n)"));

    // ON CREATE SET and ON MATCH SET write it too.
    result = try db.query("MERGE (n:Tag {name: 't'}) ON CREATE SET n.embedding = [1, 1] RETURN id(n)");
    const tag: NodeId = @intCast(result.rows[0].values[0].int_val);
    result.deinit();
    try expectVector(db, null, tag, &.{ 1, 1 });
    try run(db, "MERGE (n:Tag {name: 't'}) ON MATCH SET n.embedding = [2, 2]");
    try expectVector(db, null, tag, &.{ 2, 2 });
}

test "lvc: MERGE on a vector matches the stored, normalised copy" {
    const path = "/tmp/lvc_cypher_vector_merge_cosine.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try Database.open(std.testing.allocator, path, .{ .create = true, .config = .{
        .enable_fts = false,
        .enable_vector = true,
        .vector_dimensions = dims,
    } });
    defer db.close();
    // Within one transaction the pending vector compares as written...
    var txn = try db.beginTransaction(.read_write);
    try runInTxn(db, &txn, "MERGE (:Item {embedding: [3, 4]})");
    try runInTxn(db, &txn, "MERGE (:Item {embedding: [3, 4]})");
    try db.commitTransaction(&txn);
    // ...and once committed, as the index stores it: (0.6, 0.8).
    try run(db, "MERGE (:Item {embedding: [3, 4]})");
    try std.testing.expectEqual(@as(i64, 1), try countNodes(db, "MATCH (n:Item) RETURN count(n)"));
}

test "lvc: a value that is not a vector fails the statement and writes nothing" {
    const path = "/tmp/lvc_cypher_vector_invalid.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(path, true, true);
    defer db.close();
    const node = try addNodeWithVector(db, "A", &.{ 1, 0 });
    try run(db, "MATCH (n:A) SET n.name = 'kept'");

    const bad = [_][]const u8{
        "MATCH (n:A) SET n.embedding = [1, 0, 0]",
        "MATCH (n:A) SET n.embedding = []",
        "MATCH (n:A) SET n.embedding = [1, 'x']",
        "MATCH (n:A) SET n.embedding = 'text'",
        "MATCH (n:A) SET n.embedding = [1e300, 0]",
        "MATCH (n:A) SET n += {embedding: [1]}",
        "MATCH (n:A) SET n = {embedding: true}",
        "MATCH (n:A) SET n.embedding = $nan",
    };
    var params = std.StringHashMap(lattice.core.types.PropertyValue).init(std.testing.allocator);
    defer params.deinit();
    const nan_vector = [_]f32{ std.math.nan(f32), 0 };
    try params.put("nan", .{ .vector_val = &nan_vector });
    for (bad) |cypher| {
        if (db.queryWithParams(cypher, &params)) |result| {
            var r = result;
            r.deinit();
            std.debug.print("accepted: {s}\n", .{cypher});
            return error.TestUnexpectedResult;
        } else |_| {}
        try expectVector(db, null, node, &.{ 1, 0 });
        var name = (try db.getNodePropertyInTxn(null, node, "name")) orelse return error.PropertyMissing;
        name.deinit(db.allocator);
    }

    // A CREATE whose vector is refused creates no node.
    try std.testing.expect(std.meta.isError(db.query("CREATE (:B {embedding: [1, 2, 3]})")));
    try std.testing.expectEqual(@as(i64, 0), try countNodes(db, "MATCH (n:B) RETURN count(n)"));
}

test "lvc: without a vector index SET n.embedding is an ordinary property" {
    const path = "/tmp/lvc_cypher_vector_set_noindex.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(path, true, false);
    defer db.close();
    try run(db, "CREATE (:A)");
    try run(db, "MATCH (n:A) SET n.embedding = [1, 2, 3]");
    try run(db, "MATCH (n:A) SET n += {embedding: 'text'}");
    var result = try db.query("MATCH (n:A) RETURN n.embedding");
    defer result.deinit();
    try std.testing.expectEqualStrings("text", result.rows[0].values[0].string_val);
}

test "lvc: without a vector index a <=> WHERE search says so, and <=> elsewhere still measures" {
    // Up to 0.18.0 the search form failed with "Plan error: could not create
    // execution plan", which does not say what is missing.
    const path = "/tmp/lvc_cypher_vector_search_noindex.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(path, true, false);
    defer db.close();
    try run(db, "CREATE (:D {name: 'near', embedding: [1.0, 0.1]}), (:D {name: 'far', embedding: [0.0, 1.0]}), (:D {name: 'none'})");

    for ([_][]const u8{
        "MATCH (n:D) WHERE n.embedding <=> [1.0, 0.0] < 0.5 RETURN n.name",
        "MATCH (n:D) WHERE n.embedding <=> [1.0, 0.0] RETURN n.name LIMIT 1",
    }) |cypher| {
        var detailed = try db.queryDetailed(cypher);
        defer detailed.deinit();
        switch (detailed) {
            .success => return error.TestUnexpectedResult,
            .failure => |f| {
                try std.testing.expectEqual(lattice.storage.database.QueryFailureStage.plan, f.stage);
                try std.testing.expect(std.mem.indexOf(u8, f.message, "created without a vector index") != null);
                try std.testing.expectEqualStrings("MissingVectorIndex", f.code.?);
            },
        }
    }

    // `<=>` as an expression measures the ordinary `embedding` property row by
    // row, with cosine, as it did before: in a combined WHERE and in ORDER BY,
    // where a node without the property has a null distance and sorts last.
    var filtered = try db.query("MATCH (n:D) WHERE n.name <> 'x' AND n.embedding <=> [1.0, 0.0] < 0.5 RETURN n.name");
    defer filtered.deinit();
    try std.testing.expectEqual(@as(usize, 1), filtered.rowCount());
    try std.testing.expectEqualStrings("near", filtered.rows[0].values[0].string_val);
    var ordered = try db.query("MATCH (n:D) RETURN n.name ORDER BY n.embedding <=> [1.0, 0.0] LIMIT 3");
    defer ordered.deinit();
    try std.testing.expectEqual(@as(usize, 3), ordered.rowCount());
    for ([_][]const u8{ "near", "far", "none" }, ordered.rows) |want, row| {
        try std.testing.expectEqualStrings(want, row.values[0].string_val);
    }
}

test "lvc: conjunctive hybrid WHERE runs HNSW and FTS together and preserves distance and score()" {
    const path = "/tmp/lvc_cypher_hybrid_conjunctive.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try Database.open(std.testing.allocator, path, .{ .create = true, .config = .{
        .enable_fts = true,
        .enable_vector = true,
        .vector_dimensions = dims,
        .vector_metric = .cosine,
    } });
    defer db.close();

    try db.createNodeFtsIndex("Doc", "title");
    try db.createNodeFtsIndex("Doc", "content");
    try db.createNodePropertyIndex("Doc", "year");

    var author_keep: NodeId = undefined;
    {
        var result = try db.query(
            "CREATE (a1:Author {name: 'Ada'})-[:WROTE]->(d1:Doc {title: 'Graph RAG', content: 'neural networks and retrieval', year: 2025, embedding: [1.0, 0.0]}), " ++
                "(c1:Chunk {cid: 1, embedding: [0.98, 0.2]})-[:PART_OF]->(d1), " ++
                "(c2:Chunk {cid: 2, embedding: [0.0, 1.0]})-[:PART_OF]->(d1), " ++
                "(a2:Author {name: 'Bob'})-[:WROTE]->(d2:Doc {title: 'Baking Bread', content: 'sourdough starter recipe', year: 2025, embedding: [1.0, 0.0]}), " ++
                "(c3:Chunk {cid: 3, embedding: [1.0, 0.0]})-[:PART_OF]->(d2), " ++
                "(d3:Doc {title: 'Neural History', content: 'early perceptrons', year: 2019, embedding: [0.95, 0.31225]}) " ++
                "RETURN id(a1)",
        );
        defer result.deinit();
        author_keep = @intCast(result.rows[0].values[0].int_val);
    }

    var params = std.StringHashMap(lattice.core.types.PropertyValue).init(std.testing.allocator);
    defer params.deinit();
    const qvec = [_]f32{ 1.0, 0.0 };
    try params.put("q", .{ .vector_val = &qvec });
    try params.put("aid", .{ .int_val = @intCast(author_keep) });

    // Multi-hop hybrid RAG: vector threshold on Chunk AND FTS match on Doc
    // preserves both cached vector distance and BM25 score(doc).
    {
        var res = try db.queryWithParams(
            "MATCH (c:Chunk)-[:PART_OF]->(d:Doc) " ++
                "WHERE c.embedding <=> $q < 0.2 AND d.content @@ 'neural' " ++
                "RETURN c.cid, d.title, c.embedding <=> $q AS dist, score(d) AS bm25",
            &params,
        );
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 1), res.rowCount());
        try std.testing.expectEqual(@as(i64, 1), res.rows[0].values[0].int_val);
        try std.testing.expectEqualStrings("Graph RAG", res.rows[0].values[1].string_val);
        try std.testing.expect(res.rows[0].values[2].float_val < 0.2);
        try std.testing.expect(res.rows[0].values[3].float_val > 0.0);
    }

    // Single-node hybrid query with flipped threshold `0.2 > (d.embedding <=> $q)`,
    // FTS OR-disjunction, and indexed property range `d.year >= 2024`.
    {
        var res = try db.queryWithParams(
            "MATCH (d:Doc) " ++
                "WHERE 0.2 > (d.embedding <=> $q) AND (d.title @@ 'neural' OR d.content @@ 'neural') AND d.year >= 2024 " ++
                "RETURN d.title, d.embedding <=> $q AS dist, score(d) AS bm25",
            &params,
        );
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 1), res.rowCount());
        try std.testing.expectEqualStrings("Graph RAG", res.rows[0].values[0].string_val);
        try std.testing.expectApproxEqAbs(@as(f64, 0.0), res.rows[0].values[1].float_val, 1e-5);
        try std.testing.expect(res.rows[0].values[2].float_val > 0.0);
    }

    // NodeIdSeek on non-search variable `a` is preserved alongside FTS search on `d`.
    {
        var res = try db.queryWithParams(
            "MATCH (a:Author)-[:WROTE]->(d:Doc) " ++
                "WHERE id(a) = $aid AND d.content @@ 'neural' " ++
                "RETURN d.title, score(d) AS bm25",
            &params,
        );
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 1), res.rowCount());
        try std.testing.expectEqualStrings("Graph RAG", res.rows[0].values[0].string_val);
        try std.testing.expect(res.rows[0].values[1].float_val > 0.0);
    }
}

fn inspectPlan(db: *Database, cypher: []const u8) !struct {
    anchor: usize,
    vector_pushed_downs: u32,
    scan: lattice.query.planner.QueryPlanner.ScanKind,
} {
    const allocator = std.testing.allocator;
    var p = lattice.query.parser.Parser.init(allocator, cypher);
    defer p.deinit();
    const parsed = p.parse();
    const query = parsed.query orelse return error.ParseFailed;

    var sem = lattice.query.semantic.SemanticAnalyzer.init(allocator);
    defer sem.deinit();
    const analysis = sem.analyze(query);
    if (!analysis.success) return error.SemanticFailed;

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var planner = lattice.query.planner.QueryPlanner.init(arena.allocator(), .{
        .node_tree = &db.node_tree,
        .label_index = &db.label_index,
        .edge_store = &db.edge_store,
        .symbol_table = &db.symbol_table,
        .hnsw_index = if (db.hnsw_index) |*hnsw| hnsw else null,
        .fts_index = if (db.fts_index) |*fts| fts else null,
        .database = db,
    });
    defer planner.deinit();
    _ = try planner.plan(query, &analysis);
    return .{
        .anchor = planner.last_anchor_index,
        .vector_pushed_downs = planner.vector_pushed_downs,
        .scan = planner.last_scan_kind,
    };
}

test "lvc: cost-based anchor selection, bidirectional traversal, and pushed-down vector search" {
    const path = "/tmp/lvc_cypher_anchor_pushdown.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try Database.open(std.testing.allocator, path, .{ .create = true, .config = .{
        .enable_fts = true,
        .enable_vector = true,
        .vector_dimensions = dims,
        .vector_metric = .cosine,
    } });
    defer db.close();

    try db.createNodeFtsIndex("Doc", "content");
    try db.createNodePropertyIndex("Goal", "code");

    // Populate 60 Chunks, 2 Docs, 2 Authors, plus a variable-length Step -> Goal chain.
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const ada = try db.createNode(&txn, &.{"Author"});
        try db.setNodeProperty(&txn, ada, "name", .{ .string_val = "Ada" });
        const d1 = try db.createNode(&txn, &.{"Doc"});
        try db.setNodeProperty(&txn, d1, "title", .{ .string_val = "Vector Opt" });
        try db.setNodeProperty(&txn, d1, "content", .{ .string_val = "cost based hybrid optimizer" });
        try db.createEdge(&txn, ada, d1, "WROTE");

        const bob = try db.createNode(&txn, &.{"Author"});
        try db.setNodeProperty(&txn, bob, "name", .{ .string_val = "Bob" });
        const d2 = try db.createNode(&txn, &.{"Doc"});
        try db.setNodeProperty(&txn, d2, "title", .{ .string_val = "Other" });
        try db.setNodeProperty(&txn, d2, "content", .{ .string_val = "unrelated topic" });
        try db.createEdge(&txn, bob, d2, "WROTE");

        for (0..60) |i| {
            const labels: []const []const u8 = if (i == 7) &.{ "Chunk", "Pinned" } else &.{"Chunk"};
            const c = try db.createNode(&txn, labels);
            try db.setNodeProperty(&txn, c, "cid", .{ .int_val = @intCast(i) });
            const vec = if (i == 7) [_]f32{ 1.0, 0.0 } else [_]f32{ 0.0, 1.0 };
            try db.setNodeVectorInTxn(&txn, c, &vec);
            try db.createEdge(&txn, c, if (i % 2 == 0) d2 else d1, "PART_OF");
        }

        const s1 = try db.createNode(&txn, &.{"Step"});
        try db.setNodeProperty(&txn, s1, "code", .{ .string_val = "S1" });
        const s2 = try db.createNode(&txn, &.{"Step"});
        try db.setNodeProperty(&txn, s2, "code", .{ .string_val = "S2" });
        const g1 = try db.createNode(&txn, &.{ "Step", "Goal" });
        try db.setNodeProperty(&txn, g1, "code", .{ .string_val = "G1" });

        const e1 = try db.createEdgeAndGetId(&txn, s1, s2, "NEXT");
        try db.setEdgePropertyById(&txn, e1, "seq", .{ .int_val = 10 });
        const e2 = try db.createEdgeAndGetId(&txn, s2, g1, "NEXT");
        try db.setEdgePropertyById(&txn, e2, "seq", .{ .int_val = 20 });

        try db.commitTransaction(&txn);
    }

    // 1. Thresholded vector search on `c` is pushed below Expand onto `c:Chunk`.
    {
        const q = "MATCH (c:Chunk)-[:PART_OF]->(d:Doc) WHERE c.embedding <=> $q < 0.2 RETURN c.cid, d.title, c.embedding <=> $q";
        const facts = try inspectPlan(db, q);
        try std.testing.expectEqual(@as(usize, 0), facts.anchor);
        try std.testing.expectEqual(@as(u32, 1), facts.vector_pushed_downs);

        var params = std.StringHashMap(lattice.core.types.PropertyValue).init(std.testing.allocator);
        defer params.deinit();
        const qvec = [_]f32{ 1.0, 0.0 };
        try params.put("q", .{ .vector_val = &qvec });

        var res = try db.queryWithParams(q, &params);
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 1), res.rowCount());
        try std.testing.expectEqual(@as(i64, 7), res.rows[0].values[0].int_val);
        try std.testing.expectEqualStrings("Vector Opt", res.rows[0].values[1].string_val);
        try std.testing.expectApproxEqAbs(@as(f64, 0.0), res.rows[0].values[2].float_val, 1e-5);
    }

    // 2. Inside-out 3-node named path anchored on middle node `d:Doc` (FtsIndexSeek)
    // expands leftward to `a:Author` and rightward to `c:Chunk` while keeping
    // `nodes(p)` and `relationships(p)` in left-to-right AST order.
    {
        const q =
            "MATCH p = (a:Author)-[:WROTE]->(d:Doc)<-[:PART_OF]-(c:Chunk:Pinned) " ++
            "WHERE d.content @@ 'optimizer' " ++
            "RETURN a.name, d.title, c.cid, [n IN nodes(p) | labels(n)[0]], [r IN relationships(p) | type(r)], score(d)";
        const facts = try inspectPlan(db, q);
        try std.testing.expectEqual(@as(usize, 1), facts.anchor);
        try std.testing.expectEqual(lattice.query.planner.QueryPlanner.ScanKind.fts_index_seek, facts.scan);

        var res = try db.query(q);
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 1), res.rowCount());
        try std.testing.expectEqualStrings("Ada", res.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("Vector Opt", res.rows[0].values[1].string_val);
        try std.testing.expectEqual(@as(i64, 7), res.rows[0].values[2].int_val);

        const node_labels = res.rows[0].values[3].list_val;
        try std.testing.expectEqual(@as(usize, 3), node_labels.len);
        try std.testing.expectEqualStrings("Author", node_labels[0].string_val);
        try std.testing.expectEqualStrings("Doc", node_labels[1].string_val);
        try std.testing.expect(std.mem.eql(u8, node_labels[2].string_val, "Chunk") or std.mem.eql(u8, node_labels[2].string_val, "Pinned"));

        const rel_types = res.rows[0].values[4].list_val;
        try std.testing.expectEqual(@as(usize, 2), rel_types.len);
        try std.testing.expectEqualStrings("WROTE", rel_types[0].string_val);
        try std.testing.expectEqualStrings("PART_OF", rel_types[1].string_val);
        try std.testing.expect(res.rows[0].values[5].float_val > 0.0);
    }

    // 3. Skewed label counts: 60 Chunks -> 2 Docs flips to anchor 1 (`d:Doc`).
    {
        const facts = try inspectPlan(db, "MATCH (c:Chunk)-[:PART_OF]->(d:Doc) RETURN count(c)");
        try std.testing.expectEqual(@as(usize, 1), facts.anchor);
    }

    // 4. Reversed variable-length path anchored on indexed right-hand Goal
    // preserves forward AST order in both `nodes(p)` and relationship list `r`.
    {
        const q =
            "MATCH p = (a:Step {code: 'S1'})-[r:NEXT*1..3]->(b:Goal) " ++
            "WHERE b.code = 'G1' " ++
            "RETURN [n IN nodes(p) | n.code], [e IN r | e.seq]";
        const facts = try inspectPlan(db, q);
        try std.testing.expectEqual(@as(usize, 1), facts.anchor);
        try std.testing.expectEqual(lattice.query.planner.QueryPlanner.ScanKind.property_index_scan, facts.scan);

        var res = try db.query(q);
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 1), res.rowCount());
        const codes = res.rows[0].values[0].list_val;
        try std.testing.expectEqual(@as(usize, 3), codes.len);
        try std.testing.expectEqualStrings("S1", codes[0].string_val);
        try std.testing.expectEqualStrings("S2", codes[1].string_val);
        try std.testing.expectEqualStrings("G1", codes[2].string_val);

        const seqs = res.rows[0].values[1].list_val;
        try std.testing.expectEqual(@as(usize, 2), seqs.len);
        try std.testing.expectEqual(@as(i64, 10), seqs[0].int_val);
        try std.testing.expectEqual(@as(i64, 20), seqs[1].int_val);
    }

    // 5. Pre-bound right-hand variable after WITH anchors on slot `d` directly
    // (tier 0) without scanning `:Chunk`.
    {
        const q = "MATCH (d:Doc {title: 'Vector Opt'}) WITH d MATCH (c:Chunk:Pinned)-[:PART_OF]->(d) RETURN c.cid";
        const facts = try inspectPlan(db, q);
        try std.testing.expectEqual(@as(usize, 1), facts.anchor);
        var res = try db.query(q);
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 1), res.rowCount());
        try std.testing.expectEqual(@as(i64, 7), res.rows[0].values[0].int_val);
    }

    // 6. EXPLAIN shows pushed-down VectorSearch and bidirectional FtsIndexSeek
    // plans without executing mutations, even on read-only handles.
    {
        var exp_vec = try db.query("EXPLAIN MATCH (c:Chunk)-[:PART_OF]->(d:Doc) WHERE c.embedding <=> $q < 0.2 RETURN c.cid, d.title");
        defer exp_vec.deinit();
        try std.testing.expectEqual(@as(usize, 2), exp_vec.columns.len);
        try std.testing.expectEqualStrings("operator", exp_vec.columns[0]);
        try std.testing.expectEqualStrings("details", exp_vec.columns[1]);
        try std.testing.expect(exp_vec.rowCount() >= 4);

        var saw_pushed_vec = false;
        for (exp_vec.rows) |row| {
            if (std.mem.indexOf(u8, row.values[0].string_val, "VectorSearch") != null and
                std.mem.indexOf(u8, row.values[1].string_val, "HNSW label pushdown") != null)
            {
                saw_pushed_vec = true;
            }
        }
        try std.testing.expect(saw_pushed_vec);

        // EXPLAIN CREATE does not mutate the database.
        const before_count = try countNodes(db, "MATCH (n:Author) RETURN count(n)");
        var exp_create = try db.query("EXPLAIN CREATE (:Author {name: 'NeverCreated'})");
        defer exp_create.deinit();
        try std.testing.expect(exp_create.rowCount() >= 1);
        try std.testing.expectEqualStrings("CreateNode", exp_create.rows[0].values[0].string_val);
        try std.testing.expectEqual(before_count, try countNodes(db, "MATCH (n:Author) RETURN count(n)"));

        // PROFILE executes the hybrid plan and reports operator row counts and timings.
        var params = std.StringHashMap(lattice.core.types.PropertyValue).init(std.testing.allocator);
        defer params.deinit();
        const qvec = [_]f32{ 1.0, 0.0 };
        try params.put("q", .{ .vector_val = &qvec });

        var prof = try db.queryWithParams(
            "PROFILE MATCH (c:Chunk)-[:PART_OF]->(d:Doc) WHERE c.embedding <=> $q < 0.2 RETURN c.cid, d.title",
            &params,
        );
        defer prof.deinit();
        try std.testing.expectEqual(@as(usize, 4), prof.columns.len);
        try std.testing.expectEqualStrings("operator", prof.columns[0]);
        try std.testing.expectEqualStrings("details", prof.columns[1]);
        try std.testing.expectEqualStrings("rows", prof.columns[2]);
        try std.testing.expectEqualStrings("elapsed_us", prof.columns[3]);
        try std.testing.expect(prof.rowCount() >= 4);
        // Root Project emitted exactly 1 matching row while VectorSearch emitted 1 chunk out of 60.
        try std.testing.expectEqual(@as(i64, 1), prof.rows[0].values[2].int_val);
        try std.testing.expect(prof.rows[0].values[3].int_val >= 0);
    }
}

test "BFS DISTINCT variable-length reachability handles dense cyclic cliques and cycles exactly" {
    const path = "/tmp/lattice_lvc_bfs_distinct_test.ltdb";
    cleanup(path);
    defer cleanup(path);

    const db = try openDb(path, true, false);
    defer db.close();

    // Build a 10-node complete directed clique K_10 (9^6 = 531,441 6-hop walks per start node),
    // plus an Entry node (-1) with a one-way edge into node 0, and an isolated node (99).
    var clique_ids: [10]NodeId = undefined;
    for (0..10) |i| {
        const labels = [_][]const u8{"Clique"};
        const nid = try db.createNode(null, &labels);
        try db.setNodeProperty(null, nid, "cid", .{ .int_val = @intCast(i) });
        clique_ids[i] = nid;
    }
    for (0..10) |i| {
        for (0..10) |j| {
            if (i == j) continue;
            try db.createEdge(null, clique_ids[i], clique_ids[j], "LINK");
        }
    }

    const entry_labels = [_][]const u8{"Entry"};
    const entry_id = try db.createNode(null, &entry_labels);
    try db.setNodeProperty(null, entry_id, "cid", .{ .int_val = -1 });
    try db.createEdge(null, entry_id, clique_ids[0], "LINK");

    const iso_labels = [_][]const u8{"Iso"};
    const iso_id = try db.createNode(null, &iso_labels);
    try db.setNodeProperty(null, iso_id, "cid", .{ .int_val = 99 });

    // 1. EXPLAIN confirms VarLengthExpand runs in [bfs distinct] mode.
    {
        var exp = try db.query("EXPLAIN MATCH (a:Clique {cid: 0})-[:LINK*1..6]->(b:Clique) RETURN DISTINCT b.cid");
        defer exp.deinit();
        var saw_bfs = false;
        for (exp.rows) |row| {
            if (std.mem.indexOf(u8, row.values[0].string_val, "VarLengthExpand") != null and
                std.mem.indexOf(u8, row.values[1].string_val, "[bfs distinct]") != null)
            {
                saw_bfs = true;
            }
        }
        try std.testing.expect(saw_bfs);
    }

    // 2. PROFILE confirms VarLengthExpand emits exactly 10 rows (including node 0 via cycle),
    // avoiding the ~597k DFS walk explosion.
    {
        var prof = try db.query("PROFILE MATCH (a:Clique {cid: 0})-[:LINK*1..6]->(b:Clique) RETURN DISTINCT b.cid ORDER BY b.cid");
        defer prof.deinit();
        var var_expand_rows: i64 = -1;
        for (prof.rows) |row| {
            if (std.mem.indexOf(u8, row.values[0].string_val, "VarLengthExpand") != null) {
                var_expand_rows = row.values[2].int_val;
            }
        }
        try std.testing.expectEqual(@as(i64, 10), var_expand_rows);

        var res = try db.query("MATCH (a:Clique {cid: 0})-[:LINK*1..6]->(b:Clique) RETURN DISTINCT b.cid ORDER BY b.cid");
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 10), res.rowCount());
        for (0..10) |i| {
            try std.testing.expectEqual(@as(i64, @intCast(i)), res.rows[i].values[0].int_val);
        }
    }

    // 3. Entry node (-1) has no incoming edges: [*1..6] returns 0..9 (not -1), while [*0..6] includes -1.
    {
        var res1 = try db.query("MATCH (e:Entry {cid: -1})-[:LINK*1..6]->(b) RETURN DISTINCT b.cid ORDER BY b.cid");
        defer res1.deinit();
        try std.testing.expectEqual(@as(usize, 10), res1.rowCount());
        try std.testing.expectEqual(@as(i64, 0), res1.rows[0].values[0].int_val);

        var res0 = try db.query("MATCH (e:Entry {cid: -1})-[:LINK*0..6]->(b) RETURN DISTINCT b.cid ORDER BY b.cid");
        defer res0.deinit();
        try std.testing.expectEqual(@as(usize, 11), res0.rowCount());
        try std.testing.expectEqual(@as(i64, -1), res0.rows[0].values[0].int_val);

        var iso0 = try db.query("MATCH (i:Iso {cid: 99})-[:LINK*0..4]->(b) RETURN DISTINCT b.cid");
        defer iso0.deinit();
        try std.testing.expectEqual(@as(usize, 1), iso0.rowCount());
        try std.testing.expectEqual(@as(i64, 99), iso0.rows[0].values[0].int_val);

        var iso1 = try db.query("MATCH (i:Iso {cid: 99})-[:LINK*1..4]->(b) RETURN DISTINCT b.cid");
        defer iso1.deinit();
        try std.testing.expectEqual(@as(usize, 0), iso1.rowCount());
    }

    // 4. WITH DISTINCT also enables [bfs distinct], whereas min_hops >= 2 stays on exact DFS
    // so 1-hop shortcuts do not hide 2-hop paths.
    {
        var with_res = try db.query("MATCH (a:Clique {cid: 0})-[:LINK*1..5]->(b:Clique) WITH DISTINCT b ORDER BY b.cid LIMIT 3 RETURN b.cid");
        defer with_res.deinit();
        try std.testing.expectEqual(@as(usize, 3), with_res.rowCount());
        try std.testing.expectEqual(@as(i64, 0), with_res.rows[0].values[0].int_val);
        try std.testing.expectEqual(@as(i64, 1), with_res.rows[1].values[0].int_val);
        try std.testing.expectEqual(@as(i64, 2), with_res.rows[2].values[0].int_val);

        var exp_min2 = try db.query("EXPLAIN MATCH (a:Clique {cid: 0})-[:LINK*2..2]->(b:Clique) RETURN DISTINCT b.cid");
        defer exp_min2.deinit();
        for (exp_min2.rows) |row| {
            try std.testing.expect(std.mem.indexOf(u8, row.values[1].string_val, "[bfs distinct]") == null);
        }
        var res_min2 = try db.query("MATCH (a:Clique {cid: 0})-[:LINK*2..2]->(b:Clique) RETURN DISTINCT b.cid ORDER BY b.cid");
        defer res_min2.deinit();
        try std.testing.expectEqual(@as(usize, 10), res_min2.rowCount());
    }
}

test "rrf() hybrid ranking fusion and Filter scratch arena over large scans" {
    const path = "/tmp/lattice_lvc_rrf_filter_arena_test.ltdb";
    cleanup(path);
    defer cleanup(path);

    const db = try openDb(path, true, true);
    defer db.close();

    // Insert 220 nodes so Filter crosses multiple 64-row scratch arena resets
    // while reading multiple properties per row via RecordCache.
    for (0..220) |i| {
        const labels = [_][]const u8{"Item"};
        const nid = try db.createNode(null, &labels);
        var name_buf: [32]u8 = undefined;
        const title = try std.fmt.bufPrint(&name_buf, "item-{d}", .{i});
        try db.setNodeProperty(null, nid, "title", .{ .string_val = title });
        try db.setNodeProperty(null, nid, "tag", .{ .string_val = if (i < 4) "HYBRID" else "NOISE_PAYLOAD_STRING" });
        try db.setNodeProperty(null, nid, "seq", .{ .int_val = @intCast(i) });
        const vec = [_]f32{ 1.0, @as(f32, @floatFromInt(i)) * 0.01 };
        try db.setNodeVector(nid, &vec);

        if (i == 0) {
            // Dual-modality hit: vec_rank=1, fts_rank=2 -> 1/61 + 1/62
            try db.setNodeProperty(null, nid, "vec_rank", .{ .int_val = 1 });
            try db.setNodeProperty(null, nid, "fts_rank", .{ .int_val = 2 });
        } else if (i == 1) {
            // Vector-only hit: vec_rank=1, fts_rank=null -> 1/61
            try db.setNodeProperty(null, nid, "vec_rank", .{ .int_val = 1 });
        } else if (i == 2) {
            // FTS-only hit: vec_rank=null, fts_rank=3 -> 1/63
            try db.setNodeProperty(null, nid, "fts_rank", .{ .int_val = 3 });
        }
        // i == 3 has both ranks null -> rrf(null, null) == 0.0 (sorts last!)
    }

    var res = try db.query(
        "MATCH (d:Item) WHERE toLower(d.tag) = 'hybrid' AND d.seq >= 0 " ++
            "RETURN d.title, rrf(d.vec_rank, d.fts_rank) AS fused ORDER BY fused DESC",
    );
    defer res.deinit();
    try std.testing.expectEqual(@as(usize, 4), res.rowCount());
    try std.testing.expectEqualStrings("item-0", res.rows[0].values[0].string_val);
    try std.testing.expectApproxEqAbs(@as(f64, 1.0 / 61.0 + 1.0 / 62.0), res.rows[0].values[1].float_val, 1e-12);
    try std.testing.expectEqualStrings("item-1", res.rows[1].values[0].string_val);
    try std.testing.expectApproxEqAbs(@as(f64, 1.0 / 61.0), res.rows[1].values[1].float_val, 1e-12);
    try std.testing.expectEqualStrings("item-2", res.rows[2].values[0].string_val);
    try std.testing.expectApproxEqAbs(@as(f64, 1.0 / 63.0), res.rows[2].values[1].float_val, 1e-12);
    try std.testing.expectEqualStrings("item-3", res.rows[3].values[0].string_val);
    try std.testing.expectEqual(@as(f64, 0.0), res.rows[3].values[1].float_val);

    // Invalid rank (< 1) fails cleanly.
    try std.testing.expectError(
        lattice.storage.database.QueryError.ExecutionError,
        db.query("RETURN rrf(0)"),
    );
}

test "1536d two-tier SQ8+f32 observability, legacy compaction upgrade, and exact distances" {
    const path = "/tmp/lattice_lvc_1536d_sq8_two_tier_test.ltdb";
    cleanup(path);
    defer cleanup(path);

    const vec_dims: u16 = 1536;
    const config = lattice.storage.database.DatabaseConfig{
        .enable_wal = true,
        .enable_fts = false,
        .enable_vector = true,
        .vector_dimensions = vec_dims,
        .vector_metric = .cosine,
    };

    var prng = std.Random.DefaultPrng.init(0x51A8_1536);
    const rand = prng.random();

    const count: usize = 48;
    const vecs = try std.testing.allocator.alloc([vec_dims]f32, count);
    defer std.testing.allocator.free(vecs);
    var node_ids: [count]NodeId = undefined;

    for (0..count) |i| {
        for (0..vec_dims) |d| {
            // Cluster 0..5 tightly around axis 0 so a < 0.25 cosine threshold matches them selectively.
            const base: f32 = if (i < 5 and d < 64) 1.5 else 0.0;
            vecs[i][d] = base + (rand.float(f32) * 2.0 - 1.0) * 0.35;
        }
        lattice.vector.distance.normalize(&vecs[i]);
    }

    var query_vec: [vec_dims]f32 = undefined;
    {
        for (0..vec_dims) |d| {
            query_vec[d] = vecs[0][d] + (rand.float(f32) * 2.0 - 1.0) * 0.015;
        }
        lattice.vector.distance.normalize(&query_vec);
    }

    {
        var db = try Database.open(std.testing.allocator, path, .{ .create = true, .config = config });
        defer db.close();

        try std.testing.expect(db.vector_storage != null and db.vector_storage.?.hasSq8());

        for (0..count) |i| {
            const labels = [_][]const u8{"DocChunk"};
            const nid = try db.createNode(null, &labels);
            try db.setNodeProperty(null, nid, "cid", .{ .int_val = @intCast(i) });
            try db.setNodeVector(nid, &vecs[i]);
            node_ids[i] = nid;
        }

        // 1. CALL db.indexes() reports the two-tier hnsw_sq8_f32 vector index.
        {
            var idx_res = try db.query("CALL db.indexes() YIELD type, entityType, labelOrType, property, encoding WHERE type = 'vector'");
            defer idx_res.deinit();
            try std.testing.expectEqual(@as(usize, 1), idx_res.rowCount());
            try std.testing.expectEqualStrings("vector", idx_res.rows[0].values[0].string_val);
            try std.testing.expectEqualStrings("NODE", idx_res.rows[0].values[1].string_val);
            try std.testing.expectEqualStrings("*", idx_res.rows[0].values[2].string_val);
            try std.testing.expectEqualStrings("embedding", idx_res.rows[0].values[3].string_val);
            try std.testing.expectEqualStrings("hnsw_sq8_f32", idx_res.rows[0].values[4].string_val);
        }

        // 2. EXPLAIN and PROFILE surface two-tier SQ8+f32 and rescore counters.
        var params = std.StringHashMap(lattice.core.types.PropertyValue).init(std.testing.allocator);
        defer params.deinit();
        try params.put("q", .{ .vector_val = &query_vec });

        {
            var exp = try db.query("EXPLAIN MATCH (c:DocChunk) WHERE c.embedding <=> $q < 0.25 RETURN c.cid");
            defer exp.deinit();
            var saw_two_tier = false;
            for (exp.rows) |row| {
                if (std.mem.indexOf(u8, row.values[0].string_val, "VectorSearch") != null and
                    std.mem.indexOf(u8, row.values[1].string_val, "two-tier SQ8+f32") != null and
                    std.mem.indexOf(u8, row.values[1].string_val, "HNSW label pushdown") != null)
                {
                    saw_two_tier = true;
                }
            }
            try std.testing.expect(saw_two_tier);

            var prof = try db.queryWithParams(
                "PROFILE MATCH (c:DocChunk) WHERE c.embedding <=> $q < 0.25 RETURN c.cid, c.embedding <=> $q AS d ORDER BY d LIMIT 5",
                &params,
            );
            defer prof.deinit();
            var saw_rescore_stats = false;
            for (prof.rows) |row| {
                if (std.mem.indexOf(u8, row.values[0].string_val, "VectorSearch") != null and
                    std.mem.indexOf(u8, row.values[1].string_val, "sq8_eval=") != null and
                    std.mem.indexOf(u8, row.values[1].string_val, "f32_rescored=") != null)
                {
                    saw_rescore_stats = true;
                }
            }
            try std.testing.expect(saw_rescore_stats);
        }

        // 3. Returned distances and 1536d embeddings are bit-exact f32.
        {
            var res = try db.queryWithParams(
                "MATCH (c:DocChunk) WHERE c.embedding <=> $q < 0.25 RETURN c.cid, c.embedding <=> $q AS d, c.embedding ORDER BY d LIMIT 5",
                &params,
            );
            defer res.deinit();
            try std.testing.expect(res.rowCount() >= 1);
            try std.testing.expectEqual(@as(i64, 0), res.rows[0].values[0].int_val);

            const stored_v0 = (try db.getNodeVectorInTxn(null, node_ids[0])).?;
            defer std.testing.allocator.free(stored_v0);
            const expected_d0: f64 = @floatCast(lattice.vector.distance.cosineDistance(&query_vec, stored_v0));
            try std.testing.expectApproxEqAbs(expected_d0, res.rows[0].values[1].float_val, 1e-6);
            try std.testing.expectEqualSlices(f32, stored_v0, res.rows[0].values[2].vector_val);
            for (vecs[0], stored_v0) |exp_x, act_x| {
                try std.testing.expectApproxEqAbs(exp_x, act_x, 1e-6);
            }
        }
    }

    // 4. Simulate a legacy pre-SQ8 format-5 database file by clearing the header's
    // SQ8 segment pointer; verify it opens cleanly in hnsw_f32 mode and upgrades
    // in-place to hnsw_sq8_f32 upon db.compact(), persisting across reopen.
    {
        const file = try @import("compat").fs.cwd().openFile(path, .{ .mode = .read_write });
        defer file.close();
        var page0: [4096]u8 = undefined;
        _ = try file.preadAll(&page0, 0);
        var header: lattice.storage.page.FileHeader = undefined;
        @memcpy(std.mem.asBytes(&header), page0[0..@sizeOf(lattice.storage.page.FileHeader)]);
        header.vector_sq8_segment_page = lattice.core.types.NULL_PAGE;
        header.vector_sq8_sync_tag = 0;
        @memcpy(page0[0..@sizeOf(lattice.storage.page.FileHeader)], std.mem.asBytes(&header));
        try file.pwriteAll(&page0, 0);
    }

    {
        var db = try Database.open(std.testing.allocator, path, .{ .config = config });
        defer db.close();

        try std.testing.expect(!db.vector_storage.?.hasSq8());
        {
            var idx_before = try db.query("CALL db.indexes() YIELD encoding WHERE encoding = 'hnsw_f32'");
            defer idx_before.deinit();
            try std.testing.expectEqual(@as(usize, 1), idx_before.rowCount());
        }

        _ = try db.compact();
        try std.testing.expect(db.vector_storage.?.hasSq8());
        {
            var idx_after = try db.query("CALL db.indexes() YIELD encoding WHERE encoding = 'hnsw_sq8_f32'");
            defer idx_after.deinit();
            try std.testing.expectEqual(@as(usize, 1), idx_after.rowCount());
        }
    }

    // Reopen read-only and verify upgraded hot SQ8 tier persisted durably.
    {
        var db = try Database.open(std.testing.allocator, path, .{ .read_only = true });
        defer db.close();

        try std.testing.expect(db.vector_storage != null and db.vector_storage.?.hasSq8());
        const results = try db.vectorSearch(&query_vec, 5, 32);
        defer db.freeVectorSearchResults(results);
        try std.testing.expectEqual(node_ids[0], results[0].node_id);
        const expected_d0 = lattice.vector.distance.cosineDistance(&query_vec, &vecs[0]);
        try std.testing.expectApproxEqAbs(expected_d0, results[0].distance, 1e-6);
    }
}
