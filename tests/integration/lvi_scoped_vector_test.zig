//! End-to-end integration tests for scoped per-(Label, property) vector indexes.

const std = @import("std");
const lattice = @import("lattice");

const Database = lattice.storage.database.Database;
const PropertyValue = lattice.core.types.PropertyValue;
const NodeId = lattice.core.types.NodeId;

const test_path = "/tmp/lvi_scoped_vector_test.ltdb";

fn cleanup() void {
    @import("compat").fs.cwd().deleteFile(test_path) catch {};
    @import("compat").fs.cwd().deleteFile(test_path ++ "-wal") catch {};
}

test "scoped vector indexes: multiple label/property indexes with distinct dimensions and metrics" {
    const allocator = std.testing.allocator;
    cleanup();
    defer cleanup();

    var doc1_id: NodeId = 0;
    var doc2_id: NodeId = 0;
    var img1_id: NodeId = 0;
    var img2_id: NodeId = 0;

    {
        const db = try Database.open(allocator, test_path, .{
            .create = true,
            .config = .{ .enable_vector = false, .enable_fts = true },
        });
        defer db.close();

        // Declare three distinct vector indexes across two labels (and two properties on Doc).
        try db.createNodeVectorIndex("Doc", "title_vec", .{
            .dimensions = 4,
            .metric = .cosine,
            .m = 16,
            .ef_construction = 128,
        });
        try db.createNodeVectorIndex("Doc", "body_vec", .{
            .dimensions = 6,
            .metric = .euclidean,
            .m = 12,
            .ef_construction = 100,
        });
        try db.createNodeVectorIndex("Image", "clip_vec", .{
            .dimensions = 3,
            .metric = .dot_product,
        });
        try db.createNodeFtsIndex("Doc", "text");

        try std.testing.expect(try db.hasNodeVectorIndex("Doc", "title_vec"));
        try std.testing.expect(try db.hasNodeVectorIndex("Doc", "body_vec"));
        try std.testing.expect(try db.hasNodeVectorIndex("Image", "clip_vec"));
        try std.testing.expect(!(try db.hasNodeVectorIndex("Doc", "missing_vec")));
        try std.testing.expectError(
            error.AlreadyExists,
            db.createNodeVectorIndex("Doc", "title_vec", .{ .dimensions = 4 }),
        );

        const listed = try db.listNodeVectorIndexes(allocator);
        defer Database.freeNodeVectorIndexInfos(allocator, listed);
        try std.testing.expectEqual(@as(usize, 3), listed.len);

        // Create nodes carrying multiple distinct vector properties via Cypher.
        {
            var r1 = try db.query(
                "CREATE (d:Doc {name: 'alpha', text: 'graph database vector', title_vec: [1.0, 0.0, 0.0, 0.0], body_vec: [0.0, 0.0, 0.0, 0.0, 0.0, 0.0]}) RETURN id(d)",
            );
            defer r1.deinit();
            doc1_id = @intCast(r1.rows[0].values[0].int_val);

            var r2 = try db.query(
                "CREATE (d:Doc {name: 'beta', text: 'graph storage engine', title_vec: [0.0, 1.0, 0.0, 0.0], body_vec: [10.0, 0.0, 0.0, 0.0, 0.0, 0.0]}) RETURN id(d)",
            );
            defer r2.deinit();
            doc2_id = @intCast(r2.rows[0].values[0].int_val);

            var r3 = try db.query(
                "CREATE (i:Image {name: 'sunset', clip_vec: [2.0, 3.0, 0.0]}) RETURN id(i)",
            );
            defer r3.deinit();
            img1_id = @intCast(r3.rows[0].values[0].int_val);

            var r4 = try db.query(
                "CREATE (i:Image {name: 'ocean', clip_vec: [-1.0, 0.5, 0.0]}) RETURN id(i)",
            );
            defer r4.deinit();
            img2_id = @intCast(r4.rows[0].values[0].int_val);
        }

        // Direct API searches on each scoped index use its own dimensions & metric.
        {
            const q_title = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
            const res_title = try db.scopedVectorSearchInTxn(null, "Doc", "title_vec", &q_title, 2, null);
            defer allocator.free(res_title);
            try std.testing.expectEqual(@as(usize, 2), res_title.len);
            try std.testing.expectEqual(doc1_id, res_title[0].node_id);
            try std.testing.expectApproxEqAbs(@as(f32, 0.0), res_title[0].distance, 1e-4);

            const q_body = [_]f32{ 9.0, 0.0, 0.0, 0.0, 0.0, 0.0 };
            const res_body = try db.scopedVectorSearchInTxn(null, "Doc", "body_vec", &q_body, 2, null);
            defer allocator.free(res_body);
            try std.testing.expectEqual(@as(usize, 2), res_body.len);
            try std.testing.expectEqual(doc2_id, res_body[0].node_id);
            try std.testing.expectApproxEqAbs(@as(f32, 1.0), res_body[0].distance, 1e-3);

            const q_clip = [_]f32{ 1.0, 1.0, 0.0 };
            const res_clip = try db.scopedVectorSearchInTxn(null, "Image", "clip_vec", &q_clip, 2, null);
            defer allocator.free(res_clip);
            try std.testing.expectEqual(@as(usize, 2), res_clip.len);
            try std.testing.expectEqual(img1_id, res_clip[0].node_id);
            // Dot product distance is -(2*1 + 3*1) = -5.0
            try std.testing.expectApproxEqAbs(@as(f32, -5.0), res_clip[0].distance, 1e-3);
        }

        // Cypher <=> searches, hybrid FTS + scoped vector AND, EXPLAIN, PROFILE, CALL db.indexes().
        {
            var res = try db.query(
                "MATCH (d:Doc) WHERE d.text @@ 'graph' AND d.title_vec <=> [1.0, 0.0, 0.0, 0.0] < 0.5 RETURN d.name, d.title_vec <=> [1.0, 0.0, 0.0, 0.0] AS dist",
            );
            defer res.deinit();
            try std.testing.expectEqual(@as(usize, 1), res.rows.len);
            try std.testing.expectEqualStrings("alpha", res.rows[0].values[0].string_val);
            try std.testing.expectApproxEqAbs(@as(f64, 0.0), res.rows[0].values[1].float_val, 1e-4);

            var explain_res = try db.query(
                "EXPLAIN MATCH (d:Doc) WHERE d.body_vec <=> [9.0, 0.0, 0.0, 0.0, 0.0, 0.0] < 5.0 RETURN d.name",
            );
            defer explain_res.deinit();
            var found_body_vec_op = false;
            for (explain_res.rows) |row| {
                if (std.mem.indexOf(u8, row.values[1].string_val, "d.body_vec <=>") != null) {
                    found_body_vec_op = true;
                }
            }
            try std.testing.expect(found_body_vec_op);

            var idx_res = try db.query("CALL db.indexes()");
            defer idx_res.deinit();
            var vec_idx_count: usize = 0;
            for (idx_res.rows) |row| {
                if (std.mem.eql(u8, row.values[0].string_val, "vector")) {
                    vec_idx_count += 1;
                    try std.testing.expectEqualStrings("hnsw_sq8_f32", row.values[4].string_val);
                }
            }
            try std.testing.expectEqual(@as(usize, 3), vec_idx_count);
        }

        // MERGE matches existing vector property coerced from a numeric list without duplicating.
        {
            var m = try db.query(
                "MERGE (d:Doc {name: 'alpha', title_vec: [1.0, 0.0, 0.0, 0.0]}) RETURN id(d)",
            );
            defer m.deinit();
            try std.testing.expectEqual(@as(i64, @intCast(doc1_id)), m.rows[0].values[0].int_val);
        }

        // Type/dimension validation errors in Cypher leave no partial writes.
        try std.testing.expectError(
            lattice.storage.database.QueryError.ExecutionError,
            db.query("CREATE (:Doc {name: 'bad', title_vec: [1.0, 2.0]})"),
        );
        var check_bad = try db.query("MATCH (d:Doc {name: 'bad'}) RETURN count(d)");
        defer check_bad.deinit();
        try std.testing.expectEqual(@as(i64, 0), check_bad.rows[0].values[0].int_val);
    }

    // Reopen from disk and verify persistence across close/reopen + dropNodeVectorIndex.
    {
        const db = try Database.open(allocator, test_path, .{
            .create = false,
            .config = .{ .enable_vector = false, .enable_fts = true },
        });
        defer db.close();

        try std.testing.expect(try db.hasNodeVectorIndex("Doc", "title_vec"));
        try std.testing.expect(try db.hasNodeVectorIndex("Doc", "body_vec"));
        try std.testing.expect(try db.hasNodeVectorIndex("Image", "clip_vec"));

        var res = try db.query(
            "MATCH (i:Image) WHERE i.clip_vec <=> [1.0, 1.0, 0.0] < 0.0 RETURN i.name ORDER BY i.clip_vec <=> [1.0, 1.0, 0.0] LIMIT 1",
        );
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 1), res.rows.len);
        try std.testing.expectEqualStrings("sunset", res.rows[0].values[0].string_val);

        // Drop Image.clip_vec and confirm searches on it fail with MissingVectorIndex.
        try db.dropNodeVectorIndex("Image", "clip_vec");
        try std.testing.expect(!(try db.hasNodeVectorIndex("Image", "clip_vec")));
        try std.testing.expectError(
            lattice.storage.database.QueryError.PlanError,
            db.query("MATCH (i:Image) WHERE i.clip_vec <=> [1.0, 1.0, 0.0] < 0.0 RETURN i"),
        );
    }
}

test "scoped vector indexes: transactional read-your-own-writes, snapshot isolation, rollback, and retroactive build" {
    const allocator = std.testing.allocator;
    const p = "/tmp/lvi_scoped_vector_txn.ltdb";
    @import("compat").fs.cwd().deleteFile(p) catch {};
    @import("compat").fs.cwd().deleteFile(p ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(p) catch {};
        @import("compat").fs.cwd().deleteFile(p ++ "-wal") catch {};
    }

    const db = try Database.open(allocator, p, .{
        .create = true,
        .config = .{ .enable_vector = false },
    });
    defer db.close();

    // Populate nodes with numeric list properties BEFORE declaring the index.
    var pre1 = try db.query("CREATE (n:Note {title: 'n1', vec: [1.0, 0.0, 0.0, 0.0]}) RETURN id(n)");
    defer pre1.deinit();
    const n1_id: NodeId = @intCast(pre1.rows[0].values[0].int_val);

    var pre2 = try db.query("CREATE (n:Note {title: 'n2', vec: [0.0, 1.0, 0.0, 0.0]}) RETURN id(n)");
    defer pre2.deinit();
    const n2_id: NodeId = @intCast(pre2.rows[0].values[0].int_val);

    var bad = try db.query("CREATE (n:Note {title: 'bad', vec: [1.0, 2.0]}) RETURN id(n)");
    defer bad.deinit();
    const bad_id: NodeId = @intCast(bad.rows[0].values[0].int_val);

    // Declaring over mismatched existing data fails atomically without leaving an index behind.
    try std.testing.expectError(
        error.InvalidArgument,
        db.createNodeVectorIndex("Note", "vec", .{ .dimensions = 4, .metric = .euclidean }),
    );
    try std.testing.expect(!(try db.hasNodeVectorIndex("Note", "vec")));

    // Fix the invalid node and declare again — existing numeric lists are coerced and indexed.
    try db.deleteNode(null, bad_id);
    try db.createNodeVectorIndex("Note", "vec", .{ .dimensions = 4, .metric = .euclidean });
    try std.testing.expect(try db.hasNodeVectorIndex("Note", "vec"));

    // Snapshot reader started before write txn.
    var ro_txn = try db.beginTransaction(.read_only);
    defer db.abortTransaction(&ro_txn) catch {};

    // Uncommitted write txn mutates vectors, adds a node, and removes a vector.
    var rw_txn = try db.beginTransaction(.read_write);
    const n3_id = try db.createNode(&rw_txn, &.{"Note"});
    try db.setNodeVectorByKeyInTxn(&rw_txn, n3_id, "vec", &[_]f32{ 0.9, 0.1, 0.0, 0.0 });
    try db.removeNodeVectorByKeyInTxn(&rw_txn, n1_id, "vec");

    const q = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    {
        // Writer sees n3 (nearest) and n2, without n1.
        const rw_res = try db.scopedVectorSearchInTxn(&rw_txn, "Note", "vec", &q, 10, null);
        defer allocator.free(rw_res);
        try std.testing.expectEqual(@as(usize, 2), rw_res.len);
        try std.testing.expectEqual(n3_id, rw_res[0].node_id);
        try std.testing.expectEqual(n2_id, rw_res[1].node_id);

        // Concurrent reader still sees committed n1 and n2.
        const ro_res = try db.scopedVectorSearchInTxn(&ro_txn, "Note", "vec", &q, 10, null);
        defer allocator.free(ro_res);
        try std.testing.expectEqual(@as(usize, 2), ro_res.len);
        try std.testing.expectEqual(n1_id, ro_res[0].node_id);
        try std.testing.expectEqual(n2_id, ro_res[1].node_id);
    }

    // Rollback restores n1 and discards n3.
    try db.abortTransaction(&rw_txn);
    {
        const after_abort = try db.scopedVectorSearchInTxn(null, "Note", "vec", &q, 10, null);
        defer allocator.free(after_abort);
        try std.testing.expectEqual(@as(usize, 2), after_abort.len);
        try std.testing.expectEqual(n1_id, after_abort[0].node_id);
    }
}

test "scoped vector indexes: coexist with legacy global embedding index" {
    const allocator = std.testing.allocator;
    const p = "/tmp/lvi_scoped_coexist.ltdb";
    @import("compat").fs.cwd().deleteFile(p) catch {};
    @import("compat").fs.cwd().deleteFile(p ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(p) catch {};
        @import("compat").fs.cwd().deleteFile(p ++ "-wal") catch {};
    }

    const db = try Database.open(allocator, p, .{
        .create = true,
        .config = .{ .enable_vector = true, .vector_dimensions = 3 },
    });
    defer db.close();

    try db.createNodeVectorIndex("Paper", "abstract_vec", .{
        .dimensions = 5,
        .metric = .euclidean,
    });

    var r = try db.query(
        "CREATE (p:Paper {title: 'hybrid', embedding: [1.0, 0.0, 0.0], abstract_vec: [1.0, 2.0, 3.0, 4.0, 5.0]}) RETURN id(p)",
    );
    defer r.deinit();

    var global_res = try db.query(
        "MATCH (p:Paper) WHERE p.embedding <=> [1.0, 0.0, 0.0] < 0.1 RETURN p.title",
    );
    defer global_res.deinit();
    try std.testing.expectEqual(@as(usize, 1), global_res.rows.len);

    var scoped_res = try db.query(
        "MATCH (p:Paper) WHERE p.abstract_vec <=> [1.0, 2.0, 3.0, 4.0, 5.0] < 0.1 RETURN p.title",
    );
    defer scoped_res.deinit();
    try std.testing.expectEqual(@as(usize, 1), scoped_res.rows.len);
}
