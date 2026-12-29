//! End-to-end integration & WAL durability tests for temporal relationship
//! supersession, O(1) keyed upsert, provenance closure invalidation, and
//! pre-filtered / numeric-window GraphRAG context retrieval.

const std = @import("std");
const lattice = @import("lattice");

const Database = lattice.storage.database.Database;
const PropertyValue = lattice.core.types.PropertyValue;
const NodeId = lattice.core.types.NodeId;
const temporal_memory = lattice.graph.temporal_memory;

test "integration: temporal primitives and tombstone provenance closure survive WAL reopen" {
    const allocator = std.testing.allocator;
    const db_path = "/tmp/lattice_temporal_moat1_test.ltdb";
    @import("compat").fs.cwd().deleteFile(db_path) catch {};
    @import("compat").fs.cwd().deleteFile(db_path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(db_path) catch {};
        @import("compat").fs.cwd().deleteFile(db_path ++ "-wal") catch {};
    }

    var alice_id: NodeId = 0;
    var msg_id: NodeId = 0;
    var summary_id: NodeId = 0;

    {
        const db = try Database.open(allocator, db_path, .{
            .create = true,
            .config = .{
                .enable_wal = true,
                .enable_vector = true,
                .vector_dimensions = 4,
            },
        });
        defer db.close();

        try db.createNodePropertyIndex("Person", "email");
        try db.createNodePropertyIndex("Company", "slug");
        try db.createNodeFtsIndex("Artifact", "body");

        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const alice_up = try temporal_memory.upsertNodeByKey(
            db,
            &txn,
            "Person",
            "email",
            .{ .string_val = "alice@example.com" },
            &.{.{ .key = "name", .value = .{ .string_val = "Alice" } }},
        );
        alice_id = alice_up.node_id;

        const stripe_up = try temporal_memory.upsertNodeByKey(
            db,
            &txn,
            "Company",
            "slug",
            .{ .string_val = "stripe" },
            &.{.{ .key = "name", .value = .{ .string_val = "Stripe" } }},
        );
        const anthropic_up = try temporal_memory.upsertNodeByKey(
            db,
            &txn,
            "Company",
            "slug",
            .{ .string_val = "anthropic" },
            &.{.{ .key = "name", .value = .{ .string_val = "Anthropic" } }},
        );

        _ = try temporal_memory.assertTemporalEdge(db, &txn, .{
            .source_id = alice_id,
            .target_id = stripe_up.node_id,
            .edge_type = "WORKS_AT",
            .valid_from_ms = 10_000,
        });
        const sup = try temporal_memory.assertTemporalEdge(db, &txn, .{
            .source_id = alice_id,
            .target_id = anthropic_up.node_id,
            .edge_type = "WORKS_AT",
            .valid_from_ms = 20_000,
        });
        try std.testing.expectEqual(@as(u32, 1), sup.superseded_count);

        // 3-level provenance chain
        msg_id = try db.createNode(&txn, &[_][]const u8{"Artifact"});
        try db.setNodeProperty(&txn, msg_id, "id", .{ .string_val = "m-1" });
        try db.setNodeProperty(&txn, msg_id, "body", .{ .string_val = "retracted obsidian credential" });
        try db.setNodeVectorInTxn(&txn, msg_id, &[_]f32{ 0.0, 1.0, 0.0, 0.0 });

        const claim_id = try db.createNode(&txn, &[_][]const u8{"Artifact"});
        try db.setNodeProperty(&txn, claim_id, "id", .{ .string_val = "c-1" });
        try db.setNodeProperty(&txn, claim_id, "body", .{ .string_val = "claim citing obsidian credential" });
        try db.setNodeVectorInTxn(&txn, claim_id, &[_]f32{ 0.0, 0.95, 0.05, 0.0 });

        summary_id = try db.createNode(&txn, &[_][]const u8{"Artifact"});
        try db.setNodeProperty(&txn, summary_id, "id", .{ .string_val = "s-1" });
        try db.setNodeProperty(&txn, summary_id, "body", .{ .string_val = "compiled summary of obsidian credential" });
        try db.setNodeVectorInTxn(&txn, summary_id, &[_]f32{ 0.0, 0.9, 0.1, 0.0 });

        _ = try db.createEdgeAndGetId(&txn, claim_id, msg_id, "EVIDENCED_BY");
        _ = try db.createEdgeAndGetId(&txn, summary_id, claim_id, "COMPILED_FROM");

        const stats = try temporal_memory.forgetClosure(db, &txn, &[_]NodeId{msg_id}, .{
            .mode = .tombstone,
            .preserve_property = "id",
            .timestamp_ms = 30_000,
        });
        try std.testing.expectEqual(@as(u32, 1), stats.roots_processed);
        try std.testing.expectEqual(@as(u32, 2), stats.derived_affected);

        try db.commitTransaction(&txn);
    }

    // Reopen database from disk and verify temporal AS OF + zero forgotten leakage
    {
        const db = try Database.open(allocator, db_path, .{
            .create = false,
            .config = .{
                .enable_wal = true,
                .enable_vector = true,
                .vector_dimensions = 4,
            },
        });
        defer db.close();

        var r1 = try db.query("MATCH (p:Person)-[:WORKS_AT]->(c:Company) AS OF 15000 RETURN c.name");
        defer r1.deinit();
        try std.testing.expectEqual(@as(usize, 1), r1.rows.len);
        try std.testing.expectEqualStrings("Stripe", r1.rows[0].values[0].string_val);

        var r2 = try db.query("MATCH (p:Person)-[:WORKS_AT]->(c:Company) AS OF 25000 RETURN c.name");
        defer r2.deinit();
        try std.testing.expectEqual(@as(usize, 1), r2.rows.len);
        try std.testing.expectEqualStrings("Anthropic", r2.rows[0].values[0].string_val);

        const fts_hits = try db.ftsSearchIndex(.node, "Artifact", "body", "obsidian", 10);
        defer allocator.free(fts_hits);
        try std.testing.expectEqual(@as(usize, 0), fts_hits.len);

        const vec_hits = try db.vectorSearch(&[_]f32{ 0.0, 1.0, 0.0, 0.0 }, 10, 64);
        defer allocator.free(vec_hits);
        try std.testing.expectEqual(@as(usize, 0), vec_hits.len);

        try std.testing.expect(!(try temporal_memory.hasNodeVector(db, null, summary_id, "embedding")));
        var id_prop = (try db.getNodeProperty(summary_id, "id")).?;
        defer id_prop.deinit(allocator);
        try std.testing.expectEqualStrings("s-1", id_prop.string_val);
    }
}
