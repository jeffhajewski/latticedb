//! Unit & C API tests for Moat #1 temporal integrity, O(1) keyed upsert,
//! transitive provenance closure, pre-filtered HNSW/BM25 search, and numeric
//! temporal interval overlap in `retrieveContext`.

const std = @import("std");
const lattice = @import("lattice");

const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;
const PropertyValue = lattice.core.types.PropertyValue;
const NodeId = lattice.core.types.NodeId;
const temporal_memory = lattice.graph.temporal_memory;
const c_api = lattice.c_api;

test "temporal_memory: upsertNodeByKey requires PropertyIndex and executes O(1) create -> idempotent update" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // 1. Refuse with MissingIndex when no (Entity, external_id) property index exists
    {
        var txn = try db.beginTransaction(.read_write);
        defer db.abortTransaction(&txn) catch {};

        const err = temporal_memory.upsertNodeByKey(
            db,
            &txn,
            "Entity",
            "external_id",
            .{ .string_val = "ent-1" },
            &.{.{ .key = "name", .value = .{ .string_val = "Alice" } }},
        );
        try std.testing.expectError(DatabaseError.MissingIndex, err);
    }

    // Declare (Entity, external_id) property index
    try db.createNodePropertyIndex("Entity", "external_id");

    // 2. Create + uncommitted same-transaction idempotent update
    var alice_id: NodeId = 0;
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const first = try temporal_memory.upsertNodeByKey(
            db,
            &txn,
            "Entity",
            "external_id",
            .{ .string_val = "ent-1" },
            &.{
                .{ .key = "name", .value = .{ .string_val = "Alice" } },
                .{ .key = "temp_note", .value = .{ .string_val = "draft" } },
                .{ .key = "version", .value = .{ .int_val = 1 } },
            },
        );
        try std.testing.expect(first.created);
        alice_id = first.node_id;

        // Second upsert in the SAME transaction finds uncommitted node via overlay!
        const second = try temporal_memory.upsertNodeByKey(
            db,
            &txn,
            "Entity",
            "external_id",
            .{ .string_val = "ent-1" },
            &.{
                .{ .key = "version", .value = .{ .int_val = 2 } },
            },
        );
        try std.testing.expect(!second.created);
        try std.testing.expectEqual(alice_id, second.node_id);

        try db.commitTransaction(&txn);
    }

    // 3. Subsequent transaction updates properties and removes null_val properties
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const third = try temporal_memory.upsertNodeByKey(
            db,
            &txn,
            "Entity",
            "external_id",
            .{ .string_val = "ent-1" },
            &.{
                .{ .key = "name", .value = .{ .string_val = "Alice Smith" } },
                .{ .key = "temp_note", .value = .null_val },
                .{ .key = "version", .value = .{ .int_val = 3 } },
            },
        );
        try std.testing.expect(!third.created);
        try std.testing.expectEqual(alice_id, third.node_id);

        try db.commitTransaction(&txn);
    }

    // Verify final persisted state and uniqueness
    var name_prop = (try db.getNodeProperty(alice_id, "name")).?;
    defer name_prop.deinit(allocator);
    try std.testing.expectEqualStrings("Alice Smith", name_prop.string_val);

    var ver_prop = (try db.getNodeProperty(alice_id, "version")).?;
    defer ver_prop.deinit(allocator);
    try std.testing.expectEqual(@as(i64, 3), ver_prop.int_val);

    const removed_prop = try db.getNodeProperty(alice_id, "temp_note");
    try std.testing.expect(removed_prop == null);

    const all_entities = try db.getNodesByLabel("Entity");
    defer allocator.free(all_entities);
    try std.testing.expectEqual(@as(usize, 1), all_entities.len);
}

test "temporal_memory: hasNodeVector zero-copy probe works for global and scoped vector indexes" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{
        .create = true,
        .config = .{
            .enable_vector = true,
            .vector_dimensions = 4,
        },
    });
    defer db.close();

    try db.createNodeVectorIndex("Chunk", "semantic_vec", .{
        .dimensions = 3,
        .metric = .cosine,
    });

    // Missing node returns NotFound
    try std.testing.expectError(
        DatabaseError.NotFound,
        temporal_memory.hasNodeVector(db, null, 99999, "embedding"),
    );

    var node_id: NodeId = 0;
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        node_id = try db.createNode(&txn, &[_][]const u8{"Chunk"});
        try std.testing.expect(!(try temporal_memory.hasNodeVector(db, &txn, node_id, "embedding")));
        try std.testing.expect(!(try temporal_memory.hasNodeVector(db, &txn, node_id, "")));
        try std.testing.expect(!(try temporal_memory.hasNodeVector(db, &txn, node_id, "semantic_vec")));

        // Set global vector and scoped vector in txn
        try db.setNodeVectorInTxn(&txn, node_id, &[_]f32{ 1.0, 0.0, 0.0, 0.0 });
        try db.setNodeVectorByKeyInTxn(&txn, node_id, "semantic_vec", &[_]f32{ 0.0, 1.0, 0.0 });

        try std.testing.expect(try temporal_memory.hasNodeVector(db, &txn, node_id, "embedding"));
        try std.testing.expect(try temporal_memory.hasNodeVector(db, &txn, node_id, ""));
        try std.testing.expect(try temporal_memory.hasNodeVector(db, &txn, node_id, "semantic_vec"));
        try std.testing.expect(!(try temporal_memory.hasNodeVector(db, &txn, node_id, "undeclared_vec")));

        try db.commitTransaction(&txn);
    }

    // Committed check
    try std.testing.expect(try temporal_memory.hasNodeVector(db, null, node_id, "embedding"));
    try std.testing.expect(try temporal_memory.hasNodeVector(db, null, node_id, "semantic_vec"));

    // Remove vectors and verify probe immediately reflects removal before & after commit
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        try db.removeNodeVectorByKeyInTxn(&txn, node_id, "embedding");
        try std.testing.expect(!(try temporal_memory.hasNodeVector(db, &txn, node_id, "embedding")));
        try std.testing.expect(try temporal_memory.hasNodeVector(db, &txn, node_id, "semantic_vec"));

        try db.removeNodeVectorByKeyInTxn(&txn, node_id, "semantic_vec");
        try std.testing.expect(!(try temporal_memory.hasNodeVector(db, &txn, node_id, "semantic_vec")));

        try db.commitTransaction(&txn);
    }

    try std.testing.expect(!(try temporal_memory.hasNodeVector(db, null, node_id, "embedding")));
    try std.testing.expect(!(try temporal_memory.hasNodeVector(db, null, node_id, "semantic_vec")));
}

test "temporal_memory: assertTemporalEdge supersedes active edges and integrates with Cypher AS OF" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    const t1: i64 = 1_700_000_000_000;
    const t2: i64 = 1_710_000_000_000;

    var alice: NodeId = 0;
    var stripe: NodeId = 0;
    var anthropic: NodeId = 0;

    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        alice = try db.createNode(&txn, &[_][]const u8{"Person"});
        try db.setNodeProperty(&txn, alice, "name", .{ .string_val = "Alice" });

        stripe = try db.createNode(&txn, &[_][]const u8{"Company"});
        try db.setNodeProperty(&txn, stripe, "name", .{ .string_val = "Stripe" });

        anthropic = try db.createNode(&txn, &[_][]const u8{"Company"});
        try db.setNodeProperty(&txn, anthropic, "name", .{ .string_val = "Anthropic" });

        const r1 = try temporal_memory.assertTemporalEdge(db, &txn, .{
            .source_id = alice,
            .target_id = stripe,
            .edge_type = "WORKS_AT",
            .valid_from_ms = t1,
            .properties = &.{.{ .key = "role", .value = .{ .string_val = "Staff Engineer" } }},
        });
        try std.testing.expectEqual(@as(u32, 0), r1.superseded_count);

        const r2 = try temporal_memory.assertTemporalEdge(db, &txn, .{
            .source_id = alice,
            .target_id = anthropic,
            .edge_type = "WORKS_AT",
            .valid_from_ms = t2,
            .properties = &.{.{ .key = "role", .value = .{ .string_val = "Member of Technical Staff" } }},
        });
        try std.testing.expectEqual(@as(u32, 1), r2.superseded_count);
        try std.testing.expect(r2.edge_id != r1.edge_id);

        // Coalescing same active target updates properties in place without creating a 3rd edge
        const r3 = try temporal_memory.assertTemporalEdge(db, &txn, .{
            .source_id = alice,
            .target_id = anthropic,
            .edge_type = "WORKS_AT",
            .valid_from_ms = t2 + 5000,
            .properties = &.{.{ .key = "role", .value = .{ .string_val = "Research Lead" } }},
        });
        try std.testing.expectEqual(@as(u32, 0), r3.superseded_count);
        try std.testing.expectEqual(r2.edge_id, r3.edge_id);

        try db.commitTransaction(&txn);
    }

    // Verify Cypher MATCH ... AS OF $t1 returns Stripe and AS OF $t2 returns Anthropic!
    {
        var params = std.StringHashMap(PropertyValue).init(allocator);
        defer params.deinit();
        try params.put("t1", .{ .int_val = t1 + 100 });

        var res1 = try db.queryWithParams(
            "MATCH (p:Person {name: 'Alice'})-[r:WORKS_AT]->(c:Company) AS OF $t1 RETURN c.name, r.role",
            &params,
        );
        defer res1.deinit();
        try std.testing.expectEqual(@as(usize, 1), res1.rows.len);
        try std.testing.expectEqualStrings("Stripe", res1.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("Staff Engineer", res1.rows[0].values[1].string_val);
    }
    {
        var params = std.StringHashMap(PropertyValue).init(allocator);
        defer params.deinit();
        try params.put("t2", .{ .int_val = t2 });

        var res2 = try db.queryWithParams(
            "MATCH (p:Person {name: 'Alice'})-[r:WORKS_AT]->(c:Company) AS OF $t2 RETURN c.name, r.role",
            &params,
        );
        defer res2.deinit();
        try std.testing.expectEqual(@as(usize, 1), res2.rows.len);
        try std.testing.expectEqualStrings("Anthropic", res2.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("Research Lead", res2.rows[0].values[1].string_val);
    }
}

test "temporal_memory: forgetClosure purges 3-level provenance DAG in tombstone and hard_delete modes with zero FTS/HNSW leakage" {
    const allocator = std.testing.allocator;

    inline for ([_]temporal_memory.ForgetMode{ .tombstone, .hard_delete }) |mode| {
        const db = try Database.open(allocator, ":memory:", .{
            .create = true,
            .config = .{
                .enable_vector = true,
                .vector_dimensions = 4,
            },
        });
        defer db.close();

        try db.createNodeFtsIndex("Artifact", "text");
        try db.createNodeVectorIndex("Artifact", "scoped_vec", .{
            .dimensions = 4,
            .metric = .cosine,
        });

        var msg_id: NodeId = 0;
        var chunk_id: NodeId = 0;
        var claim_id: NodeId = 0;
        var summary_id: NodeId = 0;
        var live_id: NodeId = 0;

        {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};

            msg_id = try db.createNode(&txn, &[_][]const u8{"Artifact"});
            try db.setNodeProperty(&txn, msg_id, "qid", .{ .string_val = "msg-secret-1" });
            try db.setNodeProperty(&txn, msg_id, "text", .{ .string_val = "classified launch code hyperion" });
            try db.setNodeVectorInTxn(&txn, msg_id, &[_]f32{ 1.0, 0.0, 0.0, 0.0 });
            try db.setNodeProperty(&txn, msg_id, "scoped_vec", .{ .vector_val = &[_]f32{ 1.0, 0.0, 0.0, 0.0 } });

            chunk_id = try db.createNode(&txn, &[_][]const u8{"Artifact"});
            try db.setNodeProperty(&txn, chunk_id, "qid", .{ .string_val = "chunk-secret-1" });
            try db.setNodeProperty(&txn, chunk_id, "text", .{ .string_val = "hyperion chunk payload" });
            try db.setNodeVectorInTxn(&txn, chunk_id, &[_]f32{ 0.98, 0.05, 0.0, 0.0 });
            try db.setNodeProperty(&txn, chunk_id, "scoped_vec", .{ .vector_val = &[_]f32{ 0.98, 0.05, 0.0, 0.0 } });

            claim_id = try db.createNode(&txn, &[_][]const u8{"Artifact"});
            try db.setNodeProperty(&txn, claim_id, "qid", .{ .string_val = "claim-secret-1" });
            try db.setNodeProperty(&txn, claim_id, "text", .{ .string_val = "extracted claim about hyperion code" });
            try db.setNodeVectorInTxn(&txn, claim_id, &[_]f32{ 0.95, 0.1, 0.0, 0.0 });
            try db.setNodeProperty(&txn, claim_id, "scoped_vec", .{ .vector_val = &[_]f32{ 0.95, 0.1, 0.0, 0.0 } });

            summary_id = try db.createNode(&txn, &[_][]const u8{"Artifact"});
            try db.setNodeProperty(&txn, summary_id, "qid", .{ .string_val = "summary-secret-1" });
            try db.setNodeProperty(&txn, summary_id, "text", .{ .string_val = "executive summary mentioning hyperion" });
            try db.setNodeVectorInTxn(&txn, summary_id, &[_]f32{ 0.92, 0.15, 0.0, 0.0 });
            try db.setNodeProperty(&txn, summary_id, "scoped_vec", .{ .vector_val = &[_]f32{ 0.92, 0.15, 0.0, 0.0 } });

            // Unrelated live node that must remain completely untouched
            live_id = try db.createNode(&txn, &[_][]const u8{"Artifact"});
            try db.setNodeProperty(&txn, live_id, "qid", .{ .string_val = "live-public-1" });
            try db.setNodeProperty(&txn, live_id, "text", .{ .string_val = "public release notes for lattice storage" });
            try db.setNodeVectorInTxn(&txn, live_id, &[_]f32{ 0.0, 0.0, 1.0, 0.0 });
            try db.setNodeProperty(&txn, live_id, "scoped_vec", .{ .vector_val = &[_]f32{ 0.0, 0.0, 1.0, 0.0 } });

            // Provenance DAG:
            // Message -[:HAS_CHUNK]-> Chunk
            // Claim -[:EVIDENCED_BY]-> Message
            // Summary -[:DERIVED_FROM]-> Claim
            _ = try db.createEdgeAndGetId(&txn, msg_id, chunk_id, "HAS_CHUNK");
            _ = try db.createEdgeAndGetId(&txn, claim_id, msg_id, "EVIDENCED_BY");
            _ = try db.createEdgeAndGetId(&txn, summary_id, claim_id, "DERIVED_FROM");

            try db.commitTransaction(&txn);
        }

        // Execute forgetClosure from root Message
        {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};

            const stats = try temporal_memory.forgetClosure(db, &txn, &[_]NodeId{msg_id}, .{
                .mode = mode,
                .preserve_property = "qid",
                .timestamp_ms = 1_720_000_000_000,
            });
            try std.testing.expectEqual(@as(u32, 1), stats.roots_processed);
            try std.testing.expectEqual(@as(u32, 3), stats.derived_affected);

            try db.commitTransaction(&txn);
        }

        // 1. FTS search for forgotten term returns 0 leaked hits!
        const fts_forgotten = try db.ftsSearchIndex(.node, "Artifact", "text", "hyperion", 10);
        defer allocator.free(fts_forgotten);
        try std.testing.expectEqual(@as(usize, 0), fts_forgotten.len);

        // 2. Global HNSW & Scoped HNSW vector searches return ONLY live_id!
        const global_vec_hits = try db.vectorSearch(&[_]f32{ 1.0, 0.0, 0.0, 0.0 }, 10, 64);
        defer allocator.free(global_vec_hits);
        try std.testing.expectEqual(@as(usize, 1), global_vec_hits.len);
        try std.testing.expectEqual(live_id, global_vec_hits[0].node_id);

        const scoped_vec_hits = try db.scopedVectorSearchInTxn(
            null,
            "Artifact",
            "scoped_vec",
            &[_]f32{ 1.0, 0.0, 0.0, 0.0 },
            10,
            64,
        );
        defer allocator.free(scoped_vec_hits);
        try std.testing.expectEqual(@as(usize, 1), scoped_vec_hits.len);
        try std.testing.expectEqual(live_id, scoped_vec_hits[0].node_id);

        // 3. Unrelated live node FTS still hits
        const fts_live = try db.ftsSearchIndex(.node, "Artifact", "text", "public release", 10);
        defer allocator.free(fts_live);
        try std.testing.expectEqual(@as(usize, 1), fts_live.len);
        try std.testing.expectEqual(live_id, fts_live[0].doc_id);

        // 4. Mode-specific verification
        if (mode == .hard_delete) {
            try std.testing.expect(!(try db.nodeExists(msg_id)));
            try std.testing.expect(!(try db.nodeExists(chunk_id)));
            try std.testing.expect(!(try db.nodeExists(claim_id)));
            try std.testing.expect(!(try db.nodeExists(summary_id)));
            try std.testing.expect(try db.nodeExists(live_id));
        } else {
            for ([_]NodeId{ msg_id, chunk_id, claim_id, summary_id }) |nid| {
                try std.testing.expect(try db.nodeExists(nid));
                try std.testing.expect(!(try temporal_memory.hasNodeVector(db, null, nid, "embedding")));
                try std.testing.expect(!(try temporal_memory.hasNodeVector(db, null, nid, "scoped_vec")));
                try std.testing.expect((try db.getNodeProperty(nid, "text")) == null);

                var qid_val = (try db.getNodeProperty(nid, "qid")).?;
                defer qid_val.deinit(allocator);
                try std.testing.expect(qid_val.string_val.len > 0);

                var del_val = (try db.getNodeProperty(nid, "deleted")).?;
                defer del_val.deinit(allocator);
                try std.testing.expect(del_val.bool_val);

                var del_at = (try db.getNodeProperty(nid, "deleted_at")).?;
                defer del_at.deinit(allocator);
                try std.testing.expectEqual(@as(i64, 1_720_000_000_000), del_at.int_val);
            }
            // Audit provenance edges remain intact in tombstone mode
            const incoming = try db.getIncomingEdges(msg_id);
            defer db.freeEdgeInfos(incoming);
            try std.testing.expectEqual(@as(usize, 1), incoming.len);
        }
    }
}

test "temporal_memory & context: pre-filtered HNSW, BM25, and retrieveContext prevent 500-vs-2 multi-tenant top-K starvation" {
    const allocator = std.testing.allocator;

    // Test both WITHOUT PropertyIndex (inline HNSW/BM25 predicate pushdown) and WITH PropertyIndex!
    inline for ([_]bool{ false, true }) |with_prop_index| {
        const db = try Database.open(allocator, ":memory:", .{
            .create = true,
            .config = .{
                .enable_vector = true,
                .vector_dimensions = 4,
            },
        });
        defer db.close();

        try db.createNodeFtsIndex("Memory", "text");
        try db.createNodeVectorIndex("Memory", "emb", .{
            .dimensions = 4,
            .metric = .cosine,
        });
        if (with_prop_index) {
            try db.createNodePropertyIndex("Memory", "tenant_id");
        }

        var tenant_b_ids: [2]NodeId = undefined;
        {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};

            // Tenant A: 500 noisy high-similarity nodes (exact vector match + dense keyword repetition)
            for (0..500) |_| {
                const a_id = try db.createNode(&txn, &[_][]const u8{"Memory"});
                try db.setNodeProperty(&txn, a_id, "tenant_id", .{ .string_val = "A" });
                try db.setNodeProperty(
                    &txn,
                    a_id,
                    "text",
                    .{ .string_val = "quantum ledger settlement quantum ledger settlement" },
                );
                try db.setNodeVectorInTxn(&txn, a_id, &[_]f32{ 1.0, 0.0, 0.0, 0.0 });
                try db.setNodeProperty(&txn, a_id, "emb", .{ .vector_val = &[_]f32{ 1.0, 0.0, 0.0, 0.0 } });
            }

            // Tenant B: 2 nodes with slightly lower similarity that would be completely starved by unfiltered top-5
            for (0..2) |idx| {
                const b_id = try db.createNode(&txn, &[_][]const u8{"Memory"});
                tenant_b_ids[idx] = b_id;
                try db.setNodeProperty(&txn, b_id, "tenant_id", .{ .string_val = "B" });
                try db.setNodeProperty(
                    &txn,
                    b_id,
                    "text",
                    .{ .string_val = if (idx == 0)
                        "quantum ledger settlement alpha"
                    else
                        "quantum ledger settlement beta" },
                );
                const vec = if (idx == 0)
                    [_]f32{ 0.85, 0.52, 0.0, 0.0 }
                else
                    [_]f32{ 0.80, 0.60, 0.0, 0.0 };
                try db.setNodeVectorInTxn(&txn, b_id, &vec);
                try db.setNodeProperty(&txn, b_id, "emb", .{ .vector_val = &vec });
            }

            try db.commitTransaction(&txn);
        }

        // 1. Pre-filtered global HNSW vector search returns 100% of Tenant B's 2 nodes at k=5
        {
            const hits = try db.vectorSearchFilteredInTxn(
                null,
                if (with_prop_index) "Memory" else null,
                null,
                &[_]f32{ 1.0, 0.0, 0.0, 0.0 },
                5,
                64,
                "tenant_id",
                .{ .string_val = "B" },
            );
            defer allocator.free(hits);
            try std.testing.expectEqual(@as(usize, 2), hits.len);
            for (tenant_b_ids) |bid| {
                var found = false;
                for (hits) |h| {
                    if (h.node_id == bid) found = true;
                }
                try std.testing.expect(found);
            }
        }

        // 2. Pre-filtered scoped HNSW vector search returns 100% of Tenant B's 2 nodes at k=5
        {
            const hits = try db.vectorSearchFilteredInTxn(
                null,
                "Memory",
                "emb",
                &[_]f32{ 1.0, 0.0, 0.0, 0.0 },
                5,
                64,
                "tenant_id",
                .{ .string_val = "B" },
            );
            defer allocator.free(hits);
            try std.testing.expectEqual(@as(usize, 2), hits.len);
        }

        // 3. Pre-filtered BM25 FTS search returns 100% of Tenant B's 2 nodes at limit=5
        {
            const fts_hits = try db.ftsSearchFilteredInTxn(
                null,
                "Memory",
                "text",
                "quantum ledger",
                5,
                "tenant_id",
                .{ .string_val = "B" },
            );
            defer allocator.free(fts_hits);
            try std.testing.expectEqual(@as(usize, 2), fts_hits.len);
        }

        // 4. retrieveContext with filter_property/filter_value returns 100% of Tenant B's 2 nodes
        {
            var ctx = try db.retrieveContext(allocator, .{
                .query_text = "quantum ledger",
                .query_vector = &[_]f32{ 1.0, 0.0, 0.0, 0.0 },
                .vector_label = "Memory",
                .vector_property = "emb",
                .max_nodes = 5,
                .filter_property = "tenant_id",
                .filter_value = .{ .string_val = "B" },
            });
            defer ctx.deinit();
            try std.testing.expectEqual(@as(usize, 2), ctx.nodes.len);
            for (ctx.nodes) |cn| {
                try std.testing.expect(cn.node_id == tenant_b_ids[0] or cn.node_id == tenant_b_ids[1]);
            }
        }

        // 5. Cypher CALL db.retrieveContext(..., {filterProperty: 'tenant_id', filterValue: 'B'})
        {
            var cypher_res = try db.query(
                "CALL db.retrieveContext('quantum ledger', {maxNodes: 5, filterProperty: 'tenant_id', filterValue: 'B'}) YIELD nodeId RETURN nodeId",
            );
            defer cypher_res.deinit();
            try std.testing.expectEqual(@as(usize, 2), cypher_res.rows.len);
        }
    }
}

test "context_retrieval & C API v4: numeric [window_start_ms, window_end_ms] surfaces in-window events and C API round-trips all Moat #1 entrypoints" {
    var db_ptr: ?*c_api.lattice_database = null;
    var open_opts = std.mem.zeroes(c_api.lattice_open_options);
    open_opts.create = true;
    open_opts.enable_vector = true;
    open_opts.vector_dimensions = 4;

    try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_open(":memory:", &open_opts, &db_ptr));
    defer _ = c_api.lattice_close(db_ptr);

    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_node_property_index_create(db_ptr, "Event", "code"),
    );
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_node_fts_index_create(db_ptr, "Event", "summary"),
    );

    var txn: ?*c_api.lattice_txn = null;
    try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_begin(db_ptr, .read_write, &txn));

    // Upsert 3 events in distinct temporal windows via C API lattice_node_upsert_by_key
    var ev_early: c_api.lattice_node_id = 0;
    var ev_target: c_api.lattice_node_id = 0;
    var ev_late: c_api.lattice_node_id = 0;
    var created = false;

    const makeStr = struct {
        fn call(s: []const u8) c_api.lattice_value {
            var v = std.mem.zeroes(c_api.lattice_value);
            v.value_type = .string;
            v.data.string_val = .{ .ptr = s.ptr, .len = s.len };
            return v;
        }
    }.call;
    const makeInt = struct {
        fn call(n: i64) c_api.lattice_value {
            var v = std.mem.zeroes(c_api.lattice_value);
            v.value_type = .int;
            v.data.int_val = n;
            return v;
        }
    }.call;

    {
        const k = makeStr("ev-early");
        const props = [_]c_api.lattice_property_entry{
            .{ .key = "summary", .value = makeStr("incident deployment outage report") },
            .{ .key = "valid_from", .value = makeInt(1_000) },
            .{ .key = "valid_to", .value = makeInt(2_000) },
            .{ .key = "tenant_id", .value = makeStr("T1") },
        };
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_node_upsert_by_key(txn, "Event", "code", &k, &props, props.len, &ev_early, &created),
        );
        try std.testing.expect(created);
    }

    {
        // Note: lexical wording does NOT contain "incident", testing pure numeric window seeding!
        const k = makeStr("ev-target");
        const props = [_]c_api.lattice_property_entry{
            .{ .key = "summary", .value = makeStr("bgp router flap in region us-west") },
            .{ .key = "valid_from", .value = makeInt(5_000) },
            .{ .key = "valid_to", .value = makeInt(6_000) },
            .{ .key = "tenant_id", .value = makeStr("T1") },
        };
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_node_upsert_by_key(txn, "Event", "code", &k, &props, props.len, &ev_target, &created),
        );
        try std.testing.expect(created);
    }

    {
        const k = makeStr("ev-late");
        const props = [_]c_api.lattice_property_entry{
            .{ .key = "summary", .value = makeStr("incident postmortem follow-up") },
            .{ .key = "created_at", .value = makeInt(9_500) },
            .{ .key = "tenant_id", .value = makeStr("T2") },
        };
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_node_upsert_by_key(txn, "Event", "code", &k, &props, props.len, &ev_late, &created),
        );
        try std.testing.expect(created);
    }

    // Verify lattice_node_has_vector via C API
    var has_vec = true;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_node_has_vector(txn, ev_target, "embedding", &has_vec),
    );
    try std.testing.expect(!has_vec);

    const vec_target = [_]f32{ 0.5, 0.5, 0.0, 0.0 };
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_node_set_vector(txn, ev_target, "embedding", &vec_target, 4),
    );
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_node_has_vector(txn, ev_target, "embedding", &has_vec),
    );
    try std.testing.expect(has_vec);

    // Verify lattice_edge_assert_temporal via C API
    var temp_opts = std.mem.zeroes(c_api.lattice_temporal_edge_options);
    temp_opts.struct_size = @sizeOf(c_api.lattice_temporal_edge_options);
    temp_opts.source_id = ev_early;
    temp_opts.target_id = ev_target;
    temp_opts.edge_type = "CAUSED";
    temp_opts.valid_from_ms = 5_000;
    var eid_out: c_api.lattice_edge_id = 0;
    var sup_out: u32 = 99;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_edge_assert_temporal(txn, &temp_opts, &eid_out, &sup_out),
    );
    try std.testing.expect(eid_out != 0);
    try std.testing.expectEqual(@as(u32, 0), sup_out);

    try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_commit(txn));

    // Query window [4500, 6500] with window_strict = true via lattice_retrieve_context_v4:
    // even though query_text is "incident" (which matches ev_early and ev_late lexically, NOT ev_target),
    // numeric interval overlap seeds ev_target and strict filtering excludes ev_early and ev_late!
    var ctx_opts = std.mem.zeroes(c_api.lattice_context_options_v4);
    ctx_opts.struct_size = @sizeOf(c_api.lattice_context_options_v4);
    const q = "incident";
    ctx_opts.query_text = q.ptr;
    ctx_opts.query_text_len = q.len;
    ctx_opts.max_hops = 2;
    ctx_opts.max_nodes = 10;
    ctx_opts.max_tokens = 1000;
    ctx_opts.has_window_start = true;
    ctx_opts.window_start_ms = 4_500;
    ctx_opts.has_window_end = true;
    ctx_opts.window_end_ms = 6_500;
    ctx_opts.window_strict = true;
    ctx_opts.filter_property = "tenant_id";
    ctx_opts.filter_value = makeStr("T1");

    var ctx_res: ?*c_api.lattice_context_result = null;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_retrieve_context_v4(db_ptr, &ctx_opts, &ctx_res),
    );
    defer c_api.lattice_context_result_free(ctx_res);

    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_context_result_node_count(ctx_res));
    var got_nid: c_api.lattice_node_id = 0;
    var got_score: f64 = 0.0;
    var got_hop: u16 = 0;
    var got_seed = false;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_context_result_get_node(ctx_res, 0, &got_nid, &got_score, &got_hop, &got_seed),
    );
    try std.testing.expectEqual(ev_target, got_nid);

    // Also verify v3 backwards-compatibility when passed through lattice_retrieve_context_v4 via struct_size!
    var v3_opts = std.mem.zeroes(c_api.lattice_context_options_v3);
    v3_opts.struct_size = @sizeOf(c_api.lattice_context_options_v3);
    v3_opts.query_text = q.ptr;
    v3_opts.query_text_len = q.len;
    v3_opts.max_nodes = 5;
    v3_opts.max_tokens = 1000;
    var v3_res: ?*c_api.lattice_context_result = null;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_retrieve_context_v4(db_ptr, @ptrCast(&v3_opts), &v3_res),
    );
    defer c_api.lattice_context_result_free(v3_res);
    try std.testing.expect(c_api.lattice_context_result_node_count(v3_res) >= 2);
}
