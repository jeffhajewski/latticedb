//! Integration tests for Forward-Push Local PPR & budgeted GraphRAG context retrieval.

const std = @import("std");
const lattice = @import("lattice");
const Database = lattice.storage.database.Database;
const context_mod = lattice.graph.context;

test "context_retrieval: forward-push PPR ranks specific bridge entity above noisy super-hub" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    var txn = try db.beginTransaction(.read_write);
    errdefer db.abortTransaction(&txn) catch {};

    // Seed A and Seed B both connect to a tight 2-node specific bridge AND to a noisy 40-degree super-hub.
    const seed_a = try db.createNode(&txn, &[_][]const u8{"Concept"});
    const seed_b = try db.createNode(&txn, &[_][]const u8{"Concept"});
    const specific_bridge = try db.createNode(&txn, &[_][]const u8{"Bridge"});
    const super_hub = try db.createNode(&txn, &[_][]const u8{"Hub"});

    _ = try db.createEdgeAndGetId(&txn, seed_a, specific_bridge, "RELATES_TO");
    _ = try db.createEdgeAndGetId(&txn, seed_b, specific_bridge, "RELATES_TO");
    _ = try db.createEdgeAndGetId(&txn, seed_a, super_hub, "MENTIONS");
    _ = try db.createEdgeAndGetId(&txn, seed_b, super_hub, "MENTIONS");

    for (0..45) |_| {
        const noise = try db.createNode(&txn, &[_][]const u8{"Noise"});
        _ = try db.createEdgeAndGetId(&txn, super_hub, noise, "MENTIONS");
    }

    try db.commitTransaction(&txn);

    const seeds = [_]context_mod.PprSeed{
        .{ .node_id = seed_a, .weight = 1.0 },
        .{ .node_id = seed_b, .weight = 1.0 },
    };

    const ranked = try db.personalizedPageRank(allocator, &seeds, .{
        .damping = 0.85,
        .epsilon = 1e-5,
        .max_hops = 2,
        .max_results = 10,
        .penalize_hubs = true,
    });
    defer allocator.free(ranked);

    try std.testing.expect(ranked.len >= 4);

    var bridge_score: f64 = 0.0;
    var hub_score: f64 = 0.0;
    for (ranked) |item| {
        if (item.node_id == specific_bridge) {
            bridge_score = item.score;
            try std.testing.expectEqual(@as(u16, 1), item.hop);
            try std.testing.expect(!item.is_seed);
        } else if (item.node_id == super_hub) {
            hub_score = item.score;
        }
    }
    try std.testing.expect(bridge_score > 0.0);
    try std.testing.expect(bridge_score > hub_score);
}

test "context_retrieval: hybrid FTS + scoped vector + RRF + PPR + token budget + temporal validity" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    try db.createNodeFtsIndex("Memory", "text");
    try db.createNodeVectorIndex("Memory", "emb", .{
        .dimensions = 4,
        .metric = .cosine,
        .m = 8,
        .ef_construction = 32,
    });

    var txn = try db.beginTransaction(.read_write);
    errdefer db.abortTransaction(&txn) catch {};

    // Node 1: BM25 match (active from t=1000, superseded at t=2000)
    const old_mem = try db.createNode(&txn, &[_][]const u8{"Memory"});
    try db.setNodeProperty(&txn, old_mem, "text", .{ .string_val = "Project Apollo uses PostgreSQL for billing" });
    try db.setNodeProperty(&txn, old_mem, "valid_from", .{ .int_val = 1000 });
    try db.setNodeProperty(&txn, old_mem, "valid_to", .{ .int_val = 2000 });
    try db.setNodeProperty(&txn, old_mem, "emb", .{ .vector_val = &[_]f32{ 1.0, 0.1, 0.0, 0.0 } });

    // Node 2: Current active memory (valid from t=2000, valid_to absent/null)
    const cur_mem = try db.createNode(&txn, &[_][]const u8{"Memory"});
    try db.setNodeProperty(&txn, cur_mem, "text", .{ .string_val = "Project Apollo migrated billing storage to LatticeDB" });
    try db.setNodeProperty(&txn, cur_mem, "valid_from", .{ .int_val = 2000 });
    try db.setNodeProperty(&txn, cur_mem, "emb", .{ .vector_val = &[_]f32{ 0.95, 0.2, 0.0, 0.0 } });

    // Node 3: 1-hop connected architecture decision (only reachable via graph PPR, no FTS keywords or vector)
    const arch_doc = try db.createNode(&txn, &[_][]const u8{"Decision"});
    try db.setNodeProperty(&txn, arch_doc, "title", .{ .string_val = "ADR-42 Single-File Embedded Deployment" });
    try db.setNodeProperty(&txn, arch_doc, "owner", .{ .string_val = "Platform Team" });

    const edge_id = try db.createEdgeAndGetId(&txn, cur_mem, arch_doc, "JUSTIFIED_BY");
    try db.setEdgePropertyById(&txn, edge_id, "confidence", .{ .float_val = 0.98 });

    try db.commitTransaction(&txn);

    // 1. Active-only hybrid retrieval should surface cur_mem AND 1-hop arch_doc + connecting JUSTIFIED_BY edge, excluding old_mem!
    var res = try db.retrieveContext(allocator, .{
        .query_text = "Project Apollo billing",
        .query_vector = &[_]f32{ 1.0, 0.15, 0.0, 0.0 },
        .max_hops = 2,
        .max_nodes = 10,
        .max_tokens = 500,
        .active_only = true,
    });
    defer res.deinit();

    var saw_old = false;
    var saw_cur = false;
    var saw_arch = false;
    for (res.nodes) |n| {
        if (n.node_id == old_mem) saw_old = true;
        if (n.node_id == cur_mem) saw_cur = true;
        if (n.node_id == arch_doc) saw_arch = true;
    }
    try std.testing.expect(!saw_old);
    try std.testing.expect(saw_cur);
    try std.testing.expect(saw_arch);
    try std.testing.expectEqual(@as(usize, 1), res.edges.len);
    try std.testing.expectEqualStrings("JUSTIFIED_BY", res.edges[0].edge_type);
    try std.testing.expect(std.mem.indexOf(u8, res.rendered_text, "ADR-42 Single-File Embedded Deployment") != null);
    try std.testing.expect(std.mem.indexOf(u8, res.json, "\"JUSTIFIED_BY\"") != null);

    // 2. Point-in-time retrieval at t=1500 should return old_mem and NOT cur_mem!
    var past_res = try db.retrieveContext(allocator, .{
        .query_text = "Project Apollo billing",
        .as_of_ms = 1500,
        .max_hops = 2,
        .max_nodes = 10,
        .max_tokens = 500,
    });
    defer past_res.deinit();

    var past_saw_old = false;
    var past_saw_cur = false;
    for (past_res.nodes) |n| {
        if (n.node_id == old_mem) past_saw_old = true;
        if (n.node_id == cur_mem) past_saw_cur = true;
    }
    try std.testing.expect(past_saw_old);
    try std.testing.expect(!past_saw_cur);

    // 3. Tight token budget marks truncated = true and caps estimated_tokens.
    var tight_res = try db.retrieveContext(allocator, .{
        .query_text = "Project Apollo billing",
        .max_hops = 2,
        .max_nodes = 10,
        .max_tokens = 45,
    });
    defer tight_res.deinit();
    try std.testing.expect(tight_res.truncated);
    try std.testing.expectEqual(@as(usize, 1), tight_res.nodes.len);
}

test "context_retrieval: Ebbinghaus recency half-life decay and importance weighting re-rank PPR candidates" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    try db.createNodeFtsIndex("Memory", "text");

    var txn = try db.beginTransaction(.read_write);
    errdefer db.abortTransaction(&txn) catch {};

    const day_ms: i64 = 86_400_000;
    const now_ms: i64 = 100 * day_ms;

    // Stale memory (30 days old, low importance)
    const stale_id = try db.createNode(&txn, &[_][]const u8{"Memory"});
    try db.setNodeProperty(&txn, stale_id, "text", .{ .string_val = "Deployment architecture runbook" });
    try db.setNodeProperty(&txn, stale_id, "valid_from", .{ .int_val = now_ms - 30 * day_ms });
    try db.setNodeProperty(&txn, stale_id, "importance", .{ .float_val = 0.1 });

    // Fresh critical memory (today, high importance)
    const fresh_id = try db.createNode(&txn, &[_][]const u8{"Memory"});
    try db.setNodeProperty(&txn, fresh_id, "text", .{ .string_val = "Deployment architecture runbook update" });
    try db.setNodeProperty(&txn, fresh_id, "valid_from", .{ .int_val = now_ms });
    try db.setNodeProperty(&txn, fresh_id, "importance", .{ .float_val = 2.0 });

    try db.commitTransaction(&txn);

    // With 3-day half-life + importance_weight=1.0, fresh_id outranks stale_id decisively
    var res = try db.retrieveContext(allocator, .{
        .query_text = "Deployment architecture runbook",
        .recency_half_life_ms = @intCast(3 * day_ms),
        .reference_time_ms = now_ms,
        .importance_property = "importance",
        .importance_weight = 1.0,
    });
    defer res.deinit();

    try std.testing.expectEqual(@as(usize, 2), res.nodes.len);
    try std.testing.expectEqual(fresh_id, res.nodes[0].node_id);
    try std.testing.expect(res.nodes[0].score > res.nodes[1].score * 10.0);

    // Also verify Cypher CALL db.retrieveContext passes recency & importance options
    var cypher_res = try db.query("CALL db.retrieveContext('Deployment architecture runbook', {recency_half_life_ms: 259200000, reference_time_ms: 8640000000, importance_property: 'importance', importance_weight: 1.0}) YIELD nodeId, score RETURN nodeId, score");
    defer cypher_res.deinit();
    try std.testing.expectEqual(@as(usize, 2), cypher_res.rows.len);
    try std.testing.expectEqual(@as(i64, @intCast(fresh_id)), cypher_res.rows[0].values[0].int_val);
}
