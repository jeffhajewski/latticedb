//! Integration tests for Cypher `CALL db.metrics()`, `CALL algo.ppr(...)`,
//! `CALL algo.shortestPath(...)`, and `CALL db.retrieveContext(...)`.

const std = @import("std");
const lattice = @import("lattice");
const Database = lattice.storage.database.Database;

test "cypher CALL db.metrics algo.ppr algo.shortestPath and db.retrieveContext compose with YIELD MATCH and WHERE" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    try db.createNodeFtsIndex("Concept", "summary");

    // Build a small knowledge graph:
    //   (a:Concept 'Observability') -[:DEPENDS_ON]-> (b:Concept 'Histograms') -[:FEEDS]-> (c:Concept 'Prometheus')
    //   (a) -[:MENTIONS]-> (hub:Concept 'GenericHub') -> 20 noise leaves
    {
        var r = try db.query(
            \\CREATE (a:Concept {name: 'Observability', summary: 'lock free observability telemetry'}),
            \\       (b:Concept {name: 'Histograms', summary: 'microsecond latency percentile buckets'}),
            \\       (c:Concept {name: 'Prometheus', summary: 'openmetrics scrape endpoint'}),
            \\       (hub:Concept {name: 'GenericHub', summary: 'general hub'})
            \\CREATE (a)-[:DEPENDS_ON {weight: 10}]->(b),
            \\       (b)-[:FEEDS {weight: 5}]->(c),
            \\       (a)-[:DEPENDS_ON {weight: 1}]->(hub)
            \\FOREACH (i IN range(1, 20) | CREATE (hub)-[:NOISE]->(:Leaf {idx: i}))
        );
        r.deinit();
    }

    // 1. CALL db.metrics() with YIELD + WHERE filter
    {
        var m = try db.query("CALL db.metrics() YIELD name, category, value WHERE category = 'graph' AND name = 'nodes' RETURN value");
        defer m.deinit();
        try std.testing.expectEqual(@as(usize, 1), m.rows.len);
        try std.testing.expectEqual(@as(i64, 24), m.rows[0].values[0].int_val);
    }

    // 2. CALL algo.ppr(seed_node, options) chained after MATCH AND joining yielded `node` in a follow-up MATCH!
    {
        var ppr = try db.query(
            \\MATCH (s:Concept {name: 'Observability'})
            \\CALL algo.ppr(s, {max_hops: 2, penalize_hubs: true, max_results: 5})
            \\YIELD node, score, hop, isSeed
            \\WHERE NOT isSeed AND node:Concept
            \\RETURN node.name, hop, score
            \\ORDER BY score DESC
        );
        defer ppr.deinit();
        try std.testing.expect(ppr.rows.len >= 2);
        // Specific bridge 'Histograms' outranks noisy 20-degree 'GenericHub' under penalize_hubs!
        try std.testing.expectEqualStrings("Histograms", ppr.rows[0].values[0].string_val);
    }

    // 3. CALL algo.shortestPath(source, target, options) returning ordered steps + real node/edge entities
    {
        var sp = try db.query(
            \\MATCH (src:Concept {name: 'Observability'}), (dst:Concept {name: 'Prometheus'})
            \\CALL algo.shortestPath(src, dst, {max_hops: 4, relationship_types: ['DEPENDS_ON', 'FEEDS']})
            \\YIELD step, node, edge, relationshipType
            \\RETURN step, node.name, relationshipType, edge.weight
            \\ORDER BY step ASC
        );
        defer sp.deinit();
        try std.testing.expectEqual(@as(usize, 3), sp.rows.len);

        try std.testing.expectEqual(@as(i64, 0), sp.rows[0].values[0].int_val);
        try std.testing.expectEqualStrings("Observability", sp.rows[0].values[1].string_val);
        try std.testing.expect(sp.rows[0].values[2] == .null_val);

        try std.testing.expectEqual(@as(i64, 1), sp.rows[1].values[0].int_val);
        try std.testing.expectEqualStrings("Histograms", sp.rows[1].values[1].string_val);
        try std.testing.expectEqualStrings("DEPENDS_ON", sp.rows[1].values[2].string_val);
        try std.testing.expectEqual(@as(i64, 10), sp.rows[1].values[3].int_val);

        try std.testing.expectEqual(@as(i64, 2), sp.rows[2].values[0].int_val);
        try std.testing.expectEqualStrings("Prometheus", sp.rows[2].values[1].string_val);
        try std.testing.expectEqualStrings("FEEDS", sp.rows[2].values[2].string_val);
        try std.testing.expectEqual(@as(i64, 5), sp.rows[2].values[3].int_val);
    }

    // 4. CALL db.retrieveContext(queryText, options) returning ranked subgraph nodes + rendered prompt block
    {
        var ctx = try db.query(
            \\CALL db.retrieveContext('observability telemetry', {max_nodes: 4, max_tokens: 600, max_hops: 2})
            \\YIELD rank, node, score, isSeed, renderedText, estimatedTokens
            \\RETURN rank, node.name, isSeed, estimatedTokens, renderedText
            \\ORDER BY rank ASC
        );
        defer ctx.deinit();
        try std.testing.expect(ctx.rows.len >= 2);
        try std.testing.expectEqual(@as(i64, 1), ctx.rows[0].values[0].int_val);
        try std.testing.expectEqualStrings("Observability", ctx.rows[0].values[1].string_val);
        try std.testing.expect(ctx.rows[0].values[2].bool_val);
        try std.testing.expect(ctx.rows[0].values[3].int_val > 0);
        try std.testing.expect(std.mem.indexOf(u8, ctx.rows[0].values[4].string_val, "Observability") != null);
    }

    // 5. Planner validation for argument arity
    {
        var bad = try db.queryDetailed("CALL algo.ppr()");
        defer bad.deinit();
        try std.testing.expect(bad == .failure);
        try std.testing.expectEqual(lattice.storage.database.QueryFailureStage.plan, bad.failure.stage);
    }
}
