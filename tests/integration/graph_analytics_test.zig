//! Integration tests for Moat #5: Sub-10ms CSR Graph Analytics & Hierarchical
//! Community Detection (`CALL algo.pageRank`, `CALL algo.louvain`, `CALL algo.leiden`,
//! `CALL algo.wcc`, `CALL algo.degree`) for Global GraphRAG.

const std = @import("std");
const lattice = @import("lattice");
const Database = lattice.storage.database.Database;
const NodeId = lattice.core.types.NodeId;

test "graph analytics: empty and edgeless graphs return deterministic results without division-by-zero" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // 1. Empty graph (0 nodes) returns 0 rows across all 5 CSR analytics procedures.
    for ([_][]const u8{
        "CALL algo.pageRank()",
        "CALL algo.louvain()",
        "CALL algo.leiden()",
        "CALL algo.wcc()",
        "CALL algo.degree()",
    }) |q| {
        var res = try db.query(q);
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 0), res.rows.len);
    }

    // 2. Edgeless graph (3 isolated nodes, 0 edges).
    {
        var r = try db.query("CREATE (:Item {name: 'A'}), (:Item {name: 'B'}), (:Item {name: 'C'})");
        r.deinit();
    }

    {
        var pr = try db.query("CALL algo.pageRank() YIELD node, score, rank RETURN node.name, score, rank ORDER BY rank ASC");
        defer pr.deinit();
        try std.testing.expectEqual(@as(usize, 3), pr.rows.len);
        var sum: f64 = 0.0;
        for (pr.rows, 0..) |row, i| {
            try std.testing.expectApproxEqAbs(@as(f64, 1.0 / 3.0), row.values[1].float_val, 1e-9);
            try std.testing.expectEqual(@as(i64, @intCast(i + 1)), row.values[2].int_val);
            sum += row.values[1].float_val;
        }
        try std.testing.expectApproxEqAbs(@as(f64, 1.0), sum, 1e-9);
    }

    for ([_][]const u8{
        "CALL algo.louvain() YIELD node, communityId, communitySize, modularity RETURN node.name, communityId, communitySize, modularity",
        "CALL algo.leiden() YIELD node, communityId, communitySize, modularity RETURN node.name, communityId, communitySize, modularity",
    }) |q| {
        var cm = try db.query(q);
        defer cm.deinit();
        try std.testing.expectEqual(@as(usize, 3), cm.rows.len);
        for (cm.rows, 0..) |row, i| {
            try std.testing.expectEqual(@as(i64, @intCast(i)), row.values[1].int_val);
            try std.testing.expectEqual(@as(i64, 1), row.values[2].int_val);
            try std.testing.expectEqual(@as(f64, 0.0), row.values[3].float_val);
        }
    }
}

test "graph analytics: CALL algo.pageRank ranks citation star hub highest and probabilities sum to 1.0" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // Foundational hub cited by 6 papers, one of which is itself cited by 2 papers.
    {
        var r = try db.query(
            \\CREATE (hub:Paper {name: 'FoundationalPaper'}),
            \\       (mid:Paper {name: 'SurveyPaper'}),
            \\       (p1:Paper {name: 'App1'}),
            \\       (p2:Paper {name: 'App2'}),
            \\       (p3:Paper {name: 'App3'}),
            \\       (p4:Paper {name: 'App4'}),
            \\       (p5:Paper {name: 'App5'}),
            \\       (l1:Paper {name: 'FollowUp1'}),
            \\       (l2:Paper {name: 'FollowUp2'})
            \\CREATE (mid)-[:CITES]->(hub),
            \\       (p1)-[:CITES]->(hub),
            \\       (p2)-[:CITES]->(hub),
            \\       (p3)-[:CITES]->(hub),
            \\       (p4)-[:CITES]->(hub),
            \\       (p5)-[:CITES]->(hub),
            \\       (l1)-[:CITES]->(mid),
            \\       (l2)-[:CITES]->(mid)
        );
        r.deinit();
    }

    var pr = try db.query(
        \\CALL algo.pageRank({damping: 0.85, maxIterations: 50, tolerance: 0.0000001})
        \\YIELD node, nodeId, score, rank
        \\RETURN node.name, nodeId, score, rank
    );
    defer pr.deinit();

    try std.testing.expectEqual(@as(usize, 9), pr.rows.len);
    // FoundationalPaper is #1, SurveyPaper is #2.
    try std.testing.expectEqualStrings("FoundationalPaper", pr.rows[0].values[0].string_val);
    try std.testing.expectEqual(@as(i64, 1), pr.rows[0].values[3].int_val);
    try std.testing.expectEqualStrings("SurveyPaper", pr.rows[1].values[0].string_val);
    try std.testing.expectEqual(@as(i64, 2), pr.rows[1].values[3].int_val);
    try std.testing.expect(pr.rows[0].values[2].float_val > pr.rows[1].values[2].float_val);

    var total_score: f64 = 0.0;
    for (pr.rows, 0..) |row, idx| {
        try std.testing.expectEqual(@as(i64, @intCast(idx + 1)), row.values[3].int_val);
        total_score += row.values[2].float_val;
    }
    try std.testing.expectApproxEqAbs(@as(f64, 1.0), total_score, 1e-6);

    // maxResults truncation returns top-K in rank order.
    var top2 = try db.query("CALL algo.pageRank({maxResults: 2}) YIELD node, rank RETURN node.name, rank");
    defer top2.deinit();
    try std.testing.expectEqual(@as(usize, 2), top2.rows.len);
    try std.testing.expectEqualStrings("FoundationalPaper", top2.rows[0].values[0].string_val);
    try std.testing.expectEqualStrings("SurveyPaper", top2.rows[1].values[0].string_val);
}

test "graph analytics: CALL algo.louvain and CALL algo.leiden separate barbell cliques with Q > 0.3 and connected Leiden communities" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // Two planted cliques of sizes 5 ('ML_*') and 4 ('DB_*') connected by a single bridge edge.
    {
        var r = try db.query(
            \\CREATE (a1:Concept {name: 'ML_1'}),
            \\       (a2:Concept {name: 'ML_2'}),
            \\       (a3:Concept {name: 'ML_3'}),
            \\       (a4:Concept {name: 'ML_4'}),
            \\       (a5:Concept {name: 'ML_5'}),
            \\       (b1:Concept {name: 'DB_1'}),
            \\       (b2:Concept {name: 'DB_2'}),
            \\       (b3:Concept {name: 'DB_3'}),
            \\       (b4:Concept {name: 'DB_4'})
            \\CREATE (a1)-[:CO_OCCURS]->(a2), (a1)-[:CO_OCCURS]->(a3), (a1)-[:CO_OCCURS]->(a4), (a1)-[:CO_OCCURS]->(a5),
            \\       (a2)-[:CO_OCCURS]->(a3), (a2)-[:CO_OCCURS]->(a4), (a2)-[:CO_OCCURS]->(a5),
            \\       (a3)-[:CO_OCCURS]->(a4), (a3)-[:CO_OCCURS]->(a5),
            \\       (a4)-[:CO_OCCURS]->(a5),
            \\       (b1)-[:CO_OCCURS]->(b2), (b1)-[:CO_OCCURS]->(b3), (b1)-[:CO_OCCURS]->(b4),
            \\       (b2)-[:CO_OCCURS]->(b3), (b2)-[:CO_OCCURS]->(b4),
            \\       (b3)-[:CO_OCCURS]->(b4),
            \\       (a1)-[:CO_OCCURS]->(b1)
        );
        r.deinit();
    }

    for ([_][]const u8{ "algo.louvain", "algo.leiden" }) |proc_name| {
        const q = try std.fmt.allocPrint(
            allocator,
            "CALL {s}() YIELD node, nodeId, communityId, communitySize, modularity RETURN node.name, communityId, communitySize, modularity",
            .{proc_name},
        );
        defer allocator.free(q);

        var res = try db.query(q);
        defer res.deinit();
        try std.testing.expectEqual(@as(usize, 9), res.rows.len);

        for (res.rows) |row| {
            const name = row.values[0].string_val;
            const cid = row.values[1].int_val;
            const csize = row.values[2].int_val;
            const modularity = row.values[3].float_val;

            try std.testing.expect(modularity > 0.35 and modularity <= 1.0);
            if (std.mem.startsWith(u8, name, "ML_")) {
                try std.testing.expectEqual(@as(i64, 0), cid);
                try std.testing.expectEqual(@as(i64, 5), csize);
            } else {
                try std.testing.expectEqual(@as(i64, 1), cid);
                try std.testing.expectEqual(@as(i64, 4), csize);
            }
        }
    }

    // Global GraphRAG community rollup query grouping members per Leiden community.
    {
        var rollup = try db.query(
            \\CALL algo.leiden({resolution: 1.0})
            \\YIELD node, communityId, communitySize
            \\RETURN communityId, communitySize, count(node) AS memberCount
            \\ORDER BY communityId ASC
        );
        defer rollup.deinit();
        try std.testing.expectEqual(@as(usize, 2), rollup.rows.len);
        try std.testing.expectEqual(@as(i64, 0), rollup.rows[0].values[0].int_val);
        try std.testing.expectEqual(@as(i64, 5), rollup.rows[0].values[1].int_val);
        try std.testing.expectEqual(@as(i64, 5), rollup.rows[0].values[2].int_val);
        try std.testing.expectEqual(@as(i64, 1), rollup.rows[1].values[0].int_val);
        try std.testing.expectEqual(@as(i64, 4), rollup.rows[1].values[1].int_val);
        try std.testing.expectEqual(@as(i64, 4), rollup.rows[1].values[2].int_val);
    }

    // Add a bridge-trap subgraph and verify every Leiden community returned via Cypher is connected.
    {
        var r = try db.query(
            \\CREATE (c1:Concept {name: 'C1'}), (c2:Concept {name: 'C2'}), (c3:Concept {name: 'C3'}),
            \\       (d1:Concept {name: 'D1'}), (d2:Concept {name: 'D2'}), (d3:Concept {name: 'D3'}),
            \\       (e1:Concept {name: 'E1'}), (e2:Concept {name: 'E2'}), (e3:Concept {name: 'E3'}), (e4:Concept {name: 'E4'}),
            \\       (br:Concept {name: 'Bridge'})
            \\CREATE (c1)-[:CO_OCCURS]->(c2), (c2)-[:CO_OCCURS]->(c3), (c1)-[:CO_OCCURS]->(c3),
            \\       (d1)-[:CO_OCCURS]->(d2), (d2)-[:CO_OCCURS]->(d3), (d1)-[:CO_OCCURS]->(d3),
            \\       (e1)-[:CO_OCCURS]->(e2), (e1)-[:CO_OCCURS]->(e3), (e1)-[:CO_OCCURS]->(e4),
            \\       (e2)-[:CO_OCCURS]->(e3), (e2)-[:CO_OCCURS]->(e4), (e3)-[:CO_OCCURS]->(e4),
            \\       (br)-[:CO_OCCURS]->(c1), (br)-[:CO_OCCURS]->(d1),
            \\       (br)-[:CO_OCCURS]->(e1), (br)-[:CO_OCCURS]->(e2), (br)-[:CO_OCCURS]->(e3)
        );
        r.deinit();
    }

    var leiden_rows = try db.query("CALL algo.leiden() YIELD nodeId, communityId RETURN nodeId, communityId");
    defer leiden_rows.deinit();

    var csr = try lattice.graph.analytics.CsrGraph.build(allocator, db, null, null, null);
    defer csr.deinit();

    var comm_map = std.AutoHashMap(NodeId, i64).init(allocator);
    defer comm_map.deinit();
    var max_cid: i64 = -1;
    for (leiden_rows.rows) |row| {
        const nid: NodeId = @intCast(row.values[0].int_val);
        const cid = row.values[1].int_val;
        try comm_map.put(nid, cid);
        if (cid > max_cid) max_cid = cid;
    }

    var cid: i64 = 0;
    while (cid <= max_cid) : (cid += 1) {
        var members: std.ArrayList(u32) = .empty;
        defer members.deinit(allocator);
        for (0..csr.nodeCount()) |u_usize| {
            const u: u32 = @intCast(u_usize);
            if (comm_map.get(csr.nodeId(u)).? == cid) {
                try members.append(allocator, u);
            }
        }
        if (members.items.len <= 1) continue;

        var visited = std.AutoHashMap(u32, void).init(allocator);
        defer visited.deinit();
        var queue: std.ArrayList(u32) = .empty;
        defer queue.deinit(allocator);

        try visited.put(members.items[0], {});
        try queue.append(allocator, members.items[0]);
        var head: usize = 0;
        while (head < queue.items.len) : (head += 1) {
            const u = queue.items[head];
            for (csr.undirNeighbors(u)) |v| {
                if (!visited.contains(v) and comm_map.get(csr.nodeId(v)).? == cid) {
                    try visited.put(v, {});
                    try queue.append(allocator, v);
                }
            }
        }
        try std.testing.expectEqual(members.items.len, visited.count());
    }
}

test "graph analytics: CALL algo.wcc CALL algo.degree label/relationshipType filters and GDS hints" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // Build 3 disconnected `:Service` clusters (sizes 4, 2, 1), plus an `:Infra` hub linked via `:DEPLOYED_ON`.
    {
        var r = try db.query(
            \\CREATE (s1:Service {name: 'Auth'}),
            \\       (s2:Service {name: 'Gateway'}),
            \\       (s3:Service {name: 'Billing'}),
            \\       (s4:Service {name: 'Ledger'}),
            \\       (s5:Service {name: 'Search'}),
            \\       (s6:Service {name: 'Indexer'}),
            \\       (s7:Service {name: 'Audit'}),
            \\       (inf:Infra {name: 'K8sCluster'})
            \\CREATE (s2)-[:CALLS]->(s1),
            \\       (s3)-[:CALLS]->(s1),
            \\       (s4)-[:CALLS]->(s1),
            \\       (s2)-[:CALLS]->(s3),
            \\       (s5)-[:CALLS]->(s6),
            \\       (s1)-[:DEPLOYED_ON]->(inf),
            \\       (s5)-[:DEPLOYED_ON]->(inf),
            \\       (s7)-[:DEPLOYED_ON]->(inf)
        );
        r.deinit();
    }

    // 1. Disconnected subgraphs separate accurately in `CALL algo.wcc({label: 'Service', relationshipType: 'CALLS'})`.
    {
        var wcc_res = try db.query(
            \\CALL algo.wcc({label: 'Service', relationshipType: 'CALLS'})
            \\YIELD node, componentId, componentSize
            \\RETURN node.name, componentId, componentSize
        );
        defer wcc_res.deinit();
        try std.testing.expectEqual(@as(usize, 7), wcc_res.rows.len);

        // Component 0 has size 4 (Auth, Gateway, Billing, Ledger)
        for (wcc_res.rows[0..4]) |row| {
            try std.testing.expectEqual(@as(i64, 0), row.values[1].int_val);
            try std.testing.expectEqual(@as(i64, 4), row.values[2].int_val);
        }
        // Component 1 has size 2 (Search, Indexer)
        for (wcc_res.rows[4..6]) |row| {
            try std.testing.expectEqual(@as(i64, 1), row.values[1].int_val);
            try std.testing.expectEqual(@as(i64, 2), row.values[2].int_val);
        }
        // Component 2 has size 1 (Audit)
        try std.testing.expectEqualStrings("Audit", wcc_res.rows[6].values[0].string_val);
        try std.testing.expectEqual(@as(i64, 2), wcc_res.rows[6].values[1].int_val);
        try std.testing.expectEqual(@as(i64, 1), wcc_res.rows[6].values[2].int_val);
    }

    // 2. `CALL algo.degree({maxResults: 5})` and label / relationshipType / direction filtering.
    {
        var deg5 = try db.query(
            \\CALL algo.degree({maxResults: 5})
            \\YIELD node, nodeId, inDegree, outDegree, degree
            \\RETURN node.name, inDegree, outDegree, degree
        );
        defer deg5.deinit();
        try std.testing.expectEqual(@as(usize, 5), deg5.rows.len);
        // 'Auth' has 3 incoming CALLS + 1 outgoing DEPLOYED_ON = total degree 4 (#1).
        try std.testing.expectEqualStrings("Auth", deg5.rows[0].values[0].string_val);
        try std.testing.expectEqual(@as(i64, 3), deg5.rows[0].values[1].int_val);
        try std.testing.expectEqual(@as(i64, 1), deg5.rows[0].values[2].int_val);
        try std.testing.expectEqual(@as(i64, 4), deg5.rows[0].values[3].int_val);

        var deg_filtered = try db.query(
            \\CALL algo.degree({maxResults: 3, direction: 'incoming', label: 'Service', relationshipType: 'CALLS'})
            \\YIELD node, inDegree, outDegree, degree
            \\RETURN node.name, inDegree, outDegree, degree
        );
        defer deg_filtered.deinit();
        try std.testing.expectEqual(@as(usize, 3), deg_filtered.rows.len);
        try std.testing.expectEqualStrings("Auth", deg_filtered.rows[0].values[0].string_val);
        try std.testing.expectEqual(@as(i64, 3), deg_filtered.rows[0].values[1].int_val);
        try std.testing.expectEqual(@as(i64, 0), deg_filtered.rows[0].values[2].int_val);
        try std.testing.expectEqual(@as(i64, 3), deg_filtered.rows[0].values[3].int_val);
    }

    // 3. Actionable planner hint when an agent hallucinates Neo4j GDS procedures (`gds.*`).
    {
        var bad = try db.queryDetailed("CALL gds.leiden.stream('myGraph') YIELD nodeId, communityId RETURN nodeId, communityId");
        defer bad.deinit();
        try std.testing.expect(bad == .failure);
        try std.testing.expectEqual(lattice.storage.database.QueryFailureStage.plan, bad.failure.stage);
        try std.testing.expect(std.mem.indexOf(u8, bad.failure.message, "algo.pageRank()") != null);
        try std.testing.expect(std.mem.indexOf(u8, bad.failure.message, "algo.leiden()") != null);
        try std.testing.expect(std.mem.indexOf(u8, bad.failure.message, "algo.louvain()") != null);
        try std.testing.expect(std.mem.indexOf(u8, bad.failure.message, "algo.wcc()") != null);
        try std.testing.expect(std.mem.indexOf(u8, bad.failure.message, "algo.degree()") != null);
    }
}
