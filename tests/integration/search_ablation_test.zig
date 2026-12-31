//! Integration tests for unified multi-field `BM25F`, phrase proximity, quorum WAND,
//! hybrid RRF, graph incoming-edge authority, parent deduplication, MMR diversity,
//! and Cypher `CALL db.search(queryText[, options])`.

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const Database = lattice.storage.database.Database;
const NodeId = lattice.core.types.NodeId;
const PropertyValue = lattice.core.types.PropertyValue;
const SearchOptions = lattice.graph.search.SearchOptions;
const FieldWeight = lattice.graph.search.FieldWeight;

fn cleanupDbFiles(path: []const u8) void {
    compat.fs.cwd().deleteFile(path) catch {};
    var buf: [512]u8 = undefined;
    if (std.fmt.bufPrint(&buf, "{s}-wal", .{path})) |p| compat.fs.cwd().deleteFile(p) catch {} else |_| {}
    if (std.fmt.bufPrint(&buf, "{s}-journal", .{path})) |p| compat.fs.cwd().deleteFile(p) catch {} else |_| {}
}

test "search: phrase proximity, multi-field BM25F, quorum WAND, hybrid RRF, graph authority, parent dedup, and CALL db.search" {
    const alloc = std.testing.allocator;
    const db_path = "/tmp/lattice_integration_search_ablation_test.ltdb";
    cleanupDbFiles(db_path);
    defer cleanupDbFiles(db_path);

    const db = try Database.open(alloc, db_path, .{
        .create = true,
        .config = .{
            .enable_wal = true,
            .enable_fts = true,
            .enable_vector = true,
            .vector_dimensions = 8,
        },
    });
    defer db.close();

    try db.createNodeFtsIndex("Symbol", "name");
    try db.createNodeFtsIndex("Symbol", "summary");
    try db.createNodeFtsIndex("Symbol", "body");

    var file_core: NodeId = 0;
    var file_alt: NodeId = 0;
    var file_test: NodeId = 0;
    var sym_canonical: NodeId = 0;
    var sym_chunk2: NodeId = 0;
    var sym_scattered: NodeId = 0;
    var sym_comment_noise: NodeId = 0;
    var sym_test_mock: NodeId = 0;
    var sym_partner: NodeId = 0;

    {
        var txn = try db.beginTransaction(.read_write);
        file_core = try db.createNode(&txn, &.{"File"});
        try db.setNodeProperty(&txn, file_core, "path", .{ .string_val = "src/storage/overlay.zig" });

        file_alt = try db.createNode(&txn, &.{"File"});
        try db.setNodeProperty(&txn, file_alt, "path", .{ .string_val = "src/storage/recovery.zig" });

        file_test = try db.createNode(&txn, &.{"File"});
        try db.setNodeProperty(&txn, file_test, "path", .{ .string_val = "tests/mock_overlay.zig" });

        // 1. Scattered-term distractor (repeats phrase words 2x far apart, ~36 words total)
        sym_scattered = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_scattered, "name", .{ .string_val = "diagnostic_sweep_worker" });
        try db.setNodeProperty(&txn, sym_scattered, "summary", .{ .string_val = "Periodic diagnostic counter scan" });
        const scattered_body =
            "replay alpha beta gamma delta epsilon zeta eta theta iota kappa lambda " ++
            "readonly alpha beta gamma delta epsilon zeta eta theta iota kappa " ++
            "overlay alpha beta gamma readonly delta epsilon replay zeta eta overlay";
        const sp_scat = try db.putBlob(&txn, scattered_body, true);
        try db.setNodeProperty(&txn, sym_scattered, "body", .{ .span_val = sp_scat });
        try db.createEdge(&txn, file_alt, sym_scattered, "DEFINES");

        // 2. Comment-stuffed distractor (`vfs` + `checkpoint` repeated 4x in a long body, absent from name/summary)
        sym_comment_noise = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_comment_noise, "name", .{ .string_val = "legacy_flag_shim" });
        try db.setNodeProperty(&txn, sym_comment_noise, "summary", .{ .string_val = "Deprecated flag adapter" });
        const noisy_body =
            "legacy shim alpha beta gamma delta vfs epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi checkpoint " ++
            "alpha beta gamma delta epsilon zeta vfs eta theta iota kappa lambda mu nu xi omicron pi rho sigma checkpoint " ++
            "alpha beta gamma delta epsilon zeta vfs eta theta iota kappa lambda mu nu xi omicron pi rho sigma checkpoint";
        const sp_noisy = try db.putBlob(&txn, noisy_body, true);
        try db.setNodeProperty(&txn, sym_comment_noise, "body", .{ .span_val = sp_noisy });
        try db.createEdge(&txn, file_alt, sym_comment_noise, "DEFINES");

        // 3. Canonical core API symbol (has `vfs` in name, `checkpoint` in summary, contiguous `readonly overlay replay` in Span body, and 18 callers!)
        sym_canonical = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_canonical, "name", .{ .string_val = "vfs_overlay_engine" });
        try db.setNodeProperty(&txn, sym_canonical, "summary", .{ .string_val = "Coordinates checkpoint mount recovery" });
        const canonical_body =
            "buffer page frame header cursor state machine executing readonly overlay replay " ++
            "across committed frames with atomic verification and cold eviction safety " ++
            "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi";
        const sp_can = try db.putBlob(&txn, canonical_body, true);
        try db.setNodeProperty(&txn, sym_canonical, "body", .{ .span_val = sp_can });
        try db.createEdge(&txn, file_core, sym_canonical, "DEFINES");

        // 4. Sibling chunk in the SAME `file_core` (should be collapsed when `max_per_parent = 1`)
        sym_chunk2 = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_chunk2, "name", .{ .string_val = "vfs_overlay_helper_chunk" });
        try db.setNodeProperty(&txn, sym_chunk2, "summary", .{ .string_val = "Internal helper in same file" });
        const sp_chk2 = try db.putBlob(&txn, "helper routine executing readonly overlay replay step two", true);
        try db.setNodeProperty(&txn, sym_chunk2, "body", .{ .span_val = sp_chk2 });
        try db.createEdge(&txn, file_core, sym_chunk2, "DEFINES");

        // 5. Short 0-caller test-mock stub in `file_test` (outranks canonical in raw BM25 unless `authority_weight > 0`)
        sym_test_mock = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_test_mock, "name", .{ .string_val = "mock_overlay_stub" });
        try db.setNodeProperty(&txn, sym_test_mock, "summary", .{ .string_val = "Tiny mock stub" });
        const sp_mock = try db.putBlob(&txn, "mock readonly overlay replay", true);
        try db.setNodeProperty(&txn, sym_test_mock, "body", .{ .span_val = sp_mock });
        try db.createEdge(&txn, file_test, sym_test_mock, "DEFINES");

        // 6. Semantic partner symbol in `file_alt` (matches pure vector query & diversifies across files)
        sym_partner = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_partner, "name", .{ .string_val = "immutable_container_mount" });
        try db.setNodeProperty(&txn, sym_partner, "summary", .{ .string_val = "Restores dirty mount state inside immutable container" });
        const sp_part = try db.putBlob(&txn, "restores uncheckpointed journal state inside container sandbox", true);
        try db.setNodeProperty(&txn, sym_partner, "body", .{ .span_val = sp_part });
        try db.createEdge(&txn, file_alt, sym_partner, "DEFINES");

        // Wire 18 incoming `:CALLS` edges to `sym_canonical` and 10 to `sym_partner`; 0 to `sym_test_mock`!
        for (0..18) |ci| {
            const caller = try db.createNode(&txn, &.{"Caller"});
            try db.createEdge(&txn, caller, sym_canonical, "CALLS");
            if (ci < 10) try db.createEdge(&txn, caller, sym_partner, "CALLS");
        }

        try db.commitTransaction(&txn);
    }

    try db.setNodeVector(sym_canonical, &[_]f32{ 0.95, 0.25, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 });
    try db.setNodeVector(sym_chunk2, &[_]f32{ 0.94, 0.26, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 });
    try db.setNodeVector(sym_partner, &[_]f32{ 0.15, 0.98, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 });
    try db.setNodeVector(sym_scattered, &[_]f32{ 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0 });
    try db.setNodeVector(sym_comment_noise, &[_]f32{ 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0 });
    try db.setNodeVector(sym_test_mock, &[_]f32{ 0.90, 0.20, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0 });

    const body_only = [_]FieldWeight{.{ .property = "body", .weight = 1.0, .b = 0.75 }};

    // (A) #1 Phrase Proximity: among `sym_canonical` vs `sym_scattered`, proximity boosts contiguous phrase above TF=2 scattered words
    {
        var no_prox = try db.search(alloc, "readonly overlay replay", .{
            .label = "Symbol",
            .fields = &body_only,
            .enable_bm25f = false,
            .proximity_boost = 0.0,
            .min_should_match = 1.0,
            .enable_vector = false,
        });
        defer no_prox.deinit();

        var with_prox = try db.search(alloc, "readonly overlay replay", .{
            .label = "Symbol",
            .fields = &body_only,
            .enable_bm25f = false,
            .proximity_boost = 0.85,
            .min_should_match = 1.0,
            .enable_vector = false,
        });
        defer with_prox.deinit();

        var rank_can_before: usize = 99;
        var rank_scat_before: usize = 99;
        for (no_prox.hits, 0..) |h, idx| {
            if (h.node_id == sym_canonical) rank_can_before = idx;
            if (h.node_id == sym_scattered) rank_scat_before = idx;
        }
        try std.testing.expect(rank_scat_before < rank_can_before);

        var rank_can_after: usize = 99;
        var rank_scat_after: usize = 99;
        for (with_prox.hits, 0..) |h, idx| {
            if (h.node_id == sym_canonical) rank_can_after = idx;
            if (h.node_id == sym_scattered) rank_scat_after = idx;
        }
        try std.testing.expect(rank_can_after < rank_scat_after);
    }

    // (B) #2 Multi-Field & Cross-Field Robertson BM25F (`vfs` in `name`, `checkpoint` in `summary`, `eviction` in `body`)
    {
        // Cross-field query `vfs checkpoint eviction`: zero single field contains all 3 words, yet BM25F matches `sym_canonical` at #1!
        var bm25f_cross = try db.search(alloc, "vfs checkpoint eviction", .{
            .label = "Symbol",
            .enable_bm25f = true,
            .min_should_match = 1.0,
            .enable_vector = false,
        });
        defer bm25f_cross.deinit();
        try std.testing.expectEqual(@as(usize, 1), bm25f_cross.hits.len);
        try std.testing.expectEqual(sym_canonical, bm25f_cross.hits[0].node_id);

        // Field weighting (`name^4, summary^2, body^1`): `sym_canonical` outranks `sym_comment_noise` (5x body mentions)!
        var bm25f_weighted = try db.search(alloc, "vfs checkpoint", .{
            .label = "Symbol",
            .enable_bm25f = true,
            .min_should_match = 1.0,
            .enable_vector = false,
        });
        defer bm25f_weighted.deinit();
        try std.testing.expect(bm25f_weighted.hits.len >= 2);
        try std.testing.expectEqual(sym_canonical, bm25f_weighted.hits[0].node_id);
    }

    // (C) #4 Quorum WAND: 6-word natural-language question with absent conversational words still matches!
    {
        var strict_res = try db.search(alloc, "how does readonly overlay replay safely", .{
            .label = "Symbol",
            .min_should_match = 1.0,
            .fuzzy_fallback = false,
            .enable_vector = false,
        });
        defer strict_res.deinit();
        try std.testing.expectEqual(@as(usize, 0), strict_res.hits.len);

        var quorum_res = try db.search(alloc, "how does readonly overlay replay safely", .{
            .label = "Symbol",
            .min_should_match = 0.45,
            .quorum_min_terms = 3,
            .authority_weight = 0.25,
            .authority_edge_type = "CALLS",
            .enable_vector = false,
        });
        defer quorum_res.deinit();
        try std.testing.expect(quorum_res.hits.len >= 1);
        try std.testing.expectEqual(sym_canonical, quorum_res.hits[0].node_id);
    }

    // (D) #5 Graph Authority + Parent File Dedup + Lazy Span Snippet Highlighting
    {
        var graph_res = try db.search(alloc, "readonly overlay replay", .{
            .label = "Symbol",
            .authority_weight = 0.25,
            .authority_edge_type = "CALLS",
            .parent_edge_type = "DEFINES",
            .max_per_parent = 1,
            .highlight_property = "body",
            .enable_vector = false,
        });
        defer graph_res.deinit();

        try std.testing.expect(graph_res.hits.len >= 2);
        // 18-caller `sym_canonical` beats 0-caller `sym_test_mock`!
        try std.testing.expectEqual(sym_canonical, graph_res.hits[0].node_id);
        try std.testing.expect(std.mem.indexOf(u8, graph_res.hits[0].snippet, "<em>") != null);
        // Same-file sibling `sym_chunk2` was deduplicated (`max_per_parent = 1`)!
        for (graph_res.hits) |h| {
            try std.testing.expect(h.node_id != sym_chunk2);
        }
    }

    // (E) #3 End-to-End Cypher `CALL db.search($q, $opts)` + Graph Traversal (`MATCH (f:File)-[:DEFINES]->(node)`)
    {
        var params = std.StringHashMap(PropertyValue).init(alloc);
        defer params.deinit();

        var qvec_vals = [_]PropertyValue{
            .{ .float_val = 0.20 },
            .{ .float_val = 0.96 },
            .{ .float_val = 0.0 },
            .{ .float_val = 0.0 },
            .{ .float_val = 0.0 },
            .{ .float_val = 0.0 },
            .{ .float_val = 0.0 },
            .{ .float_val = 0.0 },
        };
        var opts_entries = [_]PropertyValue.MapEntry{
            .{ .key = "label", .value = .{ .string_val = "Symbol" } },
            .{ .key = "limit", .value = .{ .int_val = 3 } },
            .{ .key = "authority_weight", .value = .{ .float_val = 0.25 } },
            .{ .key = "authority_edge", .value = .{ .string_val = "CALLS" } },
            .{ .key = "parent_edge", .value = .{ .string_val = "DEFINES" } },
            .{ .key = "max_per_parent", .value = .{ .int_val = 1 } },
            .{ .key = "highlight_property", .value = .{ .string_val = "body" } },
            .{ .key = "query_vector", .value = .{ .list_val = &qvec_vals } },
        };
        try params.put("q", .{ .string_val = "restore uncheckpointed container sandbox" });
        try params.put("opts", .{ .map_val = &opts_entries });

        var qres = try db.queryWithParams(
            "CALL db.search($q, $opts) YIELD rank, node, nodeId, score, snippet " ++
                "MATCH (f:File)-[:DEFINES]->(node) " ++
                "RETURN rank, f.path, node.name, nodeId, score, snippet",
            &params,
        );
        defer qres.deinit();

        try std.testing.expect(qres.rows.len >= 1);
        try std.testing.expectEqual(@as(i64, 1), qres.rows[0].values[0].int_val);
        try std.testing.expectEqualStrings("src/storage/recovery.zig", qres.rows[0].values[1].string_val);
        try std.testing.expectEqualStrings("immutable_container_mount", qres.rows[0].values[2].string_val);
        try std.testing.expectEqual(@as(i64, @intCast(sym_partner)), qres.rows[0].values[3].int_val);
        try std.testing.expect(qres.rows[0].values[5].string_val.len > 0);
    }
}
