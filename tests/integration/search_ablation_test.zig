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

test "search: Block-Max WAND (BMW1) multi-page posting chain matches exhaustive BM25 bit-for-bit including deletes" {
    const alloc = std.testing.allocator;
    const db_path = "/tmp/lattice_integration_bmw1_parity_test.ltdb";
    cleanupDbFiles(db_path);
    defer cleanupDbFiles(db_path);

    const db = try Database.open(alloc, db_path, .{
        .create = true,
        .config = .{
            .enable_wal = true,
            .enable_fts = true,
        },
    });
    defer db.close();

    try db.createNodeFtsIndex("Doc", "body");

    const doc_count: usize = 1600;
    var doc_ids = try alloc.alloc(NodeId, doc_count);
    defer alloc.free(doc_ids);

    // Populate >1,600 documents sharing `bmwtarget` across multiple 4 KB `fts_posting` v2 pages
    // and >25 64-entry `BMW1` blocks, putting high-TF short winners near the tail so early-seeded
    // thresholds exercise both whole-block and whole-page `BMW1` skipping AND late block entry!
    {
        var prng = std.Random.DefaultPrng.init(0x424D_5731);
        const rng = prng.random();
        var text_buf: std.ArrayListUnmanaged(u8) = .empty;
        defer text_buf.deinit(alloc);

        var batch_start: usize = 0;
        while (batch_start < doc_count) : (batch_start += 400) {
            var txn = try db.beginTransaction(.read_write);
            const batch_end = @min(doc_count, batch_start + 400);
            for (batch_start..batch_end) |i| {
                text_buf.clearRetainingCapacity();
                // Most middle blocks have tf=1 and long filler (low upper bound -> skipped by BMW1!);
                // specific tail docs (`i >= 1450 and i % 17 == 0`) have tf=6 and short length -> must win!
                const tf: usize = if (i >= 1450 and i % 17 == 0)
                    6
                else if (i < 80 and i % 11 == 0)
                    4
                else
                    1 + (rng.uintLessThan(usize, 2));
                const filler: usize = if (tf >= 4) 4 else 40 + rng.uintLessThan(usize, 90);

                for (0..tf) |_| try text_buf.appendSlice(alloc, "bmwtarget ");
                for (0..filler) |f| {
                    const words = [_][]const u8{ "alpha ", "beta ", "gamma ", "delta ", "epsilon ", "zeta " };
                    try text_buf.appendSlice(alloc, words[(i + f) % words.len]);
                }
                // Add one rare word so corpus has >1 term and positive IDF.
                if (i % 5 == 0) try text_buf.appendSlice(alloc, "extraanchor");

                const nid = try db.createNode(&txn, &.{"Doc"});
                try db.setNodeProperty(&txn, nid, "body", .{ .string_val = text_buf.items });
                doc_ids[i] = nid;
            }
            try db.commitTransaction(&txn);
        }
        // Add 200 docs WITHOUT `bmwtarget` so `bmwtarget` has strictly positive BM25 IDF!
        {
            var txn = try db.beginTransaction(.read_write);
            for (0..200) |_| {
                const nid = try db.createNode(&txn, &.{"Doc"});
                try db.setNodeProperty(&txn, nid, "body", .{ .string_val = "unrelated corpus background document tokens" });
            }
            try db.commitTransaction(&txn);
        }
    }

    // 1. Compare `limit = 10` (BMW1 Block-Max WAND active) against `limit = maxInt(u32)` (exhaustive full scan)!
    {
        const wand_top = try db.ftsSearchIndex(.node, "Doc", "body", "bmwtarget", 10);
        defer db.freeFtsSearchResults(wand_top);
        const full_all = try db.ftsSearchIndex(.node, "Doc", "body", "bmwtarget", std.math.maxInt(u32));
        defer db.freeFtsSearchResults(full_all);

        try std.testing.expectEqual(@as(usize, doc_count), full_all.len);
        try std.testing.expectEqual(@as(usize, 10), wand_top.len);
        for (wand_top, full_all[0..10]) |w, e| {
            try std.testing.expectEqual(e.doc_id, w.doc_id);
            try std.testing.expectApproxEqAbs(e.score, w.score, 1e-6);
        }
    }

    // 2. Delete top-3 winners (invalidating `BMW1` on their pages via `clearSkipPointers`) and re-verify exact parity!
    {
        const before = try db.ftsSearchIndex(.node, "Doc", "body", "bmwtarget", 5);
        defer db.freeFtsSearchResults(before);
        var txn = try db.beginTransaction(.read_write);
        for (before[0..3]) |hit| {
            try db.deleteNode(&txn, hit.doc_id);
        }
        try db.commitTransaction(&txn);

        const wand_after = try db.ftsSearchIndex(.node, "Doc", "body", "bmwtarget", 10);
        defer db.freeFtsSearchResults(wand_after);
        const full_after = try db.ftsSearchIndex(.node, "Doc", "body", "bmwtarget", std.math.maxInt(u32));
        defer db.freeFtsSearchResults(full_after);

        try std.testing.expectEqual(@as(usize, doc_count - 3), full_after.len);
        try std.testing.expectEqual(@as(usize, 10), wand_after.len);
        for (wand_after, full_after[0..10]) |w, e| {
            try std.testing.expectEqual(e.doc_id, w.doc_id);
            try std.testing.expectApproxEqAbs(e.score, w.score, 1e-6);
        }
    }
}

test "search: calibrated hybrid fusion, ordered range & IN bitset pre-filters, and prefix_last_token autocomplete" {
    const alloc = std.testing.allocator;
    const db_path = "/tmp/lattice_integration_calibrated_range_prefix_test.ltdb";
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
    try db.createNodeFtsIndex("Symbol", "body");
    try db.createNodePropertyIndex("Symbol", "updated_at");
    try db.createNodePropertyIndex("Symbol", "tier");

    var sym_overlay: NodeId = 0;
    var sym_purchase: NodeId = 0;
    var sym_semantic_true: NodeId = 0;
    var sym_noisy_overlap: NodeId = 0;

    {
        var txn = try db.beginTransaction(.read_write);

        sym_overlay = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_overlay, "name", .{ .string_val = "vfs_overlay_engine" });
        try db.setNodeProperty(&txn, sym_overlay, "body", .{ .string_val = "checkpoint mount replay state machine" });
        try db.setNodeProperty(&txn, sym_overlay, "updated_at", .{ .int_val = 250 });
        try db.setNodeProperty(&txn, sym_overlay, "tier", .{ .string_val = "critical" });

        sym_purchase = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_purchase, "name", .{ .string_val = "get_purchase_order_v2" });
        try db.setNodeProperty(&txn, sym_purchase, "body", .{ .string_val = "validates invoice line items and totals" });
        try db.setNodeProperty(&txn, sym_purchase, "updated_at", .{ .int_val = 420 });
        try db.setNodeProperty(&txn, sym_purchase, "tier", .{ .string_val = "hot" });

        // True semantic paraphrase (zero lexical/stem overlap with query, cosine similarity ~0.995!)
        sym_semantic_true = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_semantic_true, "name", .{ .string_val = "reclaim_depleted_arena_frames" });
        try db.setNodeProperty(&txn, sym_semantic_true, "body", .{ .string_val = "evicts clean buffers when heap pressure spikes" });
        try db.setNodeProperty(&txn, sym_semantic_true, "updated_at", .{ .int_val = 150 });
        try db.setNodeProperty(&txn, sym_semantic_true, "tier", .{ .string_val = "cold" });

        // Noisy distractor sharing ONE ultra-common word `handle` + weak cosine similarity (~0.32)
        sym_noisy_overlap = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_noisy_overlap, "name", .{ .string_val = "ui_theme_click_handler" });
        try db.setNodeProperty(&txn, sym_noisy_overlap, "body", .{ .string_val = "handle button hover color palette transitions" });
        try db.setNodeProperty(&txn, sym_noisy_overlap, "updated_at", .{ .int_val = 280 });
        try db.setNodeProperty(&txn, sym_noisy_overlap, "tier", .{ .string_val = "ui" });

        // Background nodes sharing the common word `handle` so `handle` has low IDF, as in real codebases.
        for (0..30) |bi| {
            const bg = try db.createNode(&txn, &.{"Symbol"});
            var nbuf: [48]u8 = undefined;
            const bname = try std.fmt.bufPrint(&nbuf, "bg_routine_{d}", .{bi});
            try db.setNodeProperty(&txn, bg, "name", .{ .string_val = bname });
            const body_txt = if (bi < 6)
                "handle generic request context lifecycle"
            else
                "process generic request context lifecycle";
            try db.setNodeProperty(&txn, bg, "body", .{ .string_val = body_txt });
            try db.setNodeProperty(&txn, bg, "updated_at", .{ .int_val = @intCast(10 + bi) });
            try db.setNodeProperty(&txn, bg, "tier", .{ .string_val = "bg" });
        }

        try db.commitTransaction(&txn);
    }

    try db.setNodeVector(sym_semantic_true, &[_]f32{ 0.995, 0.099, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 });
    try db.setNodeVector(sym_noisy_overlap, &[_]f32{ 0.32, 0.0, 0.947, 0.0, 0.0, 0.0, 0.0, 0.0 });
    try db.setNodeVector(sym_overlay, &[_]f32{ 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 });
    try db.setNodeVector(sym_purchase, &[_]f32{ 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0 });

    // 1. `prefix_last_token`: instant B+Tree prefix autocomplete for snake_case and CamelCase identifiers
    {
        var no_pfx = try db.search(alloc, "checkpoint vfs_overl", .{
            .label = "Symbol",
            .min_should_match = 1.0,
            .fuzzy_fallback = false,
            .prefix_last_token = false,
            .enable_vector = false,
        });
        defer no_pfx.deinit();
        try std.testing.expectEqual(@as(usize, 0), no_pfx.hits.len);

        var with_pfx = try db.search(alloc, "checkpoint vfs_overl", .{
            .label = "Symbol",
            .min_should_match = 1.0,
            .fuzzy_fallback = false,
            .prefix_last_token = true,
            .enable_vector = false,
        });
        defer with_pfx.deinit();
        try std.testing.expectEqual(@as(usize, 1), with_pfx.hits.len);
        try std.testing.expectEqual(sym_overlay, with_pfx.hits[0].node_id);

        var camel_pfx = try db.search(alloc, "PurchaseOrd", .{
            .label = "Symbol",
            .min_should_match = 1.0,
            .fuzzy_fallback = false,
            .prefix_last_token = true,
            .enable_vector = false,
        });
        defer camel_pfx.deinit();
        try std.testing.expect(camel_pfx.hits.len >= 1);
        try std.testing.expectEqual(sym_purchase, camel_pfx.hits[0].node_id);
    }

    // 2. Ordered `PropertyIndex` range & `IN` bitset pre-filters + high-selectivity (<512) exact SQ8 scan
    {
        var range_res = try db.search(alloc, "", .{
            .label = "Symbol",
            .enable_lexical = false,
            .enable_vector = true,
            .query_vector = &[_]f32{ 0.5, 0.85, 0.0, 0.2, 0.0, 0.0, 0.0, 0.0 },
            .filter_property = "updated_at",
            .filter_min = .{ .int_val = 200 },
            .filter_max = .{ .int_val = 300 },
        });
        defer range_res.deinit();
        try std.testing.expectEqual(@as(usize, 2), range_res.hits.len);
        try std.testing.expectEqual(sym_overlay, range_res.hits[0].node_id);
        try std.testing.expectEqual(sym_noisy_overlap, range_res.hits[1].node_id);

        const in_tiers = [_]PropertyValue{
            .{ .string_val = "critical" },
            .{ .string_val = "hot" },
        };
        var in_res = try db.search(alloc, "", .{
            .label = "Symbol",
            .enable_lexical = false,
            .enable_vector = true,
            .query_vector = &[_]f32{ 0.0, 0.2, 0.0, 0.98, 0.0, 0.0, 0.0, 0.0 },
            .filter_property = "tier",
            .filter_in = &in_tiers,
        });
        defer in_res.deinit();
        try std.testing.expectEqual(@as(usize, 2), in_res.hits.len);
        try std.testing.expectEqual(sym_purchase, in_res.hits[0].node_id);
        try std.testing.expectEqual(sym_overlay, in_res.hits[1].node_id);
    }

    // 3. Calibrated Hybrid Fusion (`score_calibration_weight = 0.50` vs pure rank-only RRF `0.0`):
    //    Query `"handle allocation failure under memory exhaustion"` matches common word `"handle"` lexically
    //    on `sym_noisy_overlap`, while query vector `[1, 0, ...]` points at `sym_semantic_true` (`cos_sim = 0.995`).
    {
        const qvec = [_]f32{ 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 };

        var pure_rrf = try db.search(alloc, "handle allocation failure under memory exhaustion", .{
            .label = "Symbol",
            .query_vector = &qvec,
            .score_calibration_weight = 0.0,
        });
        defer pure_rrf.deinit();
        try std.testing.expect(pure_rrf.hits.len >= 2);
        // Under pure rank-only RRF, `sym_noisy_overlap` gets BOTH lexical rank AND vector rank #2, falsely beating `sym_semantic_true`!
        try std.testing.expectEqual(sym_noisy_overlap, pure_rrf.hits[0].node_id);

        var calibrated = try db.search(alloc, "handle allocation failure under memory exhaustion", .{
            .label = "Symbol",
            .query_vector = &qvec,
            .score_calibration_weight = 0.50,
        });
        defer calibrated.deinit();
        try std.testing.expect(calibrated.hits.len >= 2);
        // With IDF + cosine score calibration, the 0.995 semantic match cleanly beats the noisy 1-word overlap!
        try std.testing.expectEqual(sym_semantic_true, calibrated.hits[0].node_id);
    }
}

test "search: opt-in SQ4 and BQ1 (>=1024-D) persistence, dimension guard, and recall" {
    const alloc = std.testing.allocator;
    const db_path = "/tmp/lattice_integration_quant_modes_test.ltdb";
    cleanupDbFiles(db_path);
    defer cleanupDbFiles(db_path);

    // 1. DatabaseConfig rejects BQ1 when vector_dimensions < 1024.
    try std.testing.expectError(
        lattice.DatabaseError.InvalidArgument,
        Database.open(alloc, ":memory:", .{
            .create = true,
            .config = .{
                .enable_vector = true,
                .vector_dimensions = 384,
                .vector_quantization = .bq1,
            },
        }),
    );

    // 2. Global SQ4 index at 384-D + scoped BQ1 index at 1024-D persist and reopen cleanly.
    var target_sq4_id: NodeId = 0;
    var target_bq1_id: NodeId = 0;
    var q384: [384]f32 = undefined;
    var q1024: [1024]f32 = undefined;
    var prng = std.Random.DefaultPrng.init(0x2026_1024_0384);
    const rnd = prng.random();
    for (&q384) |*x| x.* = 0.25 + (rnd.float(f32) * 2.0 - 1.0);
    for (&q1024) |*x| x.* = 0.35 + (rnd.float(f32) * 2.0 - 1.0);

    {
        const db = try Database.open(alloc, db_path, .{
            .create = true,
            .config = .{
                .enable_vector = true,
                .vector_dimensions = 384,
                .vector_quantization = .sq4,
            },
        });
        defer db.close();

        // Scoped BQ1 index below 1024-D is also rejected.
        try std.testing.expectError(
            lattice.DatabaseError.InvalidArgument,
            db.createNodeVectorIndex("Chunk", "vec768", .{
                .dimensions = 768,
                .quantization = .bq1,
            }),
        );

        // Scoped BQ1 index at 1024-D succeeds and packs 26 vectors per 4 KB page!
        try db.createNodeVectorIndex("Chunk", "vec1024", .{
            .dimensions = 1024,
            .metric = .cosine,
            .quantization = .bq1,
        });
        try db.createNodeFtsIndex("Chunk", "body");

        // Verify hot-tier page densities: 384-D SQ4 = 18/page (vs 10 SQ8); 1024-D BQ1 = 26/page (vs 3 SQ8)!
        try std.testing.expectEqual(@as(u16, 18), db.vector_storage.?.sq8.?.vectors_per_page);
        try std.testing.expectEqual(@as(u16, 26), db.scoped_vector_indexes.items[0].vector_storage.sq8.?.vectors_per_page);

        var v384: [384]f32 = undefined;
        var v1024: [1024]f32 = undefined;
        for (0..40) |idx| {
            const nid = try db.createNode(null, &.{"Chunk"});
            if (idx == 17) {
                target_sq4_id = nid;
                target_bq1_id = nid;
                for (0..384) |d| v384[d] = q384[d] + (rnd.float(f32) - 0.5) * 0.04;
                for (0..1024) |d| v1024[d] = q1024[d] + (rnd.float(f32) - 0.5) * 0.05;
                try db.setNodeProperty(null, nid, "body", .{ .string_val = "target wal checkpoint durability proof" });
            } else {
                for (0..384) |d| v384[d] = 0.25 + (rnd.float(f32) * 2.0 - 1.0);
                for (0..1024) |d| v1024[d] = 0.35 + (rnd.float(f32) * 2.0 - 1.0);
                try db.setNodeProperty(null, nid, "body", .{ .string_val = "unrelated background helper routine" });
            }
            try db.setNodeVector(nid, &v384);
            try db.setNodeProperty(null, nid, "vec1024", .{ .vector_val = &v1024 });
        }
    }

    // 3. Reopen from disk without specifying vector_quantization (reads persisted SQ4 & BQ1 modes).
    {
        // Conflicting quantization option on reopen must fail with VectorConfigMismatch.
        try std.testing.expectError(
            lattice.DatabaseError.VectorConfigMismatch,
            Database.open(alloc, db_path, .{
                .config = .{ .vector_quantization = .sq8 },
            }),
        );

        const db = try Database.open(alloc, db_path, .{});
        defer db.close();

        try std.testing.expectEqual(lattice.VectorQuantization.sq4, db.vectorConfig().?.quantization);
        const sq4_res = try db.vectorSearch(&q384, 5, null);
        defer db.freeVectorSearchResults(sq4_res);
        try std.testing.expect(sq4_res.len >= 1);
        try std.testing.expectEqual(target_sq4_id, sq4_res[0].node_id);

        var bq1_hybrid = try db.search(alloc, "checkpoint durability", .{
            .label = "Chunk",
            .vector_property = "vec1024",
            .query_vector = &q1024,
            .limit = 5,
        });
        defer bq1_hybrid.deinit();
        try std.testing.expect(bq1_hybrid.hits.len >= 1);
        try std.testing.expectEqual(target_bq1_id, bq1_hybrid.hits[0].node_id);
    }
}
