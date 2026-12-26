//! Integration tests for instant Copy-on-Write `Database.fork()` and temporal branching.

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");
const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;

test "fork: in-memory zero-page-copy COW isolation, temporal branching, and fork-of-fork lifetime" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    var parent_closed = false;
    defer if (!parent_closed) db.close();

    try db.createNodeFtsIndex("Memory", "text");
    try db.createNodeVectorIndex("Memory", "emb", .{
        .dimensions = 4,
        .metric = .cosine,
        .m = 8,
        .ef_construction = 32,
    });

    var base_mem_id: u64 = 0;
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        for (0..50) |i| {
            const nid = try db.createNode(&txn, &[_][]const u8{"Memory"});
            if (i == 0) base_mem_id = nid;
            const txt = try std.fmt.allocPrint(allocator, "baseline fact number {d} about architecture", .{i});
            defer allocator.free(txt);
            try db.setNodeProperty(&txn, nid, "text", .{ .string_val = txt });
            try db.setNodeProperty(&txn, nid, "valid_from", .{ .int_val = 1000 });
            try db.setNodeProperty(&txn, nid, "emb", .{
                .vector_val = &[_]f32{ 1.0, @as(f32, @floatFromInt(i % 5)) * 0.1, 0.2, 0.0 },
            });
        }
        try db.commitTransaction(&txn);
    }

    // Active write transaction refuses fork with TransactionConflict.
    {
        var wtxn = try db.beginTransaction(.read_write);
        try std.testing.expectError(DatabaseError.TransactionConflict, db.fork(allocator));
        try db.abortTransaction(&wtxn);
    }

    const parent_bytes_before = db.vfs.memory.byteCount();
    try std.testing.expect(parent_bytes_before >= 8 * 4096);

    const fork1 = try db.fork(allocator);
    var fork1_closed = false;
    defer if (!fork1_closed) fork1.close();

    // Every shared page now has ref_count == 2, so fork1's exclusive chunk allocation is tiny!
    try std.testing.expect(fork1.vfs.memory.byteCount() < parent_bytes_before / 2);

    // Branch A (parent): add 10 parent-only memories.
    {
        var ptxn = try db.beginTransaction(.read_write);
        for (0..10) |_| {
            const nid = try db.createNode(&ptxn, &[_][]const u8{"Memory"});
            try db.setNodeProperty(&ptxn, nid, "text", .{ .string_val = "parent exclusive alpha hypothesis" });
            try db.setNodeProperty(&ptxn, nid, "valid_from", .{ .int_val = 2000 });
            try db.setNodeProperty(&ptxn, nid, "emb", .{ .vector_val = &[_]f32{ 0.0, 1.0, 0.0, 0.0 } });
        }
        try db.commitTransaction(&ptxn);
    }

    // Branch B (fork1): expire base_mem_id at t=2000 and add speculative replacement memory.
    {
        var ftxn = try fork1.beginTransaction(.read_write);
        try fork1.setNodeProperty(&ftxn, base_mem_id, "valid_to", .{ .int_val = 2000 });
        const repl = try fork1.createNode(&ftxn, &[_][]const u8{"Memory"});
        try fork1.setNodeProperty(&ftxn, repl, "text", .{ .string_val = "fork speculative beta conclusion" });
        try fork1.setNodeProperty(&ftxn, repl, "valid_from", .{ .int_val = 2000 });
        try fork1.setNodeProperty(&ftxn, repl, "emb", .{ .vector_val = &[_]f32{ 0.0, 0.0, 1.0, 0.0 } });
        _ = try fork1.createEdgeAndGetId(&ftxn, repl, base_mem_id, "SUPERSEDES");
        try fork1.commitTransaction(&ftxn);
    }

    // Fork of a fork!
    const fork2 = try fork1.fork(allocator);
    defer fork2.close();

    // Verify isolation between parent and fork1 before closing anything.
    {
        var p_res = try db.query("MATCH (m:Memory) RETURN count(m)");
        defer p_res.deinit();
        try std.testing.expectEqual(@as(i64, 60), p_res.rows[0].values[0].int_val);

        var f_res = try fork1.query("MATCH (m:Memory) RETURN count(m)");
        defer f_res.deinit();
        try std.testing.expectEqual(@as(i64, 51), f_res.rows[0].values[0].int_val);

        const p_fts = try db.ftsSearchIndex(.node, "Memory", "text", "beta", 10);
        defer db.freeFtsSearchResults(p_fts);
        try std.testing.expectEqual(@as(usize, 0), p_fts.len);

        const f_fts = try fork1.ftsSearchIndex(.node, "Memory", "text", "alpha", 10);
        defer fork1.freeFtsSearchResults(f_fts);
        try std.testing.expectEqual(@as(usize, 0), f_fts.len);
    }

    // Close parent AND fork1 BEFORE fork2! fork2 must remain 100% functional.
    db.close();
    parent_closed = true;
    fork1.close();
    fork1_closed = true;

    var ctx = try fork2.retrieveContext(allocator, .{
        .query_text = "speculative beta conclusion",
        .active_only = true,
        .max_hops = 2,
    });
    defer ctx.deinit();
    try std.testing.expect(ctx.nodes.len >= 1);
    for (ctx.nodes) |n| {
        try std.testing.expect(n.node_id != base_mem_id);
    }
}

test "fork: disk-backed PosixVfs COW preserves pre-overwrite blocks across parent checkpoints, close, and read-only opens" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_cow_fork_disk_test.ltdb";
    const cleanup = struct {
        fn run() void {
            compat.fs.cwd().deleteFile(path) catch {};
            compat.fs.cwd().deleteFile(path ++ "-wal") catch {};
            compat.fs.cwd().deleteFile(path ++ "-journal") catch {};
        }
    }.run;
    cleanup();
    defer cleanup();

    const db = try Database.open(allocator, path, .{ .create = true });
    var db_closed = false;
    defer if (!db_closed) db.close();

    try db.createNodeFtsIndex("Doc", "body");
    try db.createNodeVectorIndex("Doc", "vec", .{
        .dimensions = 4,
        .metric = .cosine,
        .m = 8,
        .ef_construction = 32,
    });

    {
        var txn = try db.beginTransaction(.read_write);
        for (0..60) |i| {
            const nid = try db.createNode(&txn, &[_][]const u8{"Doc"});
            try db.setNodeProperty(&txn, nid, "ver", .{ .int_val = 1 });
            try db.setNodeProperty(&txn, nid, "body", .{ .string_val = "original snapshot document text" });
            try db.setNodeProperty(&txn, nid, "vec", .{
                .vector_val = &[_]f32{ 1.0, @as(f32, @floatFromInt(i % 7)) * 0.1, 0.1, 0.1 },
            });
        }
        try db.commitTransaction(&txn);
    }

    // Create two COW forks before mutating & checkpointing the parent on disk!
    const fork_a = try db.fork(allocator);
    defer fork_a.close();
    const fork_b = try fork_a.fork(allocator);
    defer fork_b.close();

    // Parent overwrites every node, deletes half of them, checkpoints, and compacts on disk!
    {
        _ = try db.query("MATCH (d:Doc) SET d.ver = 2, d.body = 'mutated disk state'");
        try db.checkpointWal(.truncate);
        _ = try db.compact();
    }

    // Fork A mutates independently in memory.
    _ = try fork_a.query("CREATE (:Doc {ver: 99, body: 'ephemeral branch addition'})");

    // Parent closes FIRST (releasing OS file lock & fd while fork_a and fork_b are still open!).
    db.close();
    db_closed = true;

    // Reopen the disk file read-only while fork_a and fork_b are still alive to prove OS lock was released
    // and fork_a's mutations never touched disk!
    {
        const ro_db = try Database.open(allocator, path, .{ .read_only = true });
        defer ro_db.close();

        var disk_res = try ro_db.query("MATCH (d:Doc) WHERE d.ver = 2 RETURN count(d)");
        defer disk_res.deinit();
        try std.testing.expectEqual(@as(i64, 60), disk_res.rows[0].values[0].int_val);

        // Forking a read-only disk database produces a writable in-memory sandbox!
        const ro_sandbox = try ro_db.fork(allocator);
        defer ro_sandbox.close();
        try std.testing.expect(!ro_sandbox.read_only);
        _ = try ro_sandbox.query("CREATE (:SandboxOnly {ok: true})");

        var sb_res = try ro_sandbox.query("MATCH (s:SandboxOnly) RETURN count(s)");
        defer sb_res.deinit();
        try std.testing.expectEqual(@as(i64, 1), sb_res.rows[0].values[0].int_val);
    }

    // Both fork_a and fork_b still see the exact pre-mutation version 1 snapshot!
    {
        var fa_v1 = try fork_a.query("MATCH (d:Doc) WHERE d.ver = 1 RETURN count(d)");
        defer fa_v1.deinit();
        try std.testing.expectEqual(@as(i64, 60), fa_v1.rows[0].values[0].int_val);

        var fa_v99 = try fork_a.query("MATCH (d:Doc) WHERE d.ver = 99 RETURN count(d)");
        defer fa_v99.deinit();
        try std.testing.expectEqual(@as(i64, 1), fa_v99.rows[0].values[0].int_val);

        var fb_all = try fork_b.query("MATCH (d:Doc) RETURN count(d)");
        defer fb_all.deinit();
        try std.testing.expectEqual(@as(i64, 60), fb_all.rows[0].values[0].int_val);

        const fb_fts = try fork_b.ftsSearchIndex(.node, "Doc", "body", "original", 10);
        defer fork_b.freeFtsSearchResults(fb_fts);
        try std.testing.expectEqual(@as(usize, 10), fb_fts.len);

        const fb_vec = try fork_b.scopedVectorSearchInTxn(null, "Doc", "vec", &[_]f32{ 1.0, 0.1, 0.1, 0.1 }, 5, null);
        defer fork_b.freeVectorSearchResults(fb_vec);
        try std.testing.expectEqual(@as(usize, 5), fb_vec.len);
    }
}

test "fork: diffFrom and mergeFork handle divergent parent/fork IDs, label/property edits, deletions, and vectors atomically" {
    const allocator = std.testing.allocator;
    var parent = try Database.open(allocator, ":memory:", .{
        .create = true,
        .config = .{
            .enable_fts = true,
            .enable_vector = true,
            .vector_dimensions = 4,
        },
    });
    defer parent.close();

    try parent.createNodeFtsIndex("Memory", "text");

    // Baseline state: 3 nodes (n1, n2, n3) + 1 edge (n1)-[:REL {w: 1}]->(n2)
    var n1: u64 = 0;
    var n2: u64 = 0;
    var n3: u64 = 0;
    var e12: u64 = 0;
    {
        var txn = try parent.beginTransaction(.read_write);
        n1 = try parent.createNode(&txn, &.{"Memory"});
        try parent.setNodeProperty(&txn, n1, "text", .{ .string_val = "initial memory one" });
        try parent.setNodeProperty(&txn, n1, "status", .{ .string_val = "draft" });

        n2 = try parent.createNode(&txn, &.{"Memory"});
        try parent.setNodeProperty(&txn, n2, "text", .{ .string_val = "obsolete memory two" });

        n3 = try parent.createNode(&txn, &.{"Memory"});
        try parent.setNodeProperty(&txn, n3, "text", .{ .string_val = "stable memory three" });

        e12 = try parent.createEdgeAndGetId(&txn, n1, n3, "REL");
        try parent.setEdgePropertyById(&txn, e12, "w", .{ .int_val = 1 });
        try parent.commitTransaction(&txn);
    }
    try parent.setNodeVector(n1, &[_]f32{ 1.0, 0.0, 0.0, 0.0 });

    // Fork!
    var sandbox = try parent.fork(allocator);
    defer sandbox.close();

    // Parent ALSO creates a concurrent post-fork node (colliding sequential ID!) while sandbox works!
    {
        var ptxn = try parent.beginTransaction(.read_write);
        const p_concurrent = try parent.createNode(&ptxn, &.{"ParentConcurrent"});
        try parent.setNodeProperty(&ptxn, p_concurrent, "note", .{ .string_val = "must survive merge" });
        try parent.commitTransaction(&ptxn);
    }

    // Sandbox:
    //  - updates n1 (adds label :Verified, updates status='approved', removes nothing, updates vector)
    //  - deletes n2
    //  - updates edge e12 property w=42
    //  - creates new node n_fork (:Memory {text: 'synthesized conclusion'}) + edge (n_fork)-[:DERIVED_FROM]->(n1)
    {
        var stxn = try sandbox.beginTransaction(.read_write);
        try sandbox.addNodeLabel(&stxn, n1, "Verified");
        try sandbox.setNodeProperty(&stxn, n1, "status", .{ .string_val = "approved" });
        try sandbox.setNodeVectorInTxn(&stxn, n1, &[_]f32{ 0.0, 1.0, 0.0, 0.0 });

        try sandbox.detachDeleteNode(&stxn, n2);
        try sandbox.setEdgePropertyById(&stxn, e12, "w", .{ .int_val = 42 });

        const n_fork = try sandbox.createNode(&stxn, &.{"Memory"});
        try sandbox.setNodeProperty(&stxn, n_fork, "text", .{ .string_val = "synthesized conclusion" });
        try sandbox.setNodeVectorInTxn(&stxn, n_fork, &[_]f32{ 0.0, 0.0, 1.0, 0.0 });
        _ = try sandbox.createEdgeAndGetId(&stxn, n_fork, n1, "DERIVED_FROM");
        try sandbox.commitTransaction(&stxn);
    }

    // 1. Inspect structured diff JSON before merging
    const diff_json = try sandbox.diffJsonFrom(allocator, parent);
    defer allocator.free(diff_json);

    var parsed_diff = try std.json.parseFromSlice(std.json.Value, allocator, diff_json, .{});
    defer parsed_diff.deinit();
    const summary = parsed_diff.value.object.get("summary").?.object;
    try std.testing.expectEqual(@as(i64, 1), summary.get("nodes_added").?.integer);
    try std.testing.expectEqual(@as(i64, 1), summary.get("nodes_modified").?.integer);
    try std.testing.expectEqual(@as(i64, 1), summary.get("nodes_deleted").?.integer);
    try std.testing.expectEqual(@as(i64, 1), summary.get("edges_added").?.integer);
    try std.testing.expectEqual(@as(i64, 1), summary.get("edges_modified").?.integer);

    // 2. Merge sandbox back into parent atomically!
    const merge_stats = try parent.mergeFork(allocator, sandbox);
    try std.testing.expectEqual(@as(u64, 1), merge_stats.nodes_added);
    try std.testing.expectEqual(@as(u64, 1), merge_stats.nodes_modified);
    try std.testing.expectEqual(@as(u64, 1), merge_stats.nodes_deleted);
    try std.testing.expectEqual(@as(u64, 1), merge_stats.edges_added);
    try std.testing.expectEqual(@as(u64, 1), merge_stats.edges_modified);

    // 3. Verify parent now has:
    //    - n1 (:Memory:Verified {status: 'approved'})
    //    - n3 (:Memory) with edge e12 {w: 42}
    //    - ParentConcurrent node untouched!
    //    - newly remapped fork node (:Memory {text: 'synthesized conclusion'}) linked via [:DERIVED_FROM]->(n1)
    //    - n2 deleted!
    {
        var check_p = try parent.query("MATCH (p:ParentConcurrent) RETURN p.note");
        defer check_p.deinit();
        try std.testing.expectEqual(@as(usize, 1), check_p.rows.len);
        try std.testing.expectEqualStrings("must survive merge", check_p.rows[0].values[0].string_val);

        var check_v = try parent.query("MATCH (c:Memory)-[d:DERIVED_FROM]->(a:Verified)-[r:REL]->(b:Memory) RETURN c.text, a.status, r.w");
        defer check_v.deinit();
        try std.testing.expectEqual(@as(usize, 1), check_v.rows.len);
        try std.testing.expectEqualStrings("synthesized conclusion", check_v.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("approved", check_v.rows[0].values[1].string_val);
        try std.testing.expectEqual(@as(i64, 42), check_v.rows[0].values[2].int_val);

        const fts_hits = try parent.ftsSearchIndex(.node, "Memory", "text", "synthesized", 5);
        defer parent.freeFtsSearchResults(fts_hits);
        try std.testing.expectEqual(@as(usize, 1), fts_hits.len);

        const vec_hits = try parent.vectorSearch(&[_]f32{ 0.0, 0.0, 1.0, 0.0 }, 1, null);
        defer parent.freeVectorSearchResults(vec_hits);
        try std.testing.expectEqual(@as(usize, 1), vec_hits.len);
        try std.testing.expectEqual(fts_hits[0].doc_id, vec_hits[0].node_id);
    }
}
