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
