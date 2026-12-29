//! Multi-process integration tests for concurrent cross-process snapshot readers
//! alongside an active writer process.
//!
//! Exercises true OS-level process concurrency by holding a writable `Database`
//! in the parent test process while spawning the built `lattice` CLI binary as
//! separate child OS processes.

const std = @import("std");
const builtin = @import("builtin");
const lattice = @import("lattice");
const build_options = @import("build_options");
const compat = @import("compat");

const Database = lattice.storage.database.Database;
const Child = std.process.Child;
const WAL_HEADER_SIZE = lattice.storage.wal.WAL_HEADER_SIZE;

const io = std.testing.io;

const CliRun = struct {
    exit_code: ?u8,
    stdout: []u8,
    stderr: []u8,

    fn deinit(self: CliRun, allocator: std.mem.Allocator) void {
        allocator.free(self.stdout);
        allocator.free(self.stderr);
    }
};

fn runCli(allocator: std.mem.Allocator, args: []const []const u8) !CliRun {
    const argv = try allocator.alloc([]const u8, args.len + 1);
    defer allocator.free(argv);
    argv[0] = build_options.cli_path;
    @memcpy(argv[1..], args);

    const res = try std.process.run(allocator, io, .{
        .argv = argv,
        .stdout_limit = .limited(4 * 1024 * 1024),
        .stderr_limit = .limited(1024 * 1024),
    });
    return .{
        .exit_code = switch (res.term) {
            .exited => |code| code,
            else => null,
        },
        .stdout = res.stdout,
        .stderr = res.stderr,
    };
}

fn cleanupDbFiles(comptime base_path: []const u8) void {
    compat.fs.cwd().deleteFile(base_path) catch {};
    compat.fs.cwd().deleteFile(base_path ++ "-wal") catch {};
    compat.fs.cwd().deleteFile(base_path ++ "-journal") catch {};
}

fn waitUntilSubstring(file: std.Io.File, buf: []u8, needle: []const u8) ![]const u8 {
    var len: usize = 0;
    while (len < buf.len) {
        const n = file.readStreaming(io, &.{buf[len..]}) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
        len += n;
        if (std.mem.indexOf(u8, buf[0..len], needle) != null) {
            return buf[0..len];
        }
    }
    return error.UnexpectedEndOfOutput;
}

test "cross-process: CLI readers see committed WAL transactions and zero uncommitted transactions while active writer holds DB" {
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;

    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_mp_moat4_concurrent_readers.ltdb";
    cleanupDbFiles(path);
    defer cleanupDbFiles(path);

    // Disable auto-checkpoint so committed transactions stay exclusively in `-wal`
    // and have NOT been flushed into `.ltdb`.
    const writer = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_fts = true,
            .enable_vector = false,
            .auto_checkpoint = null,
        },
    });
    defer writer.close();

    // Commit two separate WAL transactions in the parent writer process.
    {
        var txn1 = try writer.beginTransaction(.read_write);
        errdefer writer.abortTransaction(&txn1) catch {};
        const alice = try writer.createNode(&txn1, &.{"Person"});
        try writer.setNodeProperty(&txn1, alice, "name", .{ .string_val = "Alice" });
        const bob = try writer.createNode(&txn1, &.{"Person"});
        try writer.setNodeProperty(&txn1, bob, "name", .{ .string_val = "Bob" });
        const carol = try writer.createNode(&txn1, &.{"Person"});
        try writer.setNodeProperty(&txn1, carol, "name", .{ .string_val = "Carol" });
        _ = try writer.createEdgeAndGetId(&txn1, alice, bob, "KNOWS");
        try writer.commitTransaction(&txn1);
    }
    {
        var txn2 = try writer.beginTransaction(.read_write);
        errdefer writer.abortTransaction(&txn2) catch {};
        const proj1 = try writer.createNode(&txn2, &.{"Project"});
        try writer.setNodeProperty(&txn2, proj1, "title", .{ .string_val = "Moat4" });
        const proj2 = try writer.createNode(&txn2, &.{"Project"});
        try writer.setNodeProperty(&txn2, proj2, "title", .{ .string_val = "SnapshotReaders" });
        try writer.commitTransaction(&txn2);
    }

    // Verify frames are sitting uncheckpointed in `-wal`.
    try std.testing.expect(writer.wal.?.header.frame_count > 0);

    // Begin an UNCOMMITTED write transaction in the parent writer process!
    var uncommitted_txn = try writer.beginTransaction(.read_write);
    var uncommitted_active = true;
    defer if (uncommitted_active) writer.abortTransaction(&uncommitted_txn) catch {};
    for (0..4) |i| {
        const ghost = try writer.createNode(&uncommitted_txn, &.{"UncommittedGhost"});
        try writer.setNodeProperty(&uncommitted_txn, ghost, "seq", .{ .int_val = @intCast(i) });
    }

    // 1. Child `lattice info`, `lattice count`, `lattice labels`, `lattice schema`,
    //    `lattice metrics`, `lattice dump`, and `lattice exec` all succeed!
    {
        const info_run = try runCli(allocator, &.{ "info", path, "--format=json" });
        defer info_run.deinit(allocator);
        try std.testing.expectEqual(@as(?u8, 0), info_run.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, info_run.stdout, "\"nodes\":5") != null);
        try std.testing.expect(std.mem.indexOf(u8, info_run.stdout, "\"edges\":1") != null);
    }
    {
        const count_run = try runCli(allocator, &.{ "count", path, "--format=json" });
        defer count_run.deinit(allocator);
        try std.testing.expectEqual(@as(?u8, 0), count_run.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, count_run.stdout, "\"nodes\":5") != null);
        try std.testing.expect(std.mem.indexOf(u8, count_run.stdout, "\"edges\":1") != null);
    }
    {
        const labels_run = try runCli(allocator, &.{ "labels", path, "--format=json" });
        defer labels_run.deinit(allocator);
        try std.testing.expectEqual(@as(?u8, 0), labels_run.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, labels_run.stdout, "\"Person\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, labels_run.stdout, "\"Project\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, labels_run.stdout, "UncommittedGhost") == null);
    }
    {
        const schema_run = try runCli(allocator, &.{ "schema", path, "--format=json" });
        defer schema_run.deinit(allocator);
        try std.testing.expectEqual(@as(?u8, 0), schema_run.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, schema_run.stdout, "\"KNOWS\"") != null);
    }
    {
        const metrics_run = try runCli(allocator, &.{ "metrics", path, "--format=json" });
        defer metrics_run.deinit(allocator);
        try std.testing.expectEqual(@as(?u8, 0), metrics_run.exit_code);
    }
    {
        const dump_run = try runCli(allocator, &.{ "dump", path });
        defer dump_run.deinit(allocator);
        try std.testing.expectEqual(@as(?u8, 0), dump_run.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, dump_run.stdout, "Alice") != null);
        try std.testing.expect(std.mem.indexOf(u8, dump_run.stdout, "SnapshotReaders") != null);
        try std.testing.expect(std.mem.indexOf(u8, dump_run.stdout, "UncommittedGhost") == null);
    }
    {
        const exec_run = try runCli(allocator, &.{
            "exec",
            path,
            "--query=MATCH (n) RETURN count(n) AS total",
            "--format=csv",
        });
        defer exec_run.deinit(allocator);
        try std.testing.expectEqual(@as(?u8, 0), exec_run.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, exec_run.stdout, "total\n5\n") != null);
    }
    {
        const ghost_run = try runCli(allocator, &.{
            "exec",
            path,
            "--query=MATCH (g:UncommittedGhost) RETURN count(g) AS ghosts",
            "--format=csv",
        });
        defer ghost_run.deinit(allocator);
        try std.testing.expectEqual(@as(?u8, 0), ghost_run.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, ghost_run.stdout, "ghosts\n0\n") != null);
    }

    // 2. Child attempting a write while parent writer holds DB fails cleanly with DatabaseLocked!
    {
        const write_run = try runCli(allocator, &.{
            "exec",
            path,
            "--query=CREATE (:Fail)",
        });
        defer write_run.deinit(allocator);
        try std.testing.expect(write_run.exit_code == null or write_run.exit_code.? != 0);
        try std.testing.expect(std.mem.indexOf(u8, write_run.stderr, "another process") != null);
    }

    // 3. Once parent commits the transaction, a subsequent child reader immediately sees all 9 nodes!
    try writer.commitTransaction(&uncommitted_txn);
    uncommitted_active = false;

    {
        const after_commit = try runCli(allocator, &.{
            "exec",
            path,
            "--query=MATCH (n) RETURN count(n) AS total",
            "--format=csv",
        });
        defer after_commit.deinit(allocator);
        try std.testing.expectEqual(@as(?u8, 0), after_commit.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, after_commit.stdout, "total\n9\n") != null);
    }
}

test "cross-process: writer passive and automatic checkpoints defer while child reader holds snapshot and complete once reader closes" {
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;

    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_mp_moat4_checkpoint_defer.ltdb";
    cleanupDbFiles(path);
    defer cleanupDbFiles(path);

    const writer = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_fts = false,
            .enable_vector = false,
            .auto_checkpoint = .{
                .max_wal_frames = 2,
                .mode = .truncate,
            },
        },
    });
    defer writer.close();

    // Seed 2 initial committed nodes and fold into `.ltdb` before spawning long-lived reader.
    for (0..2) |i| {
        var txn = try writer.beginTransaction(.read_write);
        const nid = try writer.createNode(&txn, &.{"Item"});
        try writer.setNodeProperty(&txn, nid, "idx", .{ .int_val = @intCast(i) });
        try writer.commitTransaction(&txn);
    }
    _ = try writer.checkpoint(.truncate);
    try std.testing.expectEqual(@as(u64, 0), writer.wal.?.header.frame_count);

    // Spawn a long-lived read-only REPL child process (`lattice query --read-only`).
    var environ = try std.testing.environ.createMap(allocator);
    defer environ.deinit();
    _ = environ.swapRemove("HOME");
    _ = environ.swapRemove("USERPROFILE");

    var child = try std.process.spawn(io, .{
        .argv = &.{ build_options.cli_path, "query", path, "--read-only", "--format=csv" },
        .environ_map = &environ,
        .stdin = .pipe,
        .stdout = .pipe,
        .stderr = .ignore,
    });
    var child_running = true;
    defer if (child_running) child.kill(io);

    var out_buf: [8192]u8 = undefined;
    _ = try waitUntilSubstring(child.stdout.?, &out_buf, "lattice> ");

    // While child reader holds Byte 1 `F_RDLCK`, commit 30 transactions (producing
    // multiple WAL frames well past `max_wal_frames = 2`).
    for (2..32) |i| {
        var txn = try writer.beginTransaction(.read_write);
        const nid = try writer.createNode(&txn, &.{"Item"});
        try writer.setNodeProperty(&txn, nid, "idx", .{ .int_val = @intCast(i) });
        try writer.commitTransaction(&txn);
    }

    // Auto-checkpoint deferred cleanly on every commit; explicit passive checkpoint also defers!
    try std.testing.expect(writer.wal.?.header.frame_count > 2);
    const deferred_stats = (try writer.checkpoint(.passive)).?;
    try std.testing.expectEqual(@as(u32, 0), deferred_stats.pages_flushed);
    try std.testing.expect(!deferred_stats.wal_truncated);

    // The long-lived child reader still sees its uncorrupted 2-node snapshot!
    try child.stdin.?.writeStreamingAll(io, "MATCH (i:Item) RETURN count(i) AS cnt\n");
    const snap_out = try waitUntilSubstring(child.stdout.?, &out_buf, "cnt\n2\n");
    try std.testing.expect(std.mem.indexOf(u8, snap_out, "cnt\n2\n") != null);

    // Close the child reader process so it releases Byte 1 `F_RDLCK`.
    try child.stdin.?.writeStreamingAll(io, ".exit\n");
    child.stdin.?.close(io);
    child.stdin = null;
    const term = try child.wait(io);
    child_running = false;
    try std.testing.expectEqual(Child.Term{ .exited = 0 }, term);

    // Now passive checkpoint flushes dirty pages, and the next commit's auto-checkpoint truncates `-wal`!
    const completed_passive = (try writer.checkpoint(.passive)).?;
    try std.testing.expect(completed_passive.pages_flushed > 0);

    {
        var txn = try writer.beginTransaction(.read_write);
        const nid = try writer.createNode(&txn, &.{"Item"});
        try writer.setNodeProperty(&txn, nid, "idx", .{ .int_val = 99 });
        try writer.commitTransaction(&txn);
    }
    _ = try writer.checkpoint(.truncate);
    try std.testing.expectEqual(@as(u64, 0), writer.wal.?.header.frame_count);

    const final_count = try runCli(allocator, &.{ "count", path, "--format=json" });
    defer final_count.deinit(allocator);
    try std.testing.expectEqual(@as(?u8, 0), final_count.exit_code);
    try std.testing.expect(std.mem.indexOf(u8, final_count.stdout, "\"nodes\":33") != null);
}

test "cross-process: writer close leaves WAL intact while long-lived child reader holds snapshot" {
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;

    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_mp_moat4_close_with_reader.ltdb";
    const wal_path = "/tmp/lattice_mp_moat4_close_with_reader.ltdb-wal";
    cleanupDbFiles(path);
    defer cleanupDbFiles(path);

    const writer = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_fts = false,
            .enable_vector = false,
        },
    });
    var writer_open = true;
    defer if (writer_open) writer.close();

    for (0..3) |_| {
        var txn = try writer.beginTransaction(.read_write);
        _ = try writer.createNode(&txn, &.{"Saved"});
        try writer.commitTransaction(&txn);
    }

    var environ = try std.testing.environ.createMap(allocator);
    defer environ.deinit();
    _ = environ.swapRemove("HOME");
    _ = environ.swapRemove("USERPROFILE");

    var child = try std.process.spawn(io, .{
        .argv = &.{ build_options.cli_path, "query", path, "--read-only", "--format=csv" },
        .environ_map = &environ,
        .stdin = .pipe,
        .stdout = .pipe,
        .stderr = .ignore,
    });
    var child_running = true;
    defer if (child_running) child.kill(io);

    var out_buf: [8192]u8 = undefined;
    _ = try waitUntilSubstring(child.stdout.?, &out_buf, "lattice> ");

    // Commit 4 more nodes and close the writer WHILE the child reader is still open!
    for (0..4) |_| {
        var txn = try writer.beginTransaction(.read_write);
        _ = try writer.createNode(&txn, &.{"Saved"});
        try writer.commitTransaction(&txn);
    }

    writer.close();
    writer_open = false;

    // `-wal` was preserved on disk rather than truncated/overwritten under the reader.
    const wal_stat = try compat.fs.cwd().statFile(wal_path);
    try std.testing.expect(wal_stat.size > WAL_HEADER_SIZE);

    // Child reader continues reading its 3-node snapshot without error.
    try child.stdin.?.writeStreamingAll(io, "MATCH (s:Saved) RETURN count(s) AS cnt\n.exit\n");
    child.stdin.?.close(io);
    child.stdin = null;
    const snap_out = try waitUntilSubstring(child.stdout.?, &out_buf, "cnt\n3\n");
    try std.testing.expect(std.mem.indexOf(u8, snap_out, "cnt\n3\n") != null);
    const term = try child.wait(io);
    child_running = false;
    try std.testing.expectEqual(Child.Term{ .exited = 0 }, term);

    // Subsequent open replays `-wal` and sees all 7 committed nodes intact!
    const count_after = try runCli(allocator, &.{ "count", path, "--format=json" });
    defer count_after.deinit(allocator);
    try std.testing.expectEqual(@as(?u8, 0), count_after.exit_code);
    try std.testing.expect(std.mem.indexOf(u8, count_after.stdout, "\"nodes\":7") != null);

    const check_after = try runCli(allocator, &.{ "check", path });
    defer check_after.deinit(allocator);
    try std.testing.expectEqual(@as(?u8, 0), check_after.exit_code);
}
