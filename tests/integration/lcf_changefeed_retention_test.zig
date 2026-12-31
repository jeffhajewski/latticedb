//! Changefeed retention: what each policy keeps, how a reader learns it
//! missed events, how the policy is recorded in the file, and that
//! dropped events stay dropped through recovery.

const std = @import("std");
const lattice = @import("lattice");
const compat = @import("compat");

const Database = lattice.storage.database.Database;
const DatabaseConfig = lattice.storage.database.DatabaseConfig;
const DatabaseError = lattice.storage.database.DatabaseError;
const changefeed = lattice.stream.changefeed;
const Retention = changefeed.Retention;

fn cleanup(path: []const u8) void {
    compat.fs.cwd().deleteFile(path) catch {};
    var buf: [256]u8 = undefined;
    for ([_][]const u8{ "-wal", "-journal" }) |suffix| {
        const p = std.fmt.bufPrint(&buf, "{s}{s}", .{ path, suffix }) catch return;
        compat.fs.cwd().deleteFile(p) catch {};
    }
}

/// Windows enforces the database's file lock on reads, so the file of a
/// database that is still open cannot be copied there. A test that needs such
/// a copy is skipped on Windows.
fn skipIfLockedOnWindows(err: anyerror) anyerror {
    if (@import("builtin").os.tag == .windows and err == error.LockViolation) return error.SkipZigTest;
    return err;
}

fn copyFile(from: []const u8, to: []const u8) !void {
    const cwd = compat.fs.cwd();
    const in = try cwd.openFile(from, .{});
    defer in.close();
    const out = try cwd.createFile(to, .{ .truncate = true });
    defer out.close();
    var buf: [65536]u8 = undefined;
    var offset: u64 = 0;
    while (true) {
        const n = in.preadAll(&buf, offset) catch |err| return skipIfLockedOnWindows(err);
        if (n == 0) break;
        try out.pwriteAll(buf[0..n], offset);
        offset += n;
    }
}

fn open(path: []const u8, retention: ?Retention) !*Database {
    return Database.open(std.testing.allocator, path, .{
        .create = true,
        .config = .{ .enable_fts = false, .auto_checkpoint = null, .changefeed_retention = retention },
    });
}

/// Commit `count` transactions of one new node each: two events apiece
/// (node.insert, node.label_add).
fn commitNodes(db: *Database, count: usize) !void {
    for (0..count) |_| {
        var txn = try db.beginTransaction(.read_write);
        _ = try db.createNode(&txn, &.{"N"});
        try db.commitTransaction(&txn);
    }
}

fn sequences(db: *Database, after: u64) ![]u64 {
    var batch = try db.readChanges(after, 10_000, 0);
    defer batch.deinit();
    const out = try std.testing.allocator.alloc(u64, batch.records.len);
    for (batch.records, out) |record, *s| s.* = record.sequence;
    return out;
}

fn trees(db: *Database) lattice.stream.store.TreeSet {
    return .{
        .meta = &db.stream_meta_tree.?,
        .events = &db.stream_events_tree.?,
        .offsets = &db.stream_offsets_tree.?,
    };
}

fn commitUnlabelled(db: *Database, count: usize) !void {
    var txn = try db.beginTransaction(.read_write);
    for (0..count) |_| _ = try db.createNode(&txn, &.{});
    try db.commitTransaction(&txn);
}

fn expectTransaction(db: *Database, after: ?u64, limit: usize, first: u64, count: usize) !void {
    var batch = (try db.readChangeTransaction(after, limit)) orelse return error.MissingTransaction;
    defer batch.deinit();
    try std.testing.expectEqual(count, batch.records.len);
    for (batch.records, 0..) |record, offset| {
        try std.testing.expectEqual(first + offset, record.sequence);
        try std.testing.expectEqualStrings("node.insert", record.kind);
    }
}

test "lcf complete batches follow every partition and retention cut through eight events" {
    for (1..9) |n| {
        const partitions = @as(usize, 1) << @intCast(n - 1);
        for (0..partitions) |mask| {
            const db = try open(":memory:", .keep_all);
            defer db.close();
            try db.enableChangeTransactions();
            var starts = [_]bool{false} ** 10;
            var ends = [_]usize{0} ** 10;
            var first: usize = 1;
            for (1..n + 1) |seq| {
                if (seq == n or mask & (@as(usize, 1) << @intCast(seq - 1)) != 0) {
                    starts[first] = true;
                    ends[first] = seq;
                    try commitUnlabelled(db, seq - first + 1);
                    first = seq + 1;
                }
            }
            for (1..n + 2) |low| {
                _ = try changefeed.trimBelow(trees(db), std.testing.allocator, low, std.math.maxInt(u64));
                if (low > n) {
                    try std.testing.expect((try db.readChangeTransaction(null, n)) == null);
                } else if (starts[low]) {
                    try expectTransaction(db, null, n, low, ends[low] - low + 1);
                } else {
                    try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(null, n));
                }
                for (0..n + 2) |cursor| {
                    const next = cursor + 1;
                    if (cursor > n) {
                        try std.testing.expectError(error.InvalidPosition, db.readChangeTransaction(cursor, n));
                    } else if (cursor == n) {
                        try std.testing.expect((try db.readChangeTransaction(cursor, n)) == null);
                    } else if (next < low or (next == low and !starts[low])) {
                        try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(cursor, n));
                    } else if (!starts[next]) {
                        try std.testing.expectError(error.InvalidPosition, db.readChangeTransaction(cursor, n));
                    } else {
                        try expectTransaction(db, cursor, n, next, ends[next] - next + 1);
                    }
                }
            }
        }
    }
}

test "lcf tracked readers see commits and can retry a batch at the same cursor" {
    const db = try open(":memory:", .keep_all);
    defer db.close();
    try std.testing.expectError(error.TrackingUnavailable, db.readChangeTransaction(0, 3));
    try db.enableChangeTransactions();
    try std.testing.expectError(error.InvalidPosition, db.readChangeTransaction(0, 0));
    try std.testing.expect((try db.readChangeTransaction(0, 3)) == null);

    var txn = try db.beginTransaction(.read_write);
    _ = try db.createNode(&txn, &.{});
    try std.testing.expectError(error.TransactionConflict, db.enableChangeTransactions());
    try std.testing.expect((try db.readChangeTransaction(0, 3)) == null);
    try db.abortTransaction(&txn);
    try commitUnlabelled(db, 0);
    try std.testing.expect((try db.readChangeTransaction(0, 3)) == null);

    try commitUnlabelled(db, 3);
    try commitUnlabelled(db, 1);
    try std.testing.expectError(error.BatchTooLarge, db.readChangeTransaction(0, 2));
    try expectTransaction(db, 0, 3, 1, 3);
    try expectTransaction(db, 0, 4, 1, 3);
    try expectTransaction(db, 3, 4, 4, 1);
    try std.testing.expect((try db.readChangeTransaction(4, 4)) == null);
}

fn transactionFixturePath() ![]u8 {
    var bytes: [128]u8 = undefined;
    const filename = try std.fmt.bufPrint(&bytes, "lcfz_transaction_{x}.ltdb", .{compat.randomInt(u64)});
    const temp = if (@import("builtin").os.tag == .windows) std.c.getenv("TEMP") else std.c.getenv("TMPDIR");
    const directory = if (temp) |value| std.mem.span(value) else "/tmp";
    return std.fs.path.join(std.testing.allocator, &.{ directory, filename });
}

test "lcf transaction boundaries do not depend on different commit timestamps" {
    const allocator = std.testing.allocator;
    const db = try open(":memory:", .keep_all);
    defer db.close();
    try db.enableChangeTransactions();
    try commitNodes(db, 1);
    try commitUnlabelled(db, 1);

    const events = trees(db).events;
    var key_buf: [changefeed.MAX_KEY_LEN]u8 = undefined;
    const time = blk: {
        const head = (try events.get(changefeed.encodeKey(&key_buf, 1))).?;
        defer events.freeValue(head);
        break :blk (try changefeed.decode(head)).commit_ms.?;
    };
    const next_key = changefeed.encodeKey(&key_buf, 3);
    const next_head = (try events.get(next_key)).?;
    defer events.freeValue(next_head);
    const rewritten = try changefeed.withCommitTime(allocator, next_head, time);
    defer allocator.free(rewritten);
    try events.replace(next_key, rewritten);

    var batch = (try db.readChangeTransaction(0, 3)) orelse return error.MissingTransaction;
    defer batch.deinit();
    try std.testing.expectEqual(@as(usize, 2), batch.records.len);
    try std.testing.expectEqualStrings("node.insert", batch.records[0].kind);
    try std.testing.expectEqualStrings("node.label_add", batch.records[1].kind);
    try expectTransaction(db, 2, 3, 3, 1);
}

test "lcf enrollment does not certify a previously trimmed suffix" {
    const db = try open(":memory:", .keep_all);
    defer db.close();
    try commitUnlabelled(db, 3);
    _ = try changefeed.trimBelow(trees(db), std.testing.allocator, 2, std.math.maxInt(u64));
    try db.enableChangeTransactions();
    try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(null, 3));
    try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(1, 3));
}

test "lcf checkpoint and reopen preserve whether the retained floor is complete" {
    const path = try transactionFixturePath();
    defer std.testing.allocator.free(path);
    for ([_]bool{ true, false }) |whole| {
        defer cleanup(path);
        {
            const db = try open(path, .{ .keep_last = 2 });
            defer db.close();
            try db.enableChangeTransactions();
            if (whole) {
                try commitUnlabelled(db, 3);
                try commitUnlabelled(db, 2);
            } else {
                try commitUnlabelled(db, 5);
            }
            try std.testing.expectEqual(@as(u64, 3), try db.trimChangefeed());
        }
        const db = try open(path, null);
        defer db.close();
        const raw = try sequences(db, 0);
        defer std.testing.allocator.free(raw);
        try std.testing.expectEqualSlices(u64, &.{ 4, 5 }, raw);
        try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(0, 5));
        if (whole) {
            try expectTransaction(db, null, 2, 4, 2);
        } else {
            try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(null, 5));
            try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(3, 5));
        }
    }
    try std.testing.expectError(error.FileNotFound, compat.fs.cwd().access(path, .{}));
}

test "lcf tracked cursors cannot resume from the off-on reserved sequence" {
    const path = try transactionFixturePath();
    defer std.testing.allocator.free(path);
    defer cleanup(path);
    {
        const db = try open(path, .keep_all);
        defer db.close();
        try db.enableChangeTransactions();
        try commitUnlabelled(db, 2);
    }
    {
        const db = try open(path, .off);
        defer db.close();
        try std.testing.expectError(error.ChangefeedOff, db.enableChangeTransactions());
        try std.testing.expectError(error.ChangefeedOff, db.readChangeTransaction(2, 3));
        try commitUnlabelled(db, 1);
    }
    {
        const db = try open(path, .keep_all);
        defer db.close();
        try std.testing.expect((try db.readChangeTransaction(null, 3)) == null);
        try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(2, 3));
        try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(3, 3));
        try commitUnlabelled(db, 1);
        try commitUnlabelled(db, 2);
        try expectTransaction(db, null, 1, 4, 1);
        try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(2, 3));
        try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(3, 3));
        try std.testing.expectError(error.BatchTooLarge, db.readChangeTransaction(4, 1));
        try expectTransaction(db, 4, 2, 5, 2);
        try std.testing.expect((try db.readChangeTransaction(6, 3)) == null);
    }

    const reopened = try open(path, null);
    defer reopened.close();
    try expectTransaction(reopened, null, 1, 4, 1);
    try std.testing.expectError(error.HistoryGap, reopened.readChangeTransaction(3, 3));
    try expectTransaction(reopened, 4, 2, 5, 2);
}

test "lcf repeated reactivation certifies only the exact complete retained floor" {
    const path = try transactionFixturePath();
    defer std.testing.allocator.free(path);
    defer cleanup(path);
    {
        const db = try open(path, .keep_all);
        defer db.close();
        try db.enableChangeTransactions();
        try commitUnlabelled(db, 1);
    }
    for ([_]u64{ 3, 6 }) |first| {
        {
            const db = try open(path, .off);
            defer db.close();
            try commitUnlabelled(db, 1); // disabled activity consumes no sequence
        }
        const db = try open(path, .keep_all);
        defer db.close();
        try std.testing.expect((try db.readChangeTransaction(null, 2)) == null);
        try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(first - 1, 2));
        try commitUnlabelled(db, 2);
        try expectTransaction(db, null, 2, first, 2);
        try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(first - 1, 2));
    }

    const db = try open(path, null);
    defer db.close();
    try commitUnlabelled(db, 2); // 8–9, the next whole batch
    db.changefeed_retention = .{ .keep_last = 3 };
    _ = try db.trimChangefeed(); // floor 7: timestamp moves to a suffix
    const status = try db.changefeedStatus();
    try std.testing.expectEqual(@as(?u64, 7), status.oldest_sequence);
    try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(null, 3));
    try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(6, 3));
    try expectTransaction(db, 7, 2, 8, 2);

    // A writer that does not maintain tracking metadata can leave the old
    // transaction certificate as well as the old reactivation certificate.
    var old_certificate: [8]u8 = undefined;
    std.mem.writeInt(u64, &old_certificate, 1, .little);
    try trees(db).meta.put("\x00changefeed.transaction_floor", &old_certificate);
    try std.testing.expectError(error.HistoryGap, db.readChangeTransaction(null, 3));

    db.changefeed_retention = .{ .keep_last = 2 };
    _ = try db.trimChangefeed(); // floor 8: original start
    try expectTransaction(db, null, 2, 8, 2);
}

test "lcf a snapshot lock refuses enrollment before changing tracking metadata" {
    const builtin = @import("builtin");
    // The production POSIX VFS admits concurrent readers on the checkpoint byte.
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;

    const path = try transactionFixturePath();
    defer std.testing.allocator.free(path);
    defer cleanup(path);

    const reader_options: lattice.storage.database.OpenOptions = .{
        .read_only = true,
        .config = .{ .enable_fts = false, .auto_checkpoint = null },
    };
    {
        const writer = try open(path, .keep_all);
        defer writer.close();
        try commitUnlabelled(writer, 1);
        _ = try writer.checkpoint(.truncate);
        {
            const snapshot = try Database.open(std.testing.allocator, path, reader_options);
            defer snapshot.close();
            // Dirty an unlogged metadata page while the second handle owns the snapshot lock.
            try trees(writer).meta.put("\x00lcf.enrollment_lock_witness", "dirty");
            try std.testing.expect(writer.buffer_pool.dirty_mutations != writer.logged_dirty_mutations);
            try std.testing.expectError(DatabaseError.DatabaseLocked, writer.enableChangeTransactions());
            try std.testing.expectError(error.TrackingUnavailable, writer.readChangeTransaction(null, 2));
        }

        try writer.sync();
        {
            const snapshot = try Database.open(std.testing.allocator, path, reader_options);
            defer snapshot.close();
            try std.testing.expectError(error.TrackingUnavailable, snapshot.readChangeTransaction(null, 2));
        }

        try std.testing.expect(try writer.page_manager.tryAcquireCheckpointLock(0));
        {
            defer writer.page_manager.releaseCheckpointLock();
            try writer.enableChangeTransactions();
            try std.testing.expect(writer.page_manager.checkpoint_locked);
        }
        try expectTransaction(writer, null, 2, 1, 1);
    }

    const reopened = try open(path, null);
    defer reopened.close();
    try expectTransaction(reopened, null, 2, 1, 1);
}

test "lcf transaction reads map malformed retained metadata to InvalidDatabase" {
    const db = try open(":memory:", .keep_all);
    defer db.close();
    try db.enableChangeTransactions();
    try commitUnlabelled(db, 1);
    try trees(db).meta.put("\x00changefeed.transaction_floor", &.{1});
    try std.testing.expectError(DatabaseError.InvalidDatabase, db.readChangeTransaction(null, 2));
}

test "lcf keep_last keeps the newest events and tells a reader that fell behind" {
    const path = "/tmp/lcfz_retention_last.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try open(path, .{ .keep_last = 5 });
    defer db.close();
    try commitNodes(db, 10); // events 1..20
    try std.testing.expectEqual(@as(u64, 15), try db.trimChangefeed());

    const status = try db.changefeedStatus();
    try std.testing.expectEqual(@as(?u64, 16), status.oldest_sequence);
    try std.testing.expectEqual(@as(u64, 20), status.last_sequence);

    // From the start means from the oldest event held.
    const seqs = try sequences(db, 0);
    defer std.testing.allocator.free(seqs);
    try std.testing.expectEqualSlices(u64, &.{ 16, 17, 18, 19, 20 }, seqs);

    // A reader whose next event is still held reads on; one whose next
    // event was dropped is told so.
    const on = try sequences(db, 15);
    defer std.testing.allocator.free(on);
    try std.testing.expectEqual(@as(usize, 5), on.len);
    try std.testing.expectError(DatabaseError.ChangesTrimmed, db.readChanges(14, 10, 0));
    try std.testing.expectError(DatabaseError.ChangesTrimmed, db.readChanges(1, 10, 0));

    // Event 16 is the second event of its transaction: it now carries the
    // transaction's commit time.
    var buf: [changefeed.MAX_KEY_LEN]u8 = undefined;
    const value = (try trees(db).events.get(changefeed.encodeKey(&buf, 16))).?;
    defer trees(db).events.freeValue(value);
    const event = try changefeed.decode(value);
    try std.testing.expectEqual(changefeed.Op.node_label_add, event.op);
    try std.testing.expect(event.commit_ms != null);
}

test "lcf the file keeps its policy until an open names another" {
    const path = "/tmp/lcfz_retention_stored.ltdb";
    cleanup(path);
    defer cleanup(path);

    {
        var db = try open(path, .{ .keep_last = 3 });
        defer db.close();
    }
    {
        var db = try open(path, null);
        defer db.close();
        try std.testing.expect((try db.changefeedStatus()).retention.eql(.{ .keep_last = 3 }));
        try commitNodes(db, 4);
        _ = try db.trimChangefeed();
        try std.testing.expectEqual(@as(?u64, 6), (try db.changefeedStatus()).oldest_sequence);
    }
    {
        var db = try open(path, .keep_all);
        defer db.close();
        try std.testing.expect((try db.changefeedStatus()).retention == .keep_all);
    }
    {
        // A read-only open reports the file's policy and changes nothing.
        var db = try Database.open(std.testing.allocator, path, .{
            .read_only = true,
            .config = .{ .enable_fts = false, .changefeed_retention = .off },
        });
        defer db.close();
        try std.testing.expect((try db.changefeedStatus()).retention == .keep_all);
    }
}

test "lcf keep_for_ms drops events older than the window" {
    const path = "/tmp/lcfz_retention_age.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try open(path, .{ .keep_for_ms = 60 * 60 * 1000 });
    defer db.close();
    try commitNodes(db, 3);
    try std.testing.expectEqual(@as(u64, 0), try db.trimChangefeed());
    db.close();

    db = try open(path, .{ .keep_for_ms = 200 });
    compat.sleep(400 * std.time.ns_per_ms);
    try commitNodes(db, 1); // events 7, 8
    try std.testing.expectEqual(@as(u64, 6), try db.trimChangefeed());
    const seqs = try sequences(db, 0);
    defer std.testing.allocator.free(seqs);
    try std.testing.expectEqualSlices(u64, &.{ 7, 8 }, seqs);
}

test "lcf off writes no events, and switching back on leaves a gap readers see" {
    const path = "/tmp/lcfz_retention_off.ltdb";
    cleanup(path);
    defer cleanup(path);

    {
        var db = try open(path, null);
        defer db.close();
        try commitNodes(db, 2); // events 1..4
    }
    {
        var db = try open(path, .off);
        defer db.close();
        try commitNodes(db, 2);
        try std.testing.expectError(DatabaseError.ChangefeedOff, db.readChanges(0, 10, 0));
        try std.testing.expectEqual(@as(u64, 4), try db.trimChangefeed());
        const status = try db.changefeedStatus();
        try std.testing.expectEqual(@as(?u64, null), status.oldest_sequence);
        try std.testing.expectEqual(@as(u64, 4), status.last_sequence);
    }
    {
        var db = try open(path, .keep_all);
        defer db.close();
        try commitNodes(db, 1);
        // Sequence 5 marks the time the feed was off; the next event is 6.
        const seqs = try sequences(db, 0);
        defer std.testing.allocator.free(seqs);
        try std.testing.expectEqualSlices(u64, &.{ 6, 7 }, seqs);
        // A reader that had read through 4 missed what happened while off.
        try std.testing.expectError(DatabaseError.ChangesTrimmed, db.readChanges(4, 10, 0));
        const on = try sequences(db, 5);
        defer std.testing.allocator.free(on);
        try std.testing.expectEqual(@as(usize, 2), on.len);
    }
}

test "lcf trimming the changefeed by hand moves the floor" {
    const path = "/tmp/lcfz_retention_manual.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try open(path, null);
    defer db.close();
    try commitNodes(db, 3); // events 1..6
    var txn = try db.beginTransaction(.read_write);
    try db.trimStream(&txn, "__lattice_changes", 3);
    try db.commitTransaction(&txn);

    const seqs = try sequences(db, 0);
    defer std.testing.allocator.free(seqs);
    try std.testing.expectEqualSlices(u64, &.{ 4, 5, 6 }, seqs);
    try std.testing.expectError(DatabaseError.ChangesTrimmed, db.readChanges(1, 10, 0));
}

test "lcf a trim past the last event stops there, and later events are kept" {
    const path = "/tmp/lcfz_retention_trim_past_end.ltdb";
    cleanup(path);
    defer cleanup(path);

    {
        var db = try open(path, null);
        defer db.close();
        try commitNodes(db, 3); // events 1..6
        var txn = try db.beginTransaction(.read_write);
        try db.trimStream(&txn, "__lattice_changes", 1000);
        try db.commitTransaction(&txn);

        // Everything there was is gone, and the floor is the next sequence,
        // not 1001: a reader that had read through 6 has missed nothing.
        const none = try sequences(db, 0);
        defer std.testing.allocator.free(none);
        try std.testing.expectEqual(@as(usize, 0), none.len);
        var caught_up = try db.readChanges(6, 10, 0);
        caught_up.deinit();

        try commitNodes(db, 2); // events 7..10
        const seqs = try sequences(db, 0);
        defer std.testing.allocator.free(seqs);
        try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 10 }, seqs);
        const after = try sequences(db, 6);
        defer std.testing.allocator.free(after);
        try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 10 }, after);

        // Keeping everything, a retention pass drops nothing.
        try std.testing.expectEqual(@as(u64, 0), try db.trimChangefeed());
    }

    var db = try open(path, null);
    defer db.close();
    const seqs = try sequences(db, 0);
    defer std.testing.allocator.free(seqs);
    try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 10 }, seqs);
}

test "lcf a trim past the last event replays to the same floor" {
    const path = "/tmp/lcfz_retention_trim_past_end_replay.ltdb";
    const crashed = "/tmp/lcfz_retention_trim_past_end_crashed.ltdb";

    // The copy is taken with everything still in the log, and again after a
    // flush has put the later events in the file under the log that trims.
    for ([_]bool{ false, true }) |flush_first| {
        cleanup(path);
        cleanup(crashed);
        defer cleanup(path);
        defer cleanup(crashed);
        {
            var db = try open(path, null);
            defer db.close();
            try commitNodes(db, 3); // events 1..6
            var txn = try db.beginTransaction(.read_write);
            try db.trimStream(&txn, "__lattice_changes", 1000);
            try db.commitTransaction(&txn);
            try commitNodes(db, 2); // events 7..10
            if (flush_first) try db.sync();
            try copyFile(path, crashed);
            var from: [256]u8 = undefined;
            var to: [256]u8 = undefined;
            try copyFile(
                try std.fmt.bufPrint(&from, "{s}-wal", .{path}),
                try std.fmt.bufPrint(&to, "{s}-wal", .{crashed}),
            );
        }
        var db = try open(crashed, null);
        defer db.close();
        const seqs = try sequences(db, 0);
        defer std.testing.allocator.free(seqs);
        try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 10 }, seqs);
    }
}

test "lcf events dropped by retention stay dropped when the log is replayed" {
    const path = "/tmp/lcfz_retention_replay.ltdb";
    const crashed = "/tmp/lcfz_retention_replay_crashed.ltdb";
    cleanup(path);
    cleanup(crashed);
    defer cleanup(path);
    defer cleanup(crashed);

    {
        var db = try open(path, .{ .keep_last = 4 });
        defer db.close();
        // The commits are in the log, and the trim, which is not logged,
        // is in the file: replay must not bring the dropped events back.
        try commitNodes(db, 5); // events 1..10
        try std.testing.expectEqual(@as(u64, 6), try db.trimChangefeed());
        try copyFile(path, crashed);
        var from: [256]u8 = undefined;
        var to: [256]u8 = undefined;
        try copyFile(
            try std.fmt.bufPrint(&from, "{s}-wal", .{path}),
            try std.fmt.bufPrint(&to, "{s}-wal", .{crashed}),
        );
    }
    var db = try open(crashed, null);
    defer db.close();
    const seqs = try sequences(db, 0);
    defer std.testing.allocator.free(seqs);
    try std.testing.expectEqualSlices(u64, &.{ 7, 8, 9, 10 }, seqs);
}

test "lcf checkpoints apply the policy as the feed grows" {
    const path = "/tmp/lcfz_retention_checkpoint.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try Database.open(std.testing.allocator, path, .{
        .create = true,
        .config = .{
            .enable_fts = false,
            .auto_checkpoint = .{ .max_wal_frames = 20, .min_interval_ns = 0 },
            .changefeed_retention = .{ .keep_last = 100 },
        },
    });
    defer db.close();
    try commitNodes(db, 500);
    const size = try db.changefeedSize();
    // At most the policy plus what was committed since the last checkpoint.
    try std.testing.expect(size.events >= 100 and size.events < 200);
    try std.testing.expectEqual(@as(u64, 0), size.legacy_events);
}
