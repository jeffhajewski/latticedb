//! Changefeed events name labels, property keys and edge types by symbol
//! id, and interning a symbol is not logged. After a crash, replay interns
//! the names again, and the ids it hands out can differ from the ones the
//! events were written with: a symbol interned by a transaction that rolled
//! back is gone, and every later name moves down. The log therefore carries
//! names, and replay maps each event to the id its name has now.

const std = @import("std");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const Database = lattice.storage.database.Database;
const DatabaseConfig = lattice.storage.database.DatabaseConfig;
const fault = lattice.storage.fault_vfs;
const FaultVfs = fault.FaultVfs;
const Image = fault.Image;
const PropertyValue = lattice.core.types.PropertyValue;

const DB_PATH = "db";

const config: DatabaseConfig = .{
    .enable_fts = false,
    .enable_vector = false,
    // Only the test decides when anything reaches the file.
    .auto_checkpoint = null,
    .enable_query_cache = false,
};

fn open(allocator: Allocator, fs: *FaultVfs, create: bool) !*Database {
    return Database.openWithVfs(allocator, DB_PATH, .{ .create = create, .config = config }, fs.vfs());
}

/// The files as a process killed now would leave them.
fn killImage(allocator: Allocator, fs: *FaultVfs) !Image {
    var model = fault.DiskModel.init(allocator);
    defer model.deinit();
    try model.applyAll(fs.trace.items);
    var prng = std.Random.DefaultPrng.init(0);
    return model.crash(prng.random(), .everything);
}

fn payloadString(record: anytype, key: []const u8) ?[]const u8 {
    for (record.payload.map_val) |entry| {
        if (std.mem.eql(u8, entry.key, key)) return entry.value.string_val;
    }
    return null;
}

/// The kind of each event, and the symbol name it carries, if any.
fn expectEvents(db: *Database, expected: []const [2][]const u8) !void {
    var batch = try db.readChanges(0, 100, 0);
    defer batch.deinit();
    try std.testing.expectEqual(expected.len, batch.records.len);
    for (batch.records, expected) |record, want| {
        try std.testing.expectEqualStrings(want[0], record.kind);
        const name = payloadString(record, "label") orelse
            payloadString(record, "key") orelse
            payloadString(record, "type") orelse "";
        try std.testing.expectEqualStrings(want[1], name);
    }
}

test "lcf one committed batch survives WAL replay without the aborted batch" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();
    var image = blk: {
        var db = try open(allocator, &fs, true);
        defer db.close();
        try db.enableChangeTransactions();
        var aborted = try db.beginTransaction(.read_write);
        _ = try db.createNode(&aborted, &.{});
        try db.abortTransaction(&aborted);
        var txn = try db.beginTransaction(.read_write);
        _ = try db.createNode(&txn, &.{});
        _ = try db.createNode(&txn, &.{});
        try db.commitTransaction(&txn);
        break :blk try killImage(allocator, &fs);
    };
    defer image.deinit(allocator);
    var restored = try FaultVfs.initFromImage(allocator, &image);
    defer restored.deinit();
    var db = try open(allocator, &restored, false);
    defer db.close();
    var batch = (try db.readChangeTransaction(0, 2)).?;
    defer batch.deinit();
    try std.testing.expectEqual(@as(usize, 2), batch.records.len);
    try std.testing.expectEqual(@as(u64, 1), batch.records[0].sequence);
    try std.testing.expectEqual(@as(u64, 2), batch.records[1].sequence);
}

test "lcf a transaction that interns a label and logs an event naming it replays with the label's new id" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var ids_before: [3]u16 = undefined;
    var image = blk: {
        var db = try open(allocator, &fs, true);
        defer db.close();

        // Interns three names, then rolls back. The names stay in the
        // symbol table in memory; nothing about them is logged.
        var ghost = try db.beginTransaction(.read_write);
        const g = try db.createNode(&ghost, &.{"Ghost"});
        try db.setNodeProperty(&ghost, g, "phantom", .{ .int_val = 1 });
        _ = try db.createEdgeAndGetId(&ghost, g, g, "HAUNTS");
        try db.abortTransaction(&ghost);

        // Interns new names and logs events that refer to them by id.
        var txn = try db.beginTransaction(.read_write);
        const a = try db.createNode(&txn, &.{"Person"});
        try db.setNodeProperty(&txn, a, "name", .{ .string_val = "Ada" });
        const b = try db.createNode(&txn, &.{});
        _ = try db.createEdgeAndGetId(&txn, a, b, "KNOWS");
        try db.commitTransaction(&txn);

        ids_before = .{
            try db.symbol_table.lookup("Person"),
            try db.symbol_table.lookup("name"),
            try db.symbol_table.lookup("KNOWS"),
        };
        // Killed before anything but the log reached the disk.
        break :blk try killImage(allocator, &fs);
    };
    defer image.deinit(allocator);

    const expected = [_][2][]const u8{
        .{ "node.insert", "" },
        .{ "node.label_add", "Person" },
        .{ "node.property_set", "name" },
        .{ "node.insert", "" },
        .{ "edge.insert", "KNOWS" },
    };

    var reopened = try FaultVfs.initFromImage(allocator, &image);
    defer reopened.deinit();
    {
        var db = try open(allocator, &reopened, false);
        defer db.close();

        // The rolled-back names are gone, so the committed ones moved.
        try std.testing.expectError(error.NotFound, db.symbol_table.lookup("Ghost"));
        const ids_after = [_]u16{
            try db.symbol_table.lookup("Person"),
            try db.symbol_table.lookup("name"),
            try db.symbol_table.lookup("KNOWS"),
        };
        for (ids_before, ids_after) |before, after| try std.testing.expect(before != after);

        try expectEvents(db, &expected);
        try db.sync();
    }
    // And from the file alone, once the replayed events are in it.
    var db = try open(allocator, &reopened, false);
    defer db.close();
    try expectEvents(db, &expected);
}

test "lcf an anchored transaction keeps its digest when replay remaps symbol ids" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var ids_before: [3]u16 = undefined;
    var digest_before: [32]u8 = undefined;
    var image = blk: {
        var db = try open(allocator, &fs, true);
        defer db.close();
        try db.enableChangeTransactions();
        try db.enableChangefeedAnchors();

        // Interns three names, then rolls back. The names stay in the
        // symbol table in memory; nothing about them is logged.
        var ghost = try db.beginTransaction(.read_write);
        const g = try db.createNode(&ghost, &.{"Ghost"});
        try db.setNodeProperty(&ghost, g, "phantom", .{ .int_val = 1 });
        _ = try db.createEdgeAndGetId(&ghost, g, g, "HAUNTS");
        try db.abortTransaction(&ghost);

        // Interns new names and logs events that refer to them by id.
        var txn = try db.beginTransaction(.read_write);
        const a = try db.createNode(&txn, &.{"Person"});
        try db.setNodeProperty(&txn, a, "name", .{ .string_val = "Ada" });
        const b = try db.createNode(&txn, &.{});
        _ = try db.createEdgeAndGetId(&txn, a, b, "KNOWS");
        try db.commitTransaction(&txn);

        ids_before = .{
            try db.symbol_table.lookup("Person"),
            try db.symbol_table.lookup("name"),
            try db.symbol_table.lookup("KNOWS"),
        };
        digest_before = (try db.readChangefeedAnchor(null)).?.digest;
        // Killed before anything but the log reached the disk.
        break :blk try killImage(allocator, &fs);
    };
    defer image.deinit(allocator);

    var restored = try FaultVfs.initFromImage(allocator, &image);
    defer restored.deinit();
    var db = try open(allocator, &restored, false);
    defer db.close();

    // The rolled-back names are gone, so the committed ones moved to other
    // ids, and replay re-encoded the events under them.
    try std.testing.expectError(error.NotFound, db.symbol_table.lookup("Ghost"));
    const ids_after = [_]u16{
        try db.symbol_table.lookup("Person"),
        try db.symbol_table.lookup("name"),
        try db.symbol_table.lookup("KNOWS"),
    };
    for (ids_before, ids_after) |before, after| try std.testing.expect(before != after);

    // The anchor was restored verbatim from the log, and its canonical digest
    // still recomputes from the remapped events.
    const anchor = (try db.readChangefeedAnchor(null)).?;
    try std.testing.expectEqualSlices(u8, &digest_before, &anchor.digest);
    const status = try db.changefeedAnchorStatus();
    try std.testing.expect(status.intact);

    const expected = [_][2][]const u8{
        .{ "node.insert", "" },
        .{ "node.label_add", "Person" },
        .{ "node.property_set", "name" },
        .{ "node.insert", "" },
        .{ "edge.insert", "KNOWS" },
    };
    try expectEvents(db, &expected);
}

test "lcf complete batches remain complete at every retention process-kill cut" {
    const allocator = std.testing.allocator;
    for ([_]bool{ false, true }) |whole| {
        var fs = FaultVfs.init(allocator);
        defer fs.deinit();
        var db = try open(allocator, &fs, true);
        defer db.close();
        try db.enableChangeTransactions();
        var first = try db.beginTransaction(.read_write);
        const first_count: usize = if (whole) 3 else 5;
        for (0..first_count) |_| _ = try db.createNode(&first, &.{});
        try db.commitTransaction(&first);
        if (whole) {
            var second = try db.beginTransaction(.read_write);
            for (0..2) |_| _ = try db.createNode(&second, &.{});
            try db.commitTransaction(&second);
        }
        try db.sync();
        const start = fs.traceLen();
        db.changefeed_retention = .{ .keep_last = 2 };
        _ = try db.trimChangefeed();
        const end = fs.traceLen();
        try std.testing.expect(end > start);

        for (start..end + 1) |cut| {
            var random = std.Random.DefaultPrng.init(0);
            var image = try fault.crashImage(allocator, null, fs.trace.items[0..cut], random.random(), .everything);
            defer image.deinit(allocator);
            var restored = try FaultVfs.initFromImage(allocator, &image);
            defer restored.deinit();
            var reopened = try open(allocator, &restored, false);
            defer reopened.close();
            const result = reopened.readChangeTransaction(null, 5) catch |err| switch (err) {
                error.HistoryGap => {
                    if (cut == start or (whole and cut == end)) return err;
                    continue;
                },
                else => return err,
            };
            var batch = result orelse return error.MissingRetainedTransaction;
            defer batch.deinit();
            const first_sequence = batch.records[0].sequence;
            if (first_sequence == 1) {
                try std.testing.expectEqual(first_count, batch.records.len);
            } else {
                try std.testing.expect(whole);
                try std.testing.expectEqual(@as(u64, 4), first_sequence);
                try std.testing.expectEqual(@as(usize, 2), batch.records.len);
            }
            for (batch.records, 0..) |record, offset| {
                try std.testing.expectEqual(first_sequence + offset, record.sequence);
            }
        }
    }
}

test "lcf enrollment at every crash cut never certifies a retained suffix" {
    const allocator = std.testing.allocator;
    for ([_]bool{ false, true }) |partial| {
        var fs = FaultVfs.init(allocator);
        defer fs.deinit();
        var db = try open(allocator, &fs, true);
        defer db.close();
        var txn = try db.beginTransaction(.read_write);
        for (0..5) |_| _ = try db.createNode(&txn, &.{});
        try db.commitTransaction(&txn);
        if (partial) {
            db.changefeed_retention = .{ .keep_last = 2 };
            _ = try db.trimChangefeed();
        }
        try db.sync();
        const start = fs.traceLen();
        try db.enableChangeTransactions();
        const end = fs.traceLen();
        try std.testing.expect(end > start);
        for ([_]fault.DiskModel.Style{ .everything, .in_order, .reordered, .sectors }) |style| {
            for (0..4) |seed| {
                for (start..end + 1) |cut| {
                    var random = std.Random.DefaultPrng.init(seed);
                    var image = try fault.crashImage(allocator, null, fs.trace.items[0..cut], random.random(), style);
                    defer image.deinit(allocator);
                    var restored = try FaultVfs.initFromImage(allocator, &image);
                    defer restored.deinit();
                    var reopened = try open(allocator, &restored, false);
                    defer reopened.close();
                    const result = reopened.readChangeTransaction(null, 5) catch |err| switch (err) {
                        error.TrackingUnavailable => {
                            if (cut == end) return err;
                            continue;
                        },
                        error.HistoryGap => {
                            try std.testing.expect(partial);
                            continue;
                        },
                        else => return err,
                    };
                    try std.testing.expect(!partial);
                    var batch = result orelse return error.MissingRetainedTransaction;
                    defer batch.deinit();
                    try std.testing.expectEqual(@as(usize, 5), batch.records.len);
                    for (batch.records, 1..) |record, seq| try std.testing.expectEqual(@as(u64, seq), record.sequence);
                }
            }
        }
    }
}

test "lcf anchors stay verifiable at every retention process-kill cut" {
    const allocator = std.testing.allocator;
    for ([_]bool{ false, true }) |whole| {
        var fs = FaultVfs.init(allocator);
        defer fs.deinit();
        var db = try open(allocator, &fs, true);
        defer db.close();
        try db.enableChangeTransactions();
        try db.enableChangefeedAnchors();
        var first = try db.beginTransaction(.read_write);
        const first_count: usize = if (whole) 3 else 5;
        for (0..first_count) |_| _ = try db.createNode(&first, &.{});
        try db.commitTransaction(&first);
        if (whole) {
            var second = try db.beginTransaction(.read_write);
            for (0..2) |_| _ = try db.createNode(&second, &.{});
            try db.commitTransaction(&second);
        }
        try db.sync();
        const start = fs.traceLen();
        db.changefeed_retention = .{ .keep_last = 2 };
        _ = try db.trimChangefeed();
        const end = fs.traceLen();
        try std.testing.expect(end > start);

        for (start..end + 1) |cut| {
            var random = std.Random.DefaultPrng.init(0);
            var image = try fault.crashImage(allocator, null, fs.trace.items[0..cut], random.random(), .everything);
            defer image.deinit(allocator);
            var restored = try FaultVfs.initFromImage(allocator, &image);
            defer restored.deinit();
            var reopened = try open(allocator, &restored, false);
            defer reopened.close();

            // The enrollment flag was synced before the cut range, so anchors
            // are enrolled in every image, and the audit never errors.
            const status = try reopened.changefeedAnchorStatus();
            try std.testing.expect(status.enabled);

            const result = reopened.readChangeTransaction(null, 5) catch |err| switch (err) {
                error.HistoryGap => {
                    if (cut == start or (whole and cut == end)) return err;
                    continue;
                },
                else => return err,
            };
            var batch = result orelse return error.MissingRetainedTransaction;
            defer batch.deinit();
            const first_sequence = batch.records[0].sequence;
            if (first_sequence == 1) {
                try std.testing.expectEqual(first_count, batch.records.len);
            } else {
                try std.testing.expect(whole);
                try std.testing.expectEqual(@as(u64, 4), first_sequence);
                try std.testing.expectEqual(@as(usize, 2), batch.records.len);
            }
            for (batch.records, 0..) |record, offset| {
                try std.testing.expectEqual(first_sequence + offset, record.sequence);
            }

            // A readable complete batch means the retained anchors above the
            // floor recompute from retained events: the audit is intact, the
            // tip still certifies the last committed sequence, and a batch
            // starting at the floor is the floor's own anchored transaction.
            // A below-floor predecessor left by a torn trim is tolerated.
            try std.testing.expect(status.intact);
            const tip = status.latest orelse return error.MissingAnchor;
            try std.testing.expectEqual(@as(u64, if (whole) 5 else first_count), tip.last_sequence);
            if (first_sequence != 1) try std.testing.expectEqual(first_sequence, tip.first_sequence);
        }
    }
}
