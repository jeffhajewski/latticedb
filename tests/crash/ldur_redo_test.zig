//! Replay of the log into a file that already holds some of it.
//!
//! Pages reach the file whenever the buffer pool is flushed, and the log is
//! only emptied by a checkpoint, so after a crash recovery replays records
//! whose changes may already be in the file. Each test here builds such a
//! file on the in-memory fault VFS, kills the process there (keeps every
//! write, runs no close), and opens what is left.

const std = @import("std");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const Database = lattice.storage.database.Database;
const DatabaseConfig = lattice.storage.database.DatabaseConfig;
const fault = lattice.storage.fault_vfs;
const FaultVfs = fault.FaultVfs;
const Image = fault.Image;
const wal_mod = lattice.storage.wal;
const wal_payload = lattice.transaction.wal_payload;
const NodeId = lattice.core.types.NodeId;

const DB_PATH = "db";
const WAL_PATH = "db-wal";

const config: DatabaseConfig = .{
    .enable_fts = false,
    .enable_vector = false,
    // Only the test decides when the log is emptied.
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

fn labelled(allocator: Allocator, db: *Database, label: []const u8) ![]NodeId {
    _ = allocator;
    return db.getNodesByLabel(label);
}

test "replay of a label removal the file already holds leaves the label index alone" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var image = blk: {
        var db = try open(allocator, &fs, true);
        defer db.close();

        var txn = try db.beginTransaction(.read_write);
        const id = try db.createNode(&txn, &.{"A"});
        try db.commitTransaction(&txn);

        txn = try db.beginTransaction(.read_write);
        try db.removeNodeLabel(&txn, id, "A");
        try db.commitTransaction(&txn);

        // Both commits in the file, both still in the log.
        try db.sync();
        break :blk try killImage(allocator, &fs);
    };
    defer image.deinit(allocator);

    var reopened = try FaultVfs.initFromImage(allocator, &image);
    defer reopened.deinit();
    var db = try open(allocator, &reopened, false);
    defer db.close();

    // Replaying the insert put the node back under A in the index, and
    // the removal, finding the node without A, left the entry there.
    const listed = try labelled(allocator, db, "A");
    defer allocator.free(listed);
    try std.testing.expectEqual(@as(usize, 0), listed.len);
}

test "replay of a node insert the file already holds does not keep later properties twice" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var id: NodeId = undefined;
    var image = blk: {
        var db = try open(allocator, &fs, true);
        defer db.close();

        var txn = try db.beginTransaction(.read_write);
        id = try db.createNode(&txn, &.{ "A", "B" });
        try db.setNodeProperty(&txn, id, "n", .{ .int_val = 1 });
        try db.commitTransaction(&txn);

        txn = try db.beginTransaction(.read_write);
        try db.removeNodeProperty(&txn, id, "n");
        try db.removeNodeLabel(&txn, id, "B");
        try db.setNodeProperty(&txn, id, "m", .{ .int_val = 2 });
        try db.commitTransaction(&txn);

        try db.sync();
        break :blk try killImage(allocator, &fs);
    };
    defer image.deinit(allocator);

    var reopened = try FaultVfs.initFromImage(allocator, &image);
    defer reopened.deinit();
    var db = try open(allocator, &reopened, false);
    defer db.close();

    const props = try db.getNodePropertiesInTxn(null, id);
    defer db.freePropertyEntries(props);
    try std.testing.expectEqual(@as(usize, 1), props.len);
    try std.testing.expectEqualStrings("m", props[0].key);

    const labels = try db.getNodeLabelsInTxn(null, id);
    defer {
        for (labels) |l| allocator.free(l);
        allocator.free(labels);
    }
    try std.testing.expectEqual(@as(usize, 1), labels.len);
    try std.testing.expectEqualStrings("A", labels[0]);

    const under_b = try labelled(allocator, db, "B");
    defer allocator.free(under_b);
    try std.testing.expectEqual(@as(usize, 0), under_b.len);
}

test "a node deleted later in the log may be missing when its changes replay" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var image = blk: {
        var db = try open(allocator, &fs, true);
        defer db.close();

        var txn = try db.beginTransaction(.read_write);
        const gone = try db.createNode(&txn, &.{"A"});
        const kept = try db.createNode(&txn, &.{"A"});
        try db.commitTransaction(&txn);

        txn = try db.beginTransaction(.read_write);
        try db.setNodeProperty(&txn, gone, "n", .{ .int_val = 5 });
        try db.addNodeLabel(&txn, gone, "B");
        const edge = try db.createEdgeAndGetId(&txn, gone, kept, "T");
        try db.setEdgePropertyById(&txn, edge, "w", .{ .int_val = 1 });
        try db.commitTransaction(&txn);

        txn = try db.beginTransaction(.read_write);
        try db.deleteEdgeById(&txn, edge);
        try db.deleteNode(&txn, gone);
        try db.commitTransaction(&txn);

        try db.sync();
        break :blk try killImage(allocator, &fs);
    };
    defer image.deinit(allocator);

    var reopened = try FaultVfs.initFromImage(allocator, &image);
    defer reopened.deinit();
    var db = try open(allocator, &reopened, false);
    defer db.close();
    try std.testing.expectEqual(@as(u64, 1), db.nodeCount());
    try std.testing.expectEqual(@as(u64, 0), db.edgeCount());
}

/// A database whose log ends with one committed transaction holding the
/// given record, put there by hand.
fn imageWithRecord(allocator: Allocator, record_type: wal_mod.WalRecordType, payload: []const u8) !Image {
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();
    {
        var db = try open(allocator, &fs, true);
        defer db.close();
        var txn = try db.beginTransaction(.read_write);
        _ = try db.createNode(&txn, &.{"A"});
        try db.commitTransaction(&txn);
    }
    // The close emptied the log; the database file has a uuid the log
    // must carry.
    var db = try open(allocator, &fs, false);
    const uuid = db.page_manager.getHeader().file_uuid;
    const frame_size = db.page_manager.getPageSize();
    db.close();

    var wal = try wal_mod.WalManager.initWithFrameSize(allocator, fs.vfs(), WAL_PATH, uuid, frame_size);
    defer wal.deinit();
    const begin = try wal.appendRecord(.txn_begin, 1000, 0, &.{});
    const rec = try wal.appendRecord(record_type, 1000, begin, payload);
    _ = try wal.appendRecord(.txn_commit, 1000, rec, &.{});
    try wal.sync();
    return killImage(allocator, &fs);
}

fn expectOpenRefused(allocator: Allocator, image: *const Image) !void {
    var fs = try FaultVfs.initFromImage(allocator, image);
    defer fs.deinit();
    try std.testing.expectError(error.InvalidDatabase, open(allocator, &fs, false));
}

test "a committed record that does not decode refuses the open" {
    const allocator = std.testing.allocator;
    // A property update cut short after its type byte.
    var image = try imageWithRecord(allocator, .update, &.{@intFromEnum(wal_payload.PayloadType.node_update)});
    defer image.deinit(allocator);
    try expectOpenRefused(allocator, &image);
}

test "a committed record of a type no release writes refuses the open" {
    const allocator = std.testing.allocator;
    var image = try imageWithRecord(allocator, .update, &.{ 0xEE, 1, 2, 3 });
    defer image.deinit(allocator);
    try expectOpenRefused(allocator, &image);
}

test "a committed page image refuses the open" {
    const allocator = std.testing.allocator;
    var image = try imageWithRecord(allocator, .page_write, &([_]u8{0} ** 64));
    defer image.deinit(allocator);
    try expectOpenRefused(allocator, &image);
}

test "a committed change to a node that is not there and is not deleted later refuses the open" {
    const allocator = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const payload = try wal_payload.serializePropertyUpdate(&buf, 987654, "n", null, &.{});
    var image = try imageWithRecord(allocator, .update, payload);
    defer image.deinit(allocator);
    try expectOpenRefused(allocator, &image);
}

test "a transaction cut off while its large value was being logged does not block later opens" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var before: NodeId = undefined;
    var image = blk: {
        var db = try open(allocator, &fs, true);
        defer db.close();
        var txn = try db.beginTransaction(.read_write);
        before = try db.createNode(&txn, &.{"A"});
        try db.commitTransaction(&txn);

        // A value logged as a record in fragments over several frames.
        const big = try allocator.alloc(u8, 30_000);
        defer allocator.free(big);
        @memset(big, 'x');
        const start = fs.traceLen();
        txn = try db.beginTransaction(.read_write);
        const id = try db.createNode(&txn, &.{"A"});
        try db.setNodeProperty(&txn, id, "s", .{ .string_val = big });
        try db.commitTransaction(&txn);

        // The process dies after the first two frames of fragments reached
        // the log, long before the commit record.
        const wal_inode = fs.names.get(WAL_PATH).?;
        var frames: usize = 0;
        var cut: ?usize = null;
        for (fs.trace.items[start..], start..) |op, i| switch (op) {
            .write => |w| if (w.inode == wal_inode and w.offset >= wal_mod.WAL_HEADER_SIZE) {
                frames += 1;
                if (frames == 3) cut = i;
            },
            else => {},
        };
        var model = fault.DiskModel.init(allocator);
        defer model.deinit();
        try model.applyAll(fs.trace.items[0..cut.?]);
        var prng = std.Random.DefaultPrng.init(0);
        break :blk try model.crash(prng.random(), .everything);
    };
    defer image.deinit(allocator);

    var crashed = try FaultVfs.initFromImage(allocator, &image);
    defer crashed.deinit();
    var after: NodeId = undefined;
    {
        // The open finds the cut-off transaction and leaves it out; the log
        // is not emptied, and the next commit is logged after it.
        var db = try open(allocator, &crashed, false);
        defer db.close();
        try std.testing.expectEqual(@as(u64, 1), db.nodeCount());
        var txn = try db.beginTransaction(.read_write);
        after = try db.createNode(&txn, &.{"A"});
        try db.commitTransaction(&txn);
    }

    // Replaying that log met the cut-off value's fragments followed by
    // another transaction's records, and refused the database.
    var db = try open(allocator, &crashed, false);
    defer db.close();
    try std.testing.expect(try db.nodeExists(before));
    try std.testing.expect(try db.nodeExists(after));
    try std.testing.expectEqual(@as(u64, 2), db.nodeCount());
}

test "replay of batched node and edge inserts recovers multi-chunk WAL payloads and stays idempotent" {
    const allocator = std.testing.allocator;

    // Case 1: Pure WAL redo (pages not flushed to main DB file before crash).
    {
        var fs = FaultVfs.init(allocator);
        defer fs.deinit();

        var created_ids: [320]NodeId = undefined;
        var image = blk: {
            var db = try open(allocator, &fs, true);
            defer db.close();

            var specs: [320]Database.NodeSpec = undefined;
            var props_storage: [320][2]Database.PropertySpec = undefined;
            var name_storage: [320][24]u8 = undefined;
            const dual_labels = [_][]const u8{ "Person", "Batch" };
            const single_label = [_][]const u8{"Person"};

            for (0..specs.len) |i| {
                const name = try std.fmt.bufPrint(&name_storage[i], "user_{d}", .{i});
                props_storage[i] = .{
                    .{ .key = "uid", .value = .{ .int_val = @intCast(i) } },
                    .{ .key = "name", .value = .{ .string_val = name } },
                };
                specs[i] = .{
                    .labels = if (i % 2 == 0) &dual_labels else &single_label,
                    .properties = &props_storage[i],
                };
            }

            var txn = try db.beginTransaction(.read_write);
            const count = try db.batchCreateNodes(&txn, &specs, &created_ids);
            try std.testing.expectEqual(@as(usize, 320), count);

            for (0..319) |i| {
                const eid = try db.createEdgeAndGetId(&txn, created_ids[i], created_ids[i + 1], "NEXT");
                try db.setEdgePropertyById(&txn, eid, "step", .{ .int_val = @intCast(i) });
            }
            try db.commitTransaction(&txn);
            break :blk try killImage(allocator, &fs);
        };
        defer image.deinit(allocator);

        var reopened = try FaultVfs.initFromImage(allocator, &image);
        defer reopened.deinit();
        var db = try open(allocator, &reopened, false);
        defer db.close();

        try std.testing.expectEqual(@as(u64, 320), db.nodeCount());
        try std.testing.expectEqual(@as(u64, 319), db.edgeCount());

        const batch_nodes = try labelled(allocator, db, "Batch");
        defer allocator.free(batch_nodes);
        try std.testing.expectEqual(@as(usize, 160), batch_nodes.len);

        const last_prop = (try db.getNodeProperty(created_ids[319], "name")).?;
        defer {
            var owned = last_prop;
            owned.deinit(allocator);
        }
        try std.testing.expectEqualStrings("user_319", last_prop.string_val);
    }

    // Case 2: Idempotent WAL replay when main file already holds flushed pages plus later mutations.
    {
        var fs = FaultVfs.init(allocator);
        defer fs.deinit();

        var ids: [64]NodeId = undefined;
        var image = blk: {
            var db = try open(allocator, &fs, true);
            defer db.close();

            var specs: [64]Database.NodeSpec = undefined;
            var props: [64][1]Database.PropertySpec = undefined;
            const labels = [_][]const u8{ "A", "B" };
            for (0..specs.len) |i| {
                props[i] = .{.{ .key = "v", .value = .{ .int_val = @intCast(i) } }};
                specs[i] = .{ .labels = &labels, .properties = &props[i] };
            }

            var txn = try db.beginTransaction(.read_write);
            _ = try db.batchCreateNodes(&txn, &specs, &ids);
            const e0 = try db.createEdgeAndGetId(&txn, ids[0], ids[1], "LINK");
            try db.setEdgePropertyById(&txn, e0, "w", .{ .int_val = 10 });
            try db.commitTransaction(&txn);

            // Second txn modifies ids[0] and deletes ids[1] + edge e0, then flushes pages to main file.
            txn = try db.beginTransaction(.read_write);
            try db.removeNodeLabel(&txn, ids[0], "B");
            try db.setNodeProperty(&txn, ids[0], "v", .{ .int_val = 999 });
            try db.deleteEdgeById(&txn, e0);
            try db.deleteNode(&txn, ids[1]);
            try db.commitTransaction(&txn);

            try db.sync();
            break :blk try killImage(allocator, &fs);
        };
        defer image.deinit(allocator);

        var reopened = try FaultVfs.initFromImage(allocator, &image);
        defer reopened.deinit();
        var db = try open(allocator, &reopened, false);
        defer db.close();

        try std.testing.expectEqual(@as(u64, 63), db.nodeCount());
        try std.testing.expectEqual(@as(u64, 0), db.edgeCount());

        const under_b = try labelled(allocator, db, "B");
        defer allocator.free(under_b);
        try std.testing.expectEqual(@as(usize, 62), under_b.len);

        const v0 = (try db.getNodeProperty(ids[0], "v")).?;
        try std.testing.expectEqual(@as(i64, 999), v0.int_val);
    }
}

test "truncated batched node or edge insert WAL record refuses the open" {
    const allocator = std.testing.allocator;
    {
        var image = try imageWithRecord(allocator, .insert, &.{@intFromEnum(wal_payload.PayloadType.node_batch_insert)});
        defer image.deinit(allocator);
        try expectOpenRefused(allocator, &image);
    }
    {
        var image = try imageWithRecord(allocator, .insert, &.{@intFromEnum(wal_payload.PayloadType.edge_batch_insert)});
        defer image.deinit(allocator);
        try expectOpenRefused(allocator, &image);
    }
}
