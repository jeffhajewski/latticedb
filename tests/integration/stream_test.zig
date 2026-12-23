const std = @import("std");
const lattice = @import("lattice");

const Database = lattice.storage.database.Database;
const PropertyValue = lattice.core.types.PropertyValue;
const FileHeader = lattice.storage.page.FileHeader;
const NULL_PAGE = lattice.core.types.NULL_PAGE;

fn cleanup(path: []const u8) void {
    @import("compat").fs.cwd().deleteFile(path) catch {};
    var wal_buf: [256]u8 = undefined;
    const wal_path = std.fmt.bufPrint(&wal_buf, "{s}-wal", .{path}) catch return;
    @import("compat").fs.cwd().deleteFile(wal_path) catch {};
}

fn openDb(allocator: std.mem.Allocator, path: []const u8) !*Database {
    return Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = true,
            .enable_fts = false,
            .enable_vector = false,
        },
    });
}

fn openReadOnlyDb(allocator: std.mem.Allocator, path: []const u8) !*Database {
    return Database.open(allocator, path, .{
        .create = false,
        .read_only = true,
        .config = .{
            .enable_wal = true,
            .enable_fts = false,
            .enable_vector = false,
        },
    });
}

fn clearStreamRoots(path: []const u8) !void {
    const file = try @import("compat").fs.cwd().openFile(path, .{ .mode = .read_write });
    defer file.close();

    var header_buf: [4096]u8 = undefined;
    const n = try file.preadAll(&header_buf, 0);
    if (n < @sizeOf(FileHeader)) return error.HeaderTooSmall;

    var header: FileHeader = undefined;
    @memcpy(std.mem.asBytes(&header), header_buf[0..@sizeOf(FileHeader)]);
    header.setTreeRoot(.stream_meta, NULL_PAGE);
    header.setTreeRoot(.stream_events, NULL_PAGE);
    header.setTreeRoot(.stream_offsets, NULL_PAGE);
    @memcpy(header_buf[0..@sizeOf(FileHeader)], std.mem.asBytes(&header));

    try file.pwriteAll(&header_buf, 0);
}

fn findPayloadEntry(value: PropertyValue, key: []const u8) ?PropertyValue {
    if (value != .map_val) return null;
    for (value.map_val) |entry| {
        if (std.mem.eql(u8, entry.key, key)) return entry.value;
    }
    return null;
}

fn hasKind(batch: lattice.storage.database.StreamBatch, kind: []const u8) bool {
    for (batch.records) |record| {
        if (std.mem.eql(u8, record.kind, kind)) return true;
    }
    return false;
}

test "streams: publish read cursor offsets trim and reserved names" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_stream_integration.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(allocator, path);
    defer db.close();

    {
        var txn = try db.beginTransaction(.read_write);
        try db.publishStream(&txn, "orders", "created", .{ .string_val = "one" });
        try db.publishStream(&txn, "orders", null, .{ .int_val = 2 });
        try std.testing.expectError(
            lattice.storage.database.DatabaseError.InvalidArgument,
            db.publishStream(&txn, "__lattice_user", null, .{ .null_val = {} }),
        );
        try db.commitTransaction(&txn);
    }

    var first = try db.readStream("orders", 0, 10, 0);
    defer first.deinit();
    try std.testing.expectEqual(@as(usize, 2), first.records.len);
    try std.testing.expectEqual(@as(u64, 1), first.records[0].sequence);
    try std.testing.expectEqualStrings("created", first.records[0].kind);
    try std.testing.expectEqualStrings("one", first.records[0].payload.string_val);
    try std.testing.expectEqual(@as(u64, 2), first.records[1].sequence);
    try std.testing.expectEqualStrings("message", first.records[1].kind);
    try std.testing.expectEqual(@as(i64, 2), first.records[1].payload.int_val);

    var after_first = try db.readStream("orders", 1, 10, 0);
    defer after_first.deinit();
    try std.testing.expectEqual(@as(usize, 1), after_first.records.len);
    try std.testing.expectEqual(@as(u64, 2), after_first.records[0].sequence);

    {
        var txn = try db.beginTransaction(.read_write);
        try db.setStreamOffset(&txn, "orders", "consumer-a", 2);
        try db.trimStream(&txn, "orders", 1);
        try db.commitTransaction(&txn);
    }

    const offset = try db.getStreamOffset("orders", "consumer-a");
    try std.testing.expect(offset != null);
    try std.testing.expectEqual(@as(u64, 2), offset.?);

    var after_trim = try db.readStream("orders", 0, 10, 0);
    defer after_trim.deinit();
    try std.testing.expectEqual(@as(usize, 1), after_trim.records.len);
    try std.testing.expectEqual(@as(u64, 2), after_trim.records[0].sequence);
}

test "streams: rollback keeps records invisible" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_stream_rollback.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(allocator, path);
    defer db.close();

    {
        var txn = try db.beginTransaction(.read_write);
        try db.publishStream(&txn, "events", null, .{ .string_val = "hidden" });
        try db.abortTransaction(&txn);
    }

    var batch = try db.readStream("events", 0, 10, 0);
    defer batch.deinit();
    try std.testing.expectEqual(@as(usize, 0), batch.records.len);
}

test "streams: read waits and wakes after same-process commit" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_stream_wake.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(allocator, path);
    defer db.close();

    const Reader = struct {
        db: *Database,
        status: std.atomic.Value(u8) = std.atomic.Value(u8).init(0),
        elapsed_ms: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

        fn run(self: *@This()) void {
            const start_ns = @import("compat").nanoTimestamp();
            var batch = self.db.readStream("wake", 0, 10, 5000) catch {
                self.status.store(2, .release);
                return;
            };
            defer batch.deinit();
            const elapsed_ns = @import("compat").nanoTimestamp() - start_ns;
            self.elapsed_ms.store(@intCast(@divTrunc(elapsed_ns, std.time.ns_per_ms)), .release);
            if (batch.records.len != 1) {
                self.status.store(3, .release);
                return;
            }
            if (batch.records[0].sequence != 1) {
                self.status.store(4, .release);
                return;
            }
            if (batch.records[0].payload != .string_val or
                !std.mem.eql(u8, batch.records[0].payload.string_val, "ready"))
            {
                self.status.store(5, .release);
                return;
            }
            self.status.store(1, .release);
        }
    };

    var reader = Reader{ .db = db };
    const thread = try std.Thread.spawn(.{}, Reader.run, .{&reader});
    @import("compat").sleep(50 * std.time.ns_per_ms);

    {
        var txn = try db.beginTransaction(.read_write);
        try db.publishStream(&txn, "wake", null, .{ .string_val = "ready" });
        try db.commitTransaction(&txn);
    }

    thread.join();
    try std.testing.expectEqual(@as(u8, 1), reader.status.load(.acquire));
    try std.testing.expect(reader.elapsed_ms.load(.acquire) < 2000);
}

test "streams: read-only database without stream roots reads empty and rejects writes" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_stream_readonly_old.ltdb";
    cleanup(path);
    defer cleanup(path);

    {
        var db = try openDb(allocator, path);
        var txn = try db.beginTransaction(.read_write);
        _ = try db.createNode(&txn, &[_][]const u8{"Legacy"});
        try db.commitTransaction(&txn);
        db.close();
    }

    try clearStreamRoots(path);

    var db = try openReadOnlyDb(allocator, path);
    defer db.close();

    var batch = try db.readStream("missing", 0, 10, 0);
    defer batch.deinit();
    try std.testing.expectEqual(@as(usize, 0), batch.records.len);

    const offset = try db.getStreamOffset("missing", "reader");
    try std.testing.expect(offset == null);

    try std.testing.expectError(
        lattice.storage.database.DatabaseError.TransactionsNotEnabled,
        db.beginTransaction(.read_write),
    );
}

test "streams: invalid limit and name validation return invalid argument" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_stream_validation.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(allocator, path);
    defer db.close();

    try std.testing.expectError(
        lattice.storage.database.DatabaseError.InvalidArgument,
        db.readStream("events", 0, 0, 0),
    );

    const invalid_utf8 = [_]u8{0xff};
    try std.testing.expectError(
        lattice.storage.database.DatabaseError.InvalidArgument,
        db.readStream(invalid_utf8[0..], 0, 10, 0),
    );

    var long_name = [_]u8{'a'} ** 256;
    try std.testing.expectError(
        lattice.storage.database.DatabaseError.InvalidArgument,
        db.readStream(long_name[0..], 0, 10, 0),
    );

    {
        var txn = try db.beginTransaction(.read_write);
        defer db.abortTransaction(&txn) catch {};

        try std.testing.expectError(
            lattice.storage.database.DatabaseError.InvalidArgument,
            db.publishStream(&txn, "", null, .{ .null_val = {} }),
        );
        try std.testing.expectError(
            lattice.storage.database.DatabaseError.InvalidArgument,
            db.publishStream(&txn, "events", "", .{ .null_val = {} }),
        );
        try std.testing.expectError(
            lattice.storage.database.DatabaseError.InvalidArgument,
            db.publishStream(&txn, "events", invalid_utf8[0..], .{ .null_val = {} }),
        );
        try std.testing.expectError(
            lattice.storage.database.DatabaseError.InvalidArgument,
            db.setStreamOffset(&txn, "events", "", 1),
        );
        try std.testing.expectError(
            lattice.storage.database.DatabaseError.InvalidArgument,
            db.setStreamOffset(&txn, "events", invalid_utf8[0..], 1),
        );
        try std.testing.expectError(
            lattice.storage.database.DatabaseError.InvalidArgument,
            db.trimStream(&txn, invalid_utf8[0..], 1),
        );
    }
}

test "streams: graph changefeed emits semantic events" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_stream_changefeed.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try openDb(allocator, path);
    defer db.close();

    var node_id: u64 = 0;
    var edge_id: u64 = 0;
    {
        var txn = try db.beginTransaction(.read_write);
        node_id = try db.createNode(&txn, &[_][]const u8{ "Person", "Employee" });
        try db.setNodeProperty(&txn, node_id, "name", .{ .string_val = "Ada" });
        const other = try db.createNode(&txn, &[_][]const u8{"Person"});
        edge_id = try db.createEdgeAndGetId(&txn, node_id, other, "KNOWS");
        try db.setEdgePropertyById(&txn, edge_id, "since", .{ .int_val = 1843 });
        try db.commitTransaction(&txn);
    }

    {
        var txn = try db.beginTransaction(.read_write);
        try db.removeNodeLabel(&txn, node_id, "Employee");
        try db.removeNodeProperty(&txn, node_id, "name");
        try db.removeEdgePropertyById(&txn, edge_id, "since");
        try db.commitTransaction(&txn);
    }

    {
        var txn = try db.beginTransaction(.read_write);
        try db.deleteEdgeById(&txn, edge_id);
        try db.deleteNode(&txn, node_id);
        try db.commitTransaction(&txn);
    }

    var changes = try db.readChanges(0, 32, 0);
    defer changes.deinit();

    try std.testing.expect(hasKind(changes, "node.insert"));
    try std.testing.expect(hasKind(changes, "node.label_add"));
    try std.testing.expect(hasKind(changes, "node.label_remove"));
    try std.testing.expect(hasKind(changes, "node.property_set"));
    try std.testing.expect(hasKind(changes, "node.property_remove"));
    try std.testing.expect(hasKind(changes, "node.delete"));
    try std.testing.expect(hasKind(changes, "edge.insert"));
    try std.testing.expect(hasKind(changes, "edge.property_set"));
    try std.testing.expect(hasKind(changes, "edge.property_remove"));
    try std.testing.expect(hasKind(changes, "edge.delete"));

    var saw_node_property = false;
    var saw_node_property_remove = false;
    var saw_label_remove = false;
    var saw_edge_property_remove = false;
    var saw_edge_delete = false;
    var saw_node_delete = false;
    for (changes.records) |record| {
        if (std.mem.eql(u8, record.kind, "node.property_set")) {
            const key = findPayloadEntry(record.payload, "key").?;
            if (!std.mem.eql(u8, key.string_val, "name")) continue;
            const id = findPayloadEntry(record.payload, "node_id").?;
            try std.testing.expectEqual(@as(i64, @intCast(node_id)), id.int_val);
            const new_value = findPayloadEntry(record.payload, "new_value").?;
            try std.testing.expectEqualStrings("Ada", new_value.string_val);
            saw_node_property = true;
        } else if (std.mem.eql(u8, record.kind, "node.property_remove")) {
            const key = findPayloadEntry(record.payload, "key").?;
            if (!std.mem.eql(u8, key.string_val, "name")) continue;
            const old_value = findPayloadEntry(record.payload, "old_value").?;
            const new_value = findPayloadEntry(record.payload, "new_value").?;
            try std.testing.expectEqualStrings("Ada", old_value.string_val);
            try std.testing.expect(new_value == .null_val);
            saw_node_property_remove = true;
        } else if (std.mem.eql(u8, record.kind, "node.label_remove")) {
            const label = findPayloadEntry(record.payload, "label").?;
            if (!std.mem.eql(u8, label.string_val, "Employee")) continue;
            const id = findPayloadEntry(record.payload, "node_id").?;
            try std.testing.expectEqual(@as(i64, @intCast(node_id)), id.int_val);
            saw_label_remove = true;
        } else if (std.mem.eql(u8, record.kind, "edge.property_remove")) {
            const key = findPayloadEntry(record.payload, "key").?;
            if (!std.mem.eql(u8, key.string_val, "since")) continue;
            const old_value = findPayloadEntry(record.payload, "old_value").?;
            const new_value = findPayloadEntry(record.payload, "new_value").?;
            try std.testing.expectEqual(@as(i64, 1843), old_value.int_val);
            try std.testing.expect(new_value == .null_val);
            saw_edge_property_remove = true;
        } else if (std.mem.eql(u8, record.kind, "edge.delete")) {
            const id = findPayloadEntry(record.payload, "edge_id").?;
            try std.testing.expectEqual(@as(i64, @intCast(edge_id)), id.int_val);
            const edge_type = findPayloadEntry(record.payload, "type").?;
            try std.testing.expectEqualStrings("KNOWS", edge_type.string_val);
            saw_edge_delete = true;
        } else if (std.mem.eql(u8, record.kind, "node.delete")) {
            const id = findPayloadEntry(record.payload, "node_id").?;
            try std.testing.expectEqual(@as(i64, @intCast(node_id)), id.int_val);
            saw_node_delete = true;
        }
    }
    try std.testing.expect(saw_node_property);
    try std.testing.expect(saw_node_property_remove);
    try std.testing.expect(saw_label_remove);
    try std.testing.expect(saw_edge_property_remove);
    try std.testing.expect(saw_edge_delete);
    try std.testing.expect(saw_node_delete);
}

/// Reads every record of `stream` and checks that its sequences run
/// 1, 2, ..., n with no gap or repeat. Returns n.
fn expectContiguousSequences(db: *Database, stream: []const u8) !usize {
    var batch = try db.readStream(stream, 0, 100_000, 0);
    defer batch.deinit();
    for (batch.records, 0..) |record, i| {
        try std.testing.expectEqual(@as(u64, i + 1), record.sequence);
    }
    return batch.records.len;
}

test "streams: sequences stay contiguous across many appends in one transaction" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_stream_contiguous.ltdb";
    cleanup(path);
    defer cleanup(path);

    const nodes_per_txn = 300;

    {
        var db = try openDb(allocator, path);
        defer db.close();

        // One transaction interleaves two user streams with graph writes, so
        // the changefeed and both streams draw sequences side by side.
        {
            var txn = try db.beginTransaction(.read_write);
            for (0..nodes_per_txn) |i| {
                const value: i64 = @intCast(i);
                try std.testing.expectEqual(
                    @as(u64, i + 1),
                    try db.publishStreamGetSequence(&txn, "alpha", null, .{ .int_val = value }),
                );
                if (i % 3 == 0) {
                    try std.testing.expectEqual(
                        @as(u64, i / 3 + 1),
                        try db.publishStreamGetSequence(&txn, "beta", null, .{ .int_val = value }),
                    );
                }
                const node = try db.createNode(&txn, &[_][]const u8{"Item"});
                try db.setNodeProperty(&txn, node, "n", .{ .int_val = value });
                try db.setNodeProperty(&txn, node, "name", .{ .string_val = "item" });
            }
            try db.commitTransaction(&txn);
        }

        try std.testing.expectEqual(@as(usize, nodes_per_txn), try expectContiguousSequences(db, "alpha"));
        try std.testing.expectEqual(@as(usize, nodes_per_txn / 3), try expectContiguousSequences(db, "beta"));
        // Each node yields an insert, one label and two properties.
        const first_changes = try expectContiguousSequences(db, lattice.stream.store.changes_stream);
        try std.testing.expectEqual(@as(usize, nodes_per_txn * 4), first_changes);

        // An aborted transaction must not consume sequences.
        {
            var txn = try db.beginTransaction(.read_write);
            _ = try db.publishStreamGetSequence(&txn, "alpha", null, .{ .null_val = {} });
            _ = try db.createNode(&txn, &[_][]const u8{"Discarded"});
            try db.abortTransaction(&txn);
        }

        // The next transaction continues each stream where the last commit
        // left it.
        {
            var txn = try db.beginTransaction(.read_write);
            try std.testing.expectEqual(
                @as(u64, nodes_per_txn + 1),
                try db.publishStreamGetSequence(&txn, "alpha", null, .{ .null_val = {} }),
            );
            try std.testing.expectEqual(
                @as(u64, nodes_per_txn + 2),
                try db.publishStreamGetSequence(&txn, "alpha", null, .{ .null_val = {} }),
            );
            try std.testing.expectEqual(
                @as(u64, 1),
                try db.publishStreamGetSequence(&txn, "gamma", null, .{ .null_val = {} }),
            );
            _ = try db.createNode(&txn, &[_][]const u8{"Item"});
            try db.commitTransaction(&txn);
        }

        try std.testing.expectEqual(@as(usize, nodes_per_txn + 2), try expectContiguousSequences(db, "alpha"));
        try std.testing.expectEqual(@as(usize, 1), try expectContiguousSequences(db, "gamma"));
        try std.testing.expectEqual(first_changes + 2, try expectContiguousSequences(db, lattice.stream.store.changes_stream));
    }

    // Sequences resume after a reopen.
    {
        var db = try openDb(allocator, path);
        defer db.close();

        var txn = try db.beginTransaction(.read_write);
        try std.testing.expectEqual(
            @as(u64, nodes_per_txn + 3),
            try db.publishStreamGetSequence(&txn, "alpha", null, .{ .null_val = {} }),
        );
        try db.commitTransaction(&txn);
        try std.testing.expectEqual(@as(usize, nodes_per_txn + 3), try expectContiguousSequences(db, "alpha"));
    }
}

test "streams: oversized publish fails upfront without wedging no-WAL or WAL database" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_stream_oversized.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
            .enable_vector = false,
        },
    });
    defer db.close();

    const too_big = try allocator.alloc(u8, lattice.storage.wal.MAX_LOGICAL_RECORD_PAYLOAD_SIZE);
    defer allocator.free(too_big);
    @memset(too_big, 'x');

    var txn = try db.beginTransaction(.read_write);
    const node_id = try db.createNode(&txn, &[_][]const u8{"Healthy"});
    try std.testing.expectError(
        lattice.storage.database.DatabaseError.ValueTooLarge,
        db.publishStream(&txn, "events", "huge", .{ .bytes_val = too_big }),
    );
    try db.publishStream(&txn, "events", "ok", .{ .int_val = @intCast(node_id) });
    try db.commitTransaction(&txn);

    var batch = try db.readStream("events", 0, 10, 0);
    defer batch.deinit();
    try std.testing.expectEqual(@as(usize, 1), batch.records.len);
    try std.testing.expectEqualStrings("ok", batch.records[0].kind);
}

test "replicate and restore succeed after enabling vectors on an existing database" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_vec_upgrade_rep.ltdb";
    const rep_dir = "/tmp/lattice_vec_upgrade_rep_dir";
    const restored_path = "/tmp/lattice_vec_upgrade_restored.ltdb";
    cleanup(path);
    cleanup(restored_path);
    @import("compat").fs.cwd().deleteTree(rep_dir) catch {};
    defer {
        cleanup(path);
        cleanup(restored_path);
        @import("compat").fs.cwd().deleteTree(rep_dir) catch {};
    }

    // 1. Create non-vector DB and run first replication pass
    {
        var db = try openDb(allocator, path);
        defer db.close();
        var txn = try db.beginTransaction(.read_write);
        _ = try db.createNode(&txn, &[_][]const u8{"Doc"});
        try db.commitTransaction(&txn);
        _ = try lattice.storage.replicate.replicate(db, rep_dir);
    }

    // 2. Reopen enabling vectors, store a vector, and run second replication pass
    {
        var db = try Database.open(allocator, path, .{
            .create = false,
            .config = .{
                .enable_wal = true,
                .enable_fts = false,
                .enable_vector = true,
                .vector_dimensions = 4,
            },
        });
        defer db.close();
        var txn = try db.beginTransaction(.read_write);
        const vec = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
        try db.setNodeVectorInTxn(&txn, 1, &vec);
        try db.commitTransaction(&txn);
        _ = try lattice.storage.replicate.replicate(db, rep_dir);
    }

    // 3. Restore must succeed and preserve the vector
    _ = try lattice.storage.restore.restore(allocator, rep_dir, restored_path, .{});
    var restored = try Database.open(allocator, restored_path, .{ .create = false });
    defer restored.close();
    const got = (try restored.getNodeVectorInTxn(null, 1)).?;
    defer allocator.free(got);
    try std.testing.expectEqual(@as(usize, 4), got.len);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), got[0], 0.001);
}
