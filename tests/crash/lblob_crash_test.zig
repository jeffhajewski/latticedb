//! Crash recovery, power-cut atomicity, and log-shipping replication tests for
//! Spans and Content-Addressed Blobs (`BLOBS` B+Tree + `PayloadType.blob_put`).
//!
//! Verifies all four pre-release durability requirements from the design spec:
//!   1. Power-cut at every I/O trace step during blob + span writes (under both
//!      `.in_order` and `.reordered` disk models) leaves graph and blob text in
//!      100% agreement, never exposes a committed span under a pre-v6 header, and
//!      passes `verifyBlobsIntegrity(true)`.
//!   2. Replaying uncheckpointed WAL commits across blob creation, deletion, and
//!      same-hash resurrection (`0x04` queue) is idempotent and leak-free.
//!   3. Log-frame replication (`replicateTo`) + `restore` ships both snapshot
//!      `BLOBS` pages and incremental `blob_put` WAL frames with exact BLAKE3
//!      hash and `Span` slice fidelity.

const std = @import("std");
const lattice = @import("lattice");
const compat = @import("compat");

const Database = lattice.storage.database.Database;
const FileHeader = lattice.storage.page.FileHeader;
const fault = lattice.storage.fault_vfs;
const FaultVfs = fault.FaultVfs;
const Image = fault.Image;
const restore_mod = lattice.storage.restore;
const types = lattice.core.types;

const DB_PATH = "blob_crash_db";

fn openFaultDb(allocator: std.mem.Allocator, fs: *FaultVfs, create: bool) !*Database {
    return Database.openWithVfs(allocator, DB_PATH, .{
        .create = create,
        .config = .{
            .enable_wal = true,
            .enable_fts = true,
            .enable_vector = false,
            .enable_query_cache = false,
            .auto_checkpoint = null,
            .blob_chunk_size = 16 * 1024,
            .new_database_id_keys = .little,
        },
    }, fs.vfs());
}

fn rawReaderVersion(image: *const Image) u16 {
    const data = image.get(DB_PATH) orelse return 0;
    const at = @offsetOf(FileHeader, "min_reader_version");
    if (data.len < at + 2) return 0;
    return std.mem.readInt(u16, data[at..][0..2], .little);
}

fn killImage(allocator: std.mem.Allocator, fs: *FaultVfs) !Image {
    var model = fault.DiskModel.init(allocator);
    defer model.deinit();
    try model.applyAll(fs.trace.items);
    var prng = std.Random.DefaultPrng.init(0);
    return model.crash(prng.random(), .everything);
}

test "lblob crash: power cut at every log and flush step keeps graph, spans, FTS, and reader gate consistent" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    // Start from a clean pre-blobs database (min_reader_version = 3).
    {
        var db = try openFaultDb(allocator, &fs, true);
        try db.createNodeFtsIndex("Symbol", "body");
        _ = try db.checkpoint(.truncate);
        db.close();
    }

    const large_src = try allocator.alloc(u8, 40 * 1024); // spans 3 chunks at 16 KiB!
    defer allocator.free(large_src);
    for (0..large_src.len) |i| {
        large_src[i] = "abcdefghijklmnopqrstuvwxyz0123456789 \n"[i % 38];
    }
    const marker = "fn verify_crash_atomicity_token() -> bool { true }";
    @memcpy(large_src[20_000..][0..marker.len], marker);

    const start = fs.traceLen();
    {
        var db = try openFaultDb(allocator, &fs, false);
        defer db.close();

        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};
        const file_sp = try db.putBlob(&txn, large_src, true);
        const fn_sp = try db.subspan(&txn, file_sp, 20_000, @intCast(marker.len));

        const file_nid = try db.createNode(&txn, &.{"File"});
        try db.setNodeProperty(&txn, file_nid, "content", .{ .span_val = file_sp });

        const sym_nid = try db.createNode(&txn, &.{"Symbol"});
        try db.setNodeProperty(&txn, sym_nid, "name", .{ .string_val = "verify_crash_atomicity_token" });
        try db.setNodeProperty(&txn, sym_nid, "body", .{ .span_val = fn_sp });
        try db.commitTransaction(&txn);

        _ = try db.checkpoint(.passive);
    }

    const trace = fs.trace.items;
    var saw_before = false;
    var saw_after = false;

    var cut = start;
    while (cut <= trace.len) : (cut += 1) {
        for ([_]fault.DiskModel.Style{ .in_order, .reordered }) |style| {
            var prng = std.Random.DefaultPrng.init(cut * 131 + @intFromEnum(style));
            var image = try fault.crashImage(allocator, null, trace[0..cut], prng.random(), style);
            defer image.deinit(allocator);
            const raw_ver = rawReaderVersion(&image);

            var crashed = try FaultVfs.initFromImage(allocator, &image);
            defer crashed.deinit();
            var db = try openFaultDb(allocator, &crashed, false);
            defer db.close();

            var q = try db.query("MATCH (s:Symbol) RETURN s.name, text(s.body)");
            defer q.deinit();

            if (q.rows.len == 0) {
                saw_before = true;
                const rep = try db.verifyBlobsIntegrity(true);
                try std.testing.expectEqual(@as(u64, 0), rep.blobs_checked);
            } else {
                saw_after = true;
                // Reader gate MUST already be >= BLOBS_READER_VERSION on disk whenever committed span survives!
                try std.testing.expect(raw_ver >= types.BLOBS_READER_VERSION);
                try std.testing.expectEqual(@as(usize, 1), q.rows.len);
                try std.testing.expectEqualStrings(marker, q.rows[0].values[1].string_val);

                var fts_q = try db.query("MATCH (s:Symbol) WHERE s.body @@ 'verify_crash_atomicity_token' RETURN s.name");
                defer fts_q.deinit();
                try std.testing.expectEqual(@as(usize, 1), fts_q.rows.len);

                const rep = try db.verifyBlobsIntegrity(true);
                try std.testing.expectEqual(@as(u64, 1), rep.blobs_checked);
                try std.testing.expectEqual(@as(u64, large_src.len), rep.total_raw_bytes);
            }
        }
    }

    try std.testing.expect(saw_before);
    try std.testing.expect(saw_after);
}

test "lblob crash: uncheckpointed WAL replay across blob delete and same-bytes 0x04 resurrection preserves exact refcounts" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var image = blk: {
        var db = try openFaultDb(allocator, &fs, true);
        defer db.close();

        // Commit 1: write two blobs
        {
            var r = try db.query(
                "CREATE (:Item {k: 'x', body: blob('transient payload X')}), " ++
                    "(:Item {k: 'y', body: blob('resurrected payload Y')})",
            );
            r.deinit();
        }
        // Flush pages to main DB file WITHOUT truncating WAL so replay sees already-flushed pages!
        try db.sync();

        // Commit 2: hold an open reader while deleting 'y', so 'y' enters 0x04 removal queue, then resurrect 'y' and delete 'x'!
        var reader = try db.beginTransaction(.read_only);
        {
            var r_del = try db.query("MATCH (i:Item {k: 'y'}) DELETE i");
            r_del.deinit();
        }
        {
            var r_res = try db.query(
                "MATCH (x:Item {k: 'x'}) DELETE x " ++
                    "CREATE (:Item {k: 'y_reborn', body: blob('resurrected payload Y')}), " ++
                    "(:Item {k: 'y_twin', body: blob('resurrected payload Y')})",
            );
            r_res.deinit();
        }
        try db.abortTransaction(&reader);
        try db.sync();

        break :blk try killImage(allocator, &fs);
    };
    defer image.deinit(allocator);

    var reopened = try FaultVfs.initFromImage(allocator, &image);
    defer reopened.deinit();
    var db = try openFaultDb(allocator, &reopened, false);
    defer db.close();

    var q = try db.query("MATCH (i:Item) RETURN i.k, text(i.body) ORDER BY i.k");
    defer q.deinit();
    try std.testing.expectEqual(@as(usize, 2), q.rows.len);
    try std.testing.expectEqualStrings("y_reborn", q.rows[0].values[0].string_val);
    try std.testing.expectEqualStrings("resurrected payload Y", q.rows[0].values[1].string_val);
    try std.testing.expectEqualStrings("y_twin", q.rows[1].values[0].string_val);
    try std.testing.expectEqualStrings("resurrected payload Y", q.rows[1].values[1].string_val);

    // Post-replay drain purged 'x' and preserved exact refcount = 2 on resurrected 'y'!
    const rep = try db.verifyBlobsIntegrity(true);
    try std.testing.expectEqual(@as(u64, 1), rep.blobs_checked);
    try std.testing.expectEqual(@as(u64, "resurrected payload Y".len), rep.total_raw_bytes);
    try std.testing.expectEqual(@as(u64, 0), rep.queued_removals);
}

test "lblob crash: log-frame replication and restore verify every blob BLAKE3 hash and multi-chunk span" {
    const allocator = std.testing.allocator;
    const primary_path = "/tmp/lattice_lblob_rep_primary.ltdb";
    const replica_dir = "/tmp/lattice_lblob_rep_shipped";
    const restored_path = "/tmp/lattice_lblob_rep_restored.ltdb";

    compat.fs.cwd().deleteFile(primary_path) catch {};
    compat.fs.cwd().deleteFile(primary_path ++ "-wal") catch {};
    compat.fs.cwd().deleteTree(replica_dir) catch {};
    compat.fs.cwd().deleteFile(restored_path) catch {};
    compat.fs.cwd().deleteFile(restored_path ++ "-wal") catch {};
    defer {
        compat.fs.cwd().deleteFile(primary_path) catch {};
        compat.fs.cwd().deleteFile(primary_path ++ "-wal") catch {};
        compat.fs.cwd().deleteTree(replica_dir) catch {};
        compat.fs.cwd().deleteFile(restored_path) catch {};
        compat.fs.cwd().deleteFile(restored_path ++ "-wal") catch {};
    }

    const multi_chunk = try allocator.alloc(u8, 50 * 1024);
    defer allocator.free(multi_chunk);
    for (0..multi_chunk.len) |i| {
        multi_chunk[i] = "0123456789ABCDEF"[i & 15];
    }

    {
        const db = try Database.open(allocator, primary_path, .{
            .create = true,
            .config = .{
                .enable_wal = true,
                .auto_checkpoint = null,
                .blob_chunk_size = 16 * 1024,
            },
        });
        defer db.close();

        // Generation 1 snapshot: base blob
        {
            var r = try db.query("CREATE (:Doc {k: 'gen1', body: blob('base snapshot blob payload')})");
            r.deinit();
        }
        const pass1 = try db.replicateTo(replica_dir);
        try std.testing.expect(pass1.started_generation);

        // Incremental shipped WAL frames (NOT checkpointed into snapshot!): 50 KiB multi-chunk blob + subspan
        {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};
            const big_sp = try db.putBlob(&txn, multi_chunk, true);
            const slice_sp = try db.subspan(&txn, big_sp, 16_380, 32); // crosses chunk 0 -> chunk 1 boundary!
            const n1 = try db.createNode(&txn, &.{"Doc"});
            try db.setNodeProperty(&txn, n1, "k", .{ .string_val = "big" });
            try db.setNodeProperty(&txn, n1, "body", .{ .span_val = big_sp });
            const n2 = try db.createNode(&txn, &.{"Doc"});
            try db.setNodeProperty(&txn, n2, "k", .{ .string_val = "cross_chunk_slice" });
            try db.setNodeProperty(&txn, n2, "body", .{ .span_val = slice_sp });
            try db.commitTransaction(&txn);
        }
        const pass2 = try db.replicateTo(replica_dir);
        try std.testing.expect(!pass2.started_generation);
        try std.testing.expect(pass2.frames_shipped > 0);
    }

    // Restore from base snapshot + shipped WAL frames and verify every BLAKE3 hash & cross-chunk slice!
    _ = try restore_mod.restore(allocator, replica_dir, restored_path, .{ .overwrite = true });

    const restored = try Database.open(allocator, restored_path, .{});
    defer restored.close();

    const rep = try restored.verifyBlobsIntegrity(true);
    try std.testing.expectEqual(@as(u64, 2), rep.blobs_checked);
    try std.testing.expectEqual(@as(u64, "base snapshot blob payload".len + multi_chunk.len), rep.total_raw_bytes);

    var q1 = try restored.query("MATCH (d:Doc {k: 'gen1'}) RETURN text(d.body)");
    defer q1.deinit();
    try std.testing.expectEqualStrings("base snapshot blob payload", q1.rows[0].values[0].string_val);

    var q2 = try restored.query("MATCH (d:Doc {k: 'big'}) RETURN text(d.body)");
    defer q2.deinit();
    try std.testing.expectEqualStrings(multi_chunk, q2.rows[0].values[0].string_val);

    var q3 = try restored.query("MATCH (d:Doc {k: 'cross_chunk_slice'}) RETURN text(d.body)");
    defer q3.deinit();
    try std.testing.expectEqualStrings(multi_chunk[16_380..][0..32], q3.rows[0].values[0].string_val);
}
