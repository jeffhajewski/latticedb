//! Power-cut & 512-byte sector-tearing durability tests for `EncryptedVfs` (`LENC`).
//!
//! Verifies that stacking `EncryptedVfs` (4,136-byte XChaCha20-Poly1305 AEAD physical
//! blocks) over `FaultVfs` (512-byte non-atomic disk sectors, reordered writes, and
//! unsynced directory entries):
//!   1. Never loses an acknowledged `.full`-sync commit or corrupts `.ltdb` across
//!      mid-transaction WAL rewrites (`WalHeader` block 0 tears and `1..40` byte
//!      trailing block-header tears) and mid-checkpoint flush-journal tears.
//!   2. Still rejects any bit-flip in the durable `.ltdb` main vault file with
//!      `DatabaseError.IoError` and `rec_enc.hadAuthFailure() == true`.

const std = @import("std");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;
const EncryptedVfs = lattice.storage.encrypted_vfs.EncryptedVfs;
const fault = lattice.storage.fault_vfs;
const FaultVfs = fault.FaultVfs;
const DiskModel = fault.DiskModel;

const VAULT_KEY = "lenc-power-cut-crash-suite-secret-key-256";

test "lenc encrypted vault survives 512B sector-torn and reordered power cuts across WAL and checkpoints" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var enc = try EncryptedVfs.init(allocator, fs.vfs(), VAULT_KEY);
    defer enc.deinit();

    const tx_count: usize = 16;
    var commit_cuts: [tx_count]usize = undefined;
    var init_cut: usize = 0;

    {
        const db = try Database.openWithVfs(allocator, "vault.ltdb", .{
            .create = true,
            .config = .{
                .enable_wal = true,
                .enable_fts = true,
                .sync_mode = .full,
            },
        }, enc.vfs());
        defer db.close();

        try db.createNodeFtsIndex("Secret", "body");
        try db.sync();
        init_cut = fs.traceLen();

        var buf: [96]u8 = undefined;
        for (1..tx_count + 1) |k| {
            const payload = try std.fmt.bufPrint(&buf, "classified_sector_tear_record_{d:0>3}", .{k});
            var txn = try db.beginTransaction(.read_write);
            const nid = try db.createNode(&txn, &[_][]const u8{"Secret"});
            try db.setNodeProperty(&txn, nid, "seq", .{ .int_val = @intCast(k) });
            const sp = try db.putBlob(&txn, payload, true);
            try db.setNodeProperty(&txn, nid, "body", .{ .span_val = sp });
            try db.commitTransaction(&txn);

            commit_cuts[k - 1] = fs.traceLen();
            if (k == 6 or k == 12) {
                try db.checkpointWal(.full);
            }
        }
    }

    var prng = std.Random.DefaultPrng.init(0x4C454E43);
    const styles = [_]DiskModel.Style{ .in_order, .reordered, .sectors };

    // 1. Every acknowledged commit cut must preserve at least `k` committed records
    for (commit_cuts, 1..) |cut, k| {
        for (styles) |style| {
            var img = try fault.crashImage(allocator, null, fs.trace.items[0..cut], prng.random(), style);
            defer img.deinit(allocator);

            var rec_fs = try FaultVfs.initFromImage(allocator, &img);
            defer rec_fs.deinit();
            var rec_enc = try EncryptedVfs.init(allocator, rec_fs.vfs(), VAULT_KEY);
            defer rec_enc.deinit();

            const db = try Database.openWithVfs(allocator, "vault.ltdb", .{
                .create = false,
                .config = .{ .enable_wal = true, .enable_fts = true },
            }, rec_enc.vfs());
            defer db.close();

            try std.testing.expectEqual(@as(u64, k), db.nodeCount());
        }
    }

    // 2. Arbitrary mid-flight & mid-checkpoint cuts must open cleanly with a monotonic prefix
    const end_cut = commit_cuts[tx_count - 1];
    const range = end_cut - init_cut;
    for (0..96) |trial| {
        const cut = init_cut + prng.random().uintLessThan(usize, range) + 1;
        const style = styles[trial % styles.len];
        var img = try fault.crashImage(allocator, null, fs.trace.items[0..cut], prng.random(), style);
        defer img.deinit(allocator);

        var rec_fs = try FaultVfs.initFromImage(allocator, &img);
        defer rec_fs.deinit();
        var rec_enc = try EncryptedVfs.init(allocator, rec_fs.vfs(), VAULT_KEY);
        defer rec_enc.deinit();

        const db = try Database.openWithVfs(allocator, "vault.ltdb", .{
            .create = false,
            .config = .{ .enable_wal = true, .enable_fts = true },
        }, rec_enc.vfs());
        defer db.close();

        const count = db.nodeCount();
        try std.testing.expect(count <= tx_count);
        if (count > 0) {
            var tok_buf: [64]u8 = undefined;
            const tok = try std.fmt.bufPrint(&tok_buf, "classified_sector_tear_record_{d:0>3}", .{count});
            const hits = try db.ftsSearchIndex(.node, "Secret", "body", tok, 5);
            defer allocator.free(hits);
            try std.testing.expectEqual(@as(usize, 1), hits.len);
        }
    }

    // 3. Bit-flipping ciphertext in the main `.ltdb` vault image still fails AEAD authentication
    {
        var clean_img = try fault.crashImage(allocator, null, fs.trace.items, prng.random(), .everything);
        defer clean_img.deinit(allocator);
        for (clean_img.files) |*f| {
            if (std.mem.eql(u8, f.name, "vault.ltdb")) {
                f.data[64 + 32] ^= 0x01;
            }
        }
        var rec_fs = try FaultVfs.initFromImage(allocator, &clean_img);
        defer rec_fs.deinit();
        var rec_enc = try EncryptedVfs.init(allocator, rec_fs.vfs(), VAULT_KEY);
        defer rec_enc.deinit();

        try std.testing.expectError(
            DatabaseError.IoError,
            Database.openWithVfs(allocator, "vault.ltdb", .{ .create = false }, rec_enc.vfs()),
        );
        try std.testing.expect(rec_enc.hadAuthFailure());
    }
}

test "lenc encrypted vault survives exhaustive every-op 512B sector cuts across initial journal creation" {
    const allocator = std.testing.allocator;
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var enc = try EncryptedVfs.init(allocator, fs.vfs(), VAULT_KEY);
    defer enc.deinit();

    var init_cut: usize = 0;
    {
        const db = try Database.openWithVfs(allocator, "vault_init.ltdb", .{
            .create = true,
            .config = .{
                .enable_wal = true,
                .enable_fts = true,
                .sync_mode = .full,
            },
        }, enc.vfs());
        defer db.close();

        try db.createNodeFtsIndex("Secret", "body");
        try db.sync();
        init_cut = fs.traceLen();

        var buf: [96]u8 = undefined;
        for (1..7) |k| {
            const payload = try std.fmt.bufPrint(&buf, "journal_init_sector_tear_{d:0>3}", .{k});
            var txn = try db.beginTransaction(.read_write);
            const nid = try db.createNode(&txn, &[_][]const u8{"Secret"});
            try db.setNodeProperty(&txn, nid, "seq", .{ .int_val = @intCast(k) });
            const sp = try db.putBlob(&txn, payload, true);
            try db.setNodeProperty(&txn, nid, "body", .{ .span_val = sp });
            try db.commitTransaction(&txn);

            if (k == 3) {
                try db.checkpointWal(.passive);
            }
        }
    }

    var prng = std.Random.DefaultPrng.init(0xA7C27_0001);
    const total = fs.traceLen();
    var cut = init_cut + 1;
    while (cut <= total) : (cut += 1) {
        for (0..3) |_| {
            var img = try fault.crashImage(allocator, null, fs.trace.items[0..cut], prng.random(), .sectors);
            defer img.deinit(allocator);

            var rec_fs = try FaultVfs.initFromImage(allocator, &img);
            defer rec_fs.deinit();
            var rec_enc = try EncryptedVfs.init(allocator, rec_fs.vfs(), VAULT_KEY);
            defer rec_enc.deinit();

            const db = try Database.openWithVfs(allocator, "vault_init.ltdb", .{
                .create = false,
                .config = .{ .enable_wal = true, .enable_fts = true },
            }, rec_enc.vfs());
            defer db.close();

            try std.testing.expect(!rec_enc.hadAuthFailure());
            try std.testing.expect(db.nodeCount() <= 6);
        }
    }
}
