//! Unit and end-to-end storage encryption tests for `EncryptedVfs` and
//! encrypted-at-rest LatticeDB vaults (`XChaCha20-Poly1305` + `HKDF-SHA256`).

const std = @import("std");
const lattice = @import("lattice");
const compat = @import("compat");

const vfs_mod = lattice.storage.vfs;
const memory_vfs_mod = lattice.storage.memory_vfs;
const encrypted_vfs_mod = lattice.storage.encrypted_vfs;
const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;
const c_api = lattice.c_api;

const PosixVfs = vfs_mod.PosixVfs;
const VfsError = vfs_mod.VfsError;
const MemoryVfs = memory_vfs_mod.MemoryVfs;
const EncryptedVfs = encrypted_vfs_mod.EncryptedVfs;

fn cleanupDbFiles(path: []const u8) void {
    compat.fs.cwd().deleteFile(path) catch {};
    var buf: [512]u8 = undefined;
    if (std.fmt.bufPrint(&buf, "{s}-wal", .{path})) |wal_p| {
        compat.fs.cwd().deleteFile(wal_p) catch {};
    } else |_| {}
    if (std.fmt.bufPrint(&buf, "{s}-journal", .{path})) |jrn_p| {
        compat.fs.cwd().deleteFile(jrn_p) catch {};
    } else |_| {}
}

fn readRawDiskBytes(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    var file = try compat.fs.cwd().openFile(path, .{});
    defer file.close();
    const sz: usize = @intCast((try file.stat()).size);
    const buf = try allocator.alloc(u8, sz);
    errdefer allocator.free(buf);
    const got = try file.preadAll(buf, 0);
    try std.testing.expectEqual(sz, got);
    return buf;
}

fn writeRawDiskBytes(path: []const u8, bytes: []const u8) !void {
    var file = try compat.fs.cwd().createFile(path, .{ .truncate = true });
    defer file.close();
    try file.pwriteAll(bytes, 0);
    try file.sync();
}

// ============================================================================
// 1. EncryptedVfs Block / Stream / Truncate / Tamper Tests
// ============================================================================

test "encrypted_vfs: randomized aligned and unaligned reads, writes, sparse extensions, and truncates" {
    const allocator = std.testing.allocator;
    const disk_path = "/tmp/lattice_enc_vfs_oracle_test.bin";
    compat.fs.cwd().deleteFile(disk_path) catch {};
    defer compat.fs.cwd().deleteFile(disk_path) catch {};

    var posix = PosixVfs.init(allocator);
    var enc = try EncryptedVfs.init(allocator, posix.vfs(), "correct-horse-battery-staple-2026");
    defer enc.deinit();

    const file = try enc.vfs().open(disk_path, .{
        .read = true,
        .write = true,
        .create = true,
        .truncate = true,
    });
    defer file.close();

    // Maintain a plaintext oracle byte buffer up to 32 KB (8 blocks).
    var oracle: std.ArrayListUnmanaged(u8) = .empty;
    defer oracle.deinit(allocator);

    var prng = std.Random.DefaultPrng.init(0x5EED_CAFE_1234_5678);
    const rng = prng.random();

    var write_scratch: [9000]u8 = undefined;
    var read_scratch: [36000]u8 = undefined;

    for (0..80) |step| {
        const action = rng.intRangeLessThan(u8, 0, 10);
        if (action < 7) {
            // Write at an aligned, unaligned, or beyond-EOF offset.
            const max_off: usize = if (step < 5) 100 else @min(@as(usize, 24000), oracle.items.len + 5000);
            const off = rng.intRangeAtMost(usize, 0, max_off);
            const len = rng.intRangeAtMost(usize, 1, write_scratch.len);
            rng.bytes(write_scratch[0..len]);

            try file.write(@intCast(off), write_scratch[0..len]);

            const needed = off + len;
            if (needed > oracle.items.len) {
                const old_len = oracle.items.len;
                try oracle.resize(allocator, needed);
                @memset(oracle.items[old_len..needed], 0);
            }
            @memcpy(oracle.items[off .. off + len], write_scratch[0..len]);
        } else {
            // Truncate (shrink to 0, block boundary, partial block, or extend).
            const target: usize = switch (rng.intRangeLessThan(u8, 0, 5)) {
                0 => 0,
                1 => 4096,
                2 => 8192 + 137,
                3 => if (oracle.items.len > 0) rng.intRangeAtMost(usize, 0, oracle.items.len) else 512,
                else => @min(@as(usize, 28000), oracle.items.len + rng.intRangeAtMost(usize, 1, 4500)),
            };
            try file.truncate(@intCast(target));
            if (target > oracle.items.len) {
                const old_len = oracle.items.len;
                try oracle.resize(allocator, target);
                @memset(oracle.items[old_len..target], 0);
            } else {
                oracle.shrinkRetainingCapacity(target);
            }
        }

        // Verify logical size and physical size bijection on every iteration.
        const reported_size = try file.size();
        try std.testing.expectEqual(@as(u64, oracle.items.len), reported_size);

        // Full verification + random sub-slice read across block boundaries.
        if (oracle.items.len > 0) {
            const got_all = try file.read(0, read_scratch[0..oracle.items.len]);
            try std.testing.expectEqual(oracle.items.len, got_all);
            try std.testing.expectEqualSlices(u8, oracle.items, read_scratch[0..oracle.items.len]);

            const sub_off = rng.intRangeLessThan(usize, 0, oracle.items.len);
            const sub_len = rng.intRangeAtMost(usize, 1, oracle.items.len - sub_off);
            const got_sub = try file.read(@intCast(sub_off), read_scratch[0..sub_len]);
            try std.testing.expectEqual(sub_len, got_sub);
            try std.testing.expectEqualSlices(u8, oracle.items[sub_off .. sub_off + sub_len], read_scratch[0..sub_len]);
        } else {
            try std.testing.expectEqual(@as(usize, 0), try file.read(0, read_scratch[0..16]));
        }
    }

    // Reopen with a fresh EncryptedVfs instance and verify full persistence.
    try file.write(0, "PERSISTED_HEADER_BLOCK");
    if (oracle.items.len < "PERSISTED_HEADER_BLOCK".len) {
        const old_len = oracle.items.len;
        try oracle.resize(allocator, "PERSISTED_HEADER_BLOCK".len);
        @memset(oracle.items[old_len..], 0);
    }
    @memcpy(oracle.items[0.."PERSISTED_HEADER_BLOCK".len], "PERSISTED_HEADER_BLOCK");
    try file.sync();

    var enc2 = try EncryptedVfs.init(allocator, posix.vfs(), "correct-horse-battery-staple-2026");
    defer enc2.deinit();
    const reopened = try enc2.vfs().open(disk_path, .{ .read = true });
    defer reopened.close();
    try std.testing.expectEqual(@as(u64, oracle.items.len), try reopened.size());
    const got_reopened = try reopened.read(0, read_scratch[0..oracle.items.len]);
    try std.testing.expectEqual(oracle.items.len, got_reopened);
    try std.testing.expectEqualSlices(u8, oracle.items, read_scratch[0..oracle.items.len]);
}

test "encrypted_vfs: detects wrong key, block reordering, cross-file splicing, and ciphertext tampering" {
    const allocator = std.testing.allocator;
    var mem = MemoryVfs.init(allocator);
    defer mem.deinit();

    var enc = try EncryptedVfs.init(allocator, mem.vfs(), "vault-master-secret");
    defer enc.deinit();

    // Write two distinct 4096-byte blocks plus a 300-byte tail block into file A,
    // and two blocks into file B under the SAME passphrase (different per-file salt).
    var blk0: [4096]u8 = undefined;
    var blk1: [4096]u8 = undefined;
    var blk2: [300]u8 = undefined;
    @memset(&blk0, 'A');
    @memset(&blk1, 'B');
    @memset(&blk2, 'C');

    {
        const fa = try enc.vfs().open("a.enc", .{ .read = true, .write = true, .create = true });
        defer fa.close();
        try fa.write(0, &blk0);
        try fa.write(4096, &blk1);
        try fa.write(8192, &blk2);
    }
    {
        const fb = try enc.vfs().open("b.enc", .{ .read = true, .write = true, .create = true });
        defer fb.close();
        try fb.write(0, &blk0);
        try fb.write(4096, &blk1);
    }

    // 1. Wrong key fails immediately at open() because header verify_tag rejects it.
    {
        var wrong_enc = try EncryptedVfs.init(allocator, mem.vfs(), "wrong-secret");
        defer wrong_enc.deinit();
        try std.testing.expectError(VfsError.IoError, wrong_enc.vfs().open("a.enc", .{ .read = true }));
        try std.testing.expect(wrong_enc.hadAuthFailure());
    }

    // Snapshot raw bytes of a.enc and b.enc for tamper experiments.
    const raw_a = blk: {
        const f = try mem.vfs().open("a.enc", .{ .read = true });
        defer f.close();
        const sz: usize = @intCast(try f.size());
        const buf = try allocator.alloc(u8, sz);
        _ = try f.read(0, buf);
        break :blk buf;
    };
    defer allocator.free(raw_a);

    const raw_b = blk: {
        const f = try mem.vfs().open("b.enc", .{ .read = true });
        defer f.close();
        const sz: usize = @intCast(try f.size());
        const buf = try allocator.alloc(u8, sz);
        _ = try f.read(0, buf);
        break :blk buf;
    };
    defer allocator.free(raw_b);

    // 2. Bit-flipping ciphertext in block 1 fails authentication on read.
    {
        const tampered = try allocator.dupe(u8, raw_a);
        defer allocator.free(tampered);
        const blk1_cipher_byte = encrypted_vfs_mod.HEADER_SIZE + encrypted_vfs_mod.PHYSICAL_BLOCK_SIZE + 40;
        tampered[@intCast(blk1_cipher_byte)] ^= 0x01;

        const tf = try mem.vfs().open("tampered_cipher.enc", .{ .read = true, .write = true, .create = true });
        try tf.write(0, tampered);
        tf.close();

        enc.clearAuthFailure();
        const ef = try enc.vfs().open("tampered_cipher.enc", .{ .read = true });
        defer ef.close();
        var out: [4096]u8 = undefined;
        // Block 0 still verifies, block 1 must fail AEAD authentication.
        try std.testing.expectEqual(@as(usize, 4096), try ef.read(0, &out));
        try std.testing.expectError(VfsError.IoError, ef.read(4096, &out));
        try std.testing.expect(enc.hadAuthFailure());
    }

    // 3. Swapping block 0 and block 1 physical slots (reordering attack) fails
    //    because `block_idx` is bound into AEAD associated data!
    {
        const swapped = try allocator.dupe(u8, raw_a);
        defer allocator.free(swapped);
        const slot_sz = encrypted_vfs_mod.PHYSICAL_BLOCK_SIZE;
        const off0: usize = @intCast(encrypted_vfs_mod.HEADER_SIZE);
        const off1: usize = off0 + slot_sz;
        var tmp_slot: [encrypted_vfs_mod.PHYSICAL_BLOCK_SIZE]u8 = undefined;
        @memcpy(&tmp_slot, swapped[off0 .. off0 + slot_sz]);
        @memcpy(swapped[off0 .. off0 + slot_sz], swapped[off1 .. off1 + slot_sz]);
        @memcpy(swapped[off1 .. off1 + slot_sz], &tmp_slot);

        const tf = try mem.vfs().open("swapped_blocks.enc", .{ .read = true, .write = true, .create = true });
        try tf.write(0, swapped);
        tf.close();

        enc.clearAuthFailure();
        const ef = try enc.vfs().open("swapped_blocks.enc", .{ .read = true });
        defer ef.close();
        var out: [4096]u8 = undefined;
        try std.testing.expectError(VfsError.IoError, ef.read(0, &out));
        try std.testing.expect(enc.hadAuthFailure());
    }

    // 4. Splicing block 0 from b.enc into block 0 of a.enc fails even though both
    //    files share the same user passphrase, because each file derives a distinct
    //    key and binds its per-file 16-byte salt in AEAD associated data!
    {
        const spliced = try allocator.dupe(u8, raw_a);
        defer allocator.free(spliced);
        const slot_sz = encrypted_vfs_mod.PHYSICAL_BLOCK_SIZE;
        const off0: usize = @intCast(encrypted_vfs_mod.HEADER_SIZE);
        @memcpy(spliced[off0 .. off0 + slot_sz], raw_b[off0 .. off0 + slot_sz]);

        const tf = try mem.vfs().open("spliced_block.enc", .{ .read = true, .write = true, .create = true });
        try tf.write(0, spliced);
        tf.close();

        enc.clearAuthFailure();
        const ef = try enc.vfs().open("spliced_block.enc", .{ .read = true });
        defer ef.close();
        var out: [4096]u8 = undefined;
        try std.testing.expectError(VfsError.IoError, ef.read(0, &out));
        try std.testing.expect(enc.hadAuthFailure());
    }

    // 5. Shaving 10 bytes off the final block (block-truncation attack) fails
    //    because physical EOF implies plain_len = 290, which mismatches the
    //    plain_len = 300 authenticated in the block's AEAD tag!
    {
        const shaved = raw_a[0 .. raw_a.len - 10];
        const tf = try mem.vfs().open("shaved_tail.enc", .{ .read = true, .write = true, .create = true });
        try tf.write(0, shaved);
        tf.close();

        enc.clearAuthFailure();
        const ef = try enc.vfs().open("shaved_tail.enc", .{ .read = true });
        defer ef.close();
        var out: [300]u8 = undefined;
        try std.testing.expectError(VfsError.IoError, ef.read(8192, &out));
        try std.testing.expect(enc.hadAuthFailure());
    }
}

// ============================================================================
// 2. Full Database End-to-End Encrypted Vault + WAL Recovery + Backup Tests
// ============================================================================

test "database: encrypted vault end-to-end nodes, edges, vectors, FTS, WAL crash recovery, and backup" {
    const allocator = std.testing.allocator;
    const db_path = "/tmp/lattice_encrypted_vault_e2e.ltdb";
    const wal_path = "/tmp/lattice_encrypted_vault_e2e.ltdb-wal";
    const crash_path = "/tmp/lattice_encrypted_vault_crash_copy.ltdb";
    const crash_wal_path = "/tmp/lattice_encrypted_vault_crash_copy.ltdb-wal";
    const backup_path = "/tmp/lattice_encrypted_vault_backup.ltdb";

    cleanupDbFiles(db_path);
    cleanupDbFiles(crash_path);
    cleanupDbFiles(backup_path);
    defer {
        cleanupDbFiles(db_path);
        cleanupDbFiles(crash_path);
        cleanupDbFiles(backup_path);
    }

    const vault_key = "0123456789abcdef0123456789abcdef-vault-passphrase";
    const secret_body_1 = "TOP_SECRET_ALPHA_OMEGA_PAYLOAD_9941 quantum cryptographic vault design";
    const secret_body_2 = "TOP_SECRET_WAL_ONLY_PAYLOAD_8832 zero dependency xchacha20 poly1305 recovery";
    const secret_edge_note = "CLASSIFIED_GRAPH_EDGE_NOTE_7721";

    var n1_id: u64 = 0;
    var n2_id: u64 = 0;

    {
        const db = try Database.open(allocator, db_path, .{
            .create = true,
            // Allow `readRawDiskBytes` below to inspect on-disk ciphertext mid-flight on Windows
            // (where `LockFileEx` enforces mandatory byte-range locks on other handles).
            .lock = false,
            .encryption_key = vault_key,
            .config = .{
                .enable_wal = true,
                .enable_fts = true,
                .enable_vector = true,
                .vector_dimensions = 4,
                .vector_metric = .euclidean,
                // Keep WAL uncheckpointed until we explicitly test WAL bytes & crash recovery!
                .auto_checkpoint = null,
            },
        });
        defer db.close();

        try db.createNodeFtsIndex("SecretDoc", "body");

        // Transaction 1: flush to main file so `.ltdb` holds encrypted B+Tree, FTS, and HNSW pages.
        {
            var txn = try db.beginTransaction(.read_write);
            n1_id = try db.createNode(&txn, &[_][]const u8{"SecretDoc"});
            try db.setNodeProperty(&txn, n1_id, "title", .{ .string_val = "Vault Spec Alpha" });
            try db.setNodeProperty(&txn, n1_id, "body", .{ .string_val = secret_body_1 });
            const v1 = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
            try db.setNodeVectorInTxn(&txn, n1_id, &v1);
            try db.commitTransaction(&txn);
        }
        try db.sync();

        // Transaction 2: commit WITHOUT calling sync()/checkpoint() so this node, edge,
        // property, FTS document, and vector mutation reside ONLY in the encrypted `.ltdb-wal`!
        {
            var txn = try db.beginTransaction(.read_write);
            n2_id = try db.createNode(&txn, &[_][]const u8{"SecretDoc"});
            try db.setNodeProperty(&txn, n2_id, "title", .{ .string_val = "Vault Spec Beta" });
            try db.setNodeProperty(&txn, n2_id, "body", .{ .string_val = secret_body_2 });
            const v2 = [_]f32{ 0.0, 2.0, 0.0, 0.0 };
            try db.setNodeVectorInTxn(&txn, n2_id, &v2);
            const e_id = try db.createEdgeAndGetId(&txn, n1_id, n2_id, "DEPENDS_ON");
            try db.setEdgePropertyById(&txn, e_id, "clearance", .{ .string_val = secret_edge_note });
            try db.commitTransaction(&txn);
        }

        // Inspect raw bytes of `.ltdb` and `.ltdb-wal` on disk right now!
        const raw_db = try readRawDiskBytes(allocator, db_path);
        defer allocator.free(raw_db);
        const raw_wal = try readRawDiskBytes(allocator, wal_path);
        defer allocator.free(raw_wal);

        try std.testing.expect(raw_db.len >= encrypted_vfs_mod.HEADER_SIZE + encrypted_vfs_mod.PHYSICAL_BLOCK_SIZE);
        try std.testing.expect(raw_wal.len >= encrypted_vfs_mod.HEADER_SIZE + 41);
        try std.testing.expectEqualStrings("LENC", raw_db[0..4]);
        try std.testing.expectEqualStrings("LENC", raw_wal[0..4]);

        // Assert zero plaintext header magics or secret strings appear anywhere on disk!
        for ([_][]const u8{
            "LTDB",
            "WLOG",
            "SecretDoc",
            "Vault Spec",
            "TOP_SECRET_ALPHA_OMEGA_PAYLOAD_9941",
            "TOP_SECRET_WAL_ONLY_PAYLOAD_8832",
            "CLASSIFIED_GRAPH_EDGE_NOTE_7721",
        }) |needle| {
            try std.testing.expect(std.mem.indexOf(u8, raw_db, needle) == null);
            try std.testing.expect(std.mem.indexOf(u8, raw_wal, needle) == null);
        }

        // Snapshot raw `.ltdb` + `.ltdb-wal` to simulate an abrupt process kill mid-flight!
        try writeRawDiskBytes(crash_path, raw_db);
        try writeRawDiskBytes(crash_wal_path, raw_wal);

        // Also test live online `backup()` from the encrypted database!
        const bstats = try db.backup(backup_path);
        try std.testing.expect(bstats.pages_copied >= 1);

        const raw_backup = try readRawDiskBytes(allocator, backup_path);
        defer allocator.free(raw_backup);
        try std.testing.expectEqualStrings("LENC", raw_backup[0..4]);
        // Backup must use a fresh random 16-byte salt, never reusing the source salt/keystream!
        try std.testing.expect(!std.mem.eql(u8, raw_db[8..24], raw_backup[8..24]));
        for ([_][]const u8{
            "LTDB",
            "SecretDoc",
            "TOP_SECRET_ALPHA_OMEGA_PAYLOAD_9941",
            "TOP_SECRET_WAL_ONLY_PAYLOAD_8832",
            "CLASSIFIED_GRAPH_EDGE_NOTE_7721",
        }) |needle| {
            try std.testing.expect(std.mem.indexOf(u8, raw_backup, needle) == null);
        }

        // Test CoW fork() and serialize()/deserialize() on an encrypted database!
        const forked = try db.fork(allocator);
        defer forked.close();
        var fork_q = try forked.query("MATCH (a:SecretDoc)-[:DEPENDS_ON]->(b:SecretDoc) RETURN b.title");
        defer fork_q.deinit();
        try std.testing.expectEqual(@as(usize, 1), fork_q.rows.len);
        try std.testing.expectEqualStrings("Vault Spec Beta", fork_q.rows[0].values[0].string_val);

        const serialized = try db.serialize(allocator);
        defer allocator.free(serialized);
        const mem_copy = try Database.deserialize(allocator, serialized, .{ .in_memory = true });
        defer mem_copy.close();
        var deser_q = try mem_copy.query("MATCH (n:SecretDoc) RETURN count(n)");
        defer deser_q.deinit();
        try std.testing.expectEqual(@as(i64, 2), deser_q.rows[0].values[0].int_val);
    }

    // 1. Recover the crash snapshot in READ-ONLY mode first (exercises OverlayVfs over EncryptedVfs)!
    {
        const ro_recovered = try Database.open(allocator, crash_path, .{
            .read_only = true,
            .lock = false,
            .encryption_key = vault_key,
        });
        defer ro_recovered.close();

        var q = try ro_recovered.query(
            "MATCH (a:SecretDoc)-[r:DEPENDS_ON]->(b:SecretDoc) RETURN a.title, r.clearance, b.body",
        );
        defer q.deinit();
        try std.testing.expectEqual(@as(usize, 1), q.rows.len);
        try std.testing.expectEqualStrings("Vault Spec Alpha", q.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings(secret_edge_note, q.rows[0].values[1].string_val);
        try std.testing.expectEqualStrings(secret_body_2, q.rows[0].values[2].string_val);
    }

    // 2. Recover the crash snapshot in READ-WRITE mode and verify FTS + HNSW + Cypher!
    {
        const recovered = try Database.open(allocator, crash_path, .{
            .create = false,
            .encryption_key = vault_key,
        });
        defer recovered.close();

        // BM25 FTS must match both the pre-sync document and the WAL-recovered document!
        const fts_res1 = try recovered.ftsSearchIndex(.node, "SecretDoc", "body", "cryptographic", 10);
        defer recovered.freeFtsSearchResults(fts_res1);
        try std.testing.expectEqual(@as(usize, 1), fts_res1.len);
        try std.testing.expectEqual(n1_id, fts_res1[0].doc_id);

        const fts_res2 = try recovered.ftsSearchIndex(.node, "SecretDoc", "body", "xchacha20", 10);
        defer recovered.freeFtsSearchResults(fts_res2);
        try std.testing.expectEqual(@as(usize, 1), fts_res2.len);
        try std.testing.expectEqual(n2_id, fts_res2[0].doc_id);

        // HNSW vector search must find both vectors with Euclidean distances!
        const qvec = [_]f32{ 0.0, 2.0, 0.0, 0.0 };
        const vec_res = try recovered.vectorSearch(&qvec, 2, null);
        defer recovered.freeVectorSearchResults(vec_res);
        try std.testing.expectEqual(@as(usize, 2), vec_res.len);
        try std.testing.expectEqual(n2_id, vec_res[0].node_id);
        try std.testing.expectApproxEqAbs(@as(f32, 0.0), vec_res[0].distance, 1e-4);
    }

    // 3. Reopen the encrypted backup file with the right key (and verify wrong/missing key fail)!
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, backup_path, .{ .create = false }),
    );
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, backup_path, .{ .create = false, .encryption_key = "wrong-key" }),
    );
    {
        const bdb = try Database.open(allocator, backup_path, .{
            .create = false,
            .encryption_key = vault_key,
        });
        defer bdb.close();
        var q = try bdb.query("MATCH (n:SecretDoc) RETURN count(n)");
        defer q.deinit();
        try std.testing.expectEqual(@as(i64, 2), q.rows[0].values[0].int_val);
    }
}

test "database: rejects missing key, wrong key, encrypted/unencrypted mismatch, and tampered ciphertext" {
    const allocator = std.testing.allocator;
    const enc_path = "/tmp/lattice_enc_mismatch_vault.ltdb";
    const plain_path = "/tmp/lattice_plain_mismatch_vault.ltdb";

    cleanupDbFiles(enc_path);
    cleanupDbFiles(plain_path);
    defer {
        cleanupDbFiles(enc_path);
        cleanupDbFiles(plain_path);
    }

    // Create an encrypted database and a plain database.
    {
        const db = try Database.open(allocator, enc_path, .{
            .create = true,
            .encryption_key = "alpha-secret-key",
        });
        var q = try db.query("CREATE (:Vault {secret: 'classified'})");
        q.deinit();
        db.close();
    }
    {
        const db = try Database.open(allocator, plain_path, .{
            .create = true,
        });
        var q = try db.query("CREATE (:Plain {note: 'public'})");
        q.deinit();
        db.close();
    }

    // 1. Encrypted DB opened WITHOUT key (read-write, create=true, and read-only) -> InvalidDatabase
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, enc_path, .{ .create = false }),
    );
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, enc_path, .{ .create = true }),
    );
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, enc_path, .{ .read_only = true, .lock = false }),
    );

    // 2. Encrypted DB opened WITH wrong key (create=false, create=true, read_only=true) -> InvalidDatabase
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, enc_path, .{ .create = false, .encryption_key = "wrong-secret-key" }),
    );
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, enc_path, .{ .create = true, .encryption_key = "wrong-secret-key" }),
    );
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, enc_path, .{ .read_only = true, .lock = false, .encryption_key = "wrong-secret-key" }),
    );

    // 3. Plain unencrypted DB opened WITH an encryption key -> InvalidDatabase
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, plain_path, .{ .create = false, .encryption_key = "alpha-secret-key" }),
    );
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, plain_path, .{ .create = true, .encryption_key = "alpha-secret-key" }),
    );

    // 4. Bit-flipping a single ciphertext byte in page 0 of the encrypted DB fails authentication!
    {
        const raw = try readRawDiskBytes(allocator, enc_path);
        defer allocator.free(raw);
        // Flip 1 bit inside block 0 ciphertext (header is 64 bytes, block 0 nonce is 24 bytes).
        raw[64 + 24 + 100] ^= 0x80;
        try writeRawDiskBytes(enc_path, raw);

        try std.testing.expectError(
            DatabaseError.InvalidDatabase,
            Database.open(allocator, enc_path, .{ .create = false, .encryption_key = "alpha-secret-key" }),
        );
    }
}

// ============================================================================
// 3. C API (`lattice_open_encrypted`) and `LATTICE_ENCRYPTION_KEY` Env Var Tests
// ============================================================================

test "c_api: lattice_open_encrypted and LATTICE_ENCRYPTION_KEY environment fallback" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_capi_encrypted_vault.ltdb";
    const env_path = "/tmp/lattice_capi_env_encrypted_vault.ltdb";

    cleanupDbFiles(path);
    cleanupDbFiles(env_path);
    defer {
        compat.env.unset("LATTICE_ENCRYPTION_KEY");
        cleanupDbFiles(path);
        cleanupDbFiles(env_path);
    }

    const key = "c-api-xchacha20-poly1305-secret-key";

    // 1. Create and populate encrypted DB via `lattice_open_encrypted`
    {
        var db: ?*c_api.lattice_database = null;
        var opts = c_api.lattice_open_options_v5{
            .create = true,
            .read_only = false,
            .enable_wal = true,
        };
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_open_encrypted(path, key.ptr, key.len, &opts, &db),
        );
        defer _ = c_api.lattice_close(db);

        var txn: ?*c_api.lattice_txn = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        var node_id: c_api.lattice_node_id = 0;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_node_create(txn, "VaultItem", &node_id));
        const secret_str = "C_API_SECRET_PAYLOAD_5519";
        const val = c_api.lattice_value{
            .value_type = .string,
            .data = .{ .string_val = .{ .ptr = secret_str.ptr, .len = secret_str.len } },
        };
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_node_set_property(txn, node_id, "secret", &val),
        );
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_commit(txn));
    }

    // Raw bytes check
    {
        const raw = try readRawDiskBytes(allocator, path);
        defer allocator.free(raw);
        try std.testing.expectEqualStrings("LENC", raw[0..4]);
        try std.testing.expect(std.mem.indexOf(u8, raw, "C_API_SECRET_PAYLOAD_5519") == null);
    }

    // Opening with plain `lattice_open` without key fails with `err_corruption`
    {
        var db: ?*c_api.lattice_database = null;
        try std.testing.expectEqual(
            c_api.lattice_error.err_corruption,
            c_api.lattice_open(path, null, &db),
        );
    }

    // Opening with `lattice_open_encrypted` and wrong key fails with `err_corruption`
    {
        var db: ?*c_api.lattice_database = null;
        const bad = "wrong-c-api-key";
        try std.testing.expectEqual(
            c_api.lattice_error.err_corruption,
            c_api.lattice_open_encrypted(path, bad.ptr, bad.len, null, &db),
        );
    }

    // Empty key (`key_len == 0`) with no env var returns `err_invalid_arg`
    {
        var db: ?*c_api.lattice_database = null;
        try std.testing.expectEqual(
            c_api.lattice_error.err_invalid_arg,
            c_api.lattice_open_encrypted(path, key.ptr, 0, null, &db),
        );
    }

    // Setting `LATTICE_ENCRYPTION_KEY` allows unmodified `lattice_open` (used by any FFI SDK!)
    // to both open the existing encrypted DB AND create new encrypted DBs transparently!
    compat.env.set("LATTICE_ENCRYPTION_KEY", key);
    {
        var db: ?*c_api.lattice_database = null;
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_open(path, null, &db),
        );
        defer _ = c_api.lattice_close(db);

        var query: ?*c_api.lattice_query = null;
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_query_prepare(db, "MATCH (n:VaultItem) RETURN n.secret", &query),
        );
        defer _ = c_api.lattice_query_free(query);

        var rtxn: ?*c_api.lattice_txn = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_begin(db, .read_only, &rtxn));
        defer _ = c_api.lattice_rollback(rtxn);

        var result: ?*c_api.lattice_result = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_query_execute(query, rtxn, &result));
        defer _ = c_api.lattice_result_free(result);

        try std.testing.expect(c_api.lattice_result_next(result));
        var out_val: c_api.lattice_value = undefined;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_result_get(result, 0, &out_val));
        try std.testing.expectEqual(c_api.lattice_value_type.string, out_val.value_type);
        const got_slice = out_val.data.string_val.ptr[0..out_val.data.string_val.len];
        try std.testing.expectEqualStrings("C_API_SECRET_PAYLOAD_5519", got_slice);
    }

    // Create a brand new DB via plain `lattice_open` under `LATTICE_ENCRYPTION_KEY`
    // and confirm `:memory:` and `deserialize(..., .{ .in_memory = false })` also work cleanly!
    {
        var db: ?*c_api.lattice_database = null;
        const opts = c_api.lattice_open_options{
            .create = true,
            .read_only = false,
            .cache_size_mb = 8,
            .page_size = 4096,
            .enable_vector = false,
            .vector_dimensions = 0,
        };
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_open(env_path, &opts, &db));
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_close(db));

        const raw_env = try readRawDiskBytes(allocator, env_path);
        defer allocator.free(raw_env);
        try std.testing.expectEqualStrings("LENC", raw_env[0..4]);

        const mem_db = try Database.open(allocator, ":memory:", .{ .create = true });
        defer mem_db.close();
        const ser = try mem_db.serialize(allocator);
        defer allocator.free(ser);
        const mat_db = try Database.deserialize(allocator, ser, .{ .in_memory = false });
        defer mat_db.close();
    }
}
