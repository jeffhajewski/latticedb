//! Comprehensive unit and end-to-end tests for `LSM1` manifests, `LSD1` binary
//! snapshot page deltas (plaintext `.ltdb` and zero-knowledge encrypted `LENC`
//! vaults), live `Database` export helpers, tamper/mismatch detection, and the
//! `lattice snapshot` CLI command handler.

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const snapshot_delta = if (@hasDecl(lattice.storage, "snapshot_delta"))
    lattice.storage.snapshot_delta
else
    @import("snapshot_delta");

const snapshot_cmd = if (@hasDecl(lattice, "cli") and @hasDecl(lattice.cli, "snapshot_cmd"))
    lattice.cli.snapshot_cmd
else
    @import("snapshot_cmd");

const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;
const SnapshotError = snapshot_delta.SnapshotError;
const encrypted_vfs_mod = lattice.storage.encrypted_vfs;

test {
    _ = snapshot_delta;
    _ = snapshot_cmd;
}

fn cleanupPath(path: []const u8) void {
    compat.fs.cwd().deleteFile(path) catch {};
    var buf: [512]u8 = undefined;
    for ([_][]const u8{ "-wal", "-journal", ".partial" }) |suffix| {
        if (std.fmt.bufPrint(&buf, "{s}{s}", .{ path, suffix })) |p| {
            compat.fs.cwd().deleteFile(p) catch {};
        } else |_| {}
    }
}

fn readRawDiskBytes(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    const file = try compat.fs.cwd().openFile(path, .{});
    defer file.close();
    const sz: usize = @intCast((try file.stat()).size);
    const buf = try allocator.alloc(u8, sz);
    errdefer allocator.free(buf);
    const got = try file.preadAll(buf, 0);
    try std.testing.expectEqual(sz, got);
    return buf;
}

fn writeRawDiskBytes(path: []const u8, bytes: []const u8) !void {
    const file = try compat.fs.cwd().createFile(path, .{ .truncate = true });
    defer file.close();
    try file.pwriteAll(bytes, 0);
    try file.sync();
}

/// Populate 500 graph nodes (plus sequential edges) inside one transaction so
/// the database spans ~60–100 B+Tree pages on disk.
fn populate500Nodes(db: *Database, node_ids_out: *[500]u64, secret_tag: []const u8) !void {
    var txn = try db.beginTransaction(.read_write);
    errdefer db.abortTransaction(&txn) catch {};

    var name_buf: [64]u8 = undefined;
    var bio_buf: [320]u8 = undefined;

    for (0..500) |i| {
        const nid = try db.createNode(&txn, &[_][]const u8{"Account"});
        node_ids_out[i] = nid;

        const name = try std.fmt.bufPrint(&name_buf, "account-{d:0>4}", .{i});
        const bio = try std.fmt.bufPrint(
            &bio_buf,
            "{s}::record-{d:0>4}::distributed-knowledge-graph-replication-profile-payload-alpha-beta-gamma-delta-{d}",
            .{ secret_tag, i, i * 17 },
        );

        try db.setNodeProperty(&txn, nid, "idx", .{ .int_val = @intCast(i) });
        try db.setNodeProperty(&txn, nid, "name", .{ .string_val = name });
        try db.setNodeProperty(&txn, nid, "status", .{ .string_val = "baseline" });
        try db.setNodeProperty(&txn, nid, "bio", .{ .string_val = bio });

        if (i > 0) {
            _ = try db.createEdge(&txn, node_ids_out[i - 1], nid, "NEXT");
        }
    }

    try db.commitTransaction(&txn);
}

fn mutateThreeNodes(db: *Database, node_ids: *const [500]u64, updated_tag: []const u8) !void {
    var txn = try db.beginTransaction(.read_write);
    errdefer db.abortTransaction(&txn) catch {};

    const targets = [_]usize{ 7, 249, 491 };
    var note_buf: [192]u8 = undefined;
    for (targets) |idx| {
        const nid = node_ids[idx];
        const note = try std.fmt.bufPrint(&note_buf, "{s}-mutated-node-{d}", .{ updated_tag, idx });
        try db.setNodeProperty(&txn, nid, "status", .{ .string_val = "mutated" });
        try db.setNodeProperty(&txn, nid, "bio", .{ .string_val = note });
    }

    try db.commitTransaction(&txn);
}

// ============================================================================
// 1. Plaintext `.ltdb` 500-Node Incremental Snapshot Delta Test
// ============================================================================

test "snapshot_delta: plaintext .ltdb 500-node DB -> 3-node mutation -> <15% LSD1 delta -> byte-identical & queryable" {
    const allocator = std.testing.allocator;
    const live_path = "/tmp/lattice_snap_plain_live.ltdb";
    const base_copy_path = "/tmp/lattice_snap_plain_base.ltdb";
    const delta_path = "/tmp/lattice_snap_plain_delta.lsd";
    const patched_path = "/tmp/lattice_snap_plain_patched.ltdb";

    cleanupPath(live_path);
    cleanupPath(base_copy_path);
    cleanupPath(delta_path);
    cleanupPath(patched_path);
    defer {
        cleanupPath(live_path);
        cleanupPath(base_copy_path);
        cleanupPath(delta_path);
        cleanupPath(patched_path);
    }

    var node_ids: [500]u64 = undefined;

    // Step 1: Create plaintext DB with 500 nodes and close (checkpoints cleanly to .ltdb).
    {
        const db = try Database.open(allocator, live_path, .{
            .create = true,
            .config = .{ .enable_wal = true },
        });
        defer db.close();
        try populate500Nodes(db, &node_ids, "PLAINTEXT_PROFILE");
    }

    const base_bytes = try readRawDiskBytes(allocator, live_path);
    defer allocator.free(base_bytes);
    try writeRawDiskBytes(base_copy_path, base_bytes);

    // Step 2: Build LSM1 manifest (verify file-streaming and byte-slice paths match byte-for-byte).
    const manifest = try snapshot_delta.createManifestFromFile(allocator, base_copy_path);
    defer allocator.free(manifest);
    const manifest_mem = try snapshot_delta.createManifestFromBytes(allocator, base_bytes);
    defer allocator.free(manifest_mem);
    try std.testing.expectEqualSlices(u8, manifest, manifest_mem);

    const minfo = try snapshot_delta.inspectManifest(manifest);
    try std.testing.expect(!minfo.is_encrypted);
    try std.testing.expectEqual(@as(u32, 0), minfo.header_size);
    try std.testing.expectEqual(@as(u32, 4096), minfo.block_size);
    try std.testing.expect(minfo.block_count >= 40);

    // Step 3: Reopen live.ltdb, mutate 3 nodes in a new transaction, checkpoint, and close.
    {
        const db = try Database.open(allocator, live_path, .{ .create = false });
        defer db.close();
        try mutateThreeNodes(db, &node_ids, "PLAINTEXT_UPDATED");
        _ = try db.checkpoint(.truncate);
    }

    const live_bytes = try readRawDiskBytes(allocator, live_path);
    defer allocator.free(live_bytes);

    // Step 4: Compute LSD1 delta (verify file-streaming and in-memory delta match byte-for-byte).
    const delta = try snapshot_delta.computeDeltaFromFile(allocator, manifest, live_path);
    defer allocator.free(delta);
    const delta_mem = try snapshot_delta.computeDeltaFromBytes(allocator, manifest, live_bytes);
    defer allocator.free(delta_mem);
    try std.testing.expectEqualSlices(u8, delta, delta_mem);
    try writeRawDiskBytes(delta_path, delta);

    const dinfo = try snapshot_delta.inspectDelta(delta);
    try std.testing.expect(!dinfo.is_encrypted);
    try std.testing.expect(!dinfo.is_bootstrap);
    try std.testing.expect(dinfo.changed_blocks < dinfo.target_blocks / 4);
    try std.testing.expect(delta.len < (live_bytes.len * 15) / 100);
    try std.testing.expect(dinfo.savings_ratio > 0.85);

    // Step 5: Apply delta to base_copy_path -> patched_path and verify byte-for-byte equality!
    const stats = try snapshot_delta.applyDeltaToFile(allocator, base_copy_path, delta_path, patched_path);
    try std.testing.expectEqual(dinfo.changed_blocks, stats.changed_blocks);
    try std.testing.expectEqual(@as(u64, live_bytes.len), stats.bytes_written);

    const patched_file_bytes = try readRawDiskBytes(allocator, patched_path);
    defer allocator.free(patched_file_bytes);
    try std.testing.expectEqualSlices(u8, live_bytes, patched_file_bytes);

    const patched_mem_bytes = try snapshot_delta.applyDeltaToBytes(allocator, base_bytes, delta);
    defer allocator.free(patched_mem_bytes);
    try std.testing.expectEqualSlices(u8, live_bytes, patched_mem_bytes);

    // Step 6: Open patched.ltdb and verify Cypher queries see all 500 nodes and the 3 mutations!
    {
        const patched_db = try Database.open(allocator, patched_path, .{ .create = false });
        defer patched_db.close();

        var q_total = try patched_db.query("MATCH (n:Account) RETURN count(n)");
        defer q_total.deinit();
        try std.testing.expectEqual(@as(i64, 500), q_total.rows[0].values[0].int_val);

        var q_mut = try patched_db.query("MATCH (n:Account {status: 'mutated'}) RETURN count(n)");
        defer q_mut.deinit();
        try std.testing.expectEqual(@as(i64, 3), q_mut.rows[0].values[0].int_val);

        var q_one = try patched_db.query("MATCH (n:Account {idx: 249}) RETURN n.bio");
        defer q_one.deinit();
        try std.testing.expectEqual(@as(usize, 1), q_one.rows.len);
        try std.testing.expectEqualStrings("PLAINTEXT_UPDATED-mutated-node-249", q_one.rows[0].values[0].string_val);
    }
}

// ============================================================================
// 2. Zero-Knowledge Encrypted `LENC` Vault 500-Node Incremental Delta Test
// ============================================================================

test "snapshot_delta: zero-knowledge encrypted LENC vault 500-node DB -> 3-node mutation -> <15% delta WITHOUT key" {
    const allocator = std.testing.allocator;
    const vault_path = "/tmp/lattice_snap_lenc_live.ltdb";
    const base_vault_path = "/tmp/lattice_snap_lenc_base.ltdb";
    const delta_path = "/tmp/lattice_snap_lenc_delta.lsd";
    const patched_vault_path = "/tmp/lattice_snap_lenc_patched.ltdb";

    compat.env.unset("LATTICE_ENCRYPTION_KEY");
    cleanupPath(vault_path);
    cleanupPath(base_vault_path);
    cleanupPath(delta_path);
    cleanupPath(patched_vault_path);
    defer {
        compat.env.unset("LATTICE_ENCRYPTION_KEY");
        cleanupPath(vault_path);
        cleanupPath(base_vault_path);
        cleanupPath(delta_path);
        cleanupPath(patched_vault_path);
    }

    const secret_key = "top-secret";
    var node_ids: [500]u64 = undefined;

    // Step 1: Create encrypted vault with key "top-secret", write 500 nodes, close/checkpoint.
    {
        const db = try Database.open(allocator, vault_path, .{
            .create = true,
            .encryption_key = secret_key,
            .config = .{ .enable_wal = true },
        });
        defer db.close();
        try populate500Nodes(db, &node_ids, "CLASSIFIED_VAULT_SECRET_9001");
    }

    // Step 2: Copy base_vault.ltdb and compute LSM1 manifest WITHOUT any encryption key!
    const raw_base = try readRawDiskBytes(allocator, vault_path);
    defer allocator.free(raw_base);
    try std.testing.expectEqualStrings("LENC", raw_base[0..4]);
    try writeRawDiskBytes(base_vault_path, raw_base);

    const manifest = try snapshot_delta.createManifestFromFile(allocator, base_vault_path);
    defer allocator.free(manifest);

    const minfo = try snapshot_delta.inspectManifest(manifest);
    try std.testing.expect(minfo.is_encrypted);
    try std.testing.expectEqual(@as(u32, encrypted_vfs_mod.HEADER_SIZE), minfo.header_size);
    try std.testing.expectEqual(@as(u32, encrypted_vfs_mod.PHYSICAL_BLOCK_SIZE), minfo.block_size);
    try std.testing.expectEqualSlices(u8, raw_base[8..24], &minfo.db_id);
    try std.testing.expect(minfo.block_count >= 40);

    // Step 3: Reopen vault.ltdb with "top-secret", mutate 3 nodes, close!
    {
        const db = try Database.open(allocator, vault_path, .{
            .create = false,
            .encryption_key = secret_key,
        });
        defer db.close();
        try mutateThreeNodes(db, &node_ids, "CLASSIFIED_MUTATION_SECRET_9002");
    }

    const raw_target = try readRawDiskBytes(allocator, vault_path);
    defer allocator.free(raw_target);
    try std.testing.expectEqualStrings("LENC", raw_target[0..4]);
    // Salt in bytes 8..24 must remain identical across vault mutations!
    try std.testing.expectEqualSlices(u8, raw_base[8..24], raw_target[8..24]);

    // Step 4: Compute LSD1 delta WITHOUT any encryption key!
    const delta = try snapshot_delta.computeDeltaFromFile(allocator, manifest, vault_path);
    defer allocator.free(delta);
    try writeRawDiskBytes(delta_path, delta);

    const dinfo = try snapshot_delta.inspectDelta(delta);
    try std.testing.expect(dinfo.is_encrypted);
    try std.testing.expect(!dinfo.is_bootstrap);
    try std.testing.expect(dinfo.changed_blocks < dinfo.target_blocks / 4);
    try std.testing.expect(delta.len < (raw_target.len * 15) / 100);
    try std.testing.expect(dinfo.savings_ratio > 0.85);

    // Zero plaintext leakage anywhere in manifest or delta!
    for ([_][]const u8{
        "LTDB",
        "Account",
        "CLASSIFIED_VAULT_SECRET_9001",
        "CLASSIFIED_MUTATION_SECRET_9002",
    }) |needle| {
        try std.testing.expect(std.mem.indexOf(u8, manifest, needle) == null);
        try std.testing.expect(std.mem.indexOf(u8, delta, needle) == null);
    }

    // Step 5: Apply LSD1 delta to base_vault.ltdb -> patched_vault.ltdb WITHOUT any encryption key!
    const stats = try snapshot_delta.applyDeltaToFile(
        allocator,
        base_vault_path,
        delta_path,
        patched_vault_path,
    );
    try std.testing.expect(stats.is_encrypted);
    try std.testing.expectEqual(@as(u64, raw_target.len), stats.bytes_written);

    const raw_patched = try readRawDiskBytes(allocator, patched_vault_path);
    defer allocator.free(raw_patched);
    try std.testing.expectEqualSlices(u8, raw_target, raw_patched);

    // Step 6: Verify wrong/missing key still fails, then open patched_vault.ltdb with "top-secret"!
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, patched_vault_path, .{ .create = false }),
    );
    try std.testing.expectError(
        DatabaseError.InvalidDatabase,
        Database.open(allocator, patched_vault_path, .{ .create = false, .encryption_key = "wrong-key" }),
    );

    {
        const patched_db = try Database.open(allocator, patched_vault_path, .{
            .create = false,
            .encryption_key = secret_key,
        });
        defer patched_db.close();

        var q_total = try patched_db.query("MATCH (n:Account) RETURN count(n)");
        defer q_total.deinit();
        try std.testing.expectEqual(@as(i64, 500), q_total.rows[0].values[0].int_val);

        var q_mut = try patched_db.query("MATCH (n:Account {status: 'mutated'}) RETURN count(n)");
        defer q_mut.deinit();
        try std.testing.expectEqual(@as(i64, 3), q_mut.rows[0].values[0].int_val);

        var q_491 = try patched_db.query("MATCH (n:Account {idx: 491}) RETURN n.bio");
        defer q_491.deinit();
        try std.testing.expectEqual(@as(usize, 1), q_491.rows.len);
        try std.testing.expectEqualStrings(
            "CLASSIFIED_MUTATION_SECRET_9002-mutated-node-491",
            q_491.rows[0].values[0].string_val,
        );
    }
}

// ============================================================================
// 3. Bootstrap Deltas, Live Open Database Helpers & DB Shrinkage (Compact)
// ============================================================================

test "snapshot_delta: bootstrap LSD1 snapshots, live open Database WAL quiesce helpers, and compact shrinkage" {
    const allocator = std.testing.allocator;
    const plain_live_path = "/tmp/lattice_snap_open_plain.ltdb";
    const enc_live_path = "/tmp/lattice_snap_open_enc.ltdb";
    const enc_base_path = "/tmp/lattice_snap_open_enc_base.ltdb";

    cleanupPath(plain_live_path);
    cleanupPath(enc_live_path);
    cleanupPath(enc_base_path);
    defer {
        cleanupPath(plain_live_path);
        cleanupPath(enc_live_path);
        cleanupPath(enc_base_path);
    }

    // A. Live open plaintext DB with auto_checkpoint disabled (writes in WAL) + compact shrinkage!
    {
        const db = try Database.open(allocator, plain_live_path, .{
            .create = true,
            .config = .{
                .enable_wal = true,
                .auto_checkpoint = null,
                .changefeed_retention = .off,
            },
        });
        defer db.close();

        var ids: [500]u64 = undefined;
        try populate500Nodes(db, &ids, "LIVE_WAL_PLAIN");

        // Active uncommitted write transaction must reject snapshot export with TransactionConflict!
        {
            var active_txn = try db.beginTransaction(.read_write);
            _ = try db.createNode(&active_txn, &[_][]const u8{"Temp"});
            try std.testing.expectError(
                SnapshotError.TransactionConflict,
                snapshot_delta.exportDatabaseManifest(allocator, db),
            );
            try db.abortTransaction(&active_txn);
        }

        // Export bootstrap delta and manifest from the live open DB!
        const boot_delta = try snapshot_delta.exportDatabaseDelta(allocator, db, null);
        defer allocator.free(boot_delta);
        const boot_info = try snapshot_delta.inspectDelta(boot_delta);
        try std.testing.expect(boot_info.is_bootstrap);
        // Plaintext sparse B+Tree pages compress significantly even on full bootstrap!
        try std.testing.expect(boot_info.savings_ratio > 0.35);

        const base_img = try snapshot_delta.applyDeltaToBytes(allocator, &.{}, boot_delta);
        defer allocator.free(base_img);

        const base_manifest = try snapshot_delta.exportDatabaseManifest(allocator, db);
        defer allocator.free(base_manifest);

        // Delete 450 nodes and run compact() so target_blocks < base_blocks!
        {
            var q_del = try db.query("MATCH (n:Account) WHERE n.idx >= 50 DETACH DELETE n");
            q_del.deinit();
        }
        _ = try db.compact();

        const shrunk_delta = try snapshot_delta.exportDatabaseDelta(allocator, db, base_manifest);
        defer allocator.free(shrunk_delta);
        const shrunk_info = try snapshot_delta.inspectDelta(shrunk_delta);
        try std.testing.expect(shrunk_info.target_blocks < shrunk_info.base_blocks);

        const shrunk_img = try snapshot_delta.applyDeltaToBytes(allocator, base_img, shrunk_delta);
        defer allocator.free(shrunk_img);

        const reopened = try Database.deserialize(allocator, shrunk_img, .{ .in_memory = true });
        defer reopened.close();
        var q_cnt = try reopened.query("MATCH (n:Account) RETURN count(n)");
        defer q_cnt.deinit();
        try std.testing.expectEqual(@as(i64, 50), q_cnt.rows[0].values[0].int_val);
    }

    // B. Live open encrypted LENC vault with uncheckpointed WAL commits + bootstrap LENC delta!
    {
        const key = "live-open-vault-secret";
        var ids: [500]u64 = undefined;
        const db = try Database.open(allocator, enc_live_path, .{
            .create = true,
            .encryption_key = key,
            .config = .{
                .enable_wal = true,
                .auto_checkpoint = null,
            },
        });
        defer db.close();

        try populate500Nodes(db, &ids, "LIVE_WAL_ENCRYPTED");

        const enc_boot = try snapshot_delta.exportDatabaseDelta(allocator, db, null);
        defer allocator.free(enc_boot);
        const enc_base_bytes = try snapshot_delta.applyDeltaToBytes(allocator, &.{}, enc_boot);
        defer allocator.free(enc_base_bytes);

        const enc_manifest = try snapshot_delta.exportDatabaseManifest(allocator, db);
        defer allocator.free(enc_manifest);

        // Mutate 3 nodes (sitting in encrypted -wal!) and export incremental LENC delta while open!
        try mutateThreeNodes(db, &ids, "LIVE_WAL_ENC_MUTATED");
        const enc_inc_delta = try snapshot_delta.exportDatabaseDelta(allocator, db, enc_manifest);
        defer allocator.free(enc_inc_delta);

        const enc_inc_info = try snapshot_delta.inspectDelta(enc_inc_delta);
        try std.testing.expect(enc_inc_info.is_encrypted);
        try std.testing.expect(enc_inc_info.changed_blocks < enc_inc_info.target_blocks / 4);

        const enc_patched_bytes = try snapshot_delta.applyDeltaToBytes(allocator, enc_base_bytes, enc_inc_delta);
        defer allocator.free(enc_patched_bytes);
        try writeRawDiskBytes(enc_base_path, enc_patched_bytes);

        const verified_db = try Database.open(allocator, enc_base_path, .{
            .create = false,
            .encryption_key = key,
        });
        defer verified_db.close();
        var q = try verified_db.query("MATCH (n:Account {status: 'mutated'}) RETURN count(n)");
        defer q.deinit();
        try std.testing.expectEqual(@as(i64, 3), q.rows[0].values[0].int_val);
    }
}

// ============================================================================
// 4. Tamper, Identity Mismatch, Checksum & Truncated Base File Tests
// ============================================================================

test "snapshot_delta: rejects wrong DB UUID/salt, corrupted manifest/delta/base bytes, and truncated base files" {
    const allocator = std.testing.allocator;
    const db_a_path = "/tmp/lattice_snap_tamper_a.ltdb";
    const db_b_path = "/tmp/lattice_snap_tamper_b.ltdb";
    const enc_a_path = "/tmp/lattice_snap_tamper_enc_a.ltdb";
    const enc_b_path = "/tmp/lattice_snap_tamper_enc_b.ltdb";
    const delta_file_path = "/tmp/lattice_snap_tamper.lsd";
    const trunc_base_path = "/tmp/lattice_snap_tamper_trunc.ltdb";
    const out_path = "/tmp/lattice_snap_tamper_out.ltdb";

    for ([_][]const u8{
        db_a_path,
        db_b_path,
        enc_a_path,
        enc_b_path,
        delta_file_path,
        trunc_base_path,
        out_path,
    }) |p| cleanupPath(p);
    defer for ([_][]const u8{
        db_a_path,
        db_b_path,
        enc_a_path,
        enc_b_path,
        delta_file_path,
        trunc_base_path,
        out_path,
    }) |p| cleanupPath(p);

    // Create two unrelated plaintext DBs and two unrelated LENC vaults (even with the SAME key!).
    {
        const dba = try Database.open(allocator, db_a_path, .{ .create = true });
        var q1 = try dba.query("CREATE (:Item {name: 'a1'}), (:Item {name: 'a2'})");
        q1.deinit();
        dba.close();

        const dbb = try Database.open(allocator, db_b_path, .{ .create = true });
        var q2 = try dbb.query("CREATE (:Item {name: 'b1'})");
        q2.deinit();
        dbb.close();

        const enca = try Database.open(allocator, enc_a_path, .{ .create = true, .encryption_key = "same-key" });
        var q3 = try enca.query("CREATE (:Secret {code: 1})");
        q3.deinit();
        enca.close();

        const encb = try Database.open(allocator, enc_b_path, .{ .create = true, .encryption_key = "same-key" });
        var q4 = try encb.query("CREATE (:Secret {code: 2})");
        q4.deinit();
        encb.close();
    }

    const base_a_bytes = try readRawDiskBytes(allocator, db_a_path);
    defer allocator.free(base_a_bytes);
    const manifest_a = try snapshot_delta.createManifestFromBytes(allocator, base_a_bytes);
    defer allocator.free(manifest_a);

    const manifest_enc_a = try snapshot_delta.createManifestFromFile(allocator, enc_a_path);
    defer allocator.free(manifest_enc_a);

    // Mutate db_a slightly so we have a real incremental delta for db_a.
    {
        const dba = try Database.open(allocator, db_a_path, .{ .create = false });
        var q = try dba.query("CREATE (:Item {name: 'a3'})");
        q.deinit();
        dba.close();
    }
    const delta_a = try snapshot_delta.computeDeltaFromFile(allocator, manifest_a, db_a_path);
    defer allocator.free(delta_a);
    try writeRawDiskBytes(delta_file_path, delta_a);

    // 1. Wrong DB UUID / wrong LENC salt / plaintext-vs-encrypted mismatch -> DatabaseIdentityMismatch!
    try std.testing.expectError(
        SnapshotError.DatabaseIdentityMismatch,
        snapshot_delta.computeDeltaFromFile(allocator, manifest_a, db_b_path),
    );
    try std.testing.expectError(
        SnapshotError.DatabaseIdentityMismatch,
        snapshot_delta.computeDeltaFromFile(allocator, manifest_enc_a, enc_b_path),
    );
    try std.testing.expectError(
        SnapshotError.DatabaseIdentityMismatch,
        snapshot_delta.computeDeltaFromFile(allocator, manifest_a, enc_a_path),
    );
    try std.testing.expectError(
        SnapshotError.DatabaseIdentityMismatch,
        snapshot_delta.applyDeltaToFile(allocator, db_b_path, delta_file_path, out_path),
    );

    // 2. Corrupted manifest byte -> ChecksumMismatch!
    {
        const bad_manifest = try allocator.dupe(u8, manifest_a);
        defer allocator.free(bad_manifest);
        bad_manifest[24] ^= 0x01;
        try std.testing.expectError(
            SnapshotError.ChecksumMismatch,
            snapshot_delta.inspectManifest(bad_manifest),
        );
    }

    // 3. Corrupted delta byte (header, payload, and trailing CRC) -> ChecksumMismatch!
    for ([_]usize{ 10, delta_a.len / 2, delta_a.len - 1 }) |flip_idx| {
        const bad_delta = try allocator.dupe(u8, delta_a);
        defer allocator.free(bad_delta);
        bad_delta[flip_idx] ^= 0x40;
        try std.testing.expectError(
            SnapshotError.ChecksumMismatch,
            snapshot_delta.inspectDelta(bad_delta),
        );
        try std.testing.expectError(
            SnapshotError.ChecksumMismatch,
            snapshot_delta.applyDeltaToBytes(allocator, base_a_bytes, bad_delta),
        );
    }

    // 4. Corrupted unchanged byte inside base_a_bytes -> caught by rolling expected_target_crc32c!
    {
        // Find an unchanged page in base_a_bytes (page 1..N) by scanning until one isn't overwritten,
        // or test corrupting a byte in an untouched page. Let's check which blocks are unchanged:
        const bad_base = try allocator.dupe(u8, base_a_bytes);
        defer allocator.free(bad_base);
        // Flip last byte of every page >= 1; at least one unchanged page is corrupted!
        var p: usize = 1;
        while (p * 4096 <= bad_base.len) : (p += 1) {
            bad_base[p * 4096 - 1] ^= 0xFF;
        }
        try std.testing.expectError(
            SnapshotError.ChecksumMismatch,
            snapshot_delta.applyDeltaToBytes(allocator, bad_base, delta_a),
        );
    }

    // 5. Truncated base file (mid-header, mid-page, and missing 1 full page) -> TruncatedBaseFile!
    for ([_]usize{ 64, base_a_bytes.len - 137, base_a_bytes.len - 4096 }) |trunc_len| {
        try std.testing.expectError(
            SnapshotError.TruncatedBaseFile,
            snapshot_delta.applyDeltaToBytes(allocator, base_a_bytes[0..trunc_len], delta_a),
        );
        try writeRawDiskBytes(trunc_base_path, base_a_bytes[0..trunc_len]);
        try std.testing.expectError(
            SnapshotError.TruncatedBaseFile,
            snapshot_delta.applyDeltaToFile(allocator, trunc_base_path, delta_file_path, out_path),
        );
    }
}

// ============================================================================
// 5. CLI `snapshot_cmd.run` End-to-End Tests (`manifest`, `diff`, `inspect`, `apply`)
// ============================================================================

const CliCapture = struct {
    exit_code: u8,
    stdout: []u8,
    stderr: []u8,

    fn deinit(self: *CliCapture, allocator: std.mem.Allocator) void {
        allocator.free(self.stdout);
        allocator.free(self.stderr);
    }
};

fn runSnapshotCli(allocator: std.mem.Allocator, args: []const []const u8) !CliCapture {
    var out_list: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out_list.deinit(allocator);
    var err_list: std.ArrayListUnmanaged(u8) = .empty;
    errdefer err_list.deinit(allocator);

    const out_writer = compat.arrayListWriterWithAllocator(&out_list, allocator);
    const err_writer = compat.arrayListWriterWithAllocator(&err_list, allocator);

    const code = try snapshot_cmd.run(allocator, args, out_writer, err_writer);
    return .{
        .exit_code = code,
        .stdout = try out_list.toOwnedSlice(allocator),
        .stderr = try err_list.toOwnedSlice(allocator),
    };
}

test "snapshot_cmd: CLI manifest, diff, inspect (--json & text), and apply (-o & --in-place)" {
    const allocator = std.testing.allocator;
    const live_path = "/tmp/lattice_cli_snap_live.ltdb";
    const base_path = "/tmp/lattice_cli_snap_base.ltdb";
    const manifest_path = "/tmp/lattice_cli_snap.lsm";
    const delta_path = "/tmp/lattice_cli_snap.lsd";
    const boot_delta_path = "/tmp/lattice_cli_snap_boot.lsd";
    const target_path = "/tmp/lattice_cli_snap_target.ltdb";
    const boot_target_path = "/tmp/lattice_cli_snap_boot_target.ltdb";

    for ([_][]const u8{
        live_path,
        base_path,
        manifest_path,
        delta_path,
        boot_delta_path,
        target_path,
        boot_target_path,
    }) |p| cleanupPath(p);
    defer for ([_][]const u8{
        live_path,
        base_path,
        manifest_path,
        delta_path,
        boot_delta_path,
        target_path,
        boot_target_path,
    }) |p| cleanupPath(p);

    // Build encrypted vault to exercise zero-knowledge CLI operations end-to-end!
    const vault_key = "cli-zero-knowledge-secret";
    {
        const db = try Database.open(allocator, live_path, .{
            .create = true,
            .encryption_key = vault_key,
        });
        var q = try db.query("CREATE (:Doc {id: 1, title: 'v1'}), (:Doc {id: 2, title: 'v1'})");
        q.deinit();
        db.close();
    }

    const base_raw = try readRawDiskBytes(allocator, live_path);
    defer allocator.free(base_raw);
    try writeRawDiskBytes(base_path, base_raw);

    // 1. `lattice snapshot manifest <base.ltdb> -o <manifest.lsm>`
    {
        var cap = try runSnapshotCli(allocator, &.{ "manifest", base_path, "-o", manifest_path });
        defer cap.deinit(allocator);
        try std.testing.expectEqual(@as(u8, 0), cap.exit_code);
        try std.testing.expectEqual(@as(usize, 0), cap.stderr.len);
        try std.testing.expect(std.mem.indexOf(u8, cap.stdout, "Wrote LSM1 manifest") != null);
    }

    // Mutate live vault
    {
        const db = try Database.open(allocator, live_path, .{
            .create = false,
            .encryption_key = vault_key,
        });
        var q = try db.query("MATCH (d:Doc {id: 2}) SET d.title = 'v2-updated'");
        q.deinit();
        db.close();
    }
    const live_raw = try readRawDiskBytes(allocator, live_path);
    defer allocator.free(live_raw);

    // 2. `lattice snapshot diff <live.ltdb> --base <manifest.lsm> -o <delta.lsd> --json`
    {
        var cap = try runSnapshotCli(allocator, &.{
            "diff",
            live_path,
            "--base",
            manifest_path,
            "-o",
            delta_path,
            "--json",
        });
        defer cap.deinit(allocator);
        try std.testing.expectEqual(@as(u8, 0), cap.exit_code);
        const parsed = try std.json.parseFromSlice(std.json.Value, allocator, cap.stdout, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.object.get("is_encrypted").?.bool == true);
        try std.testing.expect(parsed.value.object.get("is_bootstrap").?.bool == false);
    }

    // 3. `lattice snapshot inspect <delta.lsd> --json` and text mode
    {
        var cap_json = try runSnapshotCli(allocator, &.{ "inspect", delta_path, "--json" });
        defer cap_json.deinit(allocator);
        try std.testing.expectEqual(@as(u8, 0), cap_json.exit_code);
        const parsed = try std.json.parseFromSlice(std.json.Value, allocator, cap_json.stdout, .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings("LSD1", parsed.value.object.get("format").?.string);

        var cap_txt = try runSnapshotCli(allocator, &.{ "inspect", delta_path });
        defer cap_txt.deinit(allocator);
        try std.testing.expectEqual(@as(u8, 0), cap_txt.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, cap_txt.stdout, "Snapshot Delta (LSD1)") != null);
    }

    // 4. `lattice snapshot apply <base.ltdb> <delta.lsd> -o <target.ltdb>`
    {
        var cap = try runSnapshotCli(allocator, &.{ "apply", base_path, delta_path, "-o", target_path });
        defer cap.deinit(allocator);
        try std.testing.expectEqual(@as(u8, 0), cap.exit_code);
        const target_raw = try readRawDiskBytes(allocator, target_path);
        defer allocator.free(target_raw);
        try std.testing.expectEqualSlices(u8, live_raw, target_raw);
    }

    // 5. `lattice snapshot apply <base.ltdb> <delta.lsd> --in-place --json`
    {
        var cap = try runSnapshotCli(allocator, &.{
            "apply",
            base_path,
            delta_path,
            "--in-place",
            "--json",
        });
        defer cap.deinit(allocator);
        try std.testing.expectEqual(@as(u8, 0), cap.exit_code);
        const inplace_raw = try readRawDiskBytes(allocator, base_path);
        defer allocator.free(inplace_raw);
        try std.testing.expectEqualSlices(u8, live_raw, inplace_raw);
    }

    // 6. Bootstrap diff + bootstrap apply (single positional `<delta.lsd>` without base!)
    {
        var cap_diff = try runSnapshotCli(allocator, &.{ "diff", live_path, "-o", boot_delta_path });
        defer cap_diff.deinit(allocator);
        try std.testing.expectEqual(@as(u8, 0), cap_diff.exit_code);

        var cap_apply = try runSnapshotCli(allocator, &.{ "apply", boot_delta_path, "-o", boot_target_path });
        defer cap_apply.deinit(allocator);
        try std.testing.expectEqual(@as(u8, 0), cap_apply.exit_code);

        const boot_raw = try readRawDiskBytes(allocator, boot_target_path);
        defer allocator.free(boot_raw);
        try std.testing.expectEqualSlices(u8, live_raw, boot_raw);
    }

    // 7. Error reporting on invalid invocation returns exit code 1 and writes to stderr
    {
        var cap_err = try runSnapshotCli(allocator, &.{"unknown-subcmd"});
        defer cap_err.deinit(allocator);
        try std.testing.expectEqual(@as(u8, 1), cap_err.exit_code);
        try std.testing.expect(std.mem.indexOf(u8, cap_err.stderr, "Error:") != null);
    }
}

test "snapshot_delta: supports larger power-of-two page sizes up to 65536 bytes and randomized LZ pages" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0x51A9_5407_DE17_A001);
    const rng = prng.random();

    for ([_]u32{ 8192, 16384, 32768, 65536 }) |page_sz| {
        const block_count: usize = 6;
        const total_len: usize = @as(usize, page_sz) * block_count;
        const base = try allocator.alloc(u8, total_len);
        defer allocator.free(base);
        @memset(base, 0);

        var hdr = lattice.storage.page.FileHeader.init(.big);
        hdr.page_size = page_sz;
        rng.bytes(&hdr.file_uuid);
        @memcpy(base[0..@sizeOf(lattice.storage.page.FileHeader)], std.mem.asBytes(&hdr));

        // Populate pages with mixed structured runs, literal noise, and sparse zeros.
        for (1..block_count) |b| {
            const blk = base[b * page_sz .. (b + 1) * page_sz];
            const mode = b % 3;
            if (mode == 1) {
                // High-entropy incompressible page (even at 65536 bytes -> exercises u32 stored_len RAW!)
                rng.bytes(blk);
            } else if (mode == 2) {
                // Sparse B+Tree-like page with long literal & match runs (> 270 bytes)
                var pos: usize = 0;
                while (pos + 64 <= page_sz / 2) : (pos += 64) {
                    @memcpy(blk[pos .. pos + 20], "GraphEdgeAdjacency::");
                    rng.bytes(blk[pos + 20 .. pos + 36]);
                }
            }
            // mode == 0 stays all-zero -> exercises ALL_ZERO codec!
        }

        const manifest = try snapshot_delta.createManifestFromBytes(allocator, base);
        defer allocator.free(manifest);

        const target = try allocator.dupe(u8, base);
        defer allocator.free(target);
        // Mutate block 1 (raw 65536-byte page), block 2 (LZ-compressible page), and block 3 (zero -> sparse)
        rng.bytes(target[1 * page_sz .. 1 * page_sz + 128]);
        @memcpy(target[2 * page_sz + 128 .. 2 * page_sz + 144], "UPDATED_LEAF_KEY");
        @memset(target[3 * page_sz .. 3 * page_sz + 512], 0x5A);

        const delta = try snapshot_delta.computeDeltaFromBytes(allocator, manifest, target);
        defer allocator.free(delta);

        const info = try snapshot_delta.inspectDelta(delta);
        try std.testing.expectEqual(page_sz, info.block_size);
        try std.testing.expectEqual(@as(u32, 3), info.changed_blocks);

        const reconstructed = try snapshot_delta.applyDeltaToBytes(allocator, base, delta);
        defer allocator.free(reconstructed);
        try std.testing.expectEqualSlices(u8, target, reconstructed);
    }
}
