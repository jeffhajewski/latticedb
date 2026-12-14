//! Durable complete-transaction anchors: enrollment, chain links, snapshot
//! survival, trim retention and detection of a tampered predecessor link.
//! The digest covers the transaction's canonical payload — symbol ids replaced
//! by first-appearance ordinals — so a WAL replay that re-interns names under
//! new ids does not change it, and it does not depend on the predecessor, so
//! trimming history below the floor leaves retained anchors verifiable.
//! Replay restores the logged anchor verbatim rather than re-deriving it.

const std = @import("std");
const lattice = @import("lattice");
const compat = @import("compat");

const Database = lattice.storage.database.Database;
const DatabaseConfig = lattice.storage.database.DatabaseConfig;
const changefeed = lattice.stream.changefeed;
const Anchor = changefeed.Anchor;

fn cleanup(path: []const u8) void {
    compat.fs.cwd().deleteFile(path) catch {};
    var buf: [256]u8 = undefined;
    for ([_][]const u8{ "-wal", "-journal" }) |suffix| {
        const p = std.fmt.bufPrint(&buf, "{s}{s}", .{ path, suffix }) catch return;
        compat.fs.cwd().deleteFile(p) catch {};
    }
}

fn open(path: []const u8, retention: ?changefeed.Retention) !*Database {
    return Database.open(std.testing.allocator, path, .{
        .create = true,
        .config = .{ .enable_fts = false, .auto_checkpoint = null, .changefeed_retention = retention },
    });
}

fn commitUnlabelled(db: *Database, count: usize) !void {
    var txn = try db.beginTransaction(.read_write);
    for (0..count) |_| _ = try db.createNode(&txn, &.{});
    try db.commitTransaction(&txn);
}

fn trees(db: *Database) lattice.stream.store.TreeSet {
    return .{
        .meta = &db.stream_meta_tree.?,
        .events = &db.stream_events_tree.?,
        .offsets = &db.stream_offsets_tree.?,
    };
}

fn expectAnchor(anchor: Anchor, first: u64, last: u64, count: u64) !void {
    try std.testing.expectEqual(first, anchor.first_sequence);
    try std.testing.expectEqual(last, anchor.last_sequence);
    try std.testing.expectEqual(count, anchor.event_count);
}

fn zeroDigest(anchor: Anchor) bool {
    return std.mem.allEqual(u8, &anchor.previous_digest, 0);
}

fn anchorStorageKey(buf: *[27]u8, last_sequence: u64) []const u8 {
    const prefix = "\x00changefeed.anchor.";
    @memcpy(buf[0..prefix.len], prefix);
    std.mem.writeInt(u64, buf[prefix.len..][0..8], last_sequence, .big);
    return buf;
}

test "lcf anchors cover complete transactions and survive snapshot and trim" {
    const allocator = std.testing.allocator;
    const path = "lcfz_anchor_chain.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try open(path, .keep_all);
    defer db.close();
    try db.enableChangeTransactions();
    try std.testing.expectError(error.TrackingUnavailable, db.readChangefeedAnchor(null));
    try db.enableChangefeedAnchors();
    try std.testing.expect((try db.readChangefeedAnchor(null)) == null);

    try commitUnlabelled(db, 3);
    const a1 = (try db.readChangefeedAnchor(null)).?;
    try expectAnchor(a1, 1, 3, 3);
    try std.testing.expect(zeroDigest(a1));

    try commitUnlabelled(db, 2);
    const a2 = (try db.readChangefeedAnchor(null)).?;
    try expectAnchor(a2, 4, 5, 2);
    try std.testing.expectEqualSlices(u8, &a1.digest, &a2.previous_digest);
    try std.testing.expect(!std.mem.eql(u8, &a1.digest, &a2.digest));

    var status = try db.changefeedAnchorStatus();
    try std.testing.expect(status.enabled and status.intact);
    try std.testing.expectEqualSlices(u8, &a2.digest, &status.latest.?.digest);

    // Closing and reopening moves the anchor through the durable meta tree.
    db.close();
    db = try open(path, .keep_all);
    const reopened = (try db.readChangefeedAnchor(null)).?;
    try std.testing.expectEqualSlices(u8, &a2.digest, &reopened.digest);

    // A snapshot keeps the same identity as the live prefix.
    const image = try db.serialize(allocator);
    defer allocator.free(image);
    var snap = try Database.deserialize(allocator, image, .{
        .config = .{ .enable_fts = false, .auto_checkpoint = null },
    });
    defer snap.close();
    const captured = (try snap.readChangefeedAnchor(null)).?;
    try std.testing.expectEqualSlices(u8, &a2.digest, &captured.digest);

    // Trim up to the start of the second transaction: the first transaction is
    // no longer wholly retained, so its anchor goes with it; the second still
    // covers every retained event and verifies on its own.
    _ = try changefeed.trimBelow(trees(snap), allocator, 4, std.math.maxInt(u64));
    try std.testing.expect((try snap.readChangefeedAnchor(3)) == null);
    const at5 = (try snap.readChangefeedAnchor(5)).?;
    try std.testing.expectEqualSlices(u8, &a2.digest, &at5.digest);
    status = try snap.changefeedAnchorStatus();
    try std.testing.expect(status.intact);

    // Trim inside the second transaction: its anchor goes, and the retained
    // tail at sequence 5 has no boundary, so the audit reports the unanchored
    // prefix rather than a broken chain link.
    _ = try changefeed.trimBelow(trees(snap), allocator, 5, std.math.maxInt(u64));
    try std.testing.expect((try snap.readChangefeedAnchor(5)) == null);
    status = try snap.changefeedAnchorStatus();
    try std.testing.expect(!status.intact);
    try std.testing.expectEqualStrings("no anchor", status.reason.?);

    // The next transaction starts a new chain link (the trimmed predecessor
    // is gone, so it links to the zero digest). The uncertified tail remains
    // uncertified: only a new trusted snapshot can reconcile it.
    try commitUnlabelled(snap, 2);
    const a3 = (try snap.readChangefeedAnchor(null)).?;
    try expectAnchor(a3, 6, 7, 2);
    try std.testing.expect(zeroDigest(a3));
    status = try snap.changefeedAnchorStatus();
    try std.testing.expect(!status.intact);
    try std.testing.expectEqualStrings("unanchored prefix", status.reason.?);
    try std.testing.expectEqualSlices(u8, &a3.digest, &status.latest.?.digest);
}

test "lcf a trim that cuts a transaction keeps later anchors verifiable" {
    const allocator = std.testing.allocator;
    const path = "lcfz_anchor_trim_cut.ltdb";
    cleanup(path);
    defer cleanup(path);

    var db = try open(path, .keep_all);
    defer db.close();
    try db.enableChangeTransactions();
    try db.enableChangefeedAnchors();
    // Four transactions: sequences 1, 2, 3-4, 5.
    try commitUnlabelled(db, 1);
    try commitUnlabelled(db, 1);
    try commitUnlabelled(db, 2);
    try commitUnlabelled(db, 1);
    const a4 = (try db.readChangefeedAnchor(4)).?;
    try expectAnchor(a4, 3, 4, 2);
    const a5 = (try db.readChangefeedAnchor(null)).?;
    try expectAnchor(a5, 5, 5, 1);

    // Cut inside the third transaction: its anchor goes, the retained tail at
    // sequence 4 is unanchored, and the fourth anchor keeps its digest — the
    // chain is truncated at the floor, not linked through a deleted anchor.
    _ = try changefeed.trimBelow(trees(db), allocator, 4, std.math.maxInt(u64));
    const at5 = (try db.readChangefeedAnchor(5)).?;
    try std.testing.expectEqualSlices(u8, &a5.digest, &at5.digest);
    var status = try db.changefeedAnchorStatus();
    try std.testing.expect(!status.intact);
    try std.testing.expectEqualStrings("unanchored prefix", status.reason.?);

    // Trimming up to the start of the fourth transaction certifies the
    // retained prefix again, with the fourth anchor verifiable on its own.
    _ = try changefeed.trimBelow(trees(db), allocator, 5, std.math.maxInt(u64));
    try std.testing.expect((try db.readChangefeedAnchor(4)) == null);
    const at5b = (try db.readChangefeedAnchor(5)).?;
    try std.testing.expectEqualSlices(u8, &a5.digest, &at5b.digest);
    status = try db.changefeedAnchorStatus();
    try std.testing.expect(status.intact);
    try std.testing.expectEqualSlices(u8, &a5.digest, &status.latest.?.digest);
}

test "lcf anchor enrollment refuses a prefix that begins inside a transaction" {
    const path = "lcfz_anchor_refuse.ltdb";
    cleanup(path);
    defer cleanup(path);
    var db = try open(path, .keep_all);
    defer db.close();
    try db.enableChangeTransactions();
    try commitUnlabelled(db, 1);
    try std.testing.expectError(error.HistoryGap, db.enableChangefeedAnchors());
    try std.testing.expectError(error.TrackingUnavailable, db.readChangefeedAnchor(null));
}

test "lcf anchor audit detects a tampered predecessor link" {
    const path = "lcfz_anchor_tamper.ltdb";
    cleanup(path);
    defer cleanup(path);
    var db = try open(path, .keep_all);
    defer db.close();
    try db.enableChangeTransactions();
    try db.enableChangefeedAnchors();
    try commitUnlabelled(db, 1);
    try commitUnlabelled(db, 1);
    const tip = (try db.readChangefeedAnchor(null)).?;

    var key_buf: [27]u8 = undefined;
    const key = anchorStorageKey(&key_buf, tip.last_sequence);
    const stored = (try trees(db).meta.get(key)).?;
    defer trees(db).meta.freeValue(stored);
    var anchor = try Anchor.decode(stored);
    anchor.previous_digest[0] ^= 0xff;
    var value: [changefeed.ANCHOR_BYTES]u8 = undefined;
    anchor.encode(&value);
    try trees(db).meta.put(key, &value);

    const status = try db.changefeedAnchorStatus();
    try std.testing.expect(!status.intact);
    try std.testing.expectEqualStrings("digest link", status.reason.?);
}

test "lcf anchor audit detects a dropped anchor as an unanchored prefix" {
    const path = "lcfz_anchor_dropped.ltdb";
    cleanup(path);
    defer cleanup(path);
    var db = try open(path, .keep_all);
    defer db.close();
    try db.enableChangeTransactions();
    try db.enableChangefeedAnchors();
    try commitUnlabelled(db, 1);
    try commitUnlabelled(db, 1);

    // Dropping the oldest anchor leaves its transaction's event behind with
    // no boundary, and the link from the next anchor skips over it.
    var key_buf: [27]u8 = undefined;
    try trees(db).meta.delete(anchorStorageKey(&key_buf, 1));
    try std.testing.expect((try db.readChangefeedAnchor(1)) == null);

    const status = try db.changefeedAnchorStatus();
    try std.testing.expect(!status.intact);
    try std.testing.expectEqualStrings("unanchored prefix", status.reason.?);
}

test "lcf anchor redo rejects a conflicting predecessor link" {
    const allocator = std.testing.allocator;
    const path = "lcfz_anchor_redo.ltdb";
    cleanup(path);
    defer cleanup(path);
    var db = try open(path, .keep_all);
    defer db.close();
    try db.enableChangeTransactions();
    try db.enableChangefeedAnchors();
    try commitUnlabelled(db, 1);
    const a1 = (try db.readChangefeedAnchor(null)).?;

    // A replayed anchor that claims the next boundary but disagrees with the
    // predecessor's digest must not be inserted.
    var forged = Anchor{
        .first_sequence = 2,
        .last_sequence = 2,
        .event_count = 1,
        .previous_digest = a1.digest,
        .digest = [_]u8{0xaa} ** 32,
    };
    forged.previous_digest[0] ^= 0xff;
    const forged_payload = try changefeed.encodeAnchorLogRecord(allocator, forged);
    defer allocator.free(forged_payload);
    try std.testing.expectError(
        error.AnchorMismatch,
        changefeed.redoAnchorLogRecord(trees(db), allocator, forged_payload),
    );

    // The genuine anchor replays, and replaying it again is idempotent.
    const genuine = Anchor{
        .first_sequence = 2,
        .last_sequence = 2,
        .event_count = 1,
        .previous_digest = a1.digest,
        .digest = [_]u8{0x11} ** 32,
    };
    const genuine_payload = try changefeed.encodeAnchorLogRecord(allocator, genuine);
    defer allocator.free(genuine_payload);
    try changefeed.redoAnchorLogRecord(trees(db), allocator, genuine_payload);
    try changefeed.redoAnchorLogRecord(trees(db), allocator, genuine_payload);
    const replayed = (try db.readChangefeedAnchor(2)).?;
    try expectAnchor(replayed, 2, 2, 1);
    try std.testing.expectEqualSlices(u8, &genuine.digest, &replayed.digest);
}
