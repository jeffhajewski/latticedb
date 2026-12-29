//! Behavioral & C API unit tests for Incremental Multi-Level Leiden Community
//! Hierarchy Materialization and Hybrid Global + Local GraphRAG (`retrieveContext`).

const std = @import("std");
const lattice = @import("lattice");

const Database = lattice.storage.database.Database;
const NodeId = lattice.core.types.NodeId;
const community_hierarchy = lattice.graph.community_hierarchy;
const temporal_memory = lattice.graph.temporal_memory;
const c_api = lattice.c_api;

fn buildTwoSubsystemGraph(db: *Database) !struct {
    auth_anchor: NodeId,
    payments_webhook: NodeId,
} {
    var txn = try db.beginTransaction(.read_write);
    errdefer db.abortTransaction(&txn) catch {};

    const lbl = [_][]const u8{"Service"};
    const a1_names = [_][]const u8{ "AuthService", "TokenValidator", "JwtSigner", "OAuthGateway", "MfaChallenge" };
    const a2_names = [_][]const u8{ "RedisSession", "SessionBlacklist", "RefreshTokenStore", "SessionReaper", "CookieCodec" };
    const b1_names = [_][]const u8{ "PaymentEngine", "StripeWebhook", "ChargeProcessor", "IdempotencyGuard", "CardVault" };
    const b2_names = [_][]const u8{ "InvoiceLedger", "TaxCalculator", "DunningScheduler", "PayoutReconciler", "AuditJournal" };

    var a1: [5]NodeId = undefined;
    var a2: [5]NodeId = undefined;
    var b1: [5]NodeId = undefined;
    var b2: [5]NodeId = undefined;

    for (a1_names, 0..) |name, i| {
        a1[i] = try db.createNode(&txn, &lbl);
        try db.setNodeProperty(&txn, a1[i], "name", .{ .string_val = name });
    }
    for (a2_names, 0..) |name, i| {
        a2[i] = try db.createNode(&txn, &lbl);
        try db.setNodeProperty(&txn, a2[i], "name", .{ .string_val = name });
    }
    for (b1_names, 0..) |name, i| {
        b1[i] = try db.createNode(&txn, &lbl);
        try db.setNodeProperty(&txn, b1[i], "name", .{ .string_val = name });
    }
    for (b2_names, 0..) |name, i| {
        b2[i] = try db.createNode(&txn, &lbl);
        try db.setNodeProperty(&txn, b2[i], "name", .{ .string_val = name });
    }

    for (0..5) |i| {
        for (i + 1..5) |j| {
            try db.createEdge(&txn, a1[i], a1[j], "CALLS");
            try db.createEdge(&txn, a2[i], a2[j], "STORES_IN");
            try db.createEdge(&txn, b1[i], b1[j], "CALLS");
            try db.createEdge(&txn, b2[i], b2[j], "RECORDS_IN");
        }
    }

    try db.createEdge(&txn, a1[0], a2[0], "DEPENDS_ON");
    try db.createEdge(&txn, a1[1], a2[1], "DEPENDS_ON");
    try db.createEdge(&txn, a1[3], a2[2], "DEPENDS_ON");

    try db.createEdge(&txn, b1[0], b2[0], "DEPENDS_ON");
    try db.createEdge(&txn, b1[2], b2[1], "DEPENDS_ON");
    try db.createEdge(&txn, b1[1], b2[4], "DEPENDS_ON");

    try db.createEdge(&txn, a1[3], b1[0], "NOTIFIES");

    try db.commitTransaction(&txn);
    return .{
        .auth_anchor = a1[0],
        .payments_webhook = b1[1],
    };
}

test "community_hierarchy_test: C API lattice_query_writes reports true for algo.hierarchy.refresh" {
    var c_db: ?*c_api.lattice_database = null;
    var open_opts = std.mem.zeroes(c_api.lattice_open_options);
    open_opts.create = true;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_open(":memory:", &open_opts, &c_db),
    );
    defer _ = c_api.lattice_close(c_db);

    var refresh_q: ?*c_api.lattice_query = null;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_query_prepare(c_db, "CALL algo.hierarchy.refresh()", &refresh_q),
    );
    defer _ = c_api.lattice_query_free(refresh_q);
    try std.testing.expect(c_api.lattice_query_writes(refresh_q));

    var dirty_q: ?*c_api.lattice_query = null;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_query_prepare(c_db, "CALL algo.hierarchy.dirty()", &dirty_q),
    );
    defer _ = c_api.lattice_query_free(dirty_q);
    try std.testing.expect(!c_api.lattice_query_writes(dirty_q));
}

test "community_hierarchy_test: end-to-end incremental refresh, partial cluster mutation, and provenance cascade" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    const anchors = try buildTwoSubsystemGraph(db);

    const s1 = try community_hierarchy.refreshHierarchy(allocator, db, .{ .levels = 2 });
    try std.testing.expectEqual(@as(u32, 6), s1.communities_created);

    const dirty1 = try community_hierarchy.getDirtyCommunities(allocator, db, null, null);
    defer community_hierarchy.freeDirtyCommunities(allocator, dirty1);
    try std.testing.expectEqual(@as(usize, 6), dirty1.len);

    for (dirty1) |d| {
        try community_hierarchy.setCommunitySummary(db, null, d.node_id, "Custom thematic summary");
    }

    const s2 = try community_hierarchy.refreshHierarchy(allocator, db, .{ .levels = 2 });
    try std.testing.expectEqual(@as(u32, 6), s2.communities_unchanged);

    // Mutate only Auth cluster
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};
        try db.setNodeProperty(&txn, anchors.auth_anchor, "role", .{ .string_val = "Primary OAuth2 Coordinator" });
        try db.commitTransaction(&txn);
    }

    const s3 = try community_hierarchy.refreshHierarchy(allocator, db, .{ .levels = 2 });
    try std.testing.expectEqual(@as(u32, 2), s3.communities_updated);
    try std.testing.expectEqual(@as(u32, 4), s3.communities_unchanged);

    // Provenance cascade invalidation
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};
        const f = try temporal_memory.forgetClosure(db, &txn, &.{anchors.payments_webhook}, .{
            .mode = .tombstone,
        });
        try db.commitTransaction(&txn);
        try std.testing.expectEqual(@as(u32, 2), f.derived_affected);
    }
}
