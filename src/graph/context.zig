//! Local GraphRAG Context Retrieval & Forward-Push Personalized PageRank (PPR).
//!
//! Implements sub-millisecond Andersen-Chung-Lang Forward-Push Personalized
//! PageRank over the live property graph (touching only the local neighborhood
//! of the seed set rather than scanning the entire database) and one-call
//! token-budgeted subgraph context assembly combining:
//!   - Explicit seed node IDs
//!   - BM25 + fuzzy full-text search across declared node FTS indexes
//!   - Two-tier HNSW vector similarity search (scoped `(Label, property)` or global)
//!   - Reciprocal Rank Fusion (RRF) seed weighting
//!   - Hub-penalized Forward-Push Local PPR expansion
//!   - Temporal validity filtering (`active_only` / point-in-time `as_of_ms`)
//!   - Induced connecting edge extraction and LLM-ready prompt rendering.

const std = @import("std");
const lattice = @import("lattice");
const Allocator = std.mem.Allocator;
const types = lattice.core.types;
const NodeId = types.NodeId;
const EdgeId = types.EdgeId;
const PropertyValue = types.PropertyValue;
const database_mod = lattice.storage.database;
const Database = database_mod.Database;
const DatabaseError = database_mod.DatabaseError;
const Transaction = lattice.transaction.manager.Transaction;
const fts_catalog_mod = lattice.fts.catalog;
const hash_embed_mod = lattice.vector.hash_embed;
const model_registry_mod = lattice.vector.model_registry;
const hnsw_mod = lattice.vector.hnsw;
const symbols_mod = lattice.graph.symbols;

pub const PprSeed = struct {
    node_id: NodeId,
    weight: f64 = 1.0,
};

pub const PprOptions = struct {
    /// Random-walk continuation factor in (0.0, 1.0). Teleport alpha = 1.0 - damping.
    damping: f64 = 0.85,
    /// Residual push threshold; smaller explores further at the cost of more pushes.
    epsilon: f64 = 1e-4,
    /// Maximum hop distance from any seed node (0 = unbounded by hop count).
    max_hops: u16 = 3,
    /// Maximum ranked nodes returned.
    max_results: u32 = 50,
    /// Hard cap on local push operations for deterministic latency on dense graphs.
    max_pushes: u32 = 50_000,
    /// Down-weight high-degree generic hub nodes by 1 / ln(e + degree(v)).
    penalize_hubs: bool = false,
    /// Exclude nodes where `valid_to` is set (non-null).
    active_only: bool = false,
    /// Point-in-time temporal filter: require `valid_from <= as_of_ms < valid_to`.
    as_of_ms: ?i64 = null,
    /// Optional pre-filter restricting which nodes PPR may seed or traverse.
    filter: ?hnsw_mod.Filter = null,
};

pub const PprNode = struct {
    node_id: NodeId,
    score: f64,
    hop: u16,
    is_seed: bool,
};

pub const ContextOptions = struct {
    query_text: ?[]const u8 = null,
    fts_label: ?[]const u8 = null,
    fts_property: ?[]const u8 = null,
    query_vector: ?[]const f32 = null,
    vector_label: ?[]const u8 = null,
    vector_property: ?[]const u8 = null,
    use_hash_embed: bool = false,
    use_local_embed: bool = false,
    embed_model: ?[]const u8 = null,
    use_local_rerank: bool = false,
    rerank_model: ?[]const u8 = null,
    rerank_property: ?[]const u8 = null,
    seed_node_ids: []const NodeId = &.{},
    damping: f64 = 0.85,
    epsilon: f64 = 1e-4,
    max_hops: u16 = 2,
    max_nodes: u32 = 25,
    max_tokens: u32 = 2000,
    penalize_hubs: bool = true,
    active_only: bool = false,
    as_of_ms: ?i64 = null,
    /// Ebbinghaus half-life in milliseconds (0 = disabled). Multiplies PPR score
    /// by 2^(-max(0, ref_ms - node_ts_ms) / recency_half_life_ms).
    recency_half_life_ms: u64 = 0,
    /// Reference epoch timestamp in ms for recency decay (defaults to `as_of_ms` or `now`).
    reference_time_ms: ?i64 = null,
    /// Optional timestamp property name; falls back to `updated_at`, `valid_from`, `created_at`, `timestamp`.
    recency_property: ?[]const u8 = null,
    /// Optional numeric property (`int` or `float`) for importance weighting.
    importance_property: ?[]const u8 = null,
    /// Multiplier weight applied as `max(0.0, 1.0 + importance_weight * max(0.0, prop_value))`.
    importance_weight: f64 = 0.0,
    /// Optional numeric temporal interval start in epoch ms (`-inf` when null).
    window_start_ms: ?i64 = null,
    /// Optional numeric temporal interval end in epoch ms (`+inf` when null).
    window_end_ms: ?i64 = null,
    /// Strictly restrict candidate seeds and PPR walk to nodes overlapping `[window_start_ms, window_end_ms]`.
    window_strict: bool = false,
    /// Optional node property name for pre-filtered multi-tenant / scoped retrieval.
    filter_property: ?[]const u8 = null,
    /// Required property value when `filter_property` is set.
    filter_value: ?PropertyValue = null,
    /// Blend Global `:Community` hierarchy summaries with Local PPR subgraph context.
    include_communities: bool = true,
    /// Maximum `:Community` summaries included in `=== Global Community Themes ===`.
    global_community_limit: u32 = 3,
};

pub const ContextResult = struct {
    allocator: Allocator,
    nodes: []PprNode,
    edges: []Database.EdgeInfo,
    rendered_text: []u8,
    json: []u8,
    estimated_tokens: u32,
    truncated: bool,

    pub fn deinit(self: *ContextResult) void {
        self.allocator.free(self.nodes);
        for (self.edges) |e| {
            self.allocator.free(e.edge_type);
        }
        self.allocator.free(self.edges);
        self.allocator.free(self.rendered_text);
        self.allocator.free(self.json);
        self.* = undefined;
    }
};

const JsonBuf = struct {
    list: std.ArrayList(u8) = .empty,
    allocator: Allocator,

    fn init(allocator: Allocator) JsonBuf {
        return .{ .allocator = allocator };
    }

    fn deinit(self: *JsonBuf) void {
        self.list.deinit(self.allocator);
    }

    fn writeByte(self: *JsonBuf, b: u8) !void {
        try self.list.append(self.allocator, b);
    }

    fn writeAll(self: *JsonBuf, bytes: []const u8) !void {
        try self.list.appendSlice(self.allocator, bytes);
    }

    fn print(self: *JsonBuf, comptime fmt: []const u8, args: anytype) !void {
        var stack_buf: [256]u8 = undefined;
        if (std.fmt.bufPrint(&stack_buf, fmt, args)) |s| {
            try self.list.appendSlice(self.allocator, s);
        } else |_| {
            const s = try std.fmt.allocPrint(self.allocator, fmt, args);
            defer self.allocator.free(s);
            try self.list.appendSlice(self.allocator, s);
        }
    }

    fn toOwnedSlice(self: *JsonBuf) ![]u8 {
        return self.list.toOwnedSlice(self.allocator);
    }
};

fn writeJsonString(w: *JsonBuf, s: []const u8) !void {
    try w.writeByte('"');
    for (s) |c| {
        switch (c) {
            '"' => try w.writeAll("\\\""),
            '\\' => try w.writeAll("\\\\"),
            '\x08' => try w.writeAll("\\b"),
            '\x0c' => try w.writeAll("\\f"),
            '\n' => try w.writeAll("\\n"),
            '\r' => try w.writeAll("\\r"),
            '\t' => try w.writeAll("\\t"),
            else => {
                if (c < 0x20) {
                    try w.print("\\u00{x:0>2}", .{c});
                } else {
                    try w.writeByte(c);
                }
            },
        }
    }
    try w.writeByte('"');
}

fn writePropertyValueJson(w: *JsonBuf, val: PropertyValue) !void {
    switch (val) {
        .null_val => try w.writeAll("null"),
        .bool_val => |b| try w.writeAll(if (b) "true" else "false"),
        .int_val => |i| try w.print("{d}", .{i}),
        .float_val => |f| {
            if (std.math.isFinite(f)) {
                try w.print("{d}", .{f});
            } else {
                try w.writeAll("null");
            }
        },
        .string_val => |s| try writeJsonString(w, s),
        .bytes_val => |b| try w.print("{{\"_type\":\"bytes\",\"length\":{d}}}", .{b.len}),
        .vector_val => |v| try w.print("{{\"_type\":\"vector\",\"dimensions\":{d}}}", .{v.len}),
        .list_val => |items| {
            try w.writeByte('[');
            for (items, 0..) |item, i| {
                if (i > 0) try w.writeByte(',');
                try writePropertyValueJson(w, item);
            }
            try w.writeByte(']');
        },
        .map_val => |entries| {
            try w.writeByte('{');
            for (entries, 0..) |entry, i| {
                if (i > 0) try w.writeByte(',');
                try writeJsonString(w, entry.key);
                try w.writeByte(':');
                try writePropertyValueJson(w, entry.value);
            }
            try w.writeByte('}');
        },
        .span_val => |sp| try w.print(
            "{{\"_type\":\"span\",\"blob_id\":{d},\"offset\":{d},\"length\":{d}}}",
            .{ sp.blob_id, sp.offset, sp.length },
        ),
    }
}

fn writePropertyPromptSummary(
    db: *Database,
    txn: ?*Transaction,
    w: *JsonBuf,
    val: PropertyValue,
    span_preview_cap: usize,
) !void {
    switch (val) {
        .null_val => try w.writeAll("null"),
        .bool_val => |b| try w.writeAll(if (b) "true" else "false"),
        .int_val => |i| try w.print("{d}", .{i}),
        .float_val => |f| try w.print("{d:.4}", .{f}),
        .string_val => |s| try w.writeAll(s),
        .bytes_val => |b| try w.print("<{d} bytes>", .{b.len}),
        .vector_val => |v| try w.print("<{d}d vector>", .{v.len}),
        .list_val => |items| {
            try w.writeByte('[');
            for (items, 0..) |item, i| {
                if (i > 0) try w.writeAll(", ");
                try writePropertyPromptSummary(db, txn, w, item, span_preview_cap);
            }
            try w.writeByte(']');
        },
        .map_val => |entries| {
            try w.writeByte('{');
            for (entries, 0..) |entry, i| {
                if (i > 0) try w.writeAll(", ");
                try w.writeAll(entry.key);
                try w.writeAll(": ");
                try writePropertyPromptSummary(db, txn, w, entry.value, span_preview_cap);
            }
            try w.writeByte('}');
        },
        .span_val => |sp| {
            if (sp.length == 0) return;
            const cap: usize = @min(@as(usize, sp.length), @max(@as(usize, 64), span_preview_cap));
            const buf = try w.allocator.alloc(u8, cap);
            defer w.allocator.free(buf);
            if (db.readSpanRangeChecked(txn, sp, 0, buf)) |res| {
                if (res.is_text) {
                    var slice = buf[0..res.bytes_read];
                    if (res.bytes_read < sp.length) {
                        var cut = slice.len;
                        while (cut > 0 and !std.unicode.utf8ValidateSlice(slice[0..cut])) : (cut -= 1) {}
                        try w.writeAll(slice[0..cut]);
                        try w.writeAll("...");
                    } else {
                        try w.writeAll(slice);
                    }
                    return;
                }
            } else |_| {}
            try w.print("<span:{d} bytes>", .{sp.length});
        },
    }
}

pub const WindowOverlapStatus = enum {
    overlaps,
    outside,
    timeless,
};

pub const WindowOverlapCheck = struct {
    status: WindowOverlapStatus,
    anchor_ms: f64,
};

pub fn nodeIsTombstonedInTxn(
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    deleted_sym_opt: ?symbols_mod.SymbolId,
) bool {
    const sym = deleted_sym_opt orelse return false;
    var stack_buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&stack_buf);
    if (db.getNodePropertyByKeyInTxn(txn, node_id, sym, fba.allocator(), null)) |val_opt| {
        if (val_opt) |val| {
            return val == .bool_val and val.bool_val;
        }
    } else |_| {}
    return false;
}

/// Checks numeric interval overlap of `node_id` against `[window_start_ms, window_end_ms]`
/// (`-inf` when `window_start_ms == null`, `+inf` when `window_end_ms == null`):
///   - If the node carries `valid_from` or `valid_to`, tests whether `[valid_from, valid_to)`
///     overlaps `[window_start_ms, window_end_ms]`.
///   - Otherwise checks whether its timestamp property (`recency_property`, `created_at`,
///     `updated_at`, `timestamp`) lies in `[window_start_ms, window_end_ms]`.
pub fn nodeWindowOverlapStatusInTxn(
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    window_start_ms: ?i64,
    window_end_ms: ?i64,
    recency_property: ?[]const u8,
) WindowOverlapCheck {
    const vf_opt = readNodeNumericPropertyInTxn(db, txn, node_id, "valid_from");
    const vt_opt = readNodeNumericPropertyInTxn(db, txn, node_id, "valid_to");

    if (vf_opt != null or vt_opt != null) {
        const anchor: f64 = if (vf_opt != null and vt_opt != null)
            0.5 * (vf_opt.? + vt_opt.?)
        else if (vf_opt) |vf|
            vf
        else
            vt_opt.?;

        if (window_end_ms) |end_ms| {
            if (vf_opt) |vf| {
                if (vf > @as(f64, @floatFromInt(end_ms))) {
                    return .{ .status = .outside, .anchor_ms = anchor };
                }
            }
        }
        if (window_start_ms) |start_ms| {
            if (vt_opt) |vt| {
                if (vt <= @as(f64, @floatFromInt(start_ms))) {
                    return .{ .status = .outside, .anchor_ms = anchor };
                }
            }
        }
        return .{ .status = .overlaps, .anchor_ms = anchor };
    }

    var ts_opt: ?f64 = null;
    if (recency_property) |rp| {
        if (rp.len > 0) {
            ts_opt = readNodeNumericPropertyInTxn(db, txn, node_id, rp);
        }
    }
    if (ts_opt == null) {
        const fallbacks = [_][]const u8{ "created_at", "updated_at", "timestamp" };
        for (fallbacks) |k| {
            if (readNodeNumericPropertyInTxn(db, txn, node_id, k)) |ts| {
                ts_opt = ts;
                break;
            }
        }
    }

    if (ts_opt) |ts| {
        if (window_start_ms) |start_ms| {
            if (ts < @as(f64, @floatFromInt(start_ms))) {
                return .{ .status = .outside, .anchor_ms = ts };
            }
        }
        if (window_end_ms) |end_ms| {
            if (ts > @as(f64, @floatFromInt(end_ms))) {
                return .{ .status = .outside, .anchor_ms = ts };
            }
        }
        return .{ .status = .overlaps, .anchor_ms = ts };
    }

    return .{ .status = .timeless, .anchor_ms = 0.0 };
}

pub fn nodePassesTemporalFilterInTxn(
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    active_only: bool,
    as_of_opt: ?i64,
) bool {
    if (as_of_opt) |as_of_ms| {
        const vf_opt = db.getNodePropertyInTxn(txn, node_id, "valid_from") catch null;
        defer if (vf_opt) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        if (vf_opt) |vf| {
            if (vf == .int_val and vf.int_val > as_of_ms) return false;
        }
        const vt_opt = db.getNodePropertyInTxn(txn, node_id, "valid_to") catch null;
        defer if (vt_opt) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        if (vt_opt) |vt| {
            if (vt == .int_val and vt.int_val <= as_of_ms) return false;
        }
        return true;
    }

    if (active_only) {
        const vt_opt = db.getNodePropertyInTxn(txn, node_id, "valid_to") catch null;
        defer if (vt_opt) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        if (vt_opt) |vt| {
            if (vt != .null_val) return false;
        }
    }
    return true;
}

pub fn readNodeNumericPropertyInTxn(
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    key: []const u8,
) ?f64 {
    if (key.len == 0) return null;
    const val_opt = db.getNodePropertyInTxn(txn, node_id, key) catch return null;
    defer if (val_opt) |v| {
        var owned = v;
        owned.deinit(db.allocator);
    };
    const val = val_opt orelse return null;
    return switch (val) {
        .int_val => |i| @floatFromInt(i),
        .float_val => |f| if (std.math.isFinite(f)) f else null,
        else => null,
    };
}

pub fn readNodeTimestampMsInTxn(
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    preferred_key: ?[]const u8,
) ?f64 {
    if (preferred_key) |pk| {
        if (pk.len > 0) {
            if (readNodeNumericPropertyInTxn(db, txn, node_id, pk)) |ts| return ts;
        }
    }
    const fallbacks = [_][]const u8{ "updated_at", "valid_from", "created_at", "timestamp" };
    for (fallbacks) |k| {
        if (readNodeNumericPropertyInTxn(db, txn, node_id, k)) |ts| return ts;
    }
    return null;
}

pub fn extractNodeRerankTextInTxn(
    arena_alloc: Allocator,
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    preferred_prop: ?[]const u8,
) ?[]const u8 {
    if (preferred_prop) |pp| {
        if (pp.len > 0) {
            if (db.getNodePropertyInTxn(txn, node_id, pp) catch null) |val| {
                var owned = val;
                defer owned.deinit(db.allocator);
                if (val == .string_val and val.string_val.len > 0) {
                    const cap = @min(val.string_val.len, 1024);
                    return arena_alloc.dupe(u8, val.string_val[0..cap]) catch null;
                } else if (val == .span_val and val.span_val.length > 0) {
                    const cap: u32 = @intCast(@min(@as(usize, val.span_val.length), 1024));
                    const slice = arena_alloc.alloc(u8, cap) catch return null;
                    if (db.readSpanRangeChecked(txn, val.span_val, 0, slice)) |res| {
                        if (res.is_text and res.bytes_read > 0) return slice[0..res.bytes_read];
                    } else |_| {}
                }
            }
        }
    }

    const props = db.getNodePropertiesInTxn(txn, node_id) catch return null;
    defer db.freePropertyEntries(props);

    var buf = std.ArrayListUnmanaged(u8).empty;
    const appendPropText = struct {
        fn add(
            alloc: Allocator,
            database: *Database,
            tx: ?*Transaction,
            out: *std.ArrayListUnmanaged(u8),
            sep: []const u8,
            v: PropertyValue,
        ) bool {
            const rem = 1024 -| out.items.len;
            if (rem == 0) return true;
            switch (v) {
                .string_val => |s| {
                    if (s.len == 0) return true;
                    if (out.items.len > 0) out.appendSlice(alloc, sep) catch return false;
                    const rem2 = 1024 -| out.items.len;
                    if (rem2 == 0) return true;
                    out.appendSlice(alloc, s[0..@min(s.len, rem2)]) catch return false;
                },
                .span_val => |sp| {
                    if (sp.length == 0) return true;
                    const cap: usize = @min(@as(usize, sp.length), rem);
                    const tmp = alloc.alloc(u8, cap) catch return false;
                    if (database.readSpanRangeChecked(tx, sp, 0, tmp)) |res| {
                        if (res.is_text and res.bytes_read > 0) {
                            if (out.items.len > 0) out.appendSlice(alloc, sep) catch return false;
                            const rem2 = 1024 -| out.items.len;
                            var cut = @min(res.bytes_read, rem2);
                            while (cut > 0 and !std.unicode.utf8ValidateSlice(tmp[0..cut])) : (cut -= 1) {}
                            if (cut > 0) out.appendSlice(alloc, tmp[0..cut]) catch return false;
                        }
                    } else |_| {}
                },
                else => {},
            }
            return true;
        }
    }.add;

    const priority_keys = [_][]const u8{ "title", "name", "text", "body", "content", "summary", "description" };
    for (priority_keys) |pk| {
        for (props) |p| {
            if ((p.value == .string_val or p.value == .span_val) and std.ascii.eqlIgnoreCase(p.key, pk)) {
                if (!appendPropText(arena_alloc, db, txn, &buf, " — ", p.value)) return null;
            }
        }
    }
    if (buf.items.len == 0) {
        for (props) |p| {
            if (p.value == .string_val or p.value == .span_val) {
                if (!appendPropText(arena_alloc, db, txn, &buf, "; ", p.value)) return null;
            }
        }
    }
    if (buf.items.len == 0) return null;
    return buf.items;
}

/// Forward-Push Local Personalized PageRank (Andersen-Chung-Lang).
pub fn personalizedPageRankInTxn(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    seeds: []const PprSeed,
    options: PprOptions,
) DatabaseError![]PprNode {
    const start_ns = @import("compat").nanoTimestamp();
    if (!std.math.isFinite(options.damping) or options.damping <= 0.0 or options.damping >= 1.0) {
        return DatabaseError.InvalidArgument;
    }
    if (!std.math.isFinite(options.epsilon) or options.epsilon <= 0.0) {
        return DatabaseError.InvalidArgument;
    }
    if (options.max_results == 0 or seeds.len == 0) {
        const empty_out = allocator.alloc(PprNode, 0) catch return DatabaseError.OutOfMemory;
        db.metrics.recordPpr(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));
        return empty_out;
    }

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const deleted_sym: ?symbols_mod.SymbolId = db.symbol_table.lookup("deleted") catch null;

    var seed_set = std.AutoHashMap(NodeId, f64).init(a);
    var total_weight: f64 = 0.0;
    for (seeds) |s| {
        if (!std.math.isFinite(s.weight) or s.weight <= 0.0) continue;
        if (!(try db.nodeVisibleInTxn(txn, s.node_id))) continue;
        if (nodeIsTombstonedInTxn(db, txn, s.node_id, deleted_sym)) continue;
        if (!nodePassesTemporalFilterInTxn(db, txn, s.node_id, options.active_only, options.as_of_ms)) continue;
        if (options.filter) |f| {
            if (!f.allows(s.node_id)) continue;
        }
        const gop = seed_set.getOrPut(s.node_id) catch return DatabaseError.OutOfMemory;
        if (gop.found_existing) {
            gop.value_ptr.* += s.weight;
        } else {
            gop.value_ptr.* = s.weight;
        }
        total_weight += s.weight;
    }

    if (seed_set.count() == 0 or total_weight <= 0.0) {
        const empty_out = allocator.alloc(PprNode, 0) catch return DatabaseError.OutOfMemory;
        db.metrics.recordPpr(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));
        return empty_out;
    }

    const alpha: f64 = 1.0 - options.damping;
    const max_pushes: usize = if (options.max_pushes == 0) 50_000 else options.max_pushes;

    var estimate = std.AutoHashMap(NodeId, f64).init(a);
    var residual = std.AutoHashMap(NodeId, f64).init(a);
    var hop_map = std.AutoHashMap(NodeId, u16).init(a);
    var in_queue = std.AutoHashMap(NodeId, bool).init(a);
    var adj_cache = std.AutoHashMap(NodeId, []NodeId).init(a);

    var queue: std.ArrayList(NodeId) = .empty;
    var q_head: usize = 0;

    var sit = seed_set.iterator();
    while (sit.next()) |kv| {
        const nid = kv.key_ptr.*;
        const norm_w = kv.value_ptr.* / total_weight;
        residual.put(nid, norm_w) catch return DatabaseError.OutOfMemory;
        hop_map.put(nid, 0) catch return DatabaseError.OutOfMemory;
        in_queue.put(nid, true) catch return DatabaseError.OutOfMemory;
        queue.append(a, nid) catch return DatabaseError.OutOfMemory;
    }

    const getNeighbors = struct {
        fn load(
            arena_alloc: Allocator,
            database: *Database,
            tx: ?*Transaction,
            cache: *std.AutoHashMap(NodeId, []NodeId),
            nid: NodeId,
            active_filter: bool,
            as_of: ?i64,
            del_sym: ?symbols_mod.SymbolId,
            node_filter: ?hnsw_mod.Filter,
        ) DatabaseError![]NodeId {
            if (cache.get(nid)) |cached| return cached;

            const out_refs = try database.getOutgoingEdgeRefsInTxn(tx, nid);
            defer database.allocator.free(out_refs);
            const in_refs = try database.getIncomingEdgeRefsInTxn(tx, nid);
            defer database.allocator.free(in_refs);

            var uniq = std.AutoHashMap(NodeId, void).init(arena_alloc);
            for (out_refs) |r| {
                if (r.target == nid) continue;
                if (nodeIsTombstonedInTxn(database, tx, r.target, del_sym)) continue;
                if ((active_filter or as_of != null) and
                    !nodePassesTemporalFilterInTxn(database, tx, r.target, active_filter, as_of))
                {
                    continue;
                }
                if (node_filter) |f| {
                    if (!f.allows(r.target)) continue;
                }
                uniq.put(r.target, {}) catch return DatabaseError.OutOfMemory;
            }
            for (in_refs) |r| {
                if (r.source == nid) continue;
                if (nodeIsTombstonedInTxn(database, tx, r.source, del_sym)) continue;
                if ((active_filter or as_of != null) and
                    !nodePassesTemporalFilterInTxn(database, tx, r.source, active_filter, as_of))
                {
                    continue;
                }
                if (node_filter) |f| {
                    if (!f.allows(r.source)) continue;
                }
                uniq.put(r.source, {}) catch return DatabaseError.OutOfMemory;
            }

            const slice = arena_alloc.alloc(NodeId, uniq.count()) catch return DatabaseError.OutOfMemory;
            var uit = uniq.keyIterator();
            var idx: usize = 0;
            while (uit.next()) |k| : (idx += 1) {
                slice[idx] = k.*;
            }
            cache.put(nid, slice) catch return DatabaseError.OutOfMemory;
            return slice;
        }
    }.load;

    var pushes: usize = 0;
    while (q_head < queue.items.len and pushes < max_pushes) {
        const u = queue.items[q_head];
        q_head += 1;
        in_queue.put(u, false) catch return DatabaseError.OutOfMemory;

        const r_u = residual.get(u) orelse 0.0;
        if (r_u <= 0.0) continue;
        residual.put(u, 0.0) catch return DatabaseError.OutOfMemory;

        const est_gop = estimate.getOrPut(u) catch return DatabaseError.OutOfMemory;
        if (est_gop.found_existing) {
            est_gop.value_ptr.* += alpha * r_u;
        } else {
            est_gop.value_ptr.* = alpha * r_u;
        }

        const u_hop = hop_map.get(u) orelse 0;
        if (options.max_hops > 0 and u_hop >= options.max_hops) {
            // Stop random-walk expansion beyond the hop horizon without inflating frontier nodes.
            continue;
        }

        const neighbors = try getNeighbors(a, db, txn, &adj_cache, u, options.active_only, options.as_of_ms, deleted_sym, options.filter);
        pushes += 1;
        if (neighbors.len == 0) {
            // Dangling node absorbs remaining walk mass.
            est_gop.value_ptr.* += (1.0 - alpha) * r_u;
            continue;
        }

        // Lazy random walk step: half of remaining mass stays, half moves uniformly to neighbors.
        const mass = (1.0 - alpha) * r_u;
        const stay_mass = 0.25 * mass;
        const move_each = (0.75 * mass) / @as(f64, @floatFromInt(neighbors.len));

        const self_r = (residual.get(u) orelse 0.0) + stay_mass;
        residual.put(u, self_r) catch return DatabaseError.OutOfMemory;
        const u_thresh = options.epsilon * @max(1.0, @sqrt(@as(f64, @floatFromInt(neighbors.len))));
        if (self_r >= u_thresh) {
            in_queue.put(u, true) catch return DatabaseError.OutOfMemory;
            queue.append(a, u) catch return DatabaseError.OutOfMemory;
        }

        const next_hop: u16 = u_hop +| 1;
        for (neighbors) |v| {
            if (!hop_map.contains(v)) {
                hop_map.put(v, next_hop) catch return DatabaseError.OutOfMemory;
            } else if (next_hop < hop_map.get(v).?) {
                hop_map.put(v, next_hop) catch return DatabaseError.OutOfMemory;
            }

            const new_rv = (residual.get(v) orelse 0.0) + move_each;
            residual.put(v, new_rv) catch return DatabaseError.OutOfMemory;

            if (!(in_queue.get(v) orelse false)) {
                // Use cached neighbor count if known, else 1.0 until popped.
                const deg_est: f64 = if (adj_cache.get(v)) |vn| @floatFromInt(@max(@as(usize, 1), vn.len)) else 1.0;
                if (new_rv >= options.epsilon * @sqrt(deg_est)) {
                    in_queue.put(v, true) catch return DatabaseError.OutOfMemory;
                    queue.append(a, v) catch return DatabaseError.OutOfMemory;
                }
            }
        }
    }

    // Fold any unpushed residual mass into final estimates.
    var rit = residual.iterator();
    while (rit.next()) |kv| {
        const rem = kv.value_ptr.*;
        if (rem <= 0.0) continue;
        const egop = estimate.getOrPut(kv.key_ptr.*) catch return DatabaseError.OutOfMemory;
        if (egop.found_existing) {
            egop.value_ptr.* += alpha * rem;
        } else {
            egop.value_ptr.* = alpha * rem;
        }
    }

    var candidates: std.ArrayList(PprNode) = .empty;
    var eit = estimate.iterator();
    while (eit.next()) |kv| {
        const nid = kv.key_ptr.*;
        var score = kv.value_ptr.*;
        if (score <= 0.0) continue;
        const is_seed = seed_set.contains(nid);
        if (options.penalize_hubs and !is_seed) {
            const neighbors = try getNeighbors(a, db, txn, &adj_cache, nid, options.active_only, options.as_of_ms, deleted_sym, options.filter);
            const deg_f: f64 = @floatFromInt(neighbors.len);
            score = score / @log(std.math.e + deg_f);
        }
        candidates.append(a, .{
            .node_id = nid,
            .score = score,
            .hop = hop_map.get(nid) orelse 0,
            .is_seed = is_seed,
        }) catch return DatabaseError.OutOfMemory;
    }

    std.mem.sort(PprNode, candidates.items, {}, struct {
        fn desc(_: void, lhs: PprNode, rhs: PprNode) bool {
            if (lhs.score != rhs.score) return lhs.score > rhs.score;
            if (lhs.hop != rhs.hop) return lhs.hop < rhs.hop;
            return lhs.node_id < rhs.node_id;
        }
    }.desc);

    const take = @min(candidates.items.len, @as(usize, options.max_results));
    const out = allocator.alloc(PprNode, take) catch return DatabaseError.OutOfMemory;
    @memcpy(out, candidates.items[0..take]);
    db.metrics.recordPpr(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));
    return out;
}

const GlobalCommunityCand = struct {
    node_id: NodeId,
    community_key: []const u8,
    level: i64,
    member_count: i64,
    chosen_summary: []const u8,
    searchable_text: []const u8,
    score: f64 = 0.0,
};

fn isStopwordToken(tok: []const u8) bool {
    const stops = [_][]const u8{
        "is",   "in",    "of",    "to",   "on",   "at",   "by",   "or",
        "an",   "as",    "be",    "it",   "we",   "do",   "if",   "so",
        "the",  "and",   "for",   "are",  "was",  "were", "what", "how",
        "why",  "who",   "with",  "from", "that", "this", "into", "which",
        "when", "where", "about", "can",  "all",  "main",
    };
    for (stops) |sw| {
        if (std.mem.eql(u8, tok, sw)) return true;
    }
    return false;
}

fn tokenizeLowerAlnum(arena: Allocator, text: []const u8, filter_stops: bool) DatabaseError![][]const u8 {
    var tokens: std.ArrayListUnmanaged([]const u8) = .empty;
    var cur: std.ArrayListUnmanaged(u8) = .empty;

    for (text) |ch| {
        if (std.ascii.isAlphanumeric(ch) or ch == '_') {
            cur.append(arena, std.ascii.toLower(ch)) catch return DatabaseError.OutOfMemory;
        } else if (cur.items.len > 0) {
            if (cur.items.len >= 2 and (!filter_stops or !isStopwordToken(cur.items))) {
                const duped = arena.dupe(u8, cur.items) catch return DatabaseError.OutOfMemory;
                tokens.append(arena, duped) catch return DatabaseError.OutOfMemory;
            }
            cur.clearRetainingCapacity();
        }
    }
    if (cur.items.len >= 2 and (!filter_stops or !isStopwordToken(cur.items))) {
        const duped = arena.dupe(u8, cur.items) catch return DatabaseError.OutOfMemory;
        tokens.append(arena, duped) catch return DatabaseError.OutOfMemory;
    }
    return tokens.items;
}

fn scoreCommunitiesLexicalBm25(
    arena: Allocator,
    query_text: []const u8,
    cands: []GlobalCommunityCand,
) DatabaseError!void {
    if (cands.len == 0 or query_text.len == 0) return;

    var q_tokens = try tokenizeLowerAlnum(arena, query_text, true);
    if (q_tokens.len == 0) {
        q_tokens = try tokenizeLowerAlnum(arena, query_text, false);
    }
    if (q_tokens.len == 0) return;

    // Deduplicate query tokens
    var uniq_q: std.ArrayListUnmanaged([]const u8) = .empty;
    outer_q: for (q_tokens) |qt| {
        for (uniq_q.items) |existing| {
            if (std.mem.eql(u8, existing, qt)) continue :outer_q;
        }
        uniq_q.append(arena, qt) catch return DatabaseError.OutOfMemory;
    }

    const num_docs = cands.len;
    const num_q = uniq_q.items.len;

    const doc_lens = arena.alloc(f64, num_docs) catch return DatabaseError.OutOfMemory;
    const tf_matrix = arena.alloc(u32, num_docs * num_q) catch return DatabaseError.OutOfMemory;
    @memset(tf_matrix, 0);
    const df = arena.alloc(u32, num_q) catch return DatabaseError.OutOfMemory;
    @memset(df, 0);

    var total_dl: f64 = 0.0;
    for (cands, 0..) |cand, d_idx| {
        const d_toks = try tokenizeLowerAlnum(arena, cand.searchable_text, false);
        doc_lens[d_idx] = @floatFromInt(@max(@as(usize, 1), d_toks.len));
        total_dl += doc_lens[d_idx];

        for (uniq_q.items, 0..) |qt, q_idx| {
            var count: u32 = 0;
            for (d_toks) |dt| {
                if (std.mem.eql(u8, dt, qt) or (qt.len >= 4 and std.mem.startsWith(u8, dt, qt))) {
                    count += 1;
                }
            }
            if (count > 0) {
                tf_matrix[d_idx * num_q + q_idx] = count;
                df[q_idx] += 1;
            }
        }
    }

    const avg_dl = @max(1.0, total_dl / @as(f64, @floatFromInt(num_docs)));
    const n_f: f64 = @floatFromInt(num_docs);
    const k1: f64 = 1.2;
    const b: f64 = 0.75;

    const LexHit = struct {
        idx: usize,
        bm25: f64,
    };
    var hits: std.ArrayListUnmanaged(LexHit) = .empty;

    for (0..num_docs) |d_idx| {
        var bm25: f64 = 0.0;
        const dl = doc_lens[d_idx];
        for (0..num_q) |q_idx| {
            const tf_u = tf_matrix[d_idx * num_q + q_idx];
            if (tf_u == 0) continue;
            const tf: f64 = @floatFromInt(tf_u);
            const df_f: f64 = @floatFromInt(df[q_idx]);
            const idf = @log(1.0 + (@max(0.0, n_f - df_f) + 0.5) / (df_f + 0.5));
            const numer = tf * (k1 + 1.0);
            const denom = tf + k1 * (1.0 - b + b * (dl / avg_dl));
            bm25 += idf * (numer / denom);
        }
        if (bm25 > 0.0) {
            hits.append(arena, .{ .idx = d_idx, .bm25 = bm25 }) catch return DatabaseError.OutOfMemory;
        }
    }

    std.mem.sort(LexHit, hits.items, cands, struct {
        fn desc(cs: []const GlobalCommunityCand, lhs: LexHit, rhs: LexHit) bool {
            if (lhs.bm25 != rhs.bm25) return lhs.bm25 > rhs.bm25;
            return cs[lhs.idx].node_id < cs[rhs.idx].node_id;
        }
    }.desc);

    for (hits.items, 0..) |h, rank| {
        cands[h.idx].score += 1.15 / @as(f64, @floatFromInt(12 + rank + 1));
    }
}

/// One-call hybrid GraphRAG context retrieval:
/// Seeds from explicit IDs + BM25/fuzzy FTS + HNSW vector search (fused via RRF),
/// expands via Forward-Push Local PPR, blends Global `:Community` hierarchy themes,
/// extracts induced connecting edges, and packs both structured JSON and an
/// LLM-ready context block within `max_tokens`.
pub fn retrieveContextInTxn(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    options: ContextOptions,
) DatabaseError!ContextResult {
    if (options.window_start_ms != null and options.window_end_ms != null) {
        if (options.window_start_ms.? > options.window_end_ms.?) {
            return DatabaseError.InvalidArgument;
        }
    }

    const start_ns = @import("compat").nanoTimestamp();
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const max_nodes: u32 = if (options.max_nodes == 0) 25 else options.max_nodes;
    const max_tokens: u32 = if (options.max_tokens == 0) 2000 else options.max_tokens;
    const max_chars: usize = @as(usize, max_tokens) * 4;

    const has_window = options.window_start_ms != null or options.window_end_ms != null;
    const has_prop_filter = options.filter_property != null and
        options.filter_property.?.len > 0 and
        options.filter_value != null;
    const deleted_sym: ?symbols_mod.SymbolId = db.symbol_table.lookup("deleted") catch null;

    const raw_comm_ids = try db.getNodesByLabelInTxn(txn, "Community");
    defer db.allocator.free(raw_comm_ids);

    var community_node_set = std.AutoHashMap(NodeId, void).init(a);
    for (raw_comm_ids) |cid| {
        community_node_set.put(cid, {}) catch return DatabaseError.OutOfMemory;
    }

    var explicit_seed_set = std.AutoHashMap(NodeId, void).init(a);
    for (options.seed_node_ids) |sid| {
        explicit_seed_set.put(sid, {}) catch return DatabaseError.OutOfMemory;
    }

    const explicitly_targets_community =
        (options.fts_label != null and std.mem.eql(u8, options.fts_label.?, "Community")) or
        (options.vector_label != null and std.mem.eql(u8, options.vector_label.?, "Community"));

    const ScopedAllowed = struct {
        ids: []NodeId,
        set: *const std.AutoHashMap(NodeId, void),

        fn allowsFn(ctx: *const anyopaque, nid: NodeId) bool {
            const s: *const std.AutoHashMap(NodeId, void) = @ptrCast(@alignCast(ctx));
            return s.contains(nid);
        }

        fn asFilter(self: @This()) hnsw_mod.Filter {
            return .{
                .context = self.set,
                .allowsFn = allowsFn,
            };
        }
    };

    const ContextEvalFilter = struct {
        alloc: Allocator,
        db: *Database,
        txn: ?*Transaction,
        opts: ContextOptions,
        has_window: bool,
        has_prop_filter: bool,
        deleted_sym: ?symbols_mod.SymbolId,
        community_set: *const std.AutoHashMap(NodeId, void),
        explicit_seeds: *const std.AutoHashMap(NodeId, void),
        allow_community_nodes: bool,
        memo: std.AutoHashMap(NodeId, bool),
        scoped_cache: std.StringHashMap(ScopedAllowed),

        fn passesNonPropertyChecks(self: *@This(), nid: NodeId) bool {
            if (!self.allow_community_nodes and self.community_set.contains(nid) and !self.explicit_seeds.contains(nid)) {
                return false;
            }
            if (!(self.db.nodeVisibleInTxn(self.txn, nid) catch false)) return false;
            if (nodeIsTombstonedInTxn(self.db, self.txn, nid, self.deleted_sym)) return false;
            if (!nodePassesTemporalFilterInTxn(self.db, self.txn, nid, self.opts.active_only, self.opts.as_of_ms)) {
                return false;
            }
            if (self.has_window and self.opts.window_strict) {
                const wc = nodeWindowOverlapStatusInTxn(
                    self.db,
                    self.txn,
                    nid,
                    self.opts.window_start_ms,
                    self.opts.window_end_ms,
                    self.opts.recency_property,
                );
                if (wc.status != .overlaps) return false;
            }
            return true;
        }

        fn allows(self: *@This(), nid: NodeId) bool {
            if (self.memo.get(nid)) |cached| return cached;
            const ok = blk: {
                if (!self.passesNonPropertyChecks(nid)) break :blk false;
                if (self.has_prop_filter) {
                    if (!self.db.nodeHasPropertyValueInTxn(
                        self.txn,
                        nid,
                        self.opts.filter_property.?,
                        self.opts.filter_value.?,
                    )) {
                        break :blk false;
                    }
                }
                break :blk true;
            };
            self.memo.put(nid, ok) catch {};
            return ok;
        }

        fn allowsCallback(ctx: *const anyopaque, nid: NodeId) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ctx)));
            return self.allows(nid);
        }

        fn asFilter(self: *@This()) hnsw_mod.Filter {
            return .{
                .context = self,
                .allowsFn = allowsCallback,
            };
        }

        fn needsSearchPushdown(self: *const @This()) bool {
            return self.has_prop_filter or
                self.opts.active_only or
                self.opts.as_of_ms != null or
                (self.has_window and self.opts.window_strict) or
                self.deleted_sym != null or
                (!self.allow_community_nodes and self.community_set.count() > 0);
        }

        fn searchFilter(self: *@This()) ?hnsw_mod.Filter {
            return if (self.needsSearchPushdown()) self.asFilter() else null;
        }

        fn getScopedAllowed(self: *@This(), label: []const u8) DatabaseError!?ScopedAllowed {
            if (!self.has_prop_filter) return null;
            const fval = self.opts.filter_value.?;
            if (fval == .null_val) return null;
            const fprop = self.opts.filter_property.?;

            if (self.scoped_cache.get(label)) |cached| return cached;
            if (!(self.db.hasNodePropertyIndex(label, fprop) catch false)) return null;

            const raw_ids = try self.db.findNodesByLabelProperty(
                self.txn,
                label,
                fprop,
                fval,
                std.math.maxInt(usize),
            );
            defer self.db.allocator.free(raw_ids);

            const set_ptr = self.alloc.create(std.AutoHashMap(NodeId, void)) catch return DatabaseError.OutOfMemory;
            set_ptr.* = std.AutoHashMap(NodeId, void).init(self.alloc);
            var kept: std.ArrayList(NodeId) = .empty;

            for (raw_ids) |nid| {
                if (!self.passesNonPropertyChecks(nid)) {
                    self.memo.put(nid, false) catch return DatabaseError.OutOfMemory;
                    continue;
                }
                set_ptr.put(nid, {}) catch return DatabaseError.OutOfMemory;
                kept.append(self.alloc, nid) catch return DatabaseError.OutOfMemory;
                self.memo.put(nid, true) catch return DatabaseError.OutOfMemory;
            }

            const owned_label = self.alloc.dupe(u8, label) catch return DatabaseError.OutOfMemory;
            const entry = ScopedAllowed{
                .ids = kept.toOwnedSlice(self.alloc) catch return DatabaseError.OutOfMemory,
                .set = set_ptr,
            };
            self.scoped_cache.put(owned_label, entry) catch return DatabaseError.OutOfMemory;
            return entry;
        }
    };

    var eval_filter = ContextEvalFilter{
        .alloc = a,
        .db = db,
        .txn = txn,
        .opts = options,
        .has_window = has_window,
        .has_prop_filter = has_prop_filter,
        .deleted_sym = deleted_sym,
        .community_set = &community_node_set,
        .explicit_seeds = &explicit_seed_set,
        .allow_community_nodes = explicitly_targets_community,
        .memo = std.AutoHashMap(NodeId, bool).init(a),
        .scoped_cache = std.StringHashMap(ScopedAllowed).init(a),
    };

    var seed_weights = std.AutoHashMap(NodeId, f64).init(a);
    const addSeedWeight = struct {
        fn add(map: *std.AutoHashMap(NodeId, f64), nid: NodeId, w: f64) DatabaseError!void {
            const gop = map.getOrPut(nid) catch return DatabaseError.OutOfMemory;
            if (gop.found_existing) {
                gop.value_ptr.* += w;
            } else {
                gop.value_ptr.* = w;
            }
        }
    }.add;

    // 1. Explicit seed node IDs (highest prior)
    for (options.seed_node_ids, 0..) |nid, idx| {
        if (!eval_filter.allows(nid)) continue;
        const rrf = 2.0 / @as(f64, @floatFromInt(10 + idx + 1));
        try addSeedWeight(&seed_weights, nid, rrf);
    }

    // 2. BM25 + Fuzzy FTS seeds (with pre-filtered pushdown so multi-tenant queries never starve top-K)
    if (options.query_text) |q_text| {
        if (q_text.len > 0) {
            const fts_k: u32 = @max(@as(u32, 16), max_nodes * 2);
            if (options.fts_label != null and options.fts_property != null) {
                const flbl = options.fts_label.?;
                const fprop = options.fts_property.?;
                const scoped_allowed = try eval_filter.getScopedAllowed(flbl);
                const skip_empty = scoped_allowed != null and scoped_allowed.?.ids.len == 0;
                const active_fts_filter: ?hnsw_mod.Filter = if (scoped_allowed) |sa|
                    sa.asFilter()
                else
                    eval_filter.searchFilter();

                if (!skip_empty) {
                    var tier1_hits: usize = 0;
                    if (db.ftsSearchIndexWhereInTxn(txn, .node, flbl, fprop, q_text, fts_k, active_fts_filter)) |hits| {
                        defer db.freeFtsSearchResults(hits);
                        for (hits, 0..) |hit, rank| {
                            if (!eval_filter.allows(hit.doc_id)) continue;
                            tier1_hits += 1;
                            try addSeedWeight(&seed_weights, hit.doc_id, 1.0 / @as(f64, @floatFromInt(60 + rank + 1)));
                        }
                    } else |_| {}

                    if (tier1_hits < max_nodes / 2) {
                        if (db.ftsSearchIndexOrWhereInTxn(txn, .node, flbl, fprop, q_text, fts_k, active_fts_filter)) |ohits| {
                            defer db.freeFtsSearchResults(ohits);
                            for (ohits, 0..) |hit, rank| {
                                if (!eval_filter.allows(hit.doc_id)) continue;
                                try addSeedWeight(&seed_weights, hit.doc_id, 0.85 / @as(f64, @floatFromInt(60 + rank + 1)));
                            }
                        } else |_| {}
                    }

                    if (seed_weights.count() == 0) {
                        if (db.ftsSearchIndexFuzzyWhereInTxn(txn, .node, flbl, fprop, q_text, fts_k, 2, 4, active_fts_filter)) |fhits| {
                            defer db.freeFtsSearchResults(fhits);
                            for (fhits, 0..) |hit, rank| {
                                if (!eval_filter.allows(hit.doc_id)) continue;
                                try addSeedWeight(&seed_weights, hit.doc_id, 0.55 / @as(f64, @floatFromInt(60 + rank + 1)));
                            }
                        } else |_| {}
                    }
                }
            } else if (db.property_index_catalog_tree) |*cat_tree| {
                var catalog = fts_catalog_mod.FtsCatalog.init(cat_tree);
                var iter: fts_catalog_mod.FtsCatalog.DefinitionIterator = undefined;
                if (catalog.iterate(.node, &iter)) |_| {
                    defer iter.deinit();
                    const FtsScopePair = struct { scope_id: u16, property_id: u16 };
                    var active_defs: std.ArrayListUnmanaged(FtsScopePair) = .empty;
                    defer active_defs.deinit(a);

                    while (iter.next() catch null) |def| {
                        const scope_name = db.symbol_table.resolve(def.scope_id) catch continue;
                        defer db.symbol_table.freeString(scope_name);
                        if (!explicitly_targets_community and std.mem.eql(u8, scope_name, "Community")) continue;
                        if (options.fts_label) |wanted_lbl| {
                            if (!std.mem.eql(u8, scope_name, wanted_lbl)) continue;
                        }
                        const prop_name = db.symbol_table.resolve(def.property_id) catch continue;
                        defer db.symbol_table.freeString(prop_name);

                        const scoped_allowed = try eval_filter.getScopedAllowed(scope_name);
                        if (scoped_allowed != null and scoped_allowed.?.ids.len == 0) continue;
                        const active_fts_filter: ?hnsw_mod.Filter = if (scoped_allowed) |sa|
                            sa.asFilter()
                        else
                            eval_filter.searchFilter();

                        try active_defs.append(a, .{ .scope_id = def.scope_id, .property_id = def.property_id });

                        var tier1_hits: usize = 0;
                        if (db.ftsSearchIndexWhereInTxn(txn, .node, scope_name, prop_name, q_text, fts_k, active_fts_filter)) |hits| {
                            defer db.freeFtsSearchResults(hits);
                            for (hits, 0..) |hit, rank| {
                                if (!eval_filter.allows(hit.doc_id)) continue;
                                tier1_hits += 1;
                                try addSeedWeight(&seed_weights, hit.doc_id, 1.0 / @as(f64, @floatFromInt(60 + rank + 1)));
                            }
                        } else |_| {}

                        if (tier1_hits < max_nodes / 2) {
                            if (db.ftsSearchIndexOrWhereInTxn(txn, .node, scope_name, prop_name, q_text, fts_k, active_fts_filter)) |ohits| {
                                defer db.freeFtsSearchResults(ohits);
                                for (ohits, 0..) |hit, rank| {
                                    if (!eval_filter.allows(hit.doc_id)) continue;
                                    try addSeedWeight(&seed_weights, hit.doc_id, 0.85 / @as(f64, @floatFromInt(60 + rank + 1)));
                                }
                            } else |_| {}
                        }
                    }

                    // Tier 3: True Levenshtein typo fallback only when exact AND + exact BM25 OR found 0 seeds across all targeted indexes.
                    if (seed_weights.count() == 0) {
                        for (active_defs.items) |pair| {
                            const scope_name = db.symbol_table.resolve(pair.scope_id) catch continue;
                            defer db.symbol_table.freeString(scope_name);
                            const prop_name = db.symbol_table.resolve(pair.property_id) catch continue;
                            defer db.symbol_table.freeString(prop_name);

                            const scoped_allowed = try eval_filter.getScopedAllowed(scope_name);
                            if (scoped_allowed != null and scoped_allowed.?.ids.len == 0) continue;
                            const active_fts_filter: ?hnsw_mod.Filter = if (scoped_allowed) |sa|
                                sa.asFilter()
                            else
                                eval_filter.searchFilter();

                            if (db.ftsSearchIndexFuzzyWhereInTxn(txn, .node, scope_name, prop_name, q_text, fts_k, 2, 4, active_fts_filter)) |fhits| {
                                defer db.freeFtsSearchResults(fhits);
                                for (fhits, 0..) |hit, rank| {
                                    if (!eval_filter.allows(hit.doc_id)) continue;
                                    try addSeedWeight(&seed_weights, hit.doc_id, 0.55 / @as(f64, @floatFromInt(60 + rank + 1)));
                                }
                            } else |_| {}
                        }
                    }
                } else |_| {}
            }
        }
    }

    // 3. HNSW Vector similarity seeds (scoped or global, with pre-filtered pushdown)
    const vec_k: u32 = @max(@as(u32, 16), max_nodes * 2);
    const filtered_ef: ?u16 = if (eval_filter.needsSearchPushdown())
        @intCast(@min(@max(vec_k * 4, 256), std.math.maxInt(u16)))
    else
        null;
    var cached_local_vec: ?[]f32 = null;
    var tried_local_vec = false;
    const getLocalVec = struct {
        fn get(
            alloc: Allocator,
            opts: ContextOptions,
            cached: *?[]f32,
            tried: *bool,
        ) ?[]const f32 {
            if (!opts.use_local_embed and opts.embed_model == null) return null;
            if (!tried.*) {
                tried.* = true;
                if (opts.query_text) |qt| {
                    if (qt.len > 0) {
                        cached.* = model_registry_mod.embedTextGlobal(alloc, qt, opts.embed_model) catch null;
                    }
                }
            }
            return cached.*;
        }
    }.get;

    if (options.vector_label != null and options.vector_property != null) {
        const vlbl = options.vector_label.?;
        const vprop = options.vector_property.?;
        if (db.findScopedVectorIndex(vlbl, vprop)) |inst| {
            var effective_vec: ?[]const f32 = options.query_vector;
            if (effective_vec == null) {
                if (getLocalVec(a, options, &cached_local_vec, &tried_local_vec)) |lv| {
                    if (lv.len == inst.definition.dimensions) effective_vec = lv;
                }
                if (effective_vec == null and options.use_hash_embed) {
                    if (options.query_text) |qt| {
                        if (qt.len > 0) {
                            if (hash_embed_mod.hashEmbed(a, qt, .{ .dimensions = inst.definition.dimensions })) |hv| {
                                effective_vec = hv;
                            } else |_| {}
                        }
                    }
                }
            }
            if (effective_vec) |vec| {
                const scoped_allowed = try eval_filter.getScopedAllowed(vlbl);
                const maybe_hits: ?[]database_mod.VectorSearchResult = if (scoped_allowed) |sa|
                    (if (sa.ids.len == 0)
                        null
                    else
                        (db.scopedVectorSearchAmongBoundedInTxn(inst, txn, vec, vec_k, filtered_ef, sa.ids, sa.asFilter(), null) catch null))
                else
                    (db.scopedVectorSearchWhereExhaustiveInTxn(inst, txn, vec, vec_k, filtered_ef, eval_filter.searchFilter(), null) catch null);

                if (maybe_hits) |vhits| {
                    defer db.freeVectorSearchResults(vhits);
                    for (vhits, 0..) |hit, rank| {
                        if (!eval_filter.allows(hit.node_id)) continue;
                        try addSeedWeight(&seed_weights, hit.node_id, 1.0 / @as(f64, @floatFromInt(60 + rank + 1)));
                    }
                }
            }
        }
    } else {
        for (db.scoped_vector_indexes.items) |sv| {
            const scope_name = db.symbol_table.resolve(sv.definition.scope_id) catch continue;
            defer db.symbol_table.freeString(scope_name);
            if (options.vector_label) |wanted_lbl| {
                if (!std.mem.eql(u8, scope_name, wanted_lbl)) continue;
            }
            const prop_name = db.symbol_table.resolve(sv.definition.property_id) catch continue;
            defer db.symbol_table.freeString(prop_name);

            var sv_vec: ?[]const f32 = null;
            if (options.query_vector) |qv| {
                if (qv.len == sv.definition.dimensions) sv_vec = qv;
            } else {
                if (getLocalVec(a, options, &cached_local_vec, &tried_local_vec)) |lv| {
                    if (lv.len == sv.definition.dimensions) sv_vec = lv;
                }
                if (sv_vec == null and options.use_hash_embed) {
                    if (options.query_text) |qt| {
                        if (qt.len > 0) {
                            if (hash_embed_mod.hashEmbed(a, qt, .{ .dimensions = sv.definition.dimensions })) |hv| {
                                sv_vec = hv;
                            } else |_| {}
                        }
                    }
                }
            }

            if (sv_vec) |vec| {
                const scoped_allowed = try eval_filter.getScopedAllowed(scope_name);
                const maybe_hits: ?[]database_mod.VectorSearchResult = if (scoped_allowed) |sa|
                    (if (sa.ids.len == 0)
                        null
                    else
                        (db.scopedVectorSearchAmongBoundedInTxn(sv, txn, vec, vec_k, filtered_ef, sa.ids, sa.asFilter(), null) catch null))
                else
                    (db.scopedVectorSearchWhereExhaustiveInTxn(sv, txn, vec, vec_k, filtered_ef, eval_filter.searchFilter(), null) catch null);

                if (maybe_hits) |vhits| {
                    defer db.freeVectorSearchResults(vhits);
                    for (vhits, 0..) |hit, rank| {
                        if (!eval_filter.allows(hit.node_id)) continue;
                        try addSeedWeight(&seed_weights, hit.node_id, 1.0 / @as(f64, @floatFromInt(60 + rank + 1)));
                    }
                }
            }
        }

        if (db.hasPersistedVectorIndex() or db.hnsw_index != null) {
            var global_vec: ?[]const f32 = options.query_vector;
            if (global_vec == null) {
                if (db.vectorConfig()) |cfg| {
                    if (getLocalVec(a, options, &cached_local_vec, &tried_local_vec)) |lv| {
                        if (lv.len == cfg.dimensions) global_vec = lv;
                    }
                    if (global_vec == null and options.use_hash_embed) {
                        if (options.query_text) |qt| {
                            if (qt.len > 0) {
                                if (hash_embed_mod.hashEmbed(a, qt, .{ .dimensions = cfg.dimensions })) |hv| {
                                    global_vec = hv;
                                } else |_| {}
                            }
                        }
                    }
                }
            }
            if (global_vec) |vec| {
                const scoped_global = if (options.vector_label) |vlbl|
                    try eval_filter.getScopedAllowed(vlbl)
                else
                    null;
                const maybe_hits: ?[]database_mod.VectorSearchResult = if (scoped_global) |sa|
                    (if (sa.ids.len == 0)
                        null
                    else
                        (db.vectorSearchAmongBoundedInTxn(txn, vec, vec_k, filtered_ef, sa.ids, sa.asFilter(), null) catch null))
                else
                    (db.vectorSearchWhereExhaustiveInTxn(txn, vec, vec_k, filtered_ef, eval_filter.searchFilter(), null) catch null);

                if (maybe_hits) |vhits| {
                    defer db.freeVectorSearchResults(vhits);
                    for (vhits, 0..) |hit, rank| {
                        if (!eval_filter.allows(hit.node_id)) continue;
                        try addSeedWeight(&seed_weights, hit.node_id, 1.0 / @as(f64, @floatFromInt(60 + rank + 1)));
                    }
                }
            }
        }
    }

    // 3b. Numeric temporal window seeding when [window_start_ms, window_end_ms] is provided
    //     (or when a half-bounded window is queried with no lexical/vector seeds).
    const should_seed_window = (options.window_start_ms != null and options.window_end_ms != null) or
        (has_window and seed_weights.count() == 0);
    if (should_seed_window) {
        const WindowCand = struct {
            node_id: NodeId,
            dist_from_mid: f64,
        };
        const mid_ms: f64 = if (options.window_start_ms != null and options.window_end_ms != null)
            0.5 * (@as(f64, @floatFromInt(options.window_start_ms.?)) + @as(f64, @floatFromInt(options.window_end_ms.?)))
        else if (options.window_start_ms) |ws|
            @floatFromInt(ws)
        else
            @floatFromInt(options.window_end_ms.?);

        var win_cands: std.ArrayList(WindowCand) = .empty;
        const target_label: ?[]const u8 = options.fts_label orelse options.vector_label;
        const collectWindowCand = struct {
            fn check(
                alloc: Allocator,
                ef: *ContextEvalFilter,
                list: *std.ArrayList(WindowCand),
                nid: NodeId,
                mid: f64,
            ) DatabaseError!void {
                if (!ef.allows(nid)) return;
                const wc = nodeWindowOverlapStatusInTxn(
                    ef.db,
                    ef.txn,
                    nid,
                    ef.opts.window_start_ms,
                    ef.opts.window_end_ms,
                    ef.opts.recency_property,
                );
                if (wc.status == .overlaps) {
                    list.append(alloc, .{
                        .node_id = nid,
                        .dist_from_mid = @abs(wc.anchor_ms - mid),
                    }) catch return DatabaseError.OutOfMemory;
                }
            }
        }.check;

        if (target_label) |tlbl| {
            if (try eval_filter.getScopedAllowed(tlbl)) |sa| {
                for (sa.ids) |nid| try collectWindowCand(a, &eval_filter, &win_cands, nid, mid_ms);
            } else if (db.getNodesByLabelInTxn(txn, tlbl)) |lbl_ids| {
                defer db.allocator.free(lbl_ids);
                const cap = @min(lbl_ids.len, 50_000);
                for (lbl_ids[0..cap]) |nid| try collectWindowCand(a, &eval_filter, &win_cands, nid, mid_ms);
            } else |_| {}
        } else if (db.getAllNodeIdsInTxn(txn)) |all_ids| {
            defer db.allocator.free(all_ids);
            const cap = @min(all_ids.len, 50_000);
            for (all_ids[0..cap]) |nid| try collectWindowCand(a, &eval_filter, &win_cands, nid, mid_ms);
        } else |_| {}

        std.mem.sort(WindowCand, win_cands.items, {}, struct {
            fn asc(_: void, lhs: WindowCand, rhs: WindowCand) bool {
                if (lhs.dist_from_mid != rhs.dist_from_mid) return lhs.dist_from_mid < rhs.dist_from_mid;
                return lhs.node_id < rhs.node_id;
            }
        }.asc);

        const win_take = @min(win_cands.items.len, @max(@as(usize, max_nodes) * 2, 32));
        for (win_cands.items[0..win_take], 0..) |wc, rank| {
            try addSeedWeight(&seed_weights, wc.node_id, 1.2 / @as(f64, @floatFromInt(60 + rank + 1)));
        }
    }

    // 3c. Global `:Community` hierarchy candidates & BM25 thematic matching (DRIFT Global -> Local + Local -> Global)
    const use_global_communities = options.include_communities and
        options.global_community_limit > 0 and
        raw_comm_ids.len > 0;

    var comm_cands: std.ArrayListUnmanaged(GlobalCommunityCand) = .empty;
    var comm_idx_by_id = std.AutoHashMap(NodeId, usize).init(a);

    if (use_global_communities) {
        for (raw_comm_ids) |cid| {
            if (!(db.nodeVisibleInTxn(txn, cid) catch false)) continue;
            if (nodeIsTombstonedInTxn(db, txn, cid, deleted_sym)) continue;
            if (!nodePassesTemporalFilterInTxn(db, txn, cid, options.active_only, options.as_of_ms)) continue;
            if (has_window and options.window_strict) {
                const wc = nodeWindowOverlapStatusInTxn(
                    db,
                    txn,
                    cid,
                    options.window_start_ms,
                    options.window_end_ms,
                    options.recency_property,
                );
                if (wc.status == .outside) continue;
            }

            const cprops = db.getNodePropertiesInTxn(txn, cid) catch continue;
            defer db.freePropertyEntries(cprops);

            var ckey: []const u8 = "";
            var clevel: i64 = 0;
            var cmember_count: i64 = 0;
            var custom_sum: []const u8 = "";
            var extractive_sum: []const u8 = "";

            for (cprops) |cp| {
                if (std.mem.eql(u8, cp.key, "community_key") and cp.value == .string_val) {
                    ckey = a.dupe(u8, cp.value.string_val) catch return DatabaseError.OutOfMemory;
                } else if (std.mem.eql(u8, cp.key, "level") and cp.value == .int_val) {
                    clevel = cp.value.int_val;
                } else if (std.mem.eql(u8, cp.key, "member_count") and cp.value == .int_val) {
                    cmember_count = cp.value.int_val;
                } else if (std.mem.eql(u8, cp.key, "summary") and cp.value == .string_val) {
                    custom_sum = a.dupe(u8, cp.value.string_val) catch return DatabaseError.OutOfMemory;
                } else if (std.mem.eql(u8, cp.key, "extractive_summary") and cp.value == .string_val) {
                    extractive_sum = a.dupe(u8, cp.value.string_val) catch return DatabaseError.OutOfMemory;
                }
            }

            const chosen = if (custom_sum.len > 0) custom_sum else extractive_sum;
            if (chosen.len == 0) continue;

            const searchable = if (custom_sum.len > 0 and extractive_sum.len > 0)
                (std.fmt.allocPrint(a, "{s} {s}", .{ custom_sum, extractive_sum }) catch return DatabaseError.OutOfMemory)
            else
                chosen;

            if (ckey.len == 0) {
                ckey = std.fmt.allocPrint(a, "L{d}:{d}", .{ clevel, cid }) catch return DatabaseError.OutOfMemory;
            }

            const idx = comm_cands.items.len;
            comm_cands.append(a, .{
                .node_id = cid,
                .community_key = ckey,
                .level = clevel,
                .member_count = cmember_count,
                .chosen_summary = chosen,
                .searchable_text = searchable,
                .score = 0.0,
            }) catch return DatabaseError.OutOfMemory;
            comm_idx_by_id.put(cid, idx) catch return DatabaseError.OutOfMemory;
        }

        if (comm_cands.items.len > 0) {
            if (options.query_text) |q_text| {
                if (q_text.len > 0) {
                    const comm_fts_k: u32 = @max(@as(u32, 16), options.global_community_limit * 4);
                    const comm_props = [_][]const u8{ "extractive_summary", "summary" };
                    var any_fts_hit = false;

                    for (comm_props) |cprop| {
                        if (db.ftsSearchIndexWhereInTxn(txn, .node, "Community", cprop, q_text, comm_fts_k, null)) |hits| {
                            defer db.freeFtsSearchResults(hits);
                            for (hits, 0..) |hit, rank| {
                                if (comm_idx_by_id.get(hit.doc_id)) |c_idx| {
                                    comm_cands.items[c_idx].score += 1.25 / @as(f64, @floatFromInt(12 + rank + 1));
                                    any_fts_hit = true;
                                }
                            }
                        } else |_| {}
                    }

                    if (!any_fts_hit) {
                        if (db.ftsSearchIndexOrWhereInTxn(txn, .node, "Community", "extractive_summary", q_text, comm_fts_k, null)) |ohits| {
                            defer db.freeFtsSearchResults(ohits);
                            for (ohits, 0..) |hit, rank| {
                                if (comm_idx_by_id.get(hit.doc_id)) |c_idx| {
                                    comm_cands.items[c_idx].score += 0.9 / @as(f64, @floatFromInt(12 + rank + 1));
                                    any_fts_hit = true;
                                }
                            }
                        } else |_| {}
                    }

                    if (!any_fts_hit) {
                        if (db.ftsSearchIndexFuzzyWhereInTxn(txn, .node, "Community", "extractive_summary", q_text, comm_fts_k, 2, 4, null)) |fhits| {
                            defer db.freeFtsSearchResults(fhits);
                            for (fhits, 0..) |hit, rank| {
                                if (comm_idx_by_id.get(hit.doc_id)) |c_idx| {
                                    comm_cands.items[c_idx].score += 0.6 / @as(f64, @floatFromInt(12 + rank + 1));
                                }
                            }
                        } else |_| {}
                    }

                    // Also score custom `summary` + `extractive_summary` lexically via BM25 so
                    // custom LLM summaries and multi-term global queries match even when no single
                    // index or chunk carries all terms.
                    try scoreCommunitiesLexicalBm25(a, q_text, comm_cands.items);

                    // Global-to-Local bridging: when a broad global query matched `:Community`
                    // themes via BM25 but zero local entity chunks matched directly, seed Local PPR
                    // from representative `:COMPILED_FROM` members of the top matched communities.
                    if (seed_weights.count() == 0) {
                        if (db.symbol_table.lookup("COMPILED_FROM") catch null) |compiled_sym| {
                            const order = a.alloc(usize, comm_cands.items.len) catch return DatabaseError.OutOfMemory;
                            for (0..comm_cands.items.len) |i| order[i] = i;
                            std.mem.sort(usize, order, comm_cands.items, struct {
                                fn desc(cs: []const GlobalCommunityCand, lhs: usize, rhs: usize) bool {
                                    if (cs[lhs].score != cs[rhs].score) return cs[lhs].score > cs[rhs].score;
                                    return cs[lhs].node_id < cs[rhs].node_id;
                                }
                            }.desc);

                            var bridged: usize = 0;
                            const top_c_take = @min(order.len, 2);
                            outer_bridge: for (order[0..top_c_take]) |c_idx| {
                                if (comm_cands.items[c_idx].score <= 0.0) break;
                                const m_refs = db.getOutgoingEdgeRefsByTypeInTxn(txn, comm_cands.items[c_idx].node_id, compiled_sym) catch continue;
                                defer db.allocator.free(m_refs);
                                for (m_refs) |mr| {
                                    if (!eval_filter.allows(mr.target)) continue;
                                    try addSeedWeight(&seed_weights, mr.target, 0.8 / @as(f64, @floatFromInt(30 + bridged + 1)));
                                    bridged += 1;
                                    if (bridged >= 8) break :outer_bridge;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // 4. Run Forward-Push Local PPR from fused seeds
    var seeds_list: std.ArrayList(PprSeed) = .empty;
    var sw_it = seed_weights.iterator();
    while (sw_it.next()) |kv| {
        seeds_list.append(a, .{ .node_id = kv.key_ptr.*, .weight = kv.value_ptr.* }) catch return DatabaseError.OutOfMemory;
    }

    const has_recency = options.recency_half_life_ms > 0;
    const has_importance = options.importance_property != null and
        options.importance_property.?.len > 0 and
        options.importance_weight != 0.0 and
        std.math.isFinite(options.importance_weight);
    const has_rerank = (options.use_local_rerank or options.rerank_model != null) and
        options.query_text != null and
        options.query_text.?.len > 0;
    const ppr_pool: u32 = if (has_window or has_recency or has_importance or has_rerank) max_nodes * 4 else max_nodes * 2;

    const ppr_ranked = try personalizedPageRankInTxn(a, db, txn, seeds_list.items, .{
        .damping = options.damping,
        .epsilon = options.epsilon,
        .max_hops = options.max_hops,
        .max_results = ppr_pool,
        .penalize_hubs = options.penalize_hubs,
        .active_only = options.active_only,
        .as_of_ms = options.as_of_ms,
        .filter = eval_filter.searchFilter(),
    });

    if (has_window or has_recency or has_importance) {
        const ref_ms: i64 = options.reference_time_ms orelse options.as_of_ms orelse @import("compat").milliTimestamp();
        const half_life_f: f64 = if (has_recency) @floatFromInt(options.recency_half_life_ms) else 1.0;

        for (ppr_ranked) |*cand| {
            if (has_window) {
                const wc = nodeWindowOverlapStatusInTxn(
                    db,
                    txn,
                    cand.node_id,
                    options.window_start_ms,
                    options.window_end_ms,
                    options.recency_property,
                );
                switch (wc.status) {
                    .overlaps => cand.score *= 2.5,
                    .outside => cand.score *= 0.25,
                    .timeless => {},
                }
            }
            if (has_recency) {
                if (readNodeTimestampMsInTxn(db, txn, cand.node_id, options.recency_property)) |ts_ms| {
                    const age_ms: f64 = @max(@as(f64, 0.0), @as(f64, @floatFromInt(ref_ms)) - ts_ms);
                    cand.score *= std.math.exp2(-age_ms / half_life_f);
                }
            }
            if (has_importance) {
                if (readNodeNumericPropertyInTxn(db, txn, cand.node_id, options.importance_property.?)) |imp_raw| {
                    const imp_pos = @max(@as(f64, 0.0), imp_raw);
                    cand.score *= @max(@as(f64, 0.0), 1.0 + options.importance_weight * imp_pos);
                }
            }
        }

        std.mem.sort(PprNode, ppr_ranked, {}, struct {
            fn desc(_: void, lhs: PprNode, rhs: PprNode) bool {
                if (lhs.score != rhs.score) return lhs.score > rhs.score;
                if (lhs.hop != rhs.hop) return lhs.hop < rhs.hop;
                return lhs.node_id < rhs.node_id;
            }
        }.desc);
    }

    // 4b. Optional second-stage native GGUF cross-encoder reranking over top PPR finalists
    if (has_rerank and ppr_ranked.len > 1) {
        const rerank_cap = @min(ppr_ranked.len, @max(@as(usize, max_nodes) * 2, 16));
        var doc_texts = a.alloc([]const u8, rerank_cap) catch return DatabaseError.OutOfMemory;
        var has_doc = a.alloc(bool, rerank_cap) catch return DatabaseError.OutOfMemory;
        var any_text = false;
        for (0..rerank_cap) |idx| {
            if (extractNodeRerankTextInTxn(a, db, txn, ppr_ranked[idx].node_id, options.rerank_property)) |txt| {
                doc_texts[idx] = txt;
                has_doc[idx] = true;
                any_text = true;
            } else {
                doc_texts[idx] = "";
                has_doc[idx] = false;
            }
        }
        if (any_text) {
            const ce_scores = a.alloc(f32, rerank_cap) catch return DatabaseError.OutOfMemory;
            if (model_registry_mod.rerankBatchGlobal(a, options.query_text.?, doc_texts, ce_scores, options.rerank_model)) |_| {
                for (0..rerank_cap) |idx| {
                    if (has_doc[idx]) {
                        ppr_ranked[idx].score *= (0.15 + 1.85 * @as(f64, ce_scores[idx]));
                    }
                }
                std.mem.sort(PprNode, ppr_ranked[0..rerank_cap], {}, struct {
                    fn desc(_: void, lhs: PprNode, rhs: PprNode) bool {
                        if (lhs.score != rhs.score) return lhs.score > rhs.score;
                        if (lhs.hop != rhs.hop) return lhs.hop < rhs.hop;
                        return lhs.node_id < rhs.node_id;
                    }
                }.desc);
            } else |_| {}
        }
    }

    // 4c. Local-to-Global `:Community` structural scoring & `=== Global Community Themes ===` rendering
    var prompt_communities = JsonBuf.init(a);
    var json_communities = JsonBuf.init(a);
    var selected_comm_count: usize = 0;
    var truncated = false;

    if (use_global_communities and comm_cands.items.len > 0) {
        const in_comm_sym_opt: ?symbols_mod.SymbolId = db.symbol_table.lookup("IN_COMMUNITY") catch null;
        const parent_comm_sym_opt: ?symbols_mod.SymbolId = db.symbol_table.lookup("PARENT_COMMUNITY") catch null;

        if (in_comm_sym_opt) |in_comm_sym| {
            const ppr_inspect = @min(ppr_ranked.len, @as(usize, max_nodes));
            for (ppr_ranked[0..ppr_inspect], 0..) |local_cand, rank| {
                const base_w = 0.6 * local_cand.score + 1.0 / @as(f64, @floatFromInt(15 + rank + 1));
                const comm_refs = db.getOutgoingEdgeRefsByTypeInTxn(txn, local_cand.node_id, in_comm_sym) catch continue;
                defer db.allocator.free(comm_refs);

                for (comm_refs) |cref| {
                    if (comm_idx_by_id.get(cref.target)) |c_idx| {
                        comm_cands.items[c_idx].score += base_w;
                    }
                    // Walk upward through `:PARENT_COMMUNITY` hierarchy (up to 3 ancestor hops)
                    if (parent_comm_sym_opt) |parent_sym| {
                        var cur_comm = cref.target;
                        var hop: usize = 1;
                        while (hop <= 3) : (hop += 1) {
                            const p_refs = db.getOutgoingEdgeRefsByTypeInTxn(txn, cur_comm, parent_sym) catch break;
                            defer db.allocator.free(p_refs);
                            if (p_refs.len == 0) break;
                            const p_nid = p_refs[0].target;
                            if (comm_idx_by_id.get(p_nid)) |p_idx| {
                                comm_cands.items[p_idx].score += base_w * std.math.pow(f64, 0.75, @as(f64, @floatFromInt(hop)));
                            }
                            cur_comm = p_nid;
                        }
                    }
                }
            }
        }

        std.mem.sort(GlobalCommunityCand, comm_cands.items, {}, struct {
            fn desc(_: void, lhs: GlobalCommunityCand, rhs: GlobalCommunityCand) bool {
                if (lhs.score != rhs.score) return lhs.score > rhs.score;
                if (lhs.level != rhs.level) return lhs.level > rhs.level;
                if (lhs.member_count != rhs.member_count) return lhs.member_count > rhs.member_count;
                return lhs.node_id < rhs.node_id;
            }
        }.desc);

        // Budget up to ~45% of usable `max_chars` when local PPR nodes also exist so Global themes
        // complement rather than starve Local subgraph facts even under tight token budgets.
        const comm_char_cap: usize = if (ppr_ranked.len > 0)
            ((max_chars -| 96) * 45) / 100
        else
            max_chars -| 96;

        for (comm_cands.items) |cc| {
            if (cc.score <= 0.0) break;
            if (selected_comm_count >= options.global_community_limit) break;

            var line = JsonBuf.init(a);
            line.print(
                "- [Community L{d} | key={s} | {d} members]: ",
                .{ cc.level, cc.community_key, cc.member_count },
            ) catch return DatabaseError.OutOfMemory;

            var summary_slice = cc.chosen_summary;
            const header_overhead: usize = 34; // "=== Global Community Themes ===\n\n"
            const cur_used = header_overhead + prompt_communities.list.items.len + line.list.items.len + 1;

            if (cur_used >= comm_char_cap) {
                truncated = true;
                break;
            }
            const avail_for_summary = comm_char_cap - cur_used;
            if (summary_slice.len > avail_for_summary) {
                if (selected_comm_count > 0 or avail_for_summary < 32) {
                    truncated = true;
                    break;
                }
                var cut = avail_for_summary -| 3;
                while (cut > 0 and (summary_slice[cut] & 0xC0) == 0x80) : (cut -= 1) {}
                line.writeAll(summary_slice[0..cut]) catch return DatabaseError.OutOfMemory;
                line.writeAll("...") catch return DatabaseError.OutOfMemory;
                truncated = true;
            } else {
                line.writeAll(summary_slice) catch return DatabaseError.OutOfMemory;
            }
            line.writeByte('\n') catch return DatabaseError.OutOfMemory;

            prompt_communities.writeAll(line.list.items) catch return DatabaseError.OutOfMemory;

            if (selected_comm_count > 0) json_communities.writeByte(',') catch return DatabaseError.OutOfMemory;
            json_communities.print(
                "{{\"id\":{d},\"key\":",
                .{cc.node_id},
            ) catch return DatabaseError.OutOfMemory;
            writeJsonString(&json_communities, cc.community_key) catch return DatabaseError.OutOfMemory;
            json_communities.print(
                ",\"level\":{d},\"member_count\":{d},\"score\":{d:.6},\"summary\":",
                .{ cc.level, cc.member_count, cc.score },
            ) catch return DatabaseError.OutOfMemory;
            writeJsonString(&json_communities, cc.chosen_summary) catch return DatabaseError.OutOfMemory;
            json_communities.writeByte('}') catch return DatabaseError.OutOfMemory;

            selected_comm_count += 1;
        }
    }

    const comm_block_chars: usize = if (selected_comm_count > 0)
        34 + prompt_communities.list.items.len
    else
        0;

    // 5. Pack top-ranked nodes within max_nodes and max_tokens, hydrating labels & properties
    var selected_nodes: std.ArrayList(PprNode) = .empty;
    var selected_set = std.AutoHashMap(NodeId, void).init(a);

    var prompt_nodes = JsonBuf.init(a);
    var json_nodes = JsonBuf.init(a);

    for (ppr_ranked) |cand| {
        if (selected_nodes.items.len >= max_nodes) {
            truncated = true;
            break;
        }

        const labels = try db.getNodeLabelsInTxn(txn, cand.node_id);
        defer {
            for (labels) |lbl| db.allocator.free(lbl);
            db.allocator.free(labels);
        }
        const props = try db.getNodePropertiesInTxn(txn, cand.node_id);
        defer db.freePropertyEntries(props);

        var node_prompt = JsonBuf.init(a);
        node_prompt.print("- [Node {d}", .{cand.node_id}) catch return DatabaseError.OutOfMemory;
        for (labels) |lbl| {
            node_prompt.print(" :{s}", .{lbl}) catch return DatabaseError.OutOfMemory;
        }
        node_prompt.print("] (score={d:.4}, hop={d}", .{ cand.score, cand.hop }) catch return DatabaseError.OutOfMemory;
        if (cand.is_seed) {
            node_prompt.writeAll(", seed") catch return DatabaseError.OutOfMemory;
        }
        node_prompt.writeAll(")") catch return DatabaseError.OutOfMemory;

        var wrote_prop = false;
        for (props) |p| {
            if (p.value == .vector_val) continue;
            if (!wrote_prop) {
                node_prompt.writeAll(": ") catch return DatabaseError.OutOfMemory;
                wrote_prop = true;
            } else {
                node_prompt.writeAll("; ") catch return DatabaseError.OutOfMemory;
            }
            node_prompt.print("{s}=", .{p.key}) catch return DatabaseError.OutOfMemory;
            const span_preview_cap: usize = @min(@as(usize, 1800), @max(@as(usize, 256), max_chars / 3));
            writePropertyPromptSummary(db, txn, &node_prompt, p.value, span_preview_cap) catch return DatabaseError.OutOfMemory;
        }
        node_prompt.writeByte('\n') catch return DatabaseError.OutOfMemory;

        if (selected_nodes.items.len > 0 and (96 + comm_block_chars + prompt_nodes.list.items.len + node_prompt.list.items.len) > max_chars) {
            truncated = true;
            break;
        }

        prompt_nodes.writeAll(node_prompt.list.items) catch return DatabaseError.OutOfMemory;

        if (selected_nodes.items.len > 0) json_nodes.writeByte(',') catch return DatabaseError.OutOfMemory;
        json_nodes.print(
            "{{\"id\":{d},\"score\":{d:.6},\"hop\":{d},\"is_seed\":{},\"labels\":[",
            .{ cand.node_id, cand.score, cand.hop, cand.is_seed },
        ) catch return DatabaseError.OutOfMemory;
        for (labels, 0..) |lbl, i| {
            if (i > 0) json_nodes.writeByte(',') catch return DatabaseError.OutOfMemory;
            writeJsonString(&json_nodes, lbl) catch return DatabaseError.OutOfMemory;
        }
        json_nodes.writeAll("],\"properties\":{") catch return DatabaseError.OutOfMemory;
        for (props, 0..) |p, i| {
            if (i > 0) json_nodes.writeByte(',') catch return DatabaseError.OutOfMemory;
            writeJsonString(&json_nodes, p.key) catch return DatabaseError.OutOfMemory;
            json_nodes.writeByte(':') catch return DatabaseError.OutOfMemory;
            writePropertyValueJson(&json_nodes, p.value) catch return DatabaseError.OutOfMemory;
        }
        json_nodes.writeAll("}}") catch return DatabaseError.OutOfMemory;

        selected_nodes.append(a, cand) catch return DatabaseError.OutOfMemory;
        selected_set.put(cand.node_id, {}) catch return DatabaseError.OutOfMemory;
    }

    if (ppr_ranked.len > selected_nodes.items.len) {
        truncated = true;
    }

    // 6. Extract induced connecting edges among selected nodes
    var owned_edges: std.ArrayList(Database.EdgeInfo) = .empty;
    errdefer {
        for (owned_edges.items) |e| allocator.free(e.edge_type);
        owned_edges.deinit(allocator);
    }

    var seen_edges = std.AutoHashMap(EdgeId, void).init(a);
    var prompt_edges = JsonBuf.init(a);
    var json_edges = JsonBuf.init(a);

    for (selected_nodes.items) |sn| {
        const out_edges = try db.getOutgoingEdgesInTxn(txn, sn.node_id, 256);
        defer db.freeEdgeInfos(out_edges);

        for (out_edges) |e| {
            if (!selected_set.contains(e.target)) continue;
            if (seen_edges.contains(e.id)) continue;
            seen_edges.put(e.id, {}) catch return DatabaseError.OutOfMemory;

            const eprops = try db.getEdgePropertiesInTxn(txn, e.id);
            defer db.freePropertyEntries(eprops);

            var edge_line = JsonBuf.init(a);
            edge_line.print("- ({d})-[:{s}]->({d})", .{ e.source, e.edge_type, e.target }) catch return DatabaseError.OutOfMemory;
            if (eprops.len > 0) {
                edge_line.writeAll(" {") catch return DatabaseError.OutOfMemory;
                for (eprops, 0..) |ep, idx| {
                    if (idx > 0) edge_line.writeAll(", ") catch return DatabaseError.OutOfMemory;
                    edge_line.print("{s}=", .{ep.key}) catch return DatabaseError.OutOfMemory;
                    writePropertyPromptSummary(db, txn, &edge_line, ep.value, 512) catch return DatabaseError.OutOfMemory;
                }
                edge_line.writeByte('}') catch return DatabaseError.OutOfMemory;
            }
            edge_line.writeByte('\n') catch return DatabaseError.OutOfMemory;

            if ((96 + comm_block_chars + prompt_nodes.list.items.len + prompt_edges.list.items.len + edge_line.list.items.len) > max_chars) {
                truncated = true;
                break;
            }

            const type_copy = allocator.dupe(u8, e.edge_type) catch return DatabaseError.OutOfMemory;
            owned_edges.append(allocator, .{
                .id = e.id,
                .source = e.source,
                .target = e.target,
                .edge_type = type_copy,
            }) catch {
                allocator.free(type_copy);
                return DatabaseError.OutOfMemory;
            };
            prompt_edges.writeAll(edge_line.list.items) catch return DatabaseError.OutOfMemory;

            if (owned_edges.items.len > 1) json_edges.writeByte(',') catch return DatabaseError.OutOfMemory;
            json_edges.print(
                "{{\"id\":{d},\"source\":{d},\"target\":{d},\"type\":",
                .{ e.id, e.source, e.target },
            ) catch return DatabaseError.OutOfMemory;
            writeJsonString(&json_edges, e.edge_type) catch return DatabaseError.OutOfMemory;
            json_edges.writeAll(",\"properties\":{") catch return DatabaseError.OutOfMemory;
            for (eprops, 0..) |ep, idx| {
                if (idx > 0) json_edges.writeByte(',') catch return DatabaseError.OutOfMemory;
                writeJsonString(&json_edges, ep.key) catch return DatabaseError.OutOfMemory;
                json_edges.writeByte(':') catch return DatabaseError.OutOfMemory;
                writePropertyValueJson(&json_edges, ep.value) catch return DatabaseError.OutOfMemory;
            }
            json_edges.writeAll("}}") catch return DatabaseError.OutOfMemory;
        }
    }

    // 7. Assemble final prompt text and full JSON payload
    var full_text = JsonBuf.init(allocator);
    errdefer full_text.deinit();
    if (selected_comm_count > 0) {
        full_text.writeAll("=== Global Community Themes ===\n") catch return DatabaseError.OutOfMemory;
        full_text.writeAll(prompt_communities.list.items) catch return DatabaseError.OutOfMemory;
        full_text.writeByte('\n') catch return DatabaseError.OutOfMemory;
    }
    full_text.print(
        "## Knowledge Graph Context ({d} entities, {d} relationships)\n",
        .{ selected_nodes.items.len, owned_edges.items.len },
    ) catch return DatabaseError.OutOfMemory;
    if (selected_nodes.items.len > 0) {
        full_text.writeAll("### Entities\n") catch return DatabaseError.OutOfMemory;
        full_text.writeAll(prompt_nodes.list.items) catch return DatabaseError.OutOfMemory;
    }
    if (owned_edges.items.len > 0) {
        full_text.writeAll("### Relationships\n") catch return DatabaseError.OutOfMemory;
        full_text.writeAll(prompt_edges.list.items) catch return DatabaseError.OutOfMemory;
    }

    const est_tokens: u32 = @intCast((full_text.list.items.len + 3) / 4);

    var full_json = JsonBuf.init(allocator);
    errdefer full_json.deinit();
    full_json.writeAll("{\"nodes\":[") catch return DatabaseError.OutOfMemory;
    full_json.writeAll(json_nodes.list.items) catch return DatabaseError.OutOfMemory;
    full_json.writeAll("],\"edges\":[") catch return DatabaseError.OutOfMemory;
    full_json.writeAll(json_edges.list.items) catch return DatabaseError.OutOfMemory;
    if (selected_comm_count > 0) {
        full_json.writeAll("],\"communities\":[") catch return DatabaseError.OutOfMemory;
        full_json.writeAll(json_communities.list.items) catch return DatabaseError.OutOfMemory;
    }
    full_json.writeAll("],\"text\":") catch return DatabaseError.OutOfMemory;
    writeJsonString(&full_json, full_text.list.items) catch return DatabaseError.OutOfMemory;
    full_json.print(",\"estimated_tokens\":{d},\"truncated\":{}}}", .{ est_tokens, truncated }) catch return DatabaseError.OutOfMemory;

    const owned_nodes = allocator.alloc(PprNode, selected_nodes.items.len) catch return DatabaseError.OutOfMemory;
    errdefer allocator.free(owned_nodes);
    @memcpy(owned_nodes, selected_nodes.items);

    const rendered_slice = full_text.toOwnedSlice() catch return DatabaseError.OutOfMemory;
    errdefer allocator.free(rendered_slice);
    const json_slice = full_json.toOwnedSlice() catch return DatabaseError.OutOfMemory;
    errdefer allocator.free(json_slice);
    const edges_slice = owned_edges.toOwnedSlice(allocator) catch return DatabaseError.OutOfMemory;

    db.metrics.recordContextRetrieval(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));

    return .{
        .allocator = allocator,
        .nodes = owned_nodes,
        .edges = edges_slice,
        .rendered_text = rendered_slice,
        .json = json_slice,
        .estimated_tokens = est_tokens,
        .truncated = truncated,
    };
}

test "retrieveContext 3-tier lexical cascade handles multi-word questions and genuine typos" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_context_3tier_fts_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    const db = try Database.open(allocator, path, .{ .create = true });
    defer db.close();

    try db.createNodeFtsIndex("Doc", "body");

    const n_enc = try db.createNode(null, &.{"Doc"});
    try db.setNodeProperty(null, n_enc, "body", .{
        .string_val = "EncryptedVfs authenticates 4 KB pages with XChaCha20-Poly1305 to detect sector tearing",
    });

    const n_wal = try db.createNode(null, &.{"Doc"});
    try db.setNodeProperty(null, n_wal, "body", .{
        .string_val = "OverlayVfs replays write-ahead log frames in RAM on read-only forensic mounts",
    });
    try db.createEdge(null, n_enc, n_wal, "RELATES_TO");

    // 1. Multi-word conversational question where extra words ("explain", "mitigates") miss strict AND,
    //    so Tier 2 exact BM25 OR ranks `n_enc` #1 without scanning for 2-edit fuzzy false positives.
    {
        var res = try retrieveContextInTxn(allocator, db, null, .{
            .query_text = "explain how EncryptedVfs mitigates sector tearing",
            .max_nodes = 4,
            .use_local_embed = false,
        });
        defer res.deinit();
        try std.testing.expect(res.nodes.len >= 1);
        try std.testing.expectEqual(n_enc, res.nodes[0].node_id);
    }

    // 2. Genuine typo ("EncryptedVsf") misses Tier 1 AND + Tier 2 OR, triggering Tier 3 Levenshtein fuzzy.
    {
        var res = try retrieveContextInTxn(allocator, db, null, .{
            .query_text = "EncryptedVsf",
            .max_nodes = 4,
            .use_local_embed = false,
        });
        defer res.deinit();
        try std.testing.expect(res.nodes.len >= 1);
        try std.testing.expectEqual(n_enc, res.nodes[0].node_id);
    }
}
