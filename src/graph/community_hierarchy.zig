//! Incremental Multi-Level Leiden Community Hierarchy Materializer for Global GraphRAG.
//!
//! Materializes a multi-level hierarchy of `:Community` summary nodes over a live
//! knowledge graph using Traag-Waltman-van Eck Leiden community detection + PageRank:
//!   - Level `0`: fine-grained communities at `base_resolution`
//!   - Level `1..levels-1`: progressively coarser macro thematic clusters at
//!     `base_resolution * pow(resolution_scale, level)`
//!   - Provenance & hierarchy edges:
//!       `(member)-[:IN_COMMUNITY {level: l}]->(comm)`
//!       `(comm)-[:COMPILED_FROM]->(member)`  (cascades automatically under `forgetClosure`!)
//!       `(child_comm)-[:PARENT_COMMUNITY]->(parent_comm)`
//!   - Incremental dirty tracking via deterministic 64-bit `member_fingerprint` +
//!     `__lattice_changes` changefeed consumer `"__lattice_community_hierarchy"`:
//!     unchanged communities preserve custom LLM `summary` and `dirty = false` while
//!     skipping redundant node/edge rewrites.

const std = @import("std");
const lattice = @import("lattice");
const Allocator = std.mem.Allocator;

const types = lattice.core.types;
const NodeId = types.NodeId;
const PropertyValue = types.PropertyValue;
const database_mod = lattice.storage.database;
const Database = database_mod.Database;
const DatabaseError = database_mod.DatabaseError;
const Transaction = lattice.transaction.manager.Transaction;
const symbols_mod = lattice.graph.symbols;
const SymbolId = symbols_mod.SymbolId;
const analytics = lattice.graph.analytics;
const stream_store = lattice.stream.store;

pub const COMMUNITY_LABEL = "Community";
pub const IN_COMMUNITY_EDGE = "IN_COMMUNITY";
pub const PARENT_COMMUNITY_EDGE = "PARENT_COMMUNITY";
pub const COMPILED_FROM_EDGE = "COMPILED_FROM";
pub const HIERARCHY_CONSUMER = "__lattice_community_hierarchy";

pub const HierarchyOptions = struct {
    /// Number of hierarchy levels (`1..4`). Level 0 = fine, higher = coarser macro clusters.
    levels: u8 = 2,
    /// Leiden modularity resolution at level 0.
    base_resolution: f64 = 1.0,
    /// Multiplicative coarsening factor per level (`res_l = base_resolution * pow(resolution_scale, l)`).
    resolution_scale: f64 = 0.35,
    /// Optional target node label (when null, clusters all non-`:Community`, non-tombstoned nodes).
    label: ?[]const u8 = null,
    /// Optional target relationship type.
    relationship_type: ?[]const u8 = null,
    /// Skip rewriting communities whose membership, member properties, and internal topology are unchanged.
    incremental: bool = true,
    /// Maximum PageRank-ordered core entities recorded in `top_entities` and `extractive_summary`.
    summary_max_entities: u32 = 8,
};

pub const HierarchyStats = struct {
    levels_built: u32 = 0,
    communities_created: u32 = 0,
    communities_updated: u32 = 0,
    communities_unchanged: u32 = 0,
    communities_removed: u32 = 0,
    modularity: f64 = 0.0,
};

pub const DirtyCommunityInfo = struct {
    node_id: NodeId,
    community_key: []u8,
    level: u8,
    member_count: u64,
    extractive_summary: []u8,

    pub fn deinit(self: *DirtyCommunityInfo, allocator: Allocator) void {
        allocator.free(self.community_key);
        allocator.free(self.extractive_summary);
        self.* = undefined;
    }
};

pub fn freeDirtyCommunities(allocator: Allocator, items: []DirtyCommunityInfo) void {
    for (items) |*item| {
        item.deinit(allocator);
    }
    allocator.free(items);
}

fn mapAnyDbError(err: anyerror) DatabaseError {
    inline for (@typeInfo(DatabaseError).error_set.?) |e| {
        if (err == @field(anyerror, e.name)) return @field(DatabaseError, e.name);
    }
    return DatabaseError.IoError;
}

pub fn validateOptions(options: HierarchyOptions) DatabaseError!void {
    if (options.levels == 0 or options.levels > 4) {
        return DatabaseError.InvalidArgument;
    }
    if (!std.math.isFinite(options.base_resolution) or options.base_resolution <= 0.0) {
        return DatabaseError.InvalidArgument;
    }
    if (!std.math.isFinite(options.resolution_scale) or options.resolution_scale <= 0.0) {
        return DatabaseError.InvalidArgument;
    }
}

/// Ensures the equality index on `(:Community {community_key})` and the BM25 full-text
/// index on `(:Community {extractive_summary})` exist when called outside an active
/// write transaction.
pub fn ensureHierarchyIndexes(db: *Database) DatabaseError!void {
    if (db.read_only) return DatabaseError.PermissionDenied;
    if (db.active_writer_txn_id != null) return;

    if (!(try db.hasNodePropertyIndex(COMMUNITY_LABEL, "community_key"))) {
        db.createNodePropertyIndex(COMMUNITY_LABEL, "community_key") catch |err| switch (err) {
            DatabaseError.AlreadyExists, DatabaseError.TransactionConflict => {},
            else => return err,
        };
    }

    if (db.fts_reverse_tree != null) {
        if (!(try db.hasNodeFtsIndex(COMMUNITY_LABEL, "extractive_summary"))) {
            db.createNodeFtsIndex(COMMUNITY_LABEL, "extractive_summary") catch |err| switch (err) {
                DatabaseError.AlreadyExists,
                DatabaseError.InvalidArgument,
                DatabaseError.TransactionConflict,
                => {},
                else => return err,
            };
        }
    }
}

/// Materializes or incrementally refreshes the multi-level Leiden `:Community` hierarchy,
/// automatically ensuring indexes exist and committing atomically.
pub fn refreshHierarchy(
    allocator: Allocator,
    db: *Database,
    options: HierarchyOptions,
) DatabaseError!HierarchyStats {
    try validateOptions(options);
    if (db.read_only) return DatabaseError.PermissionDenied;

    try ensureHierarchyIndexes(db);

    var txn = try db.beginTransaction(.read_write);
    errdefer db.abortTransaction(&txn) catch {};

    const stats = try refreshHierarchyInTxn(allocator, db, &txn, options);
    try db.commitTransaction(&txn);
    return stats;
}

const ExistingCommunity = struct {
    node_id: NodeId,
    fingerprint: ?u64,
    seen: bool = false,
};

const VertexMeta = struct {
    display_name: []const u8,
    primary_label: ?[]const u8,
    snippet: ?[]const u8,
    content_hash: u64,
};

const TypedOutEdge = struct {
    dst: u32,
    edge_type: SymbolId,
};

fn hashPropertyValue(hasher: *std.hash.Wyhash, val: PropertyValue) void {
    switch (val) {
        .null_val => hasher.update(&.{0}),
        .bool_val => |b| hasher.update(&.{ 1, @intFromBool(b) }),
        .int_val => |i| {
            hasher.update(&.{2});
            hasher.update(std.mem.asBytes(&std.mem.nativeToLittle(i64, i)));
        },
        .float_val => |f| {
            hasher.update(&.{3});
            const bits: u64 = if (std.math.isNan(f)) 0x7ff8_0000_0000_0000 else @bitCast(f);
            hasher.update(std.mem.asBytes(&std.mem.nativeToLittle(u64, bits)));
        },
        .string_val => |s| {
            hasher.update(&.{4});
            const len_le = std.mem.nativeToLittle(u64, s.len);
            hasher.update(std.mem.asBytes(&len_le));
            hasher.update(s);
        },
        .bytes_val => |b| {
            hasher.update(&.{5});
            const len_le = std.mem.nativeToLittle(u64, b.len);
            hasher.update(std.mem.asBytes(&len_le));
            hasher.update(b);
        },
        .vector_val => {},
        .list_val => |items| {
            hasher.update(&.{7});
            const len_le = std.mem.nativeToLittle(u64, items.len);
            hasher.update(std.mem.asBytes(&len_le));
            for (items) |item| hashPropertyValue(hasher, item);
        },
        .map_val => |entries| {
            hasher.update(&.{8});
            const len_le = std.mem.nativeToLittle(u64, entries.len);
            hasher.update(std.mem.asBytes(&len_le));
            for (entries) |entry| {
                const klen_le = std.mem.nativeToLittle(u64, entry.key.len);
                hasher.update(std.mem.asBytes(&klen_le));
                hasher.update(entry.key);
                hashPropertyValue(hasher, entry.value);
            }
        },
        .span_val => |sp| {
            hasher.update(&.{9});
            hasher.update(std.mem.asBytes(&std.mem.nativeToLittle(u64, sp.blob_id)));
            hasher.update(std.mem.asBytes(&std.mem.nativeToLittle(u32, sp.offset)));
            hasher.update(std.mem.asBytes(&std.mem.nativeToLittle(u32, sp.length)));
        },
    }
}

fn cleanSnippet(arena: Allocator, raw: []const u8, max_len: usize) DatabaseError![]const u8 {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    var prev_space = true;

    for (raw) |ch| {
        const is_ws = ch == ' ' or ch == '\t' or ch == '\n' or ch == '\r';
        if (is_ws) {
            if (!prev_space) {
                out.append(arena, ' ') catch return DatabaseError.OutOfMemory;
                prev_space = true;
            }
        } else {
            out.append(arena, ch) catch return DatabaseError.OutOfMemory;
            prev_space = false;
        }
        if (out.items.len >= max_len + 16) break;
    }

    while (out.items.len > 0 and out.items[out.items.len - 1] == ' ') {
        out.items.len -= 1;
    }

    if (out.items.len <= max_len) {
        return out.items;
    }

    // Truncate cleanly at a UTF-8 character boundary (preferring last space).
    var cut: usize = max_len;
    while (cut > 0 and (out.items[cut] & 0xC0) == 0x80) : (cut -= 1) {}
    var space_cut = cut;
    while (space_cut > max_len / 2) : (space_cut -= 1) {
        if (out.items[space_cut] == ' ') {
            cut = space_cut;
            break;
        }
    }
    out.items.len = cut;
    out.appendSlice(arena, "...") catch return DatabaseError.OutOfMemory;
    return out.items;
}

fn buildVertexMeta(
    arena: Allocator,
    db: *Database,
    txn: *Transaction,
    nid: NodeId,
) DatabaseError!VertexMeta {
    const labels = try db.getNodeLabelsInTxn(txn, nid);
    defer {
        for (labels) |lbl| db.allocator.free(lbl);
        db.allocator.free(labels);
    }

    const props = try db.getNodePropertiesInTxn(txn, nid);
    defer db.freePropertyEntries(props);

    const sorted_labels = arena.alloc([]const u8, labels.len) catch return DatabaseError.OutOfMemory;
    for (labels, 0..) |lbl, i| {
        sorted_labels[i] = arena.dupe(u8, lbl) catch return DatabaseError.OutOfMemory;
    }
    std.mem.sort([]const u8, sorted_labels, {}, struct {
        fn asc(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.order(u8, a, b) == .lt;
        }
    }.asc);

    const prop_indices = arena.alloc(usize, props.len) catch return DatabaseError.OutOfMemory;
    for (0..props.len) |i| prop_indices[i] = i;
    std.mem.sort(usize, prop_indices, props, struct {
        fn asc(entries: []const Database.PropertyEntry, lhs: usize, rhs: usize) bool {
            return std.mem.order(u8, entries[lhs].key, entries[rhs].key) == .lt;
        }
    }.asc);

    var hasher = std.hash.Wyhash.init(0x5645525445585F48);
    for (sorted_labels) |lbl| {
        const len_le = std.mem.nativeToLittle(u64, lbl.len);
        hasher.update(std.mem.asBytes(&len_le));
        hasher.update(lbl);
    }
    for (prop_indices) |p_idx| {
        const p = props[p_idx];
        if (p.value == .vector_val) continue;
        const klen_le = std.mem.nativeToLittle(u64, p.key.len);
        hasher.update(std.mem.asBytes(&klen_le));
        hasher.update(p.key);
        hashPropertyValue(&hasher, p.value);
    }

    var primary_label: ?[]const u8 = null;
    for (sorted_labels) |lbl| {
        if (!std.mem.eql(u8, lbl, COMMUNITY_LABEL)) {
            primary_label = lbl;
            break;
        }
    }

    const name_keys = [_][]const u8{ "name", "title", "key", "id", "symbol", "path", "slug", "label" };
    var chosen_name: ?[]const u8 = null;
    var chosen_name_key: ?[]const u8 = null;

    outer_name: for (name_keys) |nk| {
        for (prop_indices) |p_idx| {
            const p = props[p_idx];
            if (p.value == .string_val and p.value.string_val.len > 0 and std.ascii.eqlIgnoreCase(p.key, nk)) {
                chosen_name = try cleanSnippet(arena, p.value.string_val, 72);
                chosen_name_key = p.key;
                break :outer_name;
            }
        }
    }

    if (chosen_name == null) {
        for (prop_indices) |p_idx| {
            const p = props[p_idx];
            if (p.value == .string_val and p.value.string_val.len > 0 and p.value.string_val.len <= 64) {
                chosen_name = try cleanSnippet(arena, p.value.string_val, 64);
                chosen_name_key = p.key;
                break;
            }
        }
    }

    const display_name = if (chosen_name) |cn|
        cn
    else if (primary_label) |pl|
        (std.fmt.allocPrint(arena, "{s}#{d}", .{ pl, nid }) catch return DatabaseError.OutOfMemory)
    else
        (std.fmt.allocPrint(arena, "Node#{d}", .{nid}) catch return DatabaseError.OutOfMemory);

    const snippet_keys = [_][]const u8{ "summary", "description", "text", "content", "body", "role", "note", "bio", "topic" };
    var snippet: ?[]const u8 = null;

    outer_snip: for (snippet_keys) |sk| {
        for (prop_indices) |p_idx| {
            const p = props[p_idx];
            if (chosen_name_key != null and std.mem.eql(u8, p.key, chosen_name_key.?)) continue;
            if (p.value == .string_val and p.value.string_val.len > 0 and std.ascii.eqlIgnoreCase(p.key, sk)) {
                const cleaned = try cleanSnippet(arena, p.value.string_val, 110);
                if (cleaned.len > 0) {
                    snippet = cleaned;
                    break :outer_snip;
                }
            }
        }
    }

    if (snippet == null) {
        for (prop_indices) |p_idx| {
            const p = props[p_idx];
            if (chosen_name_key != null and std.mem.eql(u8, p.key, chosen_name_key.?)) continue;
            if (p.value == .string_val and p.value.string_val.len > 0) {
                const cleaned = try cleanSnippet(arena, p.value.string_val, 110);
                if (cleaned.len > 0) {
                    snippet = cleaned;
                    break;
                }
            }
        }
    }

    return .{
        .display_name = display_name,
        .primary_label = primary_label,
        .snippet = snippet,
        .content_hash = hasher.final(),
    };
}

fn collectChangedSourceNodesFromChangefeed(
    arena: Allocator,
    db: *Database,
    prev_offset: u64,
    existing_comm_ids: *const std.AutoHashMap(NodeId, void),
    csr: *const analytics.CsrGraph,
    changed_out: *std.AutoHashMap(NodeId, void),
) DatabaseError!void {
    if (prev_offset == 0 or db.changefeed_retention == .off) return;

    var cursor = prev_offset;
    var pages: usize = 0;
    while (pages < 64) : (pages += 1) {
        var batch = db.readChanges(cursor, 2048, 0) catch {
            // If changefeed is off or trimmed, `member_fingerprint` still detects
            // all membership, property, label, and internal edge topology changes.
            return;
        };
        defer batch.deinit();

        if (batch.records.len == 0) break;

        for (batch.records) |rec| {
            cursor = rec.sequence;
            if (rec.payload != .map_val) continue;
            const entries = rec.payload.map_val;

            var entity_kind: []const u8 = "";
            var node_id_opt: ?NodeId = null;
            var source_id_opt: ?NodeId = null;
            var target_id_opt: ?NodeId = null;
            var edge_type_name: []const u8 = "";

            for (entries) |e| {
                if (std.mem.eql(u8, e.key, "entity") and e.value == .string_val) {
                    entity_kind = e.value.string_val;
                } else if (std.mem.eql(u8, e.key, "node_id") and e.value == .int_val) {
                    node_id_opt = @bitCast(e.value.int_val);
                } else if (std.mem.eql(u8, e.key, "source_id") and e.value == .int_val) {
                    source_id_opt = @bitCast(e.value.int_val);
                } else if (std.mem.eql(u8, e.key, "target_id") and e.value == .int_val) {
                    target_id_opt = @bitCast(e.value.int_val);
                } else if (std.mem.eql(u8, e.key, "type") and e.value == .string_val) {
                    edge_type_name = e.value.string_val;
                }
            }

            if (std.mem.eql(u8, entity_kind, "node")) {
                if (node_id_opt) |nid| {
                    if (!existing_comm_ids.contains(nid) and csr.vertexIndex(nid) != null) {
                        changed_out.put(nid, {}) catch return DatabaseError.OutOfMemory;
                    }
                }
            } else if (std.mem.eql(u8, entity_kind, "edge")) {
                if (std.mem.eql(u8, edge_type_name, IN_COMMUNITY_EDGE) or
                    std.mem.eql(u8, edge_type_name, PARENT_COMMUNITY_EDGE) or
                    std.mem.eql(u8, edge_type_name, COMPILED_FROM_EDGE))
                {
                    continue;
                }
                if (source_id_opt) |sid| {
                    if (!existing_comm_ids.contains(sid) and csr.vertexIndex(sid) != null) {
                        changed_out.put(sid, {}) catch return DatabaseError.OutOfMemory;
                    }
                }
                if (target_id_opt) |tid| {
                    if (!existing_comm_ids.contains(tid) and csr.vertexIndex(tid) != null) {
                        changed_out.put(tid, {}) catch return DatabaseError.OutOfMemory;
                    }
                }
            }
        }

        if (batch.records.len < 2048) break;
    }
    _ = arena;
}

const SynthesizedSummary = struct {
    top_entity_values: []PropertyValue,
    extractive_summary: []const u8,
};

fn synthesizeCommunitySummary(
    arena: Allocator,
    db: *Database,
    csr: *const analytics.CsrGraph,
    metas: []const VertexMeta,
    pr_scores: []const f64,
    in_community: []const bool,
    typed_out_offsets: []const u32,
    typed_out_edges: []const TypedOutEdge,
    members: []const u32,
    level: u8,
    max_entities: u32,
) DatabaseError!SynthesizedSummary {
    const ranked_members = arena.dupe(u32, members) catch return DatabaseError.OutOfMemory;
    const RankCtx = struct {
        scores: []const f64,
        fn desc(ctx: @This(), lhs: u32, rhs: u32) bool {
            const sl = ctx.scores[lhs];
            const sr = ctx.scores[rhs];
            if (sl != sr) return sl > sr;
            return lhs < rhs;
        }
    };
    std.mem.sort(u32, ranked_members, RankCtx{ .scores = pr_scores }, RankCtx.desc);

    const take = @min(ranked_members.len, @as(usize, @max(@as(u32, 1), max_entities)));
    const top_vals = arena.alloc(PropertyValue, take) catch return DatabaseError.OutOfMemory;
    for (0..take) |i| {
        const u = ranked_members[i];
        top_vals[i] = .{ .string_val = metas[u].display_name };
    }

    // Dominant entity labels inside this community
    var label_counts = std.StringHashMap(u32).init(arena);
    for (members) |u| {
        if (metas[u].primary_label) |lbl| {
            const gop = label_counts.getOrPut(lbl) catch return DatabaseError.OutOfMemory;
            if (gop.found_existing) {
                gop.value_ptr.* += 1;
            } else {
                gop.value_ptr.* = 1;
            }
        }
    }

    const NameCount = struct {
        name: []const u8,
        count: u32,
    };

    var dom_labels: std.ArrayListUnmanaged(NameCount) = .empty;
    var lit = label_counts.iterator();
    while (lit.next()) |kv| {
        dom_labels.append(arena, .{ .name = kv.key_ptr.*, .count = kv.value_ptr.* }) catch return DatabaseError.OutOfMemory;
    }
    std.mem.sort(NameCount, dom_labels.items, {}, struct {
        fn desc(_: void, a: NameCount, b: NameCount) bool {
            if (a.count != b.count) return a.count > b.count;
            return std.mem.order(u8, a.name, b.name) == .lt;
        }
    }.desc);

    // Dominant internal relationship types inside this community
    var rel_sym_counts = std.AutoHashMap(SymbolId, u32).init(arena);
    for (members) |u| {
        for (typed_out_edges[typed_out_offsets[u]..typed_out_offsets[@as(usize, u) + 1]]) |te| {
            if (!in_community[te.dst]) continue;
            const gop = rel_sym_counts.getOrPut(te.edge_type) catch return DatabaseError.OutOfMemory;
            if (gop.found_existing) {
                gop.value_ptr.* += 1;
            } else {
                gop.value_ptr.* = 1;
            }
        }
    }

    var dom_rels: std.ArrayListUnmanaged(NameCount) = .empty;
    var rit = rel_sym_counts.iterator();
    while (rit.next()) |kv| {
        const resolved = db.symbol_table.resolve(kv.key_ptr.*) catch continue;
        defer db.symbol_table.freeString(resolved);
        const duped = arena.dupe(u8, resolved) catch return DatabaseError.OutOfMemory;
        dom_rels.append(arena, .{ .name = duped, .count = kv.value_ptr.* }) catch return DatabaseError.OutOfMemory;
    }
    std.mem.sort(NameCount, dom_rels.items, {}, struct {
        fn desc(_: void, a: NameCount, b: NameCount) bool {
            if (a.count != b.count) return a.count > b.count;
            return std.mem.order(u8, a.name, b.name) == .lt;
        }
    }.desc);

    var buf: std.ArrayListUnmanaged(u8) = .empty;
    const header = std.fmt.allocPrint(
        arena,
        "[Community L{d} | {d} {s}] Core entities: ",
        .{ level, members.len, if (members.len == 1) "entity" else "entities" },
    ) catch return DatabaseError.OutOfMemory;
    buf.appendSlice(arena, header) catch return DatabaseError.OutOfMemory;

    for (0..take) |i| {
        if (i > 0) buf.appendSlice(arena, ", ") catch return DatabaseError.OutOfMemory;
        buf.appendSlice(arena, metas[ranked_members[i]].display_name) catch return DatabaseError.OutOfMemory;
    }
    if (ranked_members.len > take) {
        const more = std.fmt.allocPrint(arena, " (+{d} more)", .{ranked_members.len - take}) catch return DatabaseError.OutOfMemory;
        buf.appendSlice(arena, more) catch return DatabaseError.OutOfMemory;
    }
    buf.append(arena, '.') catch return DatabaseError.OutOfMemory;

    if (dom_labels.items.len > 0) {
        buf.appendSlice(arena, " Entity types: ") catch return DatabaseError.OutOfMemory;
        const l_take = @min(dom_labels.items.len, 3);
        for (dom_labels.items[0..l_take], 0..) |dl, idx| {
            if (idx > 0) buf.appendSlice(arena, ", ") catch return DatabaseError.OutOfMemory;
            buf.appendSlice(arena, dl.name) catch return DatabaseError.OutOfMemory;
        }
        buf.append(arena, '.') catch return DatabaseError.OutOfMemory;
    }

    if (dom_rels.items.len > 0) {
        buf.appendSlice(arena, " Key relations: ") catch return DatabaseError.OutOfMemory;
        const r_take = @min(dom_rels.items.len, 4);
        for (dom_rels.items[0..r_take], 0..) |dr, idx| {
            if (idx > 0) buf.appendSlice(arena, ", ") catch return DatabaseError.OutOfMemory;
            buf.appendSlice(arena, dr.name) catch return DatabaseError.OutOfMemory;
        }
        buf.append(arena, '.') catch return DatabaseError.OutOfMemory;
    }

    var highlights_added: usize = 0;
    for (ranked_members) |u| {
        if (highlights_added >= 3) break;
        const snip = metas[u].snippet orelse continue;
        if (highlights_added == 0) {
            buf.appendSlice(arena, " Highlights: ") catch return DatabaseError.OutOfMemory;
        } else {
            buf.appendSlice(arena, "; ") catch return DatabaseError.OutOfMemory;
        }
        buf.appendSlice(arena, metas[u].display_name) catch return DatabaseError.OutOfMemory;
        buf.appendSlice(arena, " — ") catch return DatabaseError.OutOfMemory;
        buf.appendSlice(arena, snip) catch return DatabaseError.OutOfMemory;
        highlights_added += 1;
    }
    if (highlights_added > 0) {
        buf.append(arena, '.') catch return DatabaseError.OutOfMemory;
    }

    _ = csr;
    return .{
        .top_entity_values = top_vals,
        .extractive_summary = buf.items,
    };
}

fn deleteIncomingEdgesOfType(
    db: *Database,
    txn: *Transaction,
    node_id: NodeId,
    edge_type: []const u8,
) DatabaseError!void {
    const type_sym = db.symbol_table.lookup(edge_type) catch |err| switch (err) {
        symbols_mod.SymbolError.NotFound => return,
        symbols_mod.SymbolError.OutOfMemory => return DatabaseError.OutOfMemory,
        else => return DatabaseError.IoError,
    };
    const refs = try db.getIncomingEdgeRefsByTypeInTxn(txn, node_id, type_sym);
    defer db.allocator.free(refs);
    for (refs) |ref| {
        db.deleteEdgeById(txn, ref.id) catch |err| return mapAnyDbError(err);
    }
}

fn deleteOutgoingEdgesOfType(
    db: *Database,
    txn: *Transaction,
    node_id: NodeId,
    edge_type: []const u8,
) DatabaseError!void {
    const type_sym = db.symbol_table.lookup(edge_type) catch |err| switch (err) {
        symbols_mod.SymbolError.NotFound => return,
        symbols_mod.SymbolError.OutOfMemory => return DatabaseError.OutOfMemory,
        else => return DatabaseError.IoError,
    };
    const refs = try db.getOutgoingEdgeRefsByTypeInTxn(txn, node_id, type_sym);
    defer db.allocator.free(refs);
    for (refs) |ref| {
        db.deleteEdgeById(txn, ref.id) catch |err| return mapAnyDbError(err);
    }
}

fn syncParentCommunityEdge(
    db: *Database,
    txn: *Transaction,
    child_comm_id: NodeId,
    desired_parent_id: NodeId,
) DatabaseError!void {
    const parent_sym_opt: ?SymbolId = db.symbol_table.lookup(PARENT_COMMUNITY_EDGE) catch |err| switch (err) {
        symbols_mod.SymbolError.NotFound => null,
        symbols_mod.SymbolError.OutOfMemory => return DatabaseError.OutOfMemory,
        else => return DatabaseError.IoError,
    };

    if (parent_sym_opt) |parent_sym| {
        const out_refs = try db.getOutgoingEdgeRefsByTypeInTxn(txn, child_comm_id, parent_sym);
        defer db.allocator.free(out_refs);

        if (out_refs.len == 1 and out_refs[0].target == desired_parent_id) {
            return;
        }
        for (out_refs) |ref| {
            db.deleteEdgeById(txn, ref.id) catch |err| return mapAnyDbError(err);
        }
    }

    db.createEdge(txn, child_comm_id, desired_parent_id, PARENT_COMMUNITY_EDGE) catch |err| {
        return mapAnyDbError(err);
    };
}

/// Materializes or incrementally refreshes the multi-level Leiden `:Community` hierarchy
/// inside an existing read-write `Transaction`.
pub fn refreshHierarchyInTxn(
    allocator: Allocator,
    db: *Database,
    txn: *Transaction,
    options: HierarchyOptions,
) DatabaseError!HierarchyStats {
    try validateOptions(options);
    if (db.read_only) return DatabaseError.PermissionDenied;
    if (!txn.isActive()) return DatabaseError.TransactionNotActive;
    if (txn.mode == .read_only) return DatabaseError.TransactionReadOnly;

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var stats = HierarchyStats{};

    // 1. Snapshot existing `:Community` nodes in `txn`
    const raw_existing_comms = try db.getNodesByLabelInTxn(txn, COMMUNITY_LABEL);
    defer db.allocator.free(raw_existing_comms);

    const deleted_sym: ?SymbolId = db.symbol_table.lookup("deleted") catch null;

    var existing_comm_id_set = std.AutoHashMap(NodeId, void).init(a);
    var existing_by_key = std.StringHashMap(ExistingCommunity).init(a);
    var orphan_comm_ids: std.ArrayListUnmanaged(NodeId) = .empty;

    for (raw_existing_comms) |cid| {
        if (!(try db.nodeVisibleInTxn(txn, cid))) continue;
        existing_comm_id_set.put(cid, {}) catch return DatabaseError.OutOfMemory;

        var is_tombstoned = false;
        if (deleted_sym) |dsym| {
            var stack_buf: [64]u8 = undefined;
            var fba = std.heap.FixedBufferAllocator.init(&stack_buf);
            if (db.getNodePropertyByKeyInTxn(txn, cid, dsym, fba.allocator(), null)) |val_opt| {
                if (val_opt) |val| {
                    is_tombstoned = (val == .bool_val and val.bool_val);
                }
            } else |_| {}
        }

        if (is_tombstoned) {
            orphan_comm_ids.append(a, cid) catch return DatabaseError.OutOfMemory;
            continue;
        }

        const key_prop = try db.getNodePropertyInTxn(txn, cid, "community_key");
        defer if (key_prop) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };

        const key_str: ?[]const u8 = if (key_prop) |kp|
            (if (kp == .string_val and kp.string_val.len > 0) kp.string_val else null)
        else
            null;

        if (key_str == null) {
            orphan_comm_ids.append(a, cid) catch return DatabaseError.OutOfMemory;
            continue;
        }

        const owned_key = a.dupe(u8, key_str.?) catch return DatabaseError.OutOfMemory;
        if (existing_by_key.contains(owned_key)) {
            orphan_comm_ids.append(a, cid) catch return DatabaseError.OutOfMemory;
            continue;
        }

        var fp_opt: ?u64 = null;
        const fp_prop = try db.getNodePropertyInTxn(txn, cid, "member_fingerprint");
        defer if (fp_prop) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        if (fp_prop) |fpp| {
            if (fpp == .int_val) {
                fp_opt = @bitCast(fpp.int_val);
            }
        }

        existing_by_key.put(owned_key, .{
            .node_id = cid,
            .fingerprint = fp_opt,
            .seen = false,
        }) catch return DatabaseError.OutOfMemory;
    }

    // 2. Build filtered induced CSR graph of target entities (never clustering `:Community` nodes!)
    if (options.label) |wanted_lbl| {
        if (std.mem.eql(u8, wanted_lbl, COMMUNITY_LABEL)) {
            return DatabaseError.InvalidArgument;
        }
    }

    var csr = try analytics.CsrGraph.buildWithOptions(a, db, txn, .{
        .label = options.label,
        .exclude_label = COMMUNITY_LABEL,
        .relationship_type = options.relationship_type,
        .exclude_relationship_types = &.{
            IN_COMMUNITY_EDGE,
            PARENT_COMMUNITY_EDGE,
            COMPILED_FROM_EDGE,
        },
        .exclude_tombstoned = true,
    });

    const n = csr.nodeCount();
    if (n == 0) {
        for (orphan_comm_ids.items) |cid| {
            db.detachDeleteNode(txn, cid) catch |err| return mapAnyDbError(err);
            stats.communities_removed += 1;
        }
        var eit = existing_by_key.valueIterator();
        while (eit.next()) |ec| {
            db.detachDeleteNode(txn, ec.node_id) catch |err| return mapAnyDbError(err);
            stats.communities_removed += 1;
        }
        if (db.changefeed_retention != .off) {
            if (db.changefeedStatus() catch null) |cf| {
                db.setStreamOffset(txn, stream_store.changes_stream, HIERARCHY_CONSUMER, cf.last_sequence) catch {};
            }
        }
        return stats;
    }

    // 3. Inspect `__lattice_changes` since consumer `"__lattice_community_hierarchy"` offset
    var changed_member_ids = std.AutoHashMap(NodeId, void).init(a);
    if (options.incremental) {
        const prev_offset = (db.getStreamOffset(stream_store.changes_stream, HIERARCHY_CONSUMER) catch null) orelse 0;
        try collectChangedSourceNodesFromChangefeed(
            a,
            db,
            prev_offset,
            &existing_comm_id_set,
            &csr,
            &changed_member_ids,
        );
    }

    // 4. Compute global PageRank scores & hydrate vertex metadata + typed internal edges once
    const pr_scores = try analytics.pageRankScoresOnCsr(a, &csr, 0.85, 30, 1e-6);

    const metas = a.alloc(VertexMeta, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| {
        metas[u] = try buildVertexMeta(a, db, txn, csr.node_ids[u]);
    }

    // Build CSR-aligned typed outgoing edge list for O(1) internal edge fingerprinting & relation summary
    const typed_out_offsets = a.alloc(u32, @as(usize, n) + 1) catch return DatabaseError.OutOfMemory;
    var typed_edges_builder: std.ArrayListUnmanaged(TypedOutEdge) = .empty;
    {
        const excl_syms: [3]?SymbolId = .{
            db.symbol_table.lookup(IN_COMMUNITY_EDGE) catch null,
            db.symbol_table.lookup(PARENT_COMMUNITY_EDGE) catch null,
            db.symbol_table.lookup(COMPILED_FROM_EDGE) catch null,
        };
        var rt_sym_opt: ?SymbolId = null;
        var rt_missing = false;
        if (options.relationship_type) |rt| {
            rt_sym_opt = db.symbol_table.lookup(rt) catch |err| switch (err) {
                symbols_mod.SymbolError.NotFound => blk: {
                    rt_missing = true;
                    break :blk null;
                },
                else => return DatabaseError.IoError,
            };
        }

        const isExcludedSym = struct {
            fn check(arr: [3]?SymbolId, sid: SymbolId) bool {
                for (arr) |opt| {
                    if (opt) |s| if (s == sid) return true;
                }
                return false;
            }
        }.check;

        if (rt_missing) {
            @memset(typed_out_offsets, 0);
        } else {
            for (0..n) |u| {
                typed_out_offsets[u] = @intCast(typed_edges_builder.items.len);
                const src_nid = csr.node_ids[u];
                const refs = if (rt_sym_opt) |sid|
                    try db.getOutgoingEdgeRefsByTypeInTxn(txn, src_nid, sid)
                else
                    try db.getOutgoingEdgeRefsInTxn(txn, src_nid);
                defer db.allocator.free(refs);

                const start_pos = typed_edges_builder.items.len;
                for (refs) |ref| {
                    if (isExcludedSym(excl_syms, ref.edge_type)) continue;
                    const v = csr.vertexIndex(ref.target) orelse continue;
                    typed_edges_builder.append(a, .{
                        .dst = v,
                        .edge_type = ref.edge_type,
                    }) catch return DatabaseError.OutOfMemory;
                }
                const sub = typed_edges_builder.items[start_pos..];
                std.mem.sort(TypedOutEdge, sub, {}, struct {
                    fn asc(_: void, lhs: TypedOutEdge, rhs: TypedOutEdge) bool {
                        if (lhs.dst != rhs.dst) return lhs.dst < rhs.dst;
                        return lhs.edge_type < rhs.edge_type;
                    }
                }.asc);
            }
            typed_out_offsets[n] = @intCast(typed_edges_builder.items.len);
        }
    }
    const typed_out_edges = typed_edges_builder.items;

    // Scratch boolean mask of vertices belonging to the community currently being processed
    const in_comm_mask = a.alloc(bool, n) catch return DatabaseError.OutOfMemory;
    @memset(in_comm_mask, false);

    // 5. Multi-level Leiden hierarchy construction (`0..options.levels`)
    var prev_comm_members: [][]u32 = &.{};
    var prev_comm_node_ids: []NodeId = &.{};

    var level_u8: u8 = 0;
    while (level_u8 < options.levels) : (level_u8 += 1) {
        const res_l = options.base_resolution *
            std.math.pow(f64, options.resolution_scale, @as(f64, @floatFromInt(level_u8)));

        const leiden_res = try analytics.leidenOnCsr(a, &csr, .{
            .resolution = res_l,
        });
        if (level_u8 == 0) {
            stats.modularity = if (std.math.isFinite(leiden_res.modularity)) leiden_res.modularity else 0.0;
        }

        const num_comms = leiden_res.community_count;
        const vertex_comm = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
        const comm_counts = a.alloc(u32, num_comms) catch return DatabaseError.OutOfMemory;
        @memset(comm_counts, 0);

        for (leiden_res.entries) |entry| {
            const u = csr.vertexIndex(entry.node_id).?;
            const cid: u32 = @intCast(entry.community_id);
            vertex_comm[u] = cid;
            comm_counts[cid] += 1;
        }

        const comm_members = a.alloc([]u32, num_comms) catch return DatabaseError.OutOfMemory;
        for (0..num_comms) |c| {
            comm_members[c] = a.alloc(u32, comm_counts[c]) catch return DatabaseError.OutOfMemory;
            comm_counts[c] = 0;
        }
        // Iterate `u = 0..n` in strictly ascending `NodeId` order so `comm_members[c]` is sorted ascending!
        for (0..n) |u_usize| {
            const u: u32 = @intCast(u_usize);
            const c = vertex_comm[u];
            const pos = comm_counts[c];
            comm_members[c][pos] = u;
            comm_counts[c] = pos + 1;
        }

        // For `level > 0`, compute dominant parent community at `level_u8` for each child at `level_u8 - 1`
        var child_to_parent: []u32 = &.{};
        if (level_u8 > 0 and prev_comm_members.len > 0 and num_comms > 0) {
            child_to_parent = a.alloc(u32, prev_comm_members.len) catch return DatabaseError.OutOfMemory;
            const overlap_counts = a.alloc(u32, num_comms) catch return DatabaseError.OutOfMemory;
            @memset(overlap_counts, 0);
            const overlap_pr = a.alloc(f64, num_comms) catch return DatabaseError.OutOfMemory;
            @memset(overlap_pr, 0.0);
            const touched_parents = a.alloc(u32, num_comms) catch return DatabaseError.OutOfMemory;

            for (prev_comm_members, 0..) |c_members, child_idx| {
                var touched_len: usize = 0;
                for (c_members) |u| {
                    const p = vertex_comm[u];
                    if (overlap_counts[p] == 0) {
                        touched_parents[touched_len] = p;
                        touched_len += 1;
                    }
                    overlap_counts[p] += 1;
                    overlap_pr[p] += pr_scores[u];
                }

                var best_p: u32 = touched_parents[0];
                for (touched_parents[1..touched_len]) |cand_p| {
                    if (overlap_counts[cand_p] > overlap_counts[best_p] or
                        (overlap_counts[cand_p] == overlap_counts[best_p] and overlap_pr[cand_p] > overlap_pr[best_p] + 1e-15) or
                        (overlap_counts[cand_p] == overlap_counts[best_p] and @abs(overlap_pr[cand_p] - overlap_pr[best_p]) <= 1e-15 and cand_p < best_p))
                    {
                        best_p = cand_p;
                    }
                }

                for (touched_parents[0..touched_len]) |tp| {
                    overlap_counts[tp] = 0;
                    overlap_pr[tp] = 0.0;
                }
                child_to_parent[child_idx] = best_p;
            }
        }

        const curr_comm_node_ids = a.alloc(NodeId, num_comms) catch return DatabaseError.OutOfMemory;
        const level_modularity: f64 = if (std.math.isFinite(leiden_res.modularity)) leiden_res.modularity else 0.0;

        for (0..num_comms) |c| {
            const members = comm_members[c];
            std.debug.assert(members.len > 0);
            const anchor_min_nid = csr.node_ids[members[0]];
            const comm_key = std.fmt.allocPrint(a, "L{d}:{d}", .{ level_u8, anchor_min_nid }) catch return DatabaseError.OutOfMemory;

            for (members) |u| in_comm_mask[u] = true;
            defer for (members) |u| {
                in_comm_mask[u] = false;
            };

            // Compute deterministic 64-bit `member_fingerprint` over sorted members + member properties + internal edges
            var fp_hasher = std.hash.Wyhash.init(0x4C41545449434500 ^ (@as(u64, level_u8) *% 0x9E3779B97F4A7C15));
            const mcount_le = std.mem.nativeToLittle(u64, members.len);
            fp_hasher.update(std.mem.asBytes(&mcount_le));

            var has_changed_member = false;
            var internal_edge_count: u64 = 0;

            for (members) |u| {
                const nid = csr.node_ids[u];
                if (changed_member_ids.contains(nid)) {
                    has_changed_member = true;
                }
                const nid_le = std.mem.nativeToLittle(u64, nid);
                const chash_le = std.mem.nativeToLittle(u64, metas[u].content_hash);
                fp_hasher.update(std.mem.asBytes(&nid_le));
                fp_hasher.update(std.mem.asBytes(&chash_le));

                for (typed_out_edges[typed_out_offsets[u]..typed_out_offsets[@as(usize, u) + 1]]) |te| {
                    if (!in_comm_mask[te.dst]) continue;
                    internal_edge_count += 1;
                    const dst_nid_le = std.mem.nativeToLittle(u64, csr.node_ids[te.dst]);
                    const sym_le = std.mem.nativeToLittle(u16, te.edge_type);
                    fp_hasher.update(std.mem.asBytes(&dst_nid_le));
                    fp_hasher.update(std.mem.asBytes(&sym_le));
                }
            }
            const ie_le = std.mem.nativeToLittle(u64, internal_edge_count);
            fp_hasher.update(std.mem.asBytes(&ie_le));
            const fingerprint = fp_hasher.final();

            const existing_ptr = existing_by_key.getPtr(comm_key);
            if (existing_ptr) |ep| {
                ep.seen = true;
            }

            const is_unchanged = options.incremental and
                existing_ptr != null and
                existing_ptr.?.fingerprint != null and
                existing_ptr.?.fingerprint.? == fingerprint and
                !has_changed_member;

            if (is_unchanged) {
                stats.communities_unchanged += 1;
                curr_comm_node_ids[c] = existing_ptr.?.node_id;
                continue;
            }

            const synth = try synthesizeCommunitySummary(
                a,
                db,
                &csr,
                metas,
                pr_scores,
                in_comm_mask,
                typed_out_offsets,
                typed_out_edges,
                members,
                level_u8,
                options.summary_max_entities,
            );

            const comm_nid: NodeId = if (existing_ptr) |ep| blk: {
                stats.communities_updated += 1;
                try deleteIncomingEdgesOfType(db, txn, ep.node_id, IN_COMMUNITY_EDGE);
                try deleteOutgoingEdgesOfType(db, txn, ep.node_id, COMPILED_FROM_EDGE);
                break :blk ep.node_id;
            } else blk: {
                stats.communities_created += 1;
                break :blk db.createNode(txn, &.{COMMUNITY_LABEL}) catch |err| return mapAnyDbError(err);
            };

            db.setNodeProperty(txn, comm_nid, "community_key", .{ .string_val = comm_key }) catch |err| return mapAnyDbError(err);
            db.setNodeProperty(txn, comm_nid, "level", .{ .int_val = @intCast(level_u8) }) catch |err| return mapAnyDbError(err);
            db.setNodeProperty(txn, comm_nid, "member_count", .{ .int_val = @intCast(members.len) }) catch |err| return mapAnyDbError(err);
            db.setNodeProperty(txn, comm_nid, "modularity", .{ .float_val = level_modularity }) catch |err| return mapAnyDbError(err);
            db.setNodeProperty(txn, comm_nid, "member_fingerprint", .{ .int_val = @bitCast(fingerprint) }) catch |err| return mapAnyDbError(err);
            db.setNodeProperty(txn, comm_nid, "top_entities", .{ .list_val = synth.top_entity_values }) catch |err| return mapAnyDbError(err);
            db.setNodeProperty(txn, comm_nid, "extractive_summary", .{ .string_val = synth.extractive_summary }) catch |err| return mapAnyDbError(err);
            db.setNodeProperty(txn, comm_nid, "dirty", .{ .bool_val = true }) catch |err| return mapAnyDbError(err);

            for (members) |u| {
                const member_nid = csr.node_ids[u];
                const in_edge_id = db.createEdgeAndGetId(txn, member_nid, comm_nid, IN_COMMUNITY_EDGE) catch |err| return mapAnyDbError(err);
                db.setEdgePropertyById(txn, in_edge_id, "level", .{ .int_val = @intCast(level_u8) }) catch |err| return mapAnyDbError(err);
                db.createEdge(txn, comm_nid, member_nid, COMPILED_FROM_EDGE) catch |err| return mapAnyDbError(err);
            }

            curr_comm_node_ids[c] = comm_nid;
        }

        // Link `(child_comm)-[:PARENT_COMMUNITY]->(parent_comm)` when `level > 0`
        if (level_u8 > 0 and prev_comm_node_ids.len > 0 and curr_comm_node_ids.len > 0) {
            for (prev_comm_node_ids, 0..) |child_nid, child_idx| {
                const parent_nid = curr_comm_node_ids[child_to_parent[child_idx]];
                try syncParentCommunityEdge(db, txn, child_nid, parent_nid);
            }
        }

        prev_comm_members = comm_members;
        prev_comm_node_ids = curr_comm_node_ids;
    }

    // Ensure top-level communities carry no stale outgoing `:PARENT_COMMUNITY` edges
    for (prev_comm_node_ids) |top_nid| {
        try deleteOutgoingEdgesOfType(db, txn, top_nid, PARENT_COMMUNITY_EDGE);
    }

    // 6. Delete stale `:Community` nodes from previous runs that no longer exist
    for (orphan_comm_ids.items) |cid| {
        db.detachDeleteNode(txn, cid) catch |err| return mapAnyDbError(err);
        stats.communities_removed += 1;
    }
    var eit = existing_by_key.valueIterator();
    while (eit.next()) |ec| {
        if (!ec.seen) {
            db.detachDeleteNode(txn, ec.node_id) catch |err| return mapAnyDbError(err);
            stats.communities_removed += 1;
        }
    }

    // 7. Record `__lattice_changes` offset for consumer `"__lattice_community_hierarchy"`
    if (db.changefeed_retention != .off) {
        if (db.changefeedStatus() catch null) |cf| {
            db.setStreamOffset(txn, stream_store.changes_stream, HIERARCHY_CONSUMER, cf.last_sequence) catch {};
        }
    }

    stats.levels_built = options.levels;
    return stats;
}

/// Returns all non-tombstoned `:Community` nodes currently marked `dirty = true`
/// (optionally filtered to `level_opt`), ordered deterministically by `level` ASC,
/// `member_count` DESC, `node_id` ASC.
/// Caller frees the returned slice using `freeDirtyCommunities(allocator, list)`.
pub fn getDirtyCommunities(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    level_opt: ?u8,
) DatabaseError![]DirtyCommunityInfo {
    const comm_ids = try db.getNodesByLabelInTxn(txn, COMMUNITY_LABEL);
    defer db.allocator.free(comm_ids);

    const deleted_sym: ?SymbolId = db.symbol_table.lookup("deleted") catch null;

    var list: std.ArrayListUnmanaged(DirtyCommunityInfo) = .empty;
    errdefer {
        for (list.items) |*item| item.deinit(allocator);
        list.deinit(allocator);
    }

    for (comm_ids) |cid| {
        if (!(try db.nodeVisibleInTxn(txn, cid))) continue;

        if (deleted_sym) |dsym| {
            var stack_buf: [64]u8 = undefined;
            var fba = std.heap.FixedBufferAllocator.init(&stack_buf);
            if (db.getNodePropertyByKeyInTxn(txn, cid, dsym, fba.allocator(), null)) |val_opt| {
                if (val_opt) |val| {
                    if (val == .bool_val and val.bool_val) continue;
                }
            } else |_| {}
        }

        const dirty_prop = try db.getNodePropertyInTxn(txn, cid, "dirty");
        defer if (dirty_prop) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        const is_dirty = if (dirty_prop) |dp| (dp == .bool_val and dp.bool_val) else false;
        if (!is_dirty) continue;

        const lvl_prop = try db.getNodePropertyInTxn(txn, cid, "level");
        defer if (lvl_prop) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        const lvl_i64: i64 = if (lvl_prop) |lp| (if (lp == .int_val) lp.int_val else 0) else 0;
        const lvl: u8 = @intCast(std.math.clamp(lvl_i64, 0, 255));
        if (level_opt) |wanted_lvl| {
            if (lvl != wanted_lvl) continue;
        }

        const mc_prop = try db.getNodePropertyInTxn(txn, cid, "member_count");
        defer if (mc_prop) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        const member_count: u64 = if (mc_prop) |mp|
            (if (mp == .int_val and mp.int_val > 0) @intCast(mp.int_val) else 0)
        else
            0;

        const key_prop = try db.getNodePropertyInTxn(txn, cid, "community_key");
        defer if (key_prop) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        const key_slice: []const u8 = if (key_prop) |kp|
            (if (kp == .string_val) kp.string_val else "")
        else
            "";

        const sum_prop = try db.getNodePropertyInTxn(txn, cid, "extractive_summary");
        defer if (sum_prop) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        const sum_slice: []const u8 = if (sum_prop) |sp|
            (if (sp == .string_val) sp.string_val else "")
        else
            "";

        const owned_key = allocator.dupe(u8, key_slice) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(owned_key);
        const owned_sum = allocator.dupe(u8, sum_slice) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(owned_sum);

        list.append(allocator, .{
            .node_id = cid,
            .community_key = owned_key,
            .level = lvl,
            .member_count = member_count,
            .extractive_summary = owned_sum,
        }) catch return DatabaseError.OutOfMemory;
    }

    std.mem.sort(DirtyCommunityInfo, list.items, {}, struct {
        fn asc(_: void, a: DirtyCommunityInfo, b: DirtyCommunityInfo) bool {
            if (a.level != b.level) return a.level < b.level;
            if (a.member_count != b.member_count) return a.member_count > b.member_count;
            return a.node_id < b.node_id;
        }
    }.asc);

    return list.toOwnedSlice(allocator) catch return DatabaseError.OutOfMemory;
}

/// Sets a custom (e.g. LLM-generated) thematic `summary` on `community_node_id`,
/// clearing `dirty = false` and recording `summarized_at = now_ms`.
pub fn setCommunitySummary(
    db: *Database,
    txn: ?*Transaction,
    community_node_id: NodeId,
    summary_text: []const u8,
) DatabaseError!void {
    if (db.read_only) return DatabaseError.PermissionDenied;

    var auto_txn: ?Transaction = null;
    if (txn == null) {
        auto_txn = try db.beginTransaction(.read_write);
    }
    errdefer {
        if (auto_txn) |*t| db.abortTransaction(t) catch {};
    }
    const active_txn: *Transaction = if (auto_txn) |*t| t else txn.?;

    if (!active_txn.isActive()) return DatabaseError.TransactionNotActive;
    if (active_txn.mode == .read_only) return DatabaseError.TransactionReadOnly;
    if (!(try db.nodeExistsInTxn(active_txn, community_node_id))) return DatabaseError.NotFound;

    const now_ms: i64 = @import("compat").milliTimestamp();
    db.setNodeProperty(active_txn, community_node_id, "summary", .{ .string_val = summary_text }) catch |err| return mapAnyDbError(err);
    db.setNodeProperty(active_txn, community_node_id, "dirty", .{ .bool_val = false }) catch |err| return mapAnyDbError(err);
    db.setNodeProperty(active_txn, community_node_id, "summarized_at", .{ .int_val = now_ms }) catch |err| return mapAnyDbError(err);

    if (auto_txn) |*t| {
        try db.commitTransaction(t);
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

const temporal_memory = lattice.graph.temporal_memory;
const context_mod = lattice.graph.context;

fn createClusterGraphFixture(db: *Database) !struct {
    a1: [5]NodeId,
    a2: [5]NodeId,
    b1: [5]NodeId,
    b2: [5]NodeId,
} {
    var txn = try db.beginTransaction(.read_write);
    errdefer db.abortTransaction(&txn) catch {};

    const svc_lbl = [_][]const u8{"Service"};

    const a1_specs = [_][2][]const u8{
        .{ "AuthService", "Handles OAuth2 login flows and JWT token issuance" },
        .{ "TokenValidator", "Verifies cryptographic signatures and expiry claims" },
        .{ "JwtSigner", "Rotates asymmetric Ed25519 signing keys" },
        .{ "OAuthGateway", "Federates OIDC identity providers and callback endpoints" },
        .{ "MfaChallenge", "Issues TOTP and WebAuthn second-factor challenges" },
    };
    const a2_specs = [_][2][]const u8{
        .{ "RedisSession", "Stores active user sessions and sliding TTL cursors" },
        .{ "SessionBlacklist", "Tracks revoked refresh tokens for immediate logout" },
        .{ "RefreshTokenStore", "Persists rotating refresh token families" },
        .{ "SessionReaper", "Purges expired session records and stale locks" },
        .{ "CookieCodec", "Encrypts HttpOnly session cookies with AEAD keys" },
    };
    const b1_specs = [_][2][]const u8{
        .{ "PaymentEngine", "Orchestrates credit card authorization and capture" },
        .{ "StripeWebhook", "Processes asynchronous payment gateway webhook events" },
        .{ "ChargeProcessor", "Executes idempotent payment gateway charges" },
        .{ "IdempotencyGuard", "Prevents duplicate payment execution on network retries" },
        .{ "CardVault", "Tokenizes PCI-scoped payment instrument credentials" },
    };
    const b2_specs = [_][2][]const u8{
        .{ "InvoiceLedger", "Appends double-entry accounting ledger entries" },
        .{ "TaxCalculator", "Computes regional VAT and sales tax obligations" },
        .{ "DunningScheduler", "Schedules failed subscription retry notifications" },
        .{ "PayoutReconciler", "Matches settlement batches against bank statements" },
        .{ "AuditJournal", "Records immutable financial compliance audit trails" },
    };

    var a1: [5]NodeId = undefined;
    var a2: [5]NodeId = undefined;
    var b1: [5]NodeId = undefined;
    var b2: [5]NodeId = undefined;

    for (a1_specs, 0..) |spec, i| {
        a1[i] = try db.createNode(&txn, &svc_lbl);
        try db.setNodeProperty(&txn, a1[i], "name", .{ .string_val = spec[0] });
        try db.setNodeProperty(&txn, a1[i], "description", .{ .string_val = spec[1] });
    }
    for (a2_specs, 0..) |spec, i| {
        a2[i] = try db.createNode(&txn, &svc_lbl);
        try db.setNodeProperty(&txn, a2[i], "name", .{ .string_val = spec[0] });
        try db.setNodeProperty(&txn, a2[i], "description", .{ .string_val = spec[1] });
    }
    for (b1_specs, 0..) |spec, i| {
        b1[i] = try db.createNode(&txn, &svc_lbl);
        try db.setNodeProperty(&txn, b1[i], "name", .{ .string_val = spec[0] });
        try db.setNodeProperty(&txn, b1[i], "description", .{ .string_val = spec[1] });
    }
    for (b2_specs, 0..) |spec, i| {
        b2[i] = try db.createNode(&txn, &svc_lbl);
        try db.setNodeProperty(&txn, b2[i], "name", .{ .string_val = spec[0] });
        try db.setNodeProperty(&txn, b2[i], "description", .{ .string_val = spec[1] });
    }

    // Dense intra-subcluster cliques (10 edges per 5-node subcluster)
    for (0..5) |i| {
        for (i + 1..5) |j| {
            try db.createEdge(&txn, a1[i], a1[j], "CALLS");
            try db.createEdge(&txn, a2[i], a2[j], "STORES_IN");
            try db.createEdge(&txn, b1[i], b1[j], "CALLS");
            try db.createEdge(&txn, b2[i], b2[j], "RECORDS_IN");
        }
    }

    // Moderate intra-macro-subsystem links (3 edges connecting A1<->A2, 3 edges connecting B1<->B2)
    try db.createEdge(&txn, a1[0], a2[0], "DEPENDS_ON");
    try db.createEdge(&txn, a1[1], a2[1], "DEPENDS_ON");
    try db.createEdge(&txn, a1[3], a2[2], "DEPENDS_ON");

    try db.createEdge(&txn, b1[0], b2[0], "DEPENDS_ON");
    try db.createEdge(&txn, b1[2], b2[1], "DEPENDS_ON");
    try db.createEdge(&txn, b1[1], b2[4], "DEPENDS_ON");

    // Single weak cross-subsystem bridge between Auth and Payments
    try db.createEdge(&txn, a1[3], b1[0], "NOTIFIES");

    try db.commitTransaction(&txn);
    return .{ .a1 = a1, .a2 = a2, .b1 = b1, .b2 = b2 };
}

test "community_hierarchy: multi-level Leiden hierarchy, incremental dirty tracking, provenance forgetClosure, and Hybrid GraphRAG" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    try db.createNodeFtsIndex("Service", "description");
    const fix = try createClusterGraphFixture(db);

    // 1. Build 2-level hierarchy: 4 fine L0 communities (size 5 each) + 2 macro L1 communities (size 10 each)
    const stats1 = try refreshHierarchy(allocator, db, .{
        .levels = 2,
        .base_resolution = 1.0,
        .resolution_scale = 0.35,
    });
    try std.testing.expectEqual(@as(u32, 2), stats1.levels_built);
    try std.testing.expectEqual(@as(u32, 6), stats1.communities_created);
    try std.testing.expectEqual(@as(u32, 0), stats1.communities_updated);
    try std.testing.expectEqual(@as(u32, 0), stats1.communities_unchanged);
    try std.testing.expectEqual(@as(u32, 0), stats1.communities_removed);
    try std.testing.expect(stats1.modularity > 0.4);

    // Automatic indexes must exist
    try std.testing.expect(try db.hasNodePropertyIndex(COMMUNITY_LABEL, "community_key"));
    try std.testing.expect(try db.hasNodeFtsIndex(COMMUNITY_LABEL, "extractive_summary"));

    // Verify `:Community` node counts, `:IN_COMMUNITY`, `:PARENT_COMMUNITY`, `:COMPILED_FROM`, and summaries
    {
        var l0_res = try db.query("MATCH (c:Community {level: 0}) RETURN c.community_key, c.member_count, c.extractive_summary, c.dirty");
        defer l0_res.deinit();
        try std.testing.expectEqual(@as(usize, 4), l0_res.rows.len);
        for (l0_res.rows) |r| {
            try std.testing.expectEqual(@as(i64, 5), r.values[1].int_val);
            try std.testing.expect(std.mem.indexOf(u8, r.values[2].string_val, "[Community L0 | 5 entities] Core entities:") != null);
            try std.testing.expect(std.mem.indexOf(u8, r.values[2].string_val, "Key relations:") != null);
            try std.testing.expect(std.mem.indexOf(u8, r.values[2].string_val, "Highlights:") != null);
            try std.testing.expect(r.values[3].bool_val);
        }

        var l1_res = try db.query("MATCH (c:Community {level: 1}) RETURN c.community_key, c.member_count, c.extractive_summary");
        defer l1_res.deinit();
        try std.testing.expectEqual(@as(usize, 2), l1_res.rows.len);
        for (l1_res.rows) |r| {
            try std.testing.expectEqual(@as(i64, 10), r.values[1].int_val);
            try std.testing.expect(std.mem.indexOf(u8, r.values[2].string_val, "[Community L1 | 10 entities]") != null);
        }

        var parent_edges = try db.query("MATCH (child:Community {level: 0})-[:PARENT_COMMUNITY]->(parent:Community {level: 1}) RETURN count(*)");
        defer parent_edges.deinit();
        try std.testing.expectEqual(@as(i64, 4), parent_edges.rows[0].values[0].int_val);

        var in_edges = try db.query("MATCH (s:Service)-[r:IN_COMMUNITY]->(c:Community) RETURN count(r)");
        defer in_edges.deinit();
        // 20 services * 2 levels = 40 IN_COMMUNITY edges
        try std.testing.expectEqual(@as(i64, 40), in_edges.rows[0].values[0].int_val);

        var compiled_edges = try db.query("MATCH (c:Community)-[r:COMPILED_FROM]->(s:Service) RETURN count(r)");
        defer compiled_edges.deinit();
        try std.testing.expectEqual(@as(i64, 40), compiled_edges.rows[0].values[0].int_val);
    }

    // 2. Custom LLM summaries + zero-mutation refresh reports `communities_unchanged == 6` and preserves `dirty == false`
    const initial_dirty = try getDirtyCommunities(allocator, db, null, null);
    defer freeDirtyCommunities(allocator, initial_dirty);
    try std.testing.expectEqual(@as(usize, 6), initial_dirty.len);

    for (initial_dirty) |d| {
        if (std.mem.indexOf(u8, d.extractive_summary, "AuthService") != null and d.level == 1) {
            try setCommunitySummary(
                db,
                null,
                d.node_id,
                "Identity & Session Architecture: OAuth2 authentication, JWT rotation, MFA challenges, and Redis session revocation resilience.",
            );
        } else if (std.mem.indexOf(u8, d.extractive_summary, "PaymentEngine") != null and d.level == 1) {
            try setCommunitySummary(
                db,
                null,
                d.node_id,
                "Payments & Financial Ledger Subsystem: PCI card tokenization, idempotent Stripe charge processing, tax compliance, and failure modes.",
            );
        } else {
            const custom = try std.fmt.allocPrint(allocator, "Curated LLM summary for {s}", .{d.community_key});
            defer allocator.free(custom);
            try setCommunitySummary(db, null, d.node_id, custom);
        }
    }

    const after_summary_dirty = try getDirtyCommunities(allocator, db, null, null);
    defer freeDirtyCommunities(allocator, after_summary_dirty);
    try std.testing.expectEqual(@as(usize, 0), after_summary_dirty.len);

    const stats2 = try refreshHierarchy(allocator, db, .{
        .levels = 2,
        .base_resolution = 1.0,
        .resolution_scale = 0.35,
    });
    try std.testing.expectEqual(@as(u32, 6), stats2.communities_unchanged);
    try std.testing.expectEqual(@as(u32, 0), stats2.communities_created);
    try std.testing.expectEqual(@as(u32, 0), stats2.communities_updated);
    try std.testing.expectEqual(@as(u32, 0), stats2.communities_removed);

    const still_clean = try getDirtyCommunities(allocator, db, null, null);
    defer freeDirtyCommunities(allocator, still_clean);
    try std.testing.expectEqual(@as(usize, 0), still_clean.len);

    // 3. Mutate ONLY Subcluster A1 -> marks ONLY A1 (L0) and Macro Auth (L1) dirty while 4 unrelated communities stay unchanged!
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const passkey = try db.createNode(&txn, &[_][]const u8{"Service"});
        try db.setNodeProperty(&txn, passkey, "name", .{ .string_val = "PasskeyVerifier" });
        try db.setNodeProperty(&txn, passkey, "description", .{ .string_val = "Validates FIDO2 hardware passkey assertions" });
        try db.createEdge(&txn, passkey, fix.a1[0], "CALLS");
        try db.createEdge(&txn, passkey, fix.a1[4], "CALLS");
        try db.createEdge(&txn, passkey, fix.a1[1], "CALLS");

        try db.commitTransaction(&txn);
    }

    const stats3 = try refreshHierarchy(allocator, db, .{
        .levels = 2,
        .base_resolution = 1.0,
        .resolution_scale = 0.35,
    });
    try std.testing.expectEqual(@as(u32, 2), stats3.communities_updated);
    try std.testing.expectEqual(@as(u32, 4), stats3.communities_unchanged);
    try std.testing.expectEqual(@as(u32, 0), stats3.communities_created);
    try std.testing.expectEqual(@as(u32, 0), stats3.communities_removed);

    const partial_dirty = try getDirtyCommunities(allocator, db, null, null);
    defer freeDirtyCommunities(allocator, partial_dirty);
    try std.testing.expectEqual(@as(usize, 2), partial_dirty.len);
    try std.testing.expectEqual(@as(u8, 0), partial_dirty[0].level);
    try std.testing.expectEqual(@as(u64, 6), partial_dirty[0].member_count);
    try std.testing.expectEqual(@as(u8, 1), partial_dirty[1].level);
    try std.testing.expectEqual(@as(u64, 11), partial_dirty[1].member_count);

    // Unrelated Macro Payments L1 summary must still be clean (`dirty == false`) and intact
    {
        var pay_check = try db.query("MATCH (c:Community {level: 1}) WHERE c.dirty = false RETURN c.summary");
        defer pay_check.deinit();
        try std.testing.expectEqual(@as(usize, 1), pay_check.rows.len);
        try std.testing.expect(std.mem.indexOf(u8, pay_check.rows[0].values[0].string_val, "Payments & Financial Ledger Subsystem") != null);
    }

    // 4. Hybrid Global + Local GraphRAG in `retrieveContext`
    // 4a. Broad global query matching macro custom summary even when no single Service node carries those terms
    {
        var global_ctx = try context_mod.retrieveContextInTxn(allocator, db, null, .{
            .query_text = "financial ledger subsystem failure modes",
            .max_nodes = 6,
            .max_tokens = 1200,
        });
        defer global_ctx.deinit();

        try std.testing.expect(std.mem.startsWith(u8, global_ctx.rendered_text, "=== Global Community Themes ===\n"));
        try std.testing.expect(std.mem.indexOf(u8, global_ctx.rendered_text, "Payments & Financial Ledger Subsystem") != null);
        // Global-to-Local bridging also populates concrete supporting entities!
        try std.testing.expect(global_ctx.nodes.len > 0);
    }

    // 4b. Local seed/entity query surfaces connected L0 & L1 communities + local PPR neighborhood
    {
        var local_ctx = try context_mod.retrieveContextInTxn(allocator, db, null, .{
            .query_text = "FIDO2 hardware passkey assertions",
            .max_nodes = 6,
            .max_tokens = 1200,
        });
        defer local_ctx.deinit();

        try std.testing.expect(std.mem.startsWith(u8, local_ctx.rendered_text, "=== Global Community Themes ===\n"));
        try std.testing.expect(std.mem.indexOf(u8, local_ctx.rendered_text, "PasskeyVerifier") != null);
        try std.testing.expect(std.mem.indexOf(u8, local_ctx.rendered_text, "### Entities\n") != null);

        var disabled_ctx = try context_mod.retrieveContextInTxn(allocator, db, null, .{
            .query_text = "FIDO2 hardware passkey assertions",
            .include_communities = false,
        });
        defer disabled_ctx.deinit();
        try std.testing.expect(std.mem.indexOf(u8, disabled_ctx.rendered_text, "=== Global Community Themes ===") == null);
    }

    // 5. `forgetClosure` on a source node (`StripeWebhook`) cascades through incoming `:COMPILED_FROM`
    // to tombstone both its L0 subcluster `:Community` and its L1 macro `:Community`!
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const fstats = try temporal_memory.forgetClosure(db, &txn, &.{fix.b1[1]}, .{
            .mode = .tombstone,
            .timestamp_ms = 1_700_000_000_000,
        });
        try db.commitTransaction(&txn);

        try std.testing.expectEqual(@as(u32, 1), fstats.roots_processed);
        try std.testing.expectEqual(@as(u32, 2), fstats.derived_affected);

        var tomb_comms = try db.query("MATCH (c:Community) WHERE c.deleted = true RETURN count(c)");
        defer tomb_comms.deinit();
        try std.testing.expectEqual(@as(i64, 2), tomb_comms.rows[0].values[0].int_val);

        // TombstonedPayments community summary must no longer surface in `retrieveContext`!
        var post_forget_ctx = try context_mod.retrieveContextInTxn(allocator, db, null, .{
            .query_text = "Payments & Financial Ledger Subsystem StripeWebhook",
            .max_nodes = 6,
            .max_tokens = 1200,
        });
        defer post_forget_ctx.deinit();
        try std.testing.expect(std.mem.indexOf(u8, post_forget_ctx.rendered_text, "Payments & Financial Ledger Subsystem") == null);
    }

    // Also verify `.hard_delete` cascade deletes derived `:Community` nodes outright
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        const hstats = try temporal_memory.forgetClosure(db, &txn, &.{fix.a1[0]}, .{
            .mode = .hard_delete,
        });
        try db.commitTransaction(&txn);

        try std.testing.expectEqual(@as(u32, 1), hstats.roots_processed);
        try std.testing.expectEqual(@as(u32, 2), hstats.derived_affected);

        var rem_comms = try db.query("MATCH (c:Community) RETURN count(c)");
        defer rem_comms.deinit();
        // Started with 6 communities -> 2 hard-deleted (Auth L0 + Auth L1) -> 4 remain (2 active + 2 tombstoned)
        try std.testing.expectEqual(@as(i64, 4), rem_comms.rows[0].values[0].int_val);
    }
}

test "community_hierarchy: Cypher CALL algo.hierarchy.refresh, algo.hierarchy.dirty, db.retrieveContext, and queryWrites" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    try db.createNodeFtsIndex("Service", "name");
    try db.createNodeFtsIndex("Service", "description");
    _ = try createClusterGraphFixture(db);

    // `queryWrites` and C API `lattice_query_writes` must report `true` for `algo.hierarchy.refresh` and `false` for `algo.hierarchy.dirty`
    try std.testing.expect(db.queryWrites("CALL algo.hierarchy.refresh()"));
    try std.testing.expect(db.queryWrites("CALL algo.hierarchy.refresh({levels: 2}) YIELD communitiesCreated RETURN communitiesCreated"));
    try std.testing.expect(!db.queryWrites("CALL algo.hierarchy.dirty()"));

    {
        var c_db: ?*lattice.c_api.lattice_database = null;
        var open_opts = std.mem.zeroes(lattice.c_api.lattice_open_options);
        open_opts.create = true;
        try std.testing.expectEqual(
            lattice.c_api.lattice_error.ok,
            lattice.c_api.lattice_open(":memory:", &open_opts, &c_db),
        );
        defer _ = lattice.c_api.lattice_close(c_db);

        var refresh_q: ?*lattice.c_api.lattice_query = null;
        try std.testing.expectEqual(
            lattice.c_api.lattice_error.ok,
            lattice.c_api.lattice_query_prepare(c_db, "CALL algo.hierarchy.refresh()", &refresh_q),
        );
        defer _ = lattice.c_api.lattice_query_free(refresh_q);
        try std.testing.expect(lattice.c_api.lattice_query_writes(refresh_q));

        var dirty_q: ?*lattice.c_api.lattice_query = null;
        try std.testing.expectEqual(
            lattice.c_api.lattice_error.ok,
            lattice.c_api.lattice_query_prepare(c_db, "CALL algo.hierarchy.dirty()", &dirty_q),
        );
        defer _ = lattice.c_api.lattice_query_free(dirty_q);
        try std.testing.expect(!lattice.c_api.lattice_query_writes(dirty_q));
    }

    // Run `CALL algo.hierarchy.refresh` end-to-end via Cypher on a fresh database (auto write-txn + auto index setup)
    {
        var r1 = try db.query(
            "CALL algo.hierarchy.refresh({levels: 2, baseResolution: 1.0, resolutionScale: 0.35}) " ++
                "YIELD levelsBuilt, communitiesCreated, communitiesUpdated, communitiesUnchanged, communitiesRemoved, modularity " ++
                "RETURN levelsBuilt, communitiesCreated, communitiesUpdated, communitiesUnchanged, communitiesRemoved, modularity",
        );
        defer r1.deinit();
        try std.testing.expectEqual(@as(usize, 1), r1.rows.len);
        try std.testing.expectEqual(@as(i64, 2), r1.rows[0].values[0].int_val);
        try std.testing.expectEqual(@as(i64, 6), r1.rows[0].values[1].int_val);
        try std.testing.expectEqual(@as(i64, 0), r1.rows[0].values[2].int_val);
        try std.testing.expectEqual(@as(i64, 0), r1.rows[0].values[3].int_val);
        try std.testing.expectEqual(@as(i64, 0), r1.rows[0].values[4].int_val);
        try std.testing.expect(r1.rows[0].values[5].float_val > 0.4);
    }

    // `CALL algo.hierarchy.dirty` yields real graph `node` entities + metadata
    {
        var dirty_l1 = try db.query(
            "CALL algo.hierarchy.dirty({level: 1}) YIELD node, nodeId, communityKey, level, memberCount, summary " ++
                "RETURN node.community_key, communityKey, level, memberCount, summary",
        );
        defer dirty_l1.deinit();
        try std.testing.expectEqual(@as(usize, 2), dirty_l1.rows.len);
        try std.testing.expectEqualStrings(dirty_l1.rows[0].values[0].string_val, dirty_l1.rows[0].values[1].string_val);
        try std.testing.expectEqual(@as(i64, 1), dirty_l1.rows[0].values[2].int_val);
        try std.testing.expectEqual(@as(i64, 10), dirty_l1.rows[0].values[3].int_val);
    }

    // Clear dirty flags via Cypher `CALL algo.hierarchy.dirty() YIELD node SET ...` and re-run refresh
    {
        var clear_res = try db.query(
            "CALL algo.hierarchy.dirty() YIELD node, summary " ++
                "SET node.summary = summary, node.dirty = false " ++
                "RETURN count(node)",
        );
        defer clear_res.deinit();
        try std.testing.expectEqual(@as(i64, 6), clear_res.rows[0].values[0].int_val);

        var check_dirty = try db.query("CALL algo.hierarchy.dirty()");
        defer check_dirty.deinit();
        try std.testing.expectEqual(@as(usize, 0), check_dirty.rows.len);

        var r2 = try db.query("CALL algo.hierarchy.refresh()");
        defer r2.deinit();
        try std.testing.expectEqual(@as(usize, 1), r2.rows.len);
        // Column 3 = communitiesUnchanged
        try std.testing.expectEqual(@as(i64, 6), r2.rows[0].values[3].int_val);
    }

    // `CALL db.retrieveContext` respects `includeCommunities` option in Cypher
    {
        var ctx_with = try db.query(
            "CALL db.retrieveContext('AuthService RedisSession OAuth2', {includeCommunities: true, globalCommunityLimit: 2}) " ++
                "YIELD renderedText RETURN renderedText LIMIT 1",
        );
        defer ctx_with.deinit();
        try std.testing.expectEqual(@as(usize, 1), ctx_with.rows.len);
        try std.testing.expect(std.mem.startsWith(u8, ctx_with.rows[0].values[0].string_val, "=== Global Community Themes ===\n"));

        var ctx_without = try db.query(
            "CALL db.retrieveContext('AuthService RedisSession OAuth2', {includeCommunities: false}) " ++
                "YIELD renderedText RETURN renderedText LIMIT 1",
        );
        defer ctx_without.deinit();
        try std.testing.expectEqual(@as(usize, 1), ctx_without.rows.len);
        try std.testing.expect(std.mem.indexOf(u8, ctx_without.rows[0].values[0].string_val, "=== Global Community Themes ===") == null);
    }
}

test "community_hierarchy: stale community removal, empty graph, incremental=false, compound Cypher horizon, and tight token budget" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // 1. Empty graph returns 0 communities without error or NaN
    {
        const empty_stats = try refreshHierarchy(allocator, db, .{});
        try std.testing.expectEqual(@as(u32, 0), empty_stats.levels_built);
        try std.testing.expectEqual(@as(u32, 0), empty_stats.communities_created);
        try std.testing.expectEqual(@as(f64, 0.0), empty_stats.modularity);
    }

    const fix = try createClusterGraphFixture(db);

    // 2. Compound Cypher query: `CALL algo.hierarchy.refresh() YIELD ... MATCH (c:Community)`
    // verifies clause-horizon materialization sees newly created `:Community` nodes immediately!
    {
        var compound = try db.query(
            "CALL algo.hierarchy.refresh({levels: 2}) YIELD communitiesCreated " ++
                "MATCH (c:Community) RETURN communitiesCreated, count(c)",
        );
        defer compound.deinit();
        try std.testing.expectEqual(@as(usize, 1), compound.rows.len);
        try std.testing.expectEqual(@as(i64, 6), compound.rows[0].values[0].int_val);
        try std.testing.expectEqual(@as(i64, 6), compound.rows[0].values[1].int_val);
    }

    // 3. `incremental: false` forces full update even with zero source mutations
    {
        const forced = try refreshHierarchy(allocator, db, .{
            .levels = 2,
            .incremental = false,
        });
        try std.testing.expectEqual(@as(u32, 6), forced.communities_updated);
        try std.testing.expectEqual(@as(u32, 0), forced.communities_unchanged);
    }

    // 4. Reducing `levels` from 2 -> 1 removes the 2 stale L1 `:Community` nodes (`communities_removed == 2`)
    {
        const shrunk = try refreshHierarchy(allocator, db, .{
            .levels = 1,
        });
        try std.testing.expectEqual(@as(u32, 1), shrunk.levels_built);
        try std.testing.expectEqual(@as(u32, 4), shrunk.communities_unchanged);
        try std.testing.expectEqual(@as(u32, 2), shrunk.communities_removed);

        var rem = try db.query("MATCH (c:Community) RETURN count(c)");
        defer rem.deinit();
        try std.testing.expectEqual(@as(i64, 4), rem.rows[0].values[0].int_val);
    }

    // 5. Tight `max_tokens` budget in `retrieveContext` truncates cleanly without exceeding budget
    {
        var tight_ctx = try context_mod.retrieveContextInTxn(allocator, db, null, .{
            .seed_node_ids = &.{fix.a1[0]},
            .max_tokens = 90,
        });
        defer tight_ctx.deinit();
        try std.testing.expect(tight_ctx.truncated);
        try std.testing.expect(tight_ctx.estimated_tokens <= 105);
    }
}
