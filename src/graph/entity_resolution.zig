//! Semantic & Lexical Entity Resolution (`resolveEntity`).
//!
//! Prevents duplicate entity proliferation in LLM and agent knowledge graphs by
//! resolving a candidate surface form (e.g. `"Postgre-SQL"`, `"Anthrpoic"`, or
//! `"PG"`) against existing nodes carrying `label` via a four-tier cascade:
//!   1. Exact / case-folded / punctuation-folded match on `name_property`
//!   2. Exact / folded match against known surface forms in `aliases_property`
//!   3. Length-guarded bounded Levenshtein edit distance (seeded by fuzzy FTS when indexed)
//!   4. Scoped or global HNSW vector similarity threshold (`max_vector_distance`)
//!
//! Optionally records newly observed surface forms into `aliases_property` and
//! atomically creates the canonical entity node when no match passes threshold.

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
const fuzzy_mod = lattice.fts.fuzzy;
const hash_embed_mod = lattice.vector.hash_embed;
const model_registry_mod = lattice.vector.model_registry;

pub const EntityMatchKind = enum(u8) {
    none = 0,
    exact = 1,
    alias = 2,
    fuzzy = 3,
    semantic = 4,
    created = 5,

    pub fn name(self: EntityMatchKind) []const u8 {
        return switch (self) {
            .none => "none",
            .exact => "exact",
            .alias => "alias",
            .fuzzy => "fuzzy",
            .semantic => "semantic",
            .created => "created",
        };
    }
};

pub const ResolveEntityOptions = struct {
    label: []const u8,
    name: []const u8,
    name_property: []const u8 = "name",
    aliases_property: ?[]const u8 = "aliases",
    vector_property: ?[]const u8 = null,
    query_vector: ?[]const f32 = null,
    max_edit_distance: u32 = 2,
    max_vector_distance: f32 = 0.15,
    use_hash_embed: bool = false,
    use_local_embed: bool = false,
    embed_model: ?[]const u8 = null,
    create_if_missing: bool = true,
    record_alias: bool = true,
};

pub const ResolveEntityResult = struct {
    found: bool,
    created: bool,
    node_id: NodeId,
    match_kind: EntityMatchKind,
    confidence: f64,
};

fn normalizeLowerCollapsed(allocator: Allocator, raw: []const u8) ![]u8 {
    const trimmed = std.mem.trim(u8, raw, " \t\r\n");
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);

    var prev_space = false;
    for (trimmed) |c| {
        if (std.ascii.isWhitespace(c)) {
            if (!prev_space) {
                try out.append(allocator, ' ');
                prev_space = true;
            }
        } else {
            prev_space = false;
            try out.append(allocator, std.ascii.toLower(c));
        }
    }
    return try out.toOwnedSlice(allocator);
}

fn normalizeFoldedAlnum(allocator: Allocator, raw: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);

    for (raw) |c| {
        if (c >= 0x80 or std.ascii.isAlphanumeric(c)) {
            try out.append(allocator, std.ascii.toLower(c));
        }
    }
    return try out.toOwnedSlice(allocator);
}

fn appendAliasIfNeeded(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    name_property: []const u8,
    aliases_property: ?[]const u8,
    surface_form: []const u8,
) DatabaseError!void {
    const t = txn orelse return;
    if (t.mode != .read_write) return;
    const alias_prop = aliases_property orelse return;
    if (alias_prop.len == 0) return;

    const canonical_opt = try db.getNodePropertyInTxn(txn, node_id, name_property);
    defer if (canonical_opt) |v| {
        var owned = v;
        owned.deinit(db.allocator);
    };
    if (canonical_opt) |cv| {
        if (cv == .string_val and std.mem.eql(u8, cv.string_val, surface_form)) return;
    }

    const existing_opt = try db.getNodePropertyInTxn(txn, node_id, alias_prop);
    defer if (existing_opt) |v| {
        var owned = v;
        owned.deinit(db.allocator);
    };

    var list_items: std.ArrayList(PropertyValue) = .empty;
    if (existing_opt) |ev| {
        if (ev == .list_val) {
            for (ev.list_val) |elem| {
                if (elem == .string_val and std.mem.eql(u8, elem.string_val, surface_form)) {
                    return;
                }
                list_items.append(allocator, elem) catch return DatabaseError.OutOfMemory;
            }
        }
    }
    list_items.append(allocator, .{ .string_val = surface_form }) catch return DatabaseError.OutOfMemory;
    try db.setNodeProperty(t, node_id, alias_prop, .{ .list_val = list_items.items });
}

fn nodeHasLabelInTxnByName(db: *Database, txn: ?*Transaction, node_id: NodeId, label: []const u8) bool {
    const labels = db.getNodeLabelsInTxn(txn, node_id) catch return false;
    defer {
        for (labels) |l| db.allocator.free(l);
        db.allocator.free(labels);
    }
    for (labels) |l| {
        if (std.mem.eql(u8, l, label)) return true;
    }
    return false;
}

pub fn resolveEntityInTxn(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    options: ResolveEntityOptions,
) DatabaseError!ResolveEntityResult {
    const label = std.mem.trim(u8, options.label, " \t\r\n");
    const trimmed_name = std.mem.trim(u8, options.name, " \t\r\n");
    const name_prop = if (options.name_property.len > 0) options.name_property else "name";
    if (label.len == 0 or trimmed_name.len == 0) {
        return DatabaseError.InvalidArgument;
    }

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. O(log N) exact property-index fast path when declared
    if (db.hasNodePropertyIndex(label, name_prop) catch false) {
        if (db.findNodesByLabelProperty(txn, label, name_prop, .{ .string_val = trimmed_name }, 4)) |exact_ids| {
            defer db.allocator.free(exact_ids);
            for (exact_ids) |nid| {
                if (try db.nodeVisibleInTxn(txn, nid)) {
                    return .{
                        .found = true,
                        .created = false,
                        .node_id = nid,
                        .match_kind = .exact,
                        .confidence = 1.0,
                    };
                }
            }
        } else |_| {}
    }

    const norm_cand = normalizeLowerCollapsed(a, trimmed_name) catch return DatabaseError.OutOfMemory;
    const fold_cand = normalizeFoldedAlnum(a, trimmed_name) catch return DatabaseError.OutOfMemory;

    // Prevent short acronyms/words ("AI", "SQL", "core" vs "code") from false-merging under edit distance.
    const effective_max_edits: u32 = if (options.max_edit_distance == 0 or norm_cand.len < 5)
        0
    else
        @min(options.max_edit_distance, @as(u32, @intCast((norm_cand.len - 2) / 3)));

    // 2. Gather candidate nodes (FTS + Fuzzy FTS seeds first, then bounded label scan)
    var candidate_ids: std.ArrayList(NodeId) = .empty;
    var seen_ids = std.AutoHashMap(NodeId, void).init(a);
    const addCandidate = struct {
        fn add(list: *std.ArrayList(NodeId), seen: *std.AutoHashMap(NodeId, void), alloc: Allocator, nid: NodeId) DatabaseError!void {
            const gop = seen.getOrPut(nid) catch return DatabaseError.OutOfMemory;
            if (!gop.found_existing) {
                list.append(alloc, nid) catch return DatabaseError.OutOfMemory;
            }
        }
    }.add;

    if (db.hasNodeFtsIndex(label, name_prop) catch false) {
        if (db.ftsSearchIndexInTxn(txn, .node, label, name_prop, trimmed_name, 32)) |hits| {
            defer db.freeFtsSearchResults(hits);
            for (hits) |h| try addCandidate(&candidate_ids, &seen_ids, a, h.doc_id);
        } else |_| {}

        if (options.max_edit_distance > 0) {
            if (db.ftsSearchIndexFuzzy(txn, .node, label, name_prop, trimmed_name, 32, options.max_edit_distance, 0)) |fhits| {
                defer db.freeFtsSearchResults(fhits);
                for (fhits) |h| try addCandidate(&candidate_ids, &seen_ids, a, h.doc_id);
            } else |_| {}
        }
    }

    if (db.getNodesByLabelInTxn(txn, label)) |label_ids| {
        defer db.allocator.free(label_ids);
        const max_scan: usize = 50_000;
        for (label_ids[0..@min(label_ids.len, max_scan)]) |nid| {
            try addCandidate(&candidate_ids, &seen_ids, a, nid);
        }
    } else |_| {}

    const CandidateBest = struct {
        node_id: NodeId = 0,
        confidence: f64 = 0.0,
        needs_alias: bool = false,
    };

    var best_exact = CandidateBest{};
    var best_alias = CandidateBest{};
    var best_fuzzy = CandidateBest{};

    const alias_prop_opt: ?[]const u8 = if (options.aliases_property) |ap|
        (if (ap.len > 0) ap else null)
    else
        null;

    for (candidate_ids.items) |nid| {
        if (!(try db.nodeVisibleInTxn(txn, nid))) continue;

        if (try db.getNodePropertyInTxn(txn, nid, name_prop)) |np_val| {
            defer {
                var owned = np_val;
                owned.deinit(db.allocator);
            }
            if (np_val == .string_val) {
                const existing = std.mem.trim(u8, np_val.string_val, " \t\r\n");
                if (std.mem.eql(u8, existing, trimmed_name)) {
                    return .{
                        .found = true,
                        .created = false,
                        .node_id = nid,
                        .match_kind = .exact,
                        .confidence = 1.0,
                    };
                }

                const norm_ex = normalizeLowerCollapsed(a, existing) catch return DatabaseError.OutOfMemory;
                if (std.mem.eql(u8, norm_ex, norm_cand)) {
                    if (0.99 > best_exact.confidence) {
                        best_exact = .{ .node_id = nid, .confidence = 0.99, .needs_alias = true };
                    }
                } else {
                    const fold_ex = normalizeFoldedAlnum(a, existing) catch return DatabaseError.OutOfMemory;
                    if (fold_cand.len >= 3 and std.mem.eql(u8, fold_ex, fold_cand)) {
                        if (0.98 > best_exact.confidence) {
                            best_exact = .{ .node_id = nid, .confidence = 0.98, .needs_alias = true };
                        }
                    } else if (effective_max_edits > 0 and norm_ex.len >= 4) {
                        if (fuzzy_mod.levenshteinDistanceBounded(norm_cand, norm_ex, effective_max_edits)) |dist| {
                            const denom: f64 = @floatFromInt(@max(norm_cand.len, norm_ex.len));
                            const conf = 1.0 - (@as(f64, @floatFromInt(dist)) / denom);
                            if (conf > best_fuzzy.confidence) {
                                best_fuzzy = .{ .node_id = nid, .confidence = conf, .needs_alias = true };
                            }
                        }
                    }
                }
            }
        }

        if (alias_prop_opt) |alias_prop| {
            if (try db.getNodePropertyInTxn(txn, nid, alias_prop)) |ap_val| {
                defer {
                    var owned = ap_val;
                    owned.deinit(db.allocator);
                }
                if (ap_val == .list_val) {
                    for (ap_val.list_val) |item| {
                        if (item != .string_val) continue;
                        const alias_str = std.mem.trim(u8, item.string_val, " \t\r\n");
                        if (alias_str.len == 0) continue;

                        if (std.mem.eql(u8, alias_str, trimmed_name)) {
                            if (0.96 > best_alias.confidence) {
                                best_alias = .{ .node_id = nid, .confidence = 0.96, .needs_alias = false };
                            }
                            continue;
                        }

                        const norm_al = normalizeLowerCollapsed(a, alias_str) catch return DatabaseError.OutOfMemory;
                        if (std.mem.eql(u8, norm_al, norm_cand)) {
                            if (0.95 > best_alias.confidence) {
                                best_alias = .{ .node_id = nid, .confidence = 0.95, .needs_alias = false };
                            }
                            continue;
                        }

                        const fold_al = normalizeFoldedAlnum(a, alias_str) catch return DatabaseError.OutOfMemory;
                        if (fold_cand.len >= 3 and std.mem.eql(u8, fold_al, fold_cand)) {
                            if (0.94 > best_alias.confidence) {
                                best_alias = .{ .node_id = nid, .confidence = 0.94, .needs_alias = false };
                            }
                            continue;
                        }

                        if (effective_max_edits > 0 and norm_al.len >= 5) {
                            if (fuzzy_mod.levenshteinDistanceBounded(norm_cand, norm_al, effective_max_edits)) |dist| {
                                const denom: f64 = @floatFromInt(@max(norm_cand.len, norm_al.len));
                                const conf = 0.95 * (1.0 - (@as(f64, @floatFromInt(dist)) / denom));
                                if (conf > best_fuzzy.confidence) {
                                    best_fuzzy = .{ .node_id = nid, .confidence = conf, .needs_alias = true };
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    if (best_exact.node_id != 0) {
        if (options.record_alias and best_exact.needs_alias) {
            try appendAliasIfNeeded(a, db, txn, best_exact.node_id, name_prop, alias_prop_opt, trimmed_name);
        }
        return .{
            .found = true,
            .created = false,
            .node_id = best_exact.node_id,
            .match_kind = .exact,
            .confidence = best_exact.confidence,
        };
    }

    if (best_alias.node_id != 0) {
        return .{
            .found = true,
            .created = false,
            .node_id = best_alias.node_id,
            .match_kind = .alias,
            .confidence = best_alias.confidence,
        };
    }

    if (best_fuzzy.node_id != 0) {
        if (options.record_alias and best_fuzzy.needs_alias) {
            try appendAliasIfNeeded(a, db, txn, best_fuzzy.node_id, name_prop, alias_prop_opt, trimmed_name);
        }
        return .{
            .found = true,
            .created = false,
            .node_id = best_fuzzy.node_id,
            .match_kind = .fuzzy,
            .confidence = best_fuzzy.confidence,
        };
    }

    // 3. Semantic vector similarity fallback (scoped or global HNSW)
    const max_vec_dist: f32 = if (options.max_vector_distance <= 0.0) 0.15 else options.max_vector_distance;
    const local_vec_opt: ?[]const f32 = if (options.query_vector == null and (options.use_local_embed or options.embed_model != null))
        (model_registry_mod.embedTextGlobal(a, trimmed_name, options.embed_model) catch null)
    else
        null;

    if (options.query_vector != null or local_vec_opt != null or options.use_hash_embed) {
        if (options.vector_property) |vprop| {
            if (vprop.len > 0) {
                if (db.findScopedVectorIndex(label, vprop)) |inst| {
                    var vec_opt: ?[]const f32 = options.query_vector;
                    if (vec_opt == null and local_vec_opt != null and local_vec_opt.?.len == inst.definition.dimensions) {
                        vec_opt = local_vec_opt;
                    }
                    if (vec_opt == null and options.use_hash_embed) {
                        vec_opt = hash_embed_mod.hashEmbed(a, trimmed_name, .{ .dimensions = inst.definition.dimensions }) catch null;
                    }
                    if (vec_opt) |qv| {
                        if (db.scopedVectorSearchInTxn(txn, label, vprop, qv, 8, null)) |vhits| {
                            defer db.freeVectorSearchResults(vhits);
                            for (vhits) |hit| {
                                if (hit.distance <= max_vec_dist and (try db.nodeVisibleInTxn(txn, hit.node_id))) {
                                    if (options.record_alias) {
                                        try appendAliasIfNeeded(a, db, txn, hit.node_id, name_prop, alias_prop_opt, trimmed_name);
                                    }
                                    return .{
                                        .found = true,
                                        .created = false,
                                        .node_id = hit.node_id,
                                        .match_kind = .semantic,
                                        .confidence = @max(@as(f64, 0.0), 1.0 - @as(f64, hit.distance)),
                                    };
                                }
                            }
                        } else |_| {}
                    }
                }
            }
        } else if (db.hasPersistedVectorIndex() or db.hnsw_index != null) {
            var vec_opt: ?[]const f32 = options.query_vector;
            if (vec_opt == null) {
                if (db.vectorConfig()) |cfg| {
                    if (local_vec_opt != null and local_vec_opt.?.len == cfg.dimensions) {
                        vec_opt = local_vec_opt;
                    } else if (options.use_hash_embed) {
                        vec_opt = hash_embed_mod.hashEmbed(a, trimmed_name, .{ .dimensions = cfg.dimensions }) catch null;
                    }
                }
            }
            if (vec_opt) |qv| {
                if (db.vectorSearchInTxn(txn, qv, 16, null)) |vhits| {
                    defer db.freeVectorSearchResults(vhits);
                    for (vhits) |hit| {
                        if (hit.distance <= max_vec_dist and
                            (try db.nodeVisibleInTxn(txn, hit.node_id)) and
                            nodeHasLabelInTxnByName(db, txn, hit.node_id, label))
                        {
                            if (options.record_alias) {
                                try appendAliasIfNeeded(a, db, txn, hit.node_id, name_prop, alias_prop_opt, trimmed_name);
                            }
                            return .{
                                .found = true,
                                .created = false,
                                .node_id = hit.node_id,
                                .match_kind = .semantic,
                                .confidence = @max(@as(f64, 0.0), 1.0 - @as(f64, hit.distance)),
                            };
                        }
                    }
                } else |_| {}
            }
        }
    }

    // 4. Create canonical entity if requested
    if (!options.create_if_missing) {
        return .{
            .found = false,
            .created = false,
            .node_id = 0,
            .match_kind = .none,
            .confidence = 0.0,
        };
    }

    const write_txn = txn orelse return DatabaseError.TransactionReadOnly;
    if (write_txn.mode == .read_only) return DatabaseError.TransactionReadOnly;

    const new_id = try db.createNode(write_txn, &.{label});
    try db.setNodeProperty(write_txn, new_id, name_prop, .{ .string_val = trimmed_name });

    if (options.query_vector orelse local_vec_opt) |qv| {
        if (options.vector_property) |vprop| {
            if (vprop.len > 0) {
                if (db.findScopedVectorIndex(label, vprop)) |inst| {
                    if (options.query_vector != null or qv.len == inst.definition.dimensions) {
                        try db.setNodeVectorByKeyInTxn(write_txn, new_id, vprop, qv);
                    }
                }
            }
        } else if (db.hnsw_index != null) {
            if (db.vectorConfig()) |cfg| {
                if (options.query_vector != null or qv.len == cfg.dimensions) {
                    try db.setNodeVectorByKeyInTxn(write_txn, new_id, null, qv);
                }
            }
        }
    }

    return .{
        .found = true,
        .created = true,
        .node_id = new_id,
        .match_kind = .created,
        .confidence = 1.0,
    };
}

test "resolveEntityInTxn: exact, folded, fuzzy typo, alias recording, short-word guard, and semantic vector resolution" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    try db.createNodePropertyIndex("Entity", "name");
    try db.createNodeFtsIndex("Entity", "name");
    try db.createNodeVectorIndex("Entity", "vec", .{ .dimensions = 4, .metric = .cosine });

    var txn = try db.beginTransaction(.read_write);
    defer db.abortTransaction(&txn) catch {};

    // 1. Create canonical PostgreSQL entity with vector
    const pg_vec = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    const created = try resolveEntityInTxn(allocator, db, &txn, .{
        .label = "Entity",
        .name = "PostgreSQL",
        .vector_property = "vec",
        .query_vector = &pg_vec,
    });
    try std.testing.expect(created.found);
    try std.testing.expect(created.created);
    try std.testing.expectEqual(EntityMatchKind.created, created.match_kind);

    // 2. Punctuation/case folded match ("Postgre-SQL") resolves to same node and records alias
    const folded = try resolveEntityInTxn(allocator, db, &txn, .{
        .label = "Entity",
        .name = "Postgre-SQL",
    });
    try std.testing.expect(!folded.created);
    try std.testing.expectEqual(created.node_id, folded.node_id);
    try std.testing.expectEqual(EntityMatchKind.exact, folded.match_kind);

    // 3. Fuzzy typo ("PostgrSQL") resolves to same node and records alias
    const fuzzy = try resolveEntityInTxn(allocator, db, &txn, .{
        .label = "Entity",
        .name = "PostgrSQL",
    });
    try std.testing.expect(!fuzzy.created);
    try std.testing.expectEqual(created.node_id, fuzzy.node_id);
    try std.testing.expectEqual(EntityMatchKind.fuzzy, fuzzy.match_kind);

    // 4. Subsequent lookup of recorded alias hits .alias directly
    const via_alias = try resolveEntityInTxn(allocator, db, &txn, .{
        .label = "Entity",
        .name = "PostgrSQL",
    });
    try std.testing.expectEqual(created.node_id, via_alias.node_id);
    try std.testing.expectEqual(EntityMatchKind.alias, via_alias.match_kind);

    // 5. Semantic vector match ("Postgres RDBMS" with near-identical embedding) resolves via HNSW
    const near_vec = [_]f32{ 0.995, 0.05, 0.0, 0.0 };
    const sem = try resolveEntityInTxn(allocator, db, &txn, .{
        .label = "Entity",
        .name = "Postgres RDBMS",
        .vector_property = "vec",
        .query_vector = &near_vec,
        .max_vector_distance = 0.05,
    });
    try std.testing.expect(!sem.created);
    try std.testing.expectEqual(created.node_id, sem.node_id);
    try std.testing.expectEqual(EntityMatchKind.semantic, sem.match_kind);

    // 6. Short 4-letter distinct entities ("core" vs "code") MUST NOT false-merge via fuzzy edit distance
    const core_ent = try resolveEntityInTxn(allocator, db, &txn, .{
        .label = "Entity",
        .name = "core",
    });
    try std.testing.expect(core_ent.created);

    const code_ent = try resolveEntityInTxn(allocator, db, &txn, .{
        .label = "Entity",
        .name = "code",
    });
    try std.testing.expect(code_ent.created);
    try std.testing.expect(code_ent.node_id != core_ent.node_id);
}
