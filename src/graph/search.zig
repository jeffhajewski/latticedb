//! Unified Multi-Field Hybrid & Graph-Aware Search Engine (`db.search`).
//!
//! Combines five independently toggleable retrieval and ranking stages:
//!   1. Positional Phrase Proximity ("soft phrase") rescoring over top finalists
//!   2. True Robertson Multi-Field `BM25F` (per-field length normalization + saturation)
//!   3. Pigeonhole-pruned Quorum WAND (`min_should_match`) + Levenshtein typo fallback
//!   4. Reciprocal Rank Fusion (RRF) over Lexical + HNSW Vector + optional GGUF Cross-Encoder
//!   5. Graph Incoming-Edge Structural Authority + Parent Deduplication + Cosine MMR Diversity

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
const fts_index_mod = lattice.fts.index;
const FtsIndex = fts_index_mod.FtsIndex;
const fts_catalog_mod = lattice.fts.catalog;
const highlight_mod = lattice.fts.highlight;
const prefix_mod = lattice.fts.prefix;
const tokenizer_mod = lattice.fts.tokenizer;
const hnsw_mod = lattice.vector.hnsw;
const simd_distance = lattice.vector.distance;
const hash_embed_mod = lattice.vector.hash_embed;
const model_registry_mod = lattice.vector.model_registry;
const context_mod = lattice.graph.context;
const property_index_mod = lattice.graph.property_index;
const symbols_mod = lattice.graph.symbols;

pub const FieldWeight = struct {
    property: []const u8,
    weight: f32 = 1.0,
    b: f32 = 0.75,
};

pub const SearchOptions = struct {
    /// Target node label (optional; when null, searches across all non-Community node FTS/vector indexes).
    label: ?[]const u8 = null,
    /// Explicit multi-field weights. When empty, discovers declared FTS fields on `label`.
    fields: []const FieldWeight = &.{},
    /// Assign higher default weights to title/name/signature fields when `fields` is empty.
    auto_field_weights: bool = true,
    /// Enable lexical full-text retrieval leg.
    enable_lexical: bool = true,
    /// Enable true multi-field Robertson `BM25F` pseudo-TF saturation across fields.
    /// When false, scores only the first field (or sums independent single-field BM25).
    enable_bm25f: bool = true,
    /// BM25 / BM25F term-frequency saturation `k1`.
    bm25_k1: f32 = 1.2,
    /// Soft phrase / positional proximity boost (`0.0` disables #1 Phrase Proximity).
    proximity_boost: f32 = 0.40,
    /// Number of top lexical candidates rescored for positional proximity.
    proximity_window: u32 = 48,
    /// Quorum fraction in `(0.0, 1.0]` of corpus-present query terms required (`1.0` = strict 100% AND).
    min_should_match: f32 = 0.45,
    /// Minimum query term count at which `< 1.0` quorum relaxes strict AND.
    quorum_min_terms: u32 = 3,
    /// Fall back to Levenshtein edit-distance search when lexical hits == 0.
    fuzzy_fallback: bool = true,
    /// Expand the final query token as a bounded lexicographic prefix over `fts_dict`
    /// (`[prefix, prefixUpperBound)`) for instant search-as-you-type autocomplete with 0 extra disk bytes.
    prefix_last_token: bool = false,

    /// Enable HNSW vector similarity leg.
    enable_vector: bool = true,
    /// Scoped vector property name (optional; discovers declared/global vector index when null).
    vector_property: ?[]const u8 = null,
    /// Pre-computed query embedding vector.
    query_vector: ?[]const f32 = null,
    /// Generate query vector using built-in local GGUF embedding model when `query_vector == null`.
    use_local_embed: bool = false,
    embed_model: ?[]const u8 = null,
    /// Generate query vector using deterministic feature-hashing embedder when `query_vector == null`.
    use_hash_embed: bool = false,

    /// Reciprocal Rank Fusion constant `k` (`1 / (k + rank)`).
    rrf_k: f64 = 60.0,
    lexical_weight: f64 = 1.0,
    vector_weight: f64 = 1.0,
    /// Weight in `[0.0, 1.0]` blending IDF-calibrated BM25F & cosine magnitude confidence
    /// with RRF rank (`0.0` = pure rank-only RRF; `0.50` = default calibrated hybrid fusion).
    score_calibration_weight: f64 = 0.50,

    /// Optional second-stage local GGUF cross-encoder reranker over top finalists.
    use_local_rerank: bool = false,
    rerank_model: ?[]const u8 = null,
    rerank_property: ?[]const u8 = null,

    /// Graph incoming-edge structural authority boost (`0.0` disables #5a; e.g. `0.10` applies `1 + 0.10 * ln(1 + in_deg)`).
    authority_weight: f32 = 0.0,
    /// Optional relationship type for incoming authority count (e.g. `"CALLS"`; null counts all incoming edges).
    authority_edge_type: ?[]const u8 = null,

    /// Optional relationship type linking child hits to a parent container (e.g. `"DEFINES"` or `"PART_OF"`).
    parent_edge_type: ?[]const u8 = null,
    /// `true` when edge runs `(Parent)-[:EDGE]->(Hit)` (`DEFINES`), `false` when `(Hit)-[:EDGE]->(Parent)` (`PART_OF`).
    parent_incoming: bool = true,
    /// Maximum hits allowed per parent node (`0` = unlimited).
    max_per_parent: u32 = 0,
    /// Maximal Marginal Relevance (MMR) relevance-vs-diversity trade-off in `(0.0, 1.0]` (`1.0` = disabled).
    mmr_lambda: f32 = 1.0,

    /// Optional equality, ordered range, or `IN`-list pre-filter pushed into FTS and HNSW.
    filter_property: ?[]const u8 = null,
    filter_value: ?PropertyValue = null,
    filter_min: ?PropertyValue = null,
    filter_max: ?PropertyValue = null,
    filter_min_inclusive: bool = true,
    filter_max_inclusive: bool = true,
    filter_in: []const PropertyValue = &.{},

    /// Optional text/Span property name to highlight into `snippet` for final top-`limit` hits only.
    highlight_property: ?[]const u8 = null,

    /// Maximum hits returned.
    limit: u32 = 10,
};

pub const SearchHit = struct {
    node_id: NodeId,
    score: f64,
    lexical_score: f32,
    /// Vector distance when matched by vector leg, or `-1.0` when not matched by vector.
    vector_distance: f32,
    matched_terms: u32,
    in_degree: u32,
    parent_id: ?NodeId,
    snippet: []u8,
};

pub const SearchResult = struct {
    allocator: Allocator,
    hits: []SearchHit,

    pub fn deinit(self: *SearchResult) void {
        for (self.hits) |h| {
            if (h.snippet.len > 0) self.allocator.free(h.snippet);
        }
        self.allocator.free(self.hits);
        self.* = undefined;
    }
};

fn defaultFieldParams(prop_name: []const u8, auto_weights: bool) struct { weight: f32, b: f32 } {
    if (!auto_weights) return .{ .weight = 1.0, .b = 0.75 };
    if (std.ascii.eqlIgnoreCase(prop_name, "name") or
        std.ascii.eqlIgnoreCase(prop_name, "title") or
        std.ascii.eqlIgnoreCase(prop_name, "qname") or
        std.ascii.eqlIgnoreCase(prop_name, "symbol") or
        std.ascii.eqlIgnoreCase(prop_name, "id"))
    {
        return .{ .weight = 4.0, .b = 0.35 };
    }
    if (std.ascii.eqlIgnoreCase(prop_name, "signature") or
        std.ascii.eqlIgnoreCase(prop_name, "summary") or
        std.ascii.eqlIgnoreCase(prop_name, "docstring") or
        std.ascii.eqlIgnoreCase(prop_name, "heading") or
        std.ascii.eqlIgnoreCase(prop_name, "tags") or
        std.ascii.eqlIgnoreCase(prop_name, "path"))
    {
        return .{ .weight = 2.0, .b = 0.55 };
    }
    return .{ .weight = 1.0, .b = 0.75 };
}

const ResolvedField = struct {
    label: []const u8,
    property: []const u8,
    definition: fts_catalog_mod.FtsDefinition,
    weight: f32,
    b: f32,
};

const MAX_BITSET_NODE_ID: u64 = 1 << 22; // 4,194,304 bits (at most 512 KB, allocated tightly to max_id)

/// Compact L1/L2-cacheable word bitset for dense `NodeId`s (`< 4,194,304`) with
/// an overflow hash set only if sparse huge IDs appear. Turns per-posting and
/// per-HNSW-neighbor filter membership checks into a 3-instruction bit test.
const ScopedAllowedSet = struct {
    ids: []NodeId,
    words: []u64,
    overflow: std.AutoHashMapUnmanaged(NodeId, void) = .empty,

    fn initFromSlice(arena: Allocator, raw_ids: []const NodeId, deduplicate: bool) Allocator.Error!*ScopedAllowedSet {
        var max_dense_id: u64 = 0;
        var has_dense = false;
        for (raw_ids) |nid| {
            if (nid < MAX_BITSET_NODE_ID) {
                has_dense = true;
                if (nid > max_dense_id) max_dense_id = nid;
            }
        }

        const word_len: usize = if (has_dense) @intCast((max_dense_id >> 6) + 1) else 0;
        const words = try arena.alloc(u64, word_len);
        @memset(words, 0);

        var overflow: std.AutoHashMapUnmanaged(NodeId, void) = .empty;
        var unique_ids: std.ArrayListUnmanaged(NodeId) = .empty;
        if (deduplicate) {
            try unique_ids.ensureTotalCapacity(arena, raw_ids.len);
        }

        for (raw_ids) |nid| {
            if (nid < MAX_BITSET_NODE_ID) {
                const w_idx: usize = @intCast(nid >> 6);
                const mask = @as(u64, 1) << @as(u6, @intCast(nid & 63));
                const already = (words[w_idx] & mask) != 0;
                words[w_idx] |= mask;
                if (deduplicate and !already) {
                    unique_ids.appendAssumeCapacity(nid);
                }
            } else {
                const gop = try overflow.getOrPut(arena, nid);
                if (deduplicate and !gop.found_existing) {
                    unique_ids.appendAssumeCapacity(nid);
                }
            }
        }

        const set = try arena.create(ScopedAllowedSet);
        set.* = .{
            .ids = if (deduplicate) try unique_ids.toOwnedSlice(arena) else try arena.dupe(NodeId, raw_ids),
            .words = words,
            .overflow = overflow,
        };
        return set;
    }

    fn contains(ctx: *const anyopaque, nid: NodeId) bool {
        const self: *const ScopedAllowedSet = @ptrCast(@alignCast(ctx));
        const word_idx = nid >> 6;
        if (word_idx < self.words.len) {
            const bit: u6 = @intCast(nid & 63);
            return (self.words[@intCast(word_idx)] & (@as(u64, 1) << bit)) != 0;
        }
        if (nid < MAX_BITSET_NODE_ID) return false;
        return self.overflow.contains(nid);
    }

    fn asFilter(self: *const ScopedAllowedSet) hnsw_mod.Filter {
        return .{
            .context = self,
            .allowsFn = contains,
        };
    }
};

const PropertyPredicate = struct {
    eq_val: ?PropertyValue = null,
    min_val: ?PropertyValue = null,
    max_val: ?PropertyValue = null,
    min_inclusive: bool = true,
    max_inclusive: bool = true,
    in_vals: []const PropertyValue = &.{},

    fn isActive(self: PropertyPredicate) bool {
        return self.eq_val != null or self.min_val != null or self.max_val != null or self.in_vals.len > 0;
    }

    fn matches(self: PropertyPredicate, pv: PropertyValue) bool {
        if (self.eq_val) |eq| {
            if (!propertyValuesEqual(pv, eq)) return false;
        }
        if (self.in_vals.len > 0) {
            var any_in = false;
            for (self.in_vals) |iv| {
                if (propertyValuesEqual(pv, iv)) {
                    any_in = true;
                    break;
                }
            }
            if (!any_in) return false;
        }
        if (self.min_val) |lo| {
            const ord = propertyValuesCompare(pv, lo) orelse return false;
            if (self.min_inclusive) {
                if (ord == .lt) return false;
            } else {
                if (ord != .gt) return false;
            }
        }
        if (self.max_val) |hi| {
            const ord = propertyValuesCompare(pv, hi) orelse return false;
            if (self.max_inclusive) {
                if (ord == .gt) return false;
            } else {
                if (ord != .lt) return false;
            }
        }
        return true;
    }
};

fn propertyValuesCompare(a: PropertyValue, b: PropertyValue) ?std.math.Order {
    return switch (a) {
        .int_val => |va| switch (b) {
            .int_val => |vb| std.math.order(va, vb),
            .float_val => |vb| blk: {
                if (std.math.isNan(vb)) break :blk null;
                break :blk std.math.order(@as(f64, @floatFromInt(va)), vb);
            },
            else => null,
        },
        .float_val => |va| blk: {
            if (std.math.isNan(va)) break :blk null;
            break :blk switch (b) {
                .float_val => |vb| if (std.math.isNan(vb)) null else std.math.order(va, vb),
                .int_val => |vb| std.math.order(va, @as(f64, @floatFromInt(vb))),
                else => null,
            };
        },
        .string_val => |va| if (b == .string_val) std.mem.order(u8, va, b.string_val) else null,
        .bytes_val => |va| if (b == .bytes_val) std.mem.order(u8, va, b.bytes_val) else null,
        .bool_val => |va| if (b == .bool_val) std.math.order(@intFromBool(va), @intFromBool(b.bool_val)) else null,
        else => null,
    };
}

fn propertyValuesEqual(a: PropertyValue, b: PropertyValue) bool {
    return switch (a) {
        .null_val => b == .null_val,
        .bool_val => |va| b == .bool_val and va == b.bool_val,
        .int_val => |va| switch (b) {
            .int_val => |vb| va == vb,
            .float_val => |vb| @as(f64, @floatFromInt(va)) == vb,
            else => false,
        },
        .float_val => |va| switch (b) {
            .float_val => |vb| va == vb,
            .int_val => |vb| va == @as(f64, @floatFromInt(vb)),
            else => false,
        },
        .string_val => |va| b == .string_val and std.mem.eql(u8, va, b.string_val),
        .bytes_val => |va| b == .bytes_val and std.mem.eql(u8, va, b.bytes_val),
        .span_val => |va| b == .span_val and va.blob_id == b.span_val.blob_id and va.offset == b.span_val.offset and va.length == b.span_val.length,
        else => false,
    };
}

fn buildLabelPropertyFilter(
    arena: Allocator,
    db: *Database,
    txn: ?*Transaction,
    label: ?[]const u8,
    filter_prop: ?[]const u8,
    pred: PropertyPredicate,
) DatabaseError!?*ScopedAllowedSet {
    const has_prop_pred = filter_prop != null and pred.isActive();
    if (label == null and !has_prop_pred) return null;

    var ids_list: std.ArrayListUnmanaged(NodeId) = .empty;
    var needs_dedup = false;

    const has_overlay_writes = blk: {
        const t = txn orelse break :blk false;
        const ov = db.getTxnOverlay(t) orelse break :blk false;
        break :blk ov.node_states.count() > 0;
    };

    if (label != null and has_prop_pred) {
        const lbl = label.?;
        const prop = filter_prop.?;
        const prop_indexed = db.hasNodePropertyIndex(lbl, prop) catch false;

        if (prop_indexed and pred.eq_val != null and !pred.min_inclusive and false) {
            unreachable;
        }

        if (prop_indexed and pred.eq_val != null and pred.min_val == null and pred.max_val == null and pred.in_vals.len == 0) {
            const matches = try db.findNodesByLabelProperty(txn, lbl, prop, pred.eq_val.?, std.math.maxInt(usize));
            defer db.allocator.free(matches);
            try ids_list.appendSlice(arena, matches);
        } else if (prop_indexed and pred.in_vals.len > 0 and pred.eq_val == null and pred.min_val == null and pred.max_val == null) {
            needs_dedup = pred.in_vals.len > 1;
            for (pred.in_vals) |iv| {
                const matches = try db.findNodesByLabelProperty(txn, lbl, prop, iv, std.math.maxInt(usize));
                defer db.allocator.free(matches);
                try ids_list.appendSlice(arena, matches);
            }
        } else if (prop_indexed and !has_overlay_writes and (pred.min_val != null or pred.max_val != null) and pred.eq_val == null and pred.in_vals.len == 0) blk_range: {
            // Ordered PropertyIndex B+Tree range scan!
            const p_idx = if (db.property_index) |*pi| pi else break :blk_range;
            const scope_id = db.symbol_table.lookup(lbl) catch break :blk_range;
            const prop_id = db.symbol_table.lookup(prop) catch break :blk_range;
            const stored = (p_idx.resolve(.{
                .kind = .node,
                .scope_id = scope_id,
                .property_id = prop_id,
            }) catch null) orelse break :blk_range;
            if (!stored.encoding.isOrdered()) break :blk_range;

            var vrange = property_index_mod.ValueRange.all();
            if (pred.min_val) |lo| {
                vrange.constrain(if (pred.min_inclusive) .gte else .gt, lo);
            }
            if (pred.max_val) |hi| {
                vrange.constrain(if (pred.max_inclusive) .lte else .lt, hi);
            }
            if (vrange.empty) {
                return ScopedAllowedSet.initFromSlice(arena, &.{}, false) catch return DatabaseError.OutOfMemory;
            }

            var start_buf: property_index_mod.EntryKeyBuffer = undefined;
            var end_buf: property_index_mod.EntryKeyBuffer = undefined;
            const start_key = property_index_mod.orderedPrefix(stored, vrange.startBytes(), &start_buf);
            const end_key = property_index_mod.orderedPrefix(stored, vrange.endBytes(), &end_buf);

            var btree_iter = p_idx.node_entries.range(start_key, end_key) catch return DatabaseError.IoError;
            defer btree_iter.deinit();

            while (btree_iter.next() catch return DatabaseError.IoError) |entry| {
                if (entry.key.len < 4 + 1 + 8) continue;
                const nid: NodeId = property_index_mod.entityIdOf(entry.key);
                if (!vrange.exact) {
                    if (db.getNodePropertyInTxn(txn, nid, prop) catch null) |pv| {
                        var owned = pv;
                        defer owned.deinit(db.allocator);
                        if (!pred.matches(pv)) continue;
                    } else continue;
                }
                ids_list.append(arena, nid) catch return DatabaseError.OutOfMemory;
            }
            return ScopedAllowedSet.initFromSlice(arena, ids_list.items, false) catch return DatabaseError.OutOfMemory;
        }

        // Fallback when property is unindexed, digest-encoded for range, or combined multi-clause predicate:
        if (ids_list.items.len == 0 and !(prop_indexed and ((pred.eq_val != null and pred.min_val == null and pred.max_val == null and pred.in_vals.len == 0) or (pred.in_vals.len > 0 and pred.eq_val == null and pred.min_val == null and pred.max_val == null)))) {
            const lbl_ids = try db.getNodesByLabelInTxn(txn, lbl);
            defer db.allocator.free(lbl_ids);
            for (lbl_ids) |nid| {
                if (db.getNodePropertyInTxn(txn, nid, prop) catch null) |pv| {
                    var owned = pv;
                    defer owned.deinit(db.allocator);
                    if (pred.matches(pv)) {
                        try ids_list.append(arena, nid);
                    }
                }
            }
        }
    } else if (label != null) {
        const lbl_ids = try db.getNodesByLabelInTxn(txn, label.?);
        defer db.allocator.free(lbl_ids);
        try ids_list.appendSlice(arena, lbl_ids);
    } else if (has_prop_pred) {
        const all_ids = try db.getAllNodeIdsInTxn(txn);
        defer db.allocator.free(all_ids);
        for (all_ids) |nid| {
            if (db.getNodePropertyInTxn(txn, nid, filter_prop.?) catch null) |pv| {
                var owned = pv;
                defer owned.deinit(db.allocator);
                if (pred.matches(pv)) {
                    try ids_list.append(arena, nid);
                }
            }
        }
    }

    return ScopedAllowedSet.initFromSlice(arena, ids_list.items, needs_dedup) catch return DatabaseError.OutOfMemory;
}

const LexicalCandidate = struct {
    node_id: NodeId,
    score: f32,
    matched_terms: u32,
    matched_idf: f32 = 4.0,
    present_idf_ratio: f32 = 1.0,
    lex_quality: f32 = 0.75,
};

fn extractTrailingPrefixWord(query_text: []const u8) ?[]const u8 {
    if (query_text.len < 2) return null;
    const last_byte = query_text[query_text.len - 1];
    // Only autocomplete when the cursor is actively at the end of a word/identifier token
    // (not followed by trailing whitespace or punctuation).
    if (!std.ascii.isAlphanumeric(last_byte) and last_byte != '_' and last_byte < 0x80) return null;

    var start: usize = query_text.len;
    while (start > 0) {
        const c = query_text[start - 1];
        if (std.ascii.isAlphanumeric(c) or c < 0x80 and c == '_' or c >= 0x80) {
            // Note: if compound identifier has '_', take the trailing sub-segment if non-empty,
            // since split_identifiers indexes subtokens (`vfs_overl` -> `vfs` + `overl*`)!
            if (c == '_') break;
            start -= 1;
        } else {
            break;
        }
    }
    const seg = query_text[start..];
    return if (seg.len >= 2) seg else null;
}

fn hasSpecialFtsSyntax(q: []const u8) bool {
    for (q, 0..) |c, idx| {
        if (c == '"' or c == '*' or c == '~' or c == '\\') return true;
        if (c == '-' and (idx == 0 or q[idx - 1] == ' ')) return true;
    }
    if (std.mem.indexOf(u8, q, " OR ") != null) return true;
    return false;
}

/// True Robertson Multi-Field `BM25F` across `fields`, with cross-field quorum
/// WAND filtering and per-field positional phrase proximity rescoring on top finalists.
fn runBm25fLexical(
    arena: Allocator,
    db: *Database,
    fields: []const ResolvedField,
    query_text: []const u8,
    pool_limit: u32,
    options: SearchOptions,
    filter: ?hnsw_mod.Filter,
) DatabaseError![]LexicalCandidate {
    if (fields.len == 0 or query_text.len == 0 or pool_limit == 0) return &.{};

    var primary_idx = db.ftsIndexFor(fields[0].definition);
    const raw_terms = primary_idx.extractAnalyzedTerms(arena, query_text) catch return &.{};

    // Deduplicate analyzed query terms while preserving order for proximity.
    var ordered_terms: std.ArrayListUnmanaged([]const u8) = .empty;
    var unique_terms: std.ArrayListUnmanaged([]const u8) = .empty;
    for (raw_terms) |t| {
        try ordered_terms.append(arena, t);
        var seen = false;
        for (unique_terms.items) |ut| {
            if (std.mem.eql(u8, ut, t)) {
                seen = true;
                break;
            }
        }
        if (!seen) try unique_terms.append(arena, t);
    }

    const m = unique_terms.items.len;
    if (m == 0) return &.{};

    // Fall back to weighted per-field `searchAdvanced` when explicit boolean operators
    // (`"phrase"`, `-exclude`, `OR`, `prefix*`, `fuzzy~`) are used.
    if (hasSpecialFtsSyntax(query_text)) {
        var merged: std.AutoHashMapUnmanaged(NodeId, LexicalCandidate) = .empty;
        for (fields) |f| {
            var fidx = db.ftsIndexFor(f.definition);
            const hits = fidx.searchAdvanced(query_text, pool_limit, .{
                .proximity_boost = options.proximity_boost,
                .proximity_window = options.proximity_window,
                .min_should_match = options.min_should_match,
                .quorum_min_terms = options.quorum_min_terms,
                .filter = filter,
            }) catch continue;
            defer fidx.freeResults(hits);
            for (hits) |h| {
                const gop = try merged.getOrPut(arena, h.doc_id);
                if (!gop.found_existing) {
                    gop.value_ptr.* = .{
                        .node_id = h.doc_id,
                        .score = h.score * f.weight,
                        .matched_terms = @intCast(m),
                    };
                } else {
                    gop.value_ptr.score += h.score * f.weight;
                }
            }
        }
        var out = try arena.alloc(LexicalCandidate, merged.count());
        var i: usize = 0;
        var it = merged.valueIterator();
        while (it.next()) |v| : (i += 1) out[i] = v.*;
        std.mem.sort(LexicalCandidate, out, {}, struct {
            fn desc(_: void, a: LexicalCandidate, b: LexicalCandidate) bool {
                if (a.score != b.score) return a.score > b.score;
                return a.node_id < b.node_id;
            }
        }.desc);
        return if (out.len > pool_limit) out[0..pool_limit] else out;
    }

    // Corpus size N = max total_docs across the participating fields.
    const num_fields = fields.len;
    var total_docs_n: u64 = 0;
    const field_avgdl = try arena.alloc(f32, num_fields);
    for (fields, 0..) |f, fi| {
        const idx = db.ftsIndexFor(f.definition);
        const st = idx.corpusStats();
        if (st.total_docs > total_docs_n) total_docs_n = st.total_docs;
        field_avgdl[fi] = if (st.avg_doc_length > 0.0) st.avg_doc_length else 1.0;
    }
    if (total_docs_n == 0) return &.{};

    const use_quorum = options.min_should_match < 1.0 and m >= @max(@as(usize, 2), options.quorum_min_terms);

    const PrefixCompletion = struct {
        record: lattice.fts.dictionary.DictionaryRecord,
        decay: f32,
    };

    const TermMeta = struct {
        orig_idx: usize,
        term: []const u8,
        est_df: u32,
        records: []?lattice.fts.dictionary.DictionaryRecord,
        prefix_completions: [][]PrefixCompletion = &.{},
    };

    const trailing_prefix_raw: ?[]const u8 = if (options.prefix_last_token)
        extractTrailingPrefixWord(query_text)
    else
        null;
    var folded_prefix_buf: [tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
    const folded_last_prefix: ?[]const u8 = if (trailing_prefix_raw) |raw_p| blk: {
        var fold_cfg = primary_idx.analysis() catch tokenizer_mod.TokenizerConfig{};
        fold_cfg.use_stemming = false;
        break :blk tokenizer_mod.normalizeTerm(fold_cfg, raw_p, &folded_prefix_buf);
    } else null;

    var present_terms: std.ArrayListUnmanaged(TermMeta) = .empty;
    for (unique_terms.items, 0..) |term, ti| {
        const is_last_unique = (ti + 1 == m) and folded_last_prefix != null;
        const records = try arena.alloc(?lattice.fts.dictionary.DictionaryRecord, num_fields);
        var max_df: u64 = 0;
        var sum_df: u64 = 0;
        var any_rec = false;
        for (fields, 0..) |f, fi| {
            var idx = db.ftsIndexFor(f.definition);
            records[fi] = idx.getDictionaryRecord(term) catch null;
            if (records[fi]) |rec| {
                any_rec = true;
                const df: u64 = rec.entry.doc_freq;
                if (df > max_df) max_df = df;
                sum_df += df;
            }
        }

        var field_completions: [][]PrefixCompletion = &.{};
        if (is_last_unique) {
            const pfx = folded_last_prefix.?;
            field_completions = try arena.alloc([]PrefixCompletion, num_fields);
            for (fields, 0..) |f, fi| {
                var idx = db.ftsIndexFor(f.definition);
                var list: std.ArrayListUnmanaged(PrefixCompletion) = .empty;
                var min_comp_df: u64 = std.math.maxInt(u64);

                const candidate_prefixes = [2][]const u8{
                    pfx,
                    if (term.len >= 2 and !std.mem.eql(u8, term, pfx)) term else "",
                };
                for (candidate_prefixes) |cpfx| {
                    if (cpfx.len < 2) continue;
                    const matches = prefix_mod.expandPrefixTerms(arena, cpfx, &idx.dictionary, .{
                        .min_prefix_length = 2,
                        .max_expansions = 24,
                    }) catch &[_]prefix_mod.PrefixMatch{};
                    for (matches) |pm| {
                        if (pm.term.len == 0 or pm.term[0] < 0x20) continue;
                        if (std.mem.eql(u8, pm.term, term)) continue;
                        if (!pm.record.hasPostings()) continue;
                        const len_ratio = @min(
                            @as(f32, 1.0),
                            @as(f32, @floatFromInt(cpfx.len)) / @as(f32, @floatFromInt(@max(pm.term.len, 1))),
                        );
                        const decay = 0.72 + 0.28 * len_ratio;
                        try list.append(arena, .{
                            .record = pm.record,
                            .decay = decay,
                        });
                        if (pm.entry.doc_freq < min_comp_df) min_comp_df = pm.entry.doc_freq;
                    }
                }
                field_completions[fi] = try list.toOwnedSlice(arena);
                if (field_completions[fi].len > 0) {
                    any_rec = true;
                    const df_est = if (min_comp_df == std.math.maxInt(u64)) 1 else min_comp_df;
                    if (df_est > max_df) max_df = df_est;
                    sum_df += df_est;
                }
            }
        }

        if (any_rec) {
            const est_df: u32 = @intCast(@min(total_docs_n, @max(@as(u64, 1), @max(max_df, (max_df + sum_df) / 2))));
            try present_terms.append(arena, .{
                .orig_idx = ti,
                .term = term,
                .est_df = est_df,
                .records = records,
                .prefix_completions = field_completions,
            });
        }
    }

    const mp = present_terms.items.len;
    if (mp == 0) return &.{};
    if (!use_quorum and mp < m) return &.{};

    // Sort present terms rarest-first for pigeonhole candidate seeding.
    std.mem.sort(TermMeta, present_terms.items, {}, struct {
        fn asc(_: void, a: TermMeta, b: TermMeta) bool {
            return a.est_df < b.est_df;
        }
    }.asc);

    if (use_quorum and total_docs_n >= 20) {
        const rarest_df: u64 = present_terms.items[0].est_df;
        if (((mp == 1 and m >= 3) or (mp == 2 and m >= 5)) and rarest_df > total_docs_n / 4) {
            return &.{};
        }
    }

    const all_common = total_docs_n >= 20 and present_terms.items[0].est_df > total_docs_n / 10;
    const ratio = std.math.clamp(options.min_should_match, 0.01, 1.0);
    const req: usize = if (!use_quorum)
        m
    else if (mp == 1)
        1
    else if (mp == 2)
        (if (ratio <= 0.55 and !all_common) 1 else 2)
    else
        @max(@as(usize, 2), @min(mp, @as(usize, @intFromFloat(@ceil(ratio * @as(f32, @floatFromInt(mp)))))));

    if (mp < req) return &.{};

    const DocAccum = struct {
        node_id: NodeId,
        matched: u32,
        last_term: u32,
    };

    var doc_accums: std.ArrayListUnmanaged(DocAccum) = .empty;
    var raw_field_tfs: std.ArrayListUnmanaged(u32) = .empty;
    var slot_by_doc: std.AutoHashMapUnmanaged(NodeId, u32) = .empty;

    // Precompute Robertson corpus IDF for each present term upfront (also enables MaxScore tail pruning).
    const term_idfs = try arena.alloc(f32, mp);
    const n_f: f32 = @floatFromInt(total_docs_n);
    for (present_terms.items, 0..) |tm, pi| {
        const df_f: f32 = @floatFromInt(tm.est_df);
        const ratio_idf = @max(0.0, (n_f - df_f + 0.5) / (df_f + 0.5));
        term_idfs[pi] = @log(1.0 + ratio_idf);
    }

    const max_seed_idx = mp - req;
    const common_df_cutoff: u64 = if (total_docs_n >= 20) total_docs_n / 5 else std.math.maxInt(u64);
    const tail_stop_df: u64 = if (total_docs_n >= 32) @max(@as(u64, 256), total_docs_n / 4) else std.math.maxInt(u64);
    const rarest_idf = term_idfs[0];
    const seed_cap: usize = @max(@as(usize, pool_limit) * 4, 64);
    const stride = mp * num_fields;
    var satisfied_count: usize = 0;

    for (present_terms.items, 0..) |tm, pi| {
        var can_seed = pi <= max_seed_idx;
        if (can_seed and pi > 0 and doc_accums.items.len >= seed_cap and tm.est_df > common_df_cutoff) {
            can_seed = false;
        }
        const remaining_inc: u32 = @intCast(mp - pi);
        if (!can_seed) {
            if (doc_accums.items.len == 0) break;
            if (use_quorum and satisfied_count > 0 and
                (doc_accums.items.len == 1 or
                    (tm.est_df > tail_stop_df and term_idfs[pi] < 0.25 * rarest_idf)))
            {
                continue;
            }
        }
        const tag_u32: u32 = @intCast(pi + 1);

        for (fields, 0..) |f, fi| {
            if (tm.records[fi]) |rec| {
                var idx = db.ftsIndexFor(f.definition);
                var iter = idx.iterateRecord(&rec) catch continue;
                defer iter.deinit();

                while (iter.next() catch null) |e| {
                    if (can_seed) {
                        if (filter) |flt| {
                            if (!flt.allows(e.doc_id)) continue;
                        }
                        const gop = try slot_by_doc.getOrPut(arena, e.doc_id);
                        if (!gop.found_existing) {
                            const new_slot: u32 = @intCast(doc_accums.items.len);
                            gop.value_ptr.* = new_slot;
                            try doc_accums.append(arena, .{
                                .node_id = e.doc_id,
                                .matched = 1,
                                .last_term = tag_u32,
                            });
                            if (req <= 1) satisfied_count += 1;
                            const row = try raw_field_tfs.addManyAsSlice(arena, stride);
                            @memset(row, 0);
                            row[pi * num_fields + fi] = e.term_freq;
                        } else {
                            const slot = gop.value_ptr.*;
                            const acc = &doc_accums.items[slot];
                            if (acc.last_term != tag_u32) {
                                acc.last_term = tag_u32;
                                acc.matched += 1;
                                if (@as(usize, acc.matched) == req) satisfied_count += 1;
                            }
                            const cell = &raw_field_tfs.items[@as(usize, slot) * stride + pi * num_fields + fi];
                            if (e.term_freq > cell.*) cell.* = e.term_freq;
                        }
                    } else {
                        const slot = slot_by_doc.get(e.doc_id) orelse continue;
                        const acc = &doc_accums.items[slot];
                        if (acc.last_term != tag_u32) {
                            if (@as(usize, acc.matched + remaining_inc) < req) continue;
                            acc.last_term = tag_u32;
                            acc.matched += 1;
                            if (@as(usize, acc.matched) == req) satisfied_count += 1;
                        }
                        const cell = &raw_field_tfs.items[@as(usize, slot) * stride + pi * num_fields + fi];
                        if (e.term_freq > cell.*) cell.* = e.term_freq;
                    }
                }
            }

            if (fi < tm.prefix_completions.len) {
                for (tm.prefix_completions[fi]) |comp| {
                    var idx = db.ftsIndexFor(f.definition);
                    var iter = idx.iterateRecord(&comp.record) catch continue;
                    defer iter.deinit();

                    while (iter.next() catch null) |e| {
                        // Encode prefix-matched pseudo-TF with high bit flag `0x8000_0000`
                        // and `decay * 100` in bits `23..30` when exact match hasn't filled cell.
                        const decay_pct: u32 = @intFromFloat(@round(std.math.clamp(comp.decay, 0.50, 1.0) * 100.0));
                        const base_tf: u32 = @min(e.term_freq, 0x007F_FFFF);
                        const encoded_tf: u32 = 0x8000_0000 | (decay_pct << 23) | @max(base_tf, 1);

                        if (can_seed) {
                            if (filter) |flt| {
                                if (!flt.allows(e.doc_id)) continue;
                            }
                            const gop = try slot_by_doc.getOrPut(arena, e.doc_id);
                            if (!gop.found_existing) {
                                const new_slot: u32 = @intCast(doc_accums.items.len);
                                gop.value_ptr.* = new_slot;
                                try doc_accums.append(arena, .{
                                    .node_id = e.doc_id,
                                    .matched = 1,
                                    .last_term = tag_u32,
                                });
                                if (req <= 1) satisfied_count += 1;
                                const row = try raw_field_tfs.addManyAsSlice(arena, stride);
                                @memset(row, 0);
                                row[pi * num_fields + fi] = encoded_tf;
                            } else {
                                const slot = gop.value_ptr.*;
                                const acc = &doc_accums.items[slot];
                                if (acc.last_term != tag_u32) {
                                    acc.last_term = tag_u32;
                                    acc.matched += 1;
                                    if (@as(usize, acc.matched) == req) satisfied_count += 1;
                                }
                                const cell = &raw_field_tfs.items[@as(usize, slot) * stride + pi * num_fields + fi];
                                // Exact match (`cell < 0x8000_0000` and `cell > 0`) always wins over prefix completion;
                                // among prefix completions, keep the one with highest `decay_pct` / `tf`.
                                if (cell.* == 0 or (cell.* >= 0x8000_0000 and encoded_tf > cell.*)) {
                                    cell.* = encoded_tf;
                                }
                            }
                        } else {
                            const slot = slot_by_doc.get(e.doc_id) orelse continue;
                            const acc = &doc_accums.items[slot];
                            if (acc.last_term != tag_u32) {
                                if (@as(usize, acc.matched + remaining_inc) < req) continue;
                                acc.last_term = tag_u32;
                                acc.matched += 1;
                                if (@as(usize, acc.matched) == req) satisfied_count += 1;
                            }
                            const cell = &raw_field_tfs.items[@as(usize, slot) * stride + pi * num_fields + fi];
                            if (cell.* == 0 or (cell.* >= 0x8000_0000 and encoded_tf > cell.*)) {
                                cell.* = encoded_tf;
                            }
                        }
                    }
                }
            }
        }
    }

    // Collect surviving candidates (`matched >= req`) before looking up any `fts_lengths`!
    var survivor_ids: std.ArrayListUnmanaged(NodeId) = .empty;
    var survivor_slots: std.ArrayListUnmanaged(usize) = .empty;
    for (doc_accums.items, 0..) |acc, slot| {
        if (@as(usize, acc.matched) < req) continue;
        try survivor_ids.append(arena, acc.node_id);
        try survivor_slots.append(arena, slot);
    }
    if (survivor_ids.items.len == 0) return &.{};

    const k1 = @max(0.1, options.bm25_k1);
    const total_q_f: f32 = @floatFromInt(m);
    const target_top_len: usize = @max(@as(usize, pool_limit), @as(usize, options.proximity_window));
    const prune_min: usize = @max(target_top_len * 3, 96);

    var total_present_idf: f32 = 0.0;
    for (term_idfs) |tidf| total_present_idf += tidf;
    if (total_present_idf <= 0.0) total_present_idf = 1.0;

    var scored: std.ArrayListUnmanaged(LexicalCandidate) = .empty;

    const scoreBatch = struct {
        fn decodeTfCell(raw_cell: u32) struct { tf: u32, decay: f32 } {
            if (raw_cell < 0x8000_0000) return .{ .tf = raw_cell, .decay = 1.0 };
            const pct: u32 = (raw_cell >> 23) & 0xFF;
            const tf: u32 = raw_cell & 0x007F_FFFF;
            return .{
                .tf = @max(tf, 1),
                .decay = @as(f32, @floatFromInt(pct)) * 0.01,
            };
        }

        fn run(
            ar: Allocator,
            db_ptr: *Database,
            flds: []const ResolvedField,
            f_avgdl: []const f32,
            t_idfs: []const f32,
            tot_pres_idf: f32,
            k1_val: f32,
            tot_q_f: f32,
            mp_cnt: usize,
            n_flds: usize,
            row_stride: usize,
            accums: []const DocAccum,
            tfs_all: []const u32,
            ids_slice: []const NodeId,
            slots_slice: []const usize,
            out_scored: *std.ArrayListUnmanaged(LexicalCandidate),
        ) !void {
            const flens = try ar.alloc([]?u32, n_flds);
            for (flds, 0..) |f, fi| {
                var idx = db_ptr.ftsIndexFor(f.definition);
                flens[fi] = idx.lookupDocLengths(ar, ids_slice) catch (try ar.alloc(?u32, ids_slice.len));
            }
            for (ids_slice, slots_slice, 0..) |doc_id, slot, surv_i| {
                const acc = accums[slot];
                const tfs_row = tfs_all[slot * row_stride ..][0..row_stride];
                var sum: f32 = 0.0;
                var matched_idf: f32 = 0.0;
                var any_live_field = false;
                for (0..mp_cnt) |pi| {
                    var best_f: f32 = 0.0;
                    var sum_f: f32 = 0.0;
                    var best_decay: f32 = 0.0;
                    for (flds, 0..) |f, fi| {
                        const raw_cell = tfs_row[pi * n_flds + fi];
                        if (raw_cell == 0) continue;
                        const dec = decodeTfCell(raw_cell);
                        const dl = flens[fi][surv_i] orelse continue;
                        any_live_field = true;
                        const tf_f: f32 = @floatFromInt(dec.tf);
                        const norm_b = @max(0.05, (1.0 - f.b) + f.b * (@as(f32, @floatFromInt(dl)) / f_avgdl[fi]));
                        const sat_tf = tf_f / (tf_f + k1_val * norm_b);
                        const weighted = f.weight * sat_tf * dec.decay;
                        if (weighted > best_f) best_f = weighted;
                        if (dec.decay > best_decay) best_decay = dec.decay;
                        sum_f += weighted;
                    }
                    const blended = best_f + 0.35 * (sum_f - best_f);
                    if (blended > 0.0) {
                        sum += t_idfs[pi] * blended;
                        matched_idf += t_idfs[pi] * best_decay;
                    }
                }
                if (!any_live_field) continue;
                const coord = 0.70 + 0.30 * (@as(f32, @floatFromInt(acc.matched)) / tot_q_f);
                const pres_ratio = std.math.clamp(matched_idf / tot_pres_idf, 0.0, 1.0);
                const info_sat = matched_idf / (matched_idf + 3.5);
                try out_scored.append(ar, .{
                    .node_id = doc_id,
                    .score = sum * coord,
                    .matched_terms = acc.matched,
                    .matched_idf = matched_idf,
                    .present_idf_ratio = pres_ratio,
                    .lex_quality = pres_ratio * info_sat,
                });
            }
        }
    }.run;

    if (survivor_ids.items.len > prune_min) {
        // Two-stage exact WAND upper-bound pruning for multi-field BM25F (`dl >= tf >= 1`):
        const seed_len = @min(survivor_ids.items.len, @max(target_top_len * 2, 64));
        try scoreBatch(
            arena,
            db,
            fields,
            field_avgdl,
            term_idfs,
            total_present_idf,
            k1,
            total_q_f,
            mp,
            num_fields,
            stride,
            doc_accums.items,
            raw_field_tfs.items,
            survivor_ids.items[0..seed_len],
            survivor_slots.items[0..seed_len],
            &scored,
        );

        var threshold: f32 = 0.0;
        if (scored.items.len >= target_top_len) {
            std.mem.sort(LexicalCandidate, scored.items, {}, struct {
                fn desc(_: void, a: LexicalCandidate, b: LexicalCandidate) bool {
                    if (a.score != b.score) return a.score > b.score;
                    return a.node_id < b.node_id;
                }
            }.desc);
            threshold = scored.items[target_top_len - 1].score;
        }

        var cand_ids: std.ArrayListUnmanaged(NodeId) = .empty;
        var cand_slots: std.ArrayListUnmanaged(usize) = .empty;
        for (survivor_ids.items[seed_len..], survivor_slots.items[seed_len..]) |doc_id, slot| {
            const acc = doc_accums.items[slot];
            const tfs_row = raw_field_tfs.items[slot * stride ..][0..stride];
            var max_sum: f32 = 0.0;
            for (0..mp) |pi| {
                var best_f: f32 = 0.0;
                var sum_f: f32 = 0.0;
                for (fields, 0..) |f, fi| {
                    const raw_cell = tfs_row[pi * num_fields + fi];
                    if (raw_cell == 0) continue;
                    const tf: u32 = if (raw_cell < 0x8000_0000) raw_cell else @max(raw_cell & 0x007F_FFFF, 1);
                    const decay: f32 = if (raw_cell < 0x8000_0000) 1.0 else @as(f32, @floatFromInt((raw_cell >> 23) & 0xFF)) * 0.01;
                    const tf_f: f32 = @floatFromInt(tf);
                    const min_dl_f: f32 = @floatFromInt(@max(tf, 1));
                    const min_norm_b = @max(0.05, (1.0 - f.b) + f.b * (min_dl_f / field_avgdl[fi]));
                    const max_weighted = f.weight * decay * (tf_f / (tf_f + k1 * min_norm_b));
                    if (max_weighted > best_f) best_f = max_weighted;
                    sum_f += max_weighted;
                }
                const max_blended = best_f + 0.35 * (sum_f - best_f);
                if (max_blended > 0.0) max_sum += term_idfs[pi] * max_blended;
            }
            const coord = 0.70 + 0.30 * (@as(f32, @floatFromInt(acc.matched)) / total_q_f);
            if (max_sum * coord <= threshold) continue;
            try cand_ids.append(arena, doc_id);
            try cand_slots.append(arena, slot);
        }

        if (cand_ids.items.len > 0) {
            try scoreBatch(
                arena,
                db,
                fields,
                field_avgdl,
                term_idfs,
                total_present_idf,
                k1,
                total_q_f,
                mp,
                num_fields,
                stride,
                doc_accums.items,
                raw_field_tfs.items,
                cand_ids.items,
                cand_slots.items,
                &scored,
            );
        }
    } else {
        try scoreBatch(
            arena,
            db,
            fields,
            field_avgdl,
            term_idfs,
            total_present_idf,
            k1,
            total_q_f,
            mp,
            num_fields,
            stride,
            doc_accums.items,
            raw_field_tfs.items,
            survivor_ids.items,
            survivor_slots.items,
            &scored,
        );
    }

    if (scored.items.len == 0) return &.{};

    std.mem.sort(LexicalCandidate, scored.items, {}, struct {
        fn desc(_: void, a: LexicalCandidate, b: LexicalCandidate) bool {
            if (a.score != b.score) return a.score > b.score;
            return a.node_id < b.node_id;
        }
    }.desc);

    const need_prox = options.proximity_boost > 0.0 and ordered_terms.items.len >= 2;
    const window_len = @min(scored.items.len, @as(usize, @max(pool_limit, options.proximity_window)));
    const finalists = scored.items[0..window_len];

    if (need_prox and finalists.len > 1) {
        const fin_ids = try arena.alloc(NodeId, finalists.len);
        for (finalists, fin_ids) |c, *did| did.* = c.node_id;

        const best_prox = try arena.alloc(f32, finalists.len);
        @memset(best_prox, 0.0);
        const field_prox = try arena.alloc(f32, finalists.len);

        for (fields) |f| {
            var idx = db.ftsIndexFor(f.definition);
            idx.computeProximityFactors(ordered_terms.items, fin_ids, field_prox) catch continue;
            const field_scale = @min(@as(f32, 1.35), @sqrt(@max(@as(f32, 0.5), f.weight)));
            for (best_prox, field_prox) |*bp_val, fp| {
                const scaled = fp * field_scale;
                if (scaled > bp_val.*) bp_val.* = scaled;
            }
        }

        for (finalists, best_prox) |*c, bp_val| {
            c.score *= (1.0 + options.proximity_boost * bp_val);
        }

        std.mem.sort(LexicalCandidate, finalists, {}, struct {
            fn desc(_: void, a: LexicalCandidate, b: LexicalCandidate) bool {
                if (a.score != b.score) return a.score > b.score;
                return a.node_id < b.node_id;
            }
        }.desc);
    }

    const keep = @min(finalists.len, @as(usize, pool_limit));
    return finalists[0..keep];
}

/// Single-field (or non-BM25F) lexical path for clean independent ablation against `BM25F`.
fn runSingleFieldLexical(
    arena: Allocator,
    db: *Database,
    fields: []const ResolvedField,
    query_text: []const u8,
    pool_limit: u32,
    options: SearchOptions,
    filter: ?hnsw_mod.Filter,
) DatabaseError![]LexicalCandidate {
    if (fields.len == 0 or query_text.len == 0 or pool_limit == 0) return &.{};

    // Use the first specified field (or sum across explicitly supplied fields without BM25F saturation).
    const active_fields = if (options.fields.len > 0) fields else fields[0..1];
    var merged: std.AutoHashMapUnmanaged(NodeId, LexicalCandidate) = .empty;

    for (active_fields) |f| {
        var idx = db.ftsIndexFor(f.definition);
        const hits = idx.searchAdvanced(query_text, pool_limit, .{
            .proximity_boost = options.proximity_boost,
            .proximity_window = options.proximity_window,
            .min_should_match = options.min_should_match,
            .quorum_min_terms = options.quorum_min_terms,
            .filter = filter,
        }) catch continue;
        defer idx.freeResults(hits);

        for (hits) |h| {
            const gop = try merged.getOrPut(arena, h.doc_id);
            if (!gop.found_existing) {
                gop.value_ptr.* = .{
                    .node_id = h.doc_id,
                    .score = h.score * f.weight,
                    .matched_terms = 1,
                };
            } else {
                gop.value_ptr.score += h.score * f.weight;
            }
        }
    }

    if (merged.count() == 0) return &.{};
    var out = try arena.alloc(LexicalCandidate, merged.count());
    var i: usize = 0;
    var it = merged.valueIterator();
    while (it.next()) |v| : (i += 1) out[i] = v.*;
    std.mem.sort(LexicalCandidate, out, {}, struct {
        fn desc(_: void, a: LexicalCandidate, b: LexicalCandidate) bool {
            if (a.score != b.score) return a.score > b.score;
            return a.node_id < b.node_id;
        }
    }.desc);
    return if (out.len > pool_limit) out[0..pool_limit] else out;
}

fn countBoundedIncoming(
    db: *Database,
    node_id: NodeId,
    edge_type_sym: ?symbols_mod.SymbolId,
    cap: u32,
) u32 {
    var count: u32 = 0;
    if (edge_type_sym) |sym| {
        var iter = db.edge_store.getIncomingRefsByType(node_id, sym) catch return 0;
        defer iter.deinit();
        while (count < cap) {
            if ((iter.next() catch null) == null) break;
            count += 1;
        }
    } else {
        var iter = db.edge_store.getIncomingRefs(node_id) catch return 0;
        defer iter.deinit();
        while (count < cap) {
            if ((iter.next() catch null) == null) break;
            count += 1;
        }
    }
    return count;
}

fn resolveParentNode(
    db: *Database,
    node_id: NodeId,
    explicit_edge_type: ?[]const u8,
    parent_incoming: bool,
) ?NodeId {
    if (explicit_edge_type) |etype| {
        const sym = db.symbol_table.lookup(etype) catch return null;
        if (parent_incoming) {
            var iter = db.edge_store.getIncomingRefsByType(node_id, sym) catch return null;
            defer iter.deinit();
            if (iter.next() catch null) |ref| return ref.source;
        } else {
            var iter = db.edge_store.getOutgoingRefsByType(node_id, sym) catch return null;
            defer iter.deinit();
            if (iter.next() catch null) |ref| return ref.target;
        }
        return null;
    }

    // Smart graph conventions when `parent_edge_type` is omitted:
    // check incoming `DEFINES` / `CONTAINS` or outgoing `PART_OF` / `BELONGS_TO`.
    const incoming_defaults = [_][]const u8{ "DEFINES", "CONTAINS", "HAS_CHUNK" };
    for (incoming_defaults) |et| {
        if (db.symbol_table.lookup(et) catch null) |sym| {
            var iter = db.edge_store.getIncomingRefsByType(node_id, sym) catch continue;
            defer iter.deinit();
            if (iter.next() catch null) |ref| return ref.source;
        }
    }
    const outgoing_defaults = [_][]const u8{ "PART_OF", "IN_FILE", "BELONGS_TO" };
    for (outgoing_defaults) |et| {
        if (db.symbol_table.lookup(et) catch null) |sym| {
            var iter = db.edge_store.getOutgoingRefsByType(node_id, sym) catch continue;
            defer iter.deinit();
            if (iter.next() catch null) |ref| return ref.target;
        }
    }
    return null;
}

fn readNodeTextOwned(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    prop_name: []const u8,
) ?[]u8 {
    var val = (db.getNodePropertyInTxn(txn, node_id, prop_name) catch null) orelse return null;
    defer val.deinit(db.allocator);
    switch (val) {
        .string_val => |s| return allocator.dupe(u8, s) catch null,
        .span_val => |sp| {
            if (sp.length == 0) return null;
            const cap: usize = @min(@as(usize, sp.length), 64 * 1024);
            const buf = allocator.alloc(u8, cap) catch return null;
            const res = db.readSpanRangeChecked(txn, sp, 0, buf) catch {
                allocator.free(buf);
                return null;
            };
            if (!res.is_text or res.bytes_read == 0) {
                allocator.free(buf);
                return null;
            }
            if (res.bytes_read == buf.len) return buf;
            const trimmed = allocator.dupe(u8, buf[0..res.bytes_read]) catch {
                allocator.free(buf);
                return null;
            };
            allocator.free(buf);
            return trimmed;
        },
        else => return null,
    }
}

pub fn searchInTxn(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    query_text: []const u8,
    options: SearchOptions,
) DatabaseError!SearchResult {
    if (options.limit == 0) {
        return .{
            .allocator = allocator,
            .hits = try allocator.alloc(SearchHit, 0),
        };
    }

    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const pool_limit: u32 = @max(options.limit *| 4, @max(options.proximity_window, 48));
    const vec_pool_limit: u32 = if (options.mmr_lambda < 1.0 or options.max_per_parent > 0 or options.authority_weight > 0.0)
        @max(options.limit *| 3, 36)
    else
        @max(options.limit *| 2, 24);

    // 1. Optional pre-filter set (`label` + `filter_property` equality / ordered range / `IN` list).
    const prop_pred = PropertyPredicate{
        .eq_val = options.filter_value,
        .min_val = options.filter_min,
        .max_val = options.filter_max,
        .min_inclusive = options.filter_min_inclusive,
        .max_inclusive = options.filter_max_inclusive,
        .in_vals = options.filter_in,
    };
    const filter_only_needed = options.filter_property != null and prop_pred.isActive();
    const allowed_set: ?*ScopedAllowedSet = if (filter_only_needed)
        try buildLabelPropertyFilter(arena, db, txn, options.label, options.filter_property, prop_pred)
    else
        null;

    if (allowed_set != null and allowed_set.?.ids.len == 0) {
        return .{
            .allocator = allocator,
            .hits = try allocator.alloc(SearchHit, 0),
        };
    }
    const active_filter: ?hnsw_mod.Filter = if (allowed_set) |as| as.asFilter() else null;

    // 2. Discover / resolve FTS fields.
    var resolved_fields: std.ArrayListUnmanaged(ResolvedField) = .empty;
    if (options.enable_lexical and query_text.len > 0) {
        if (db.ftsCatalog()) |cat_val| {
            var catalog = cat_val;
            if (options.fields.len > 0 and options.label != null) {
                for (options.fields) |fw| {
                    const def = db.ftsDefinitionFor(.node, options.label.?, fw.property, false) catch continue;
                    if (catalog.has(def) catch false) {
                        try resolved_fields.append(arena, .{
                            .label = options.label.?,
                            .property = fw.property,
                            .definition = def,
                            .weight = fw.weight,
                            .b = fw.b,
                        });
                    }
                }
            } else {
                var iter: fts_catalog_mod.FtsCatalog.DefinitionIterator = undefined;
                if (catalog.iterate(.node, &iter)) |_| {
                    defer iter.deinit();
                    while (iter.next() catch null) |def| {
                        const scope_raw = db.symbol_table.resolve(def.scope_id) catch continue;
                        defer db.symbol_table.freeString(scope_raw);
                        if (options.label) |wanted_lbl| {
                            if (!std.mem.eql(u8, scope_raw, wanted_lbl)) continue;
                        } else if (std.mem.eql(u8, scope_raw, "Community")) {
                            continue;
                        }
                        const prop_raw = db.symbol_table.resolve(def.property_id) catch continue;
                        defer db.symbol_table.freeString(prop_raw);

                        var weight: f32 = 1.0;
                        var b_param: f32 = 0.75;
                        if (options.fields.len > 0) {
                            var matched_fw = false;
                            for (options.fields) |fw| {
                                if (std.mem.eql(u8, fw.property, prop_raw)) {
                                    weight = fw.weight;
                                    b_param = fw.b;
                                    matched_fw = true;
                                    break;
                                }
                            }
                            if (!matched_fw) continue;
                        } else {
                            const dp = defaultFieldParams(prop_raw, options.auto_field_weights);
                            weight = dp.weight;
                            b_param = dp.b;
                        }

                        try resolved_fields.append(arena, .{
                            .label = try arena.dupe(u8, scope_raw),
                            .property = try arena.dupe(u8, prop_raw),
                            .definition = def,
                            .weight = weight,
                            .b = b_param,
                        });
                    }
                } else |_| {}
            }
        }
    }

    // 3. Run Lexical retrieval (`BM25F` or single-field `searchAdvanced`).
    const has_pending_writes = blk: {
        const t = txn orelse break :blk false;
        const ov = db.getTxnOverlay(t) orelse break :blk false;
        break :blk ov.node_states.count() > 0;
    };

    var lex_hits: []LexicalCandidate = &.{};
    if (options.enable_lexical and resolved_fields.items.len > 0 and query_text.len > 0) {
        if (has_pending_writes) {
            // Reconcile uncommitted writes inside active read-write transactions.
            var merged_tx: std.AutoHashMapUnmanaged(NodeId, LexicalCandidate) = .empty;
            for (resolved_fields.items) |f| {
                if (db.ftsSearchIndexWhereInTxn(txn, .node, f.label, f.property, query_text, pool_limit, active_filter)) |thits| {
                    defer db.freeFtsSearchResults(thits);
                    for (thits) |h| {
                        const gop = try merged_tx.getOrPut(arena, h.doc_id);
                        if (!gop.found_existing) {
                            gop.value_ptr.* = .{ .node_id = h.doc_id, .score = h.score * f.weight, .matched_terms = 1 };
                        } else {
                            gop.value_ptr.score += h.score * f.weight;
                        }
                    }
                } else |_| {}
            }
            var tx_out = try arena.alloc(LexicalCandidate, merged_tx.count());
            var ti: usize = 0;
            var tit = merged_tx.valueIterator();
            while (tit.next()) |v| : (ti += 1) tx_out[ti] = v.*;
            std.mem.sort(LexicalCandidate, tx_out, {}, struct {
                fn desc(_: void, a: LexicalCandidate, b: LexicalCandidate) bool {
                    if (a.score != b.score) return a.score > b.score;
                    return a.node_id < b.node_id;
                }
            }.desc);
            lex_hits = if (tx_out.len > pool_limit) tx_out[0..pool_limit] else tx_out;
        } else if ((options.enable_bm25f and resolved_fields.items.len > 1) or options.prefix_last_token) {
            lex_hits = try runBm25fLexical(arena, db, resolved_fields.items, query_text, pool_limit, options, active_filter);
        } else {
            lex_hits = try runSingleFieldLexical(arena, db, resolved_fields.items, query_text, pool_limit, options, active_filter);
        }
    }

    // 4. Run HNSW Vector similarity leg (scoped or global).
    const VecHit = struct { node_id: NodeId, distance: f32 };
    var vec_hits: std.ArrayListUnmanaged(VecHit) = .empty;
    var active_scoped_vec: ?*Database.ScopedVectorIndex = null;

    if (options.enable_vector) {
        var cached_local_vec: ?[]f32 = null;
        var tried_local_vec = false;
        const resolveVecForDims = struct {
            fn get(
                alloc: Allocator,
                q_text: []const u8,
                opts: SearchOptions,
                dims: u32,
                local_cache: *?[]f32,
                tried: *bool,
            ) ?[]const f32 {
                if (opts.query_vector) |qv| {
                    if (qv.len == dims) return qv;
                    return null;
                }
                if (opts.use_local_embed or opts.embed_model != null) {
                    if (!tried.*) {
                        tried.* = true;
                        if (q_text.len > 0) {
                            local_cache.* = model_registry_mod.embedTextGlobal(alloc, q_text, opts.embed_model) catch null;
                        }
                    }
                    if (local_cache.*) |lv| {
                        if (lv.len == dims) return lv;
                    }
                }
                if (opts.use_hash_embed and q_text.len > 0 and dims <= std.math.maxInt(u16)) {
                    return hash_embed_mod.hashEmbed(alloc, q_text, .{ .dimensions = @intCast(dims) }) catch null;
                }
                return null;
            }
        }.get;

        const vec_ef: ?u16 = if (active_filter != null)
            @intCast(@min(@max(vec_pool_limit * 4, 160), std.math.maxInt(u16)))
        else
            null;

        var ran_scoped = false;
        if (options.label != null and options.vector_property != null) {
            if (db.findScopedVectorIndex(options.label.?, options.vector_property.?)) |sv| {
                ran_scoped = true;
                active_scoped_vec = sv;
                if (resolveVecForDims(arena, query_text, options, sv.definition.dimensions, &cached_local_vec, &tried_local_vec)) |qvec| {
                    const maybe_res = if (allowed_set) |as|
                        (if (as.ids.len <= 512 and !has_pending_writes)
                            (sv.hnsw_index.searchExactBounded(qvec, vec_pool_limit, as.ids, null) catch null)
                        else
                            (db.scopedVectorSearchAmongBoundedInTxn(sv, txn, qvec, vec_pool_limit, vec_ef, as.ids, as.asFilter(), null) catch null))
                    else
                        (db.scopedVectorSearchWhereExhaustiveInTxn(sv, txn, qvec, vec_pool_limit, vec_ef, null, null) catch null);
                    if (maybe_res) |vres| {
                        defer sv.hnsw_index.freeResults(vres);
                        for (vres) |vh| try vec_hits.append(arena, .{ .node_id = vh.node_id, .distance = vh.distance });
                    }
                }
            }
        } else if (db.scoped_vector_indexes.items.len > 0) {
            for (db.scoped_vector_indexes.items) |sv| {
                const s_lbl = db.symbol_table.resolve(sv.definition.scope_id) catch continue;
                defer db.symbol_table.freeString(s_lbl);
                if (options.label) |wlbl| {
                    if (!std.mem.eql(u8, s_lbl, wlbl)) continue;
                }
                const s_prop = db.symbol_table.resolve(sv.definition.property_id) catch continue;
                defer db.symbol_table.freeString(s_prop);
                if (options.vector_property) |wprop| {
                    if (!std.mem.eql(u8, s_prop, wprop)) continue;
                }
                ran_scoped = true;
                active_scoped_vec = sv;
                if (resolveVecForDims(arena, query_text, options, sv.definition.dimensions, &cached_local_vec, &tried_local_vec)) |qvec| {
                    const maybe_res = if (allowed_set) |as|
                        (if (as.ids.len <= 512 and !has_pending_writes)
                            (sv.hnsw_index.searchExactBounded(qvec, vec_pool_limit, as.ids, null) catch null)
                        else
                            (db.scopedVectorSearchAmongBoundedInTxn(sv, txn, qvec, vec_pool_limit, vec_ef, as.ids, as.asFilter(), null) catch null))
                    else
                        (db.scopedVectorSearchWhereExhaustiveInTxn(sv, txn, qvec, vec_pool_limit, vec_ef, null, null) catch null);
                    if (maybe_res) |vres| {
                        defer sv.hnsw_index.freeResults(vres);
                        for (vres) |vh| try vec_hits.append(arena, .{ .node_id = vh.node_id, .distance = vh.distance });
                    }
                }
            }
        }

        if (!ran_scoped and (db.hasPersistedVectorIndex() or db.hnsw_index != null)) {
            if (db.vectorConfig()) |vcfg| {
                if (resolveVecForDims(arena, query_text, options, vcfg.dimensions, &cached_local_vec, &tried_local_vec)) |qvec| {
                    if (allowed_set) |as| {
                        if (as.ids.len > 0) {
                            if (as.ids.len <= 512 and !has_pending_writes and db.hnsw_index != null) {
                                if (db.hnsw_index.?.searchExactBounded(qvec, vec_pool_limit, as.ids, null) catch null) |vres| {
                                    defer db.hnsw_index.?.freeResults(vres);
                                    for (vres) |vh| try vec_hits.append(arena, .{ .node_id = vh.node_id, .distance = vh.distance });
                                }
                            } else if (db.vectorSearchAmongBoundedInTxn(txn, qvec, vec_pool_limit, vec_ef, as.ids, as.asFilter(), null) catch null) |vres| {
                                defer db.freeVectorSearchResults(vres);
                                for (vres) |vh| try vec_hits.append(arena, .{ .node_id = vh.node_id, .distance = vh.distance });
                            }
                        }
                    } else if (options.label != null and !has_pending_writes) {
                        // Fast path: probe unfiltered HNSW at `vec_pool_limit + 8` (staying inside standard `ef_search = 64`!)
                        // and check `label_index.hasLabel` lazily, widening only if the label is sparse.
                        if (db.symbol_table.lookup(options.label.?) catch null) |lbl_id| {
                            const probe_k: u32 = vec_pool_limit +| 8;
                            var raw_len: usize = 0;
                            if (db.vectorSearchWhereExhaustiveInTxn(txn, qvec, probe_k, null, null, null) catch null) |vres| {
                                defer db.freeVectorSearchResults(vres);
                                raw_len = vres.len;
                                for (vres) |vh| {
                                    if (db.label_index.hasLabel(lbl_id, vh.node_id)) {
                                        try vec_hits.append(arena, .{ .node_id = vh.node_id, .distance = vh.distance });
                                        if (vec_hits.items.len >= vec_pool_limit) break;
                                    }
                                }
                            }
                            if (vec_hits.items.len < options.limit and raw_len >= probe_k) {
                                vec_hits.clearRetainingCapacity();
                                if (try buildLabelPropertyFilter(arena, db, txn, options.label, null, .{})) |gls| {
                                    if (gls.ids.len > 0) {
                                        if (db.vectorSearchAmongBoundedInTxn(txn, qvec, vec_pool_limit, vec_ef, gls.ids, gls.asFilter(), null) catch null) |vres2| {
                                            defer db.freeVectorSearchResults(vres2);
                                            for (vres2) |vh| try vec_hits.append(arena, .{ .node_id = vh.node_id, .distance = vh.distance });
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        const global_label_set = if (options.label != null)
                            try buildLabelPropertyFilter(arena, db, txn, options.label, null, .{})
                        else
                            null;
                        if (global_label_set == null or global_label_set.?.ids.len > 0) {
                            const maybe_res = if (global_label_set) |gls|
                                (db.vectorSearchAmongBoundedInTxn(txn, qvec, vec_pool_limit, vec_ef, gls.ids, gls.asFilter(), null) catch null)
                            else
                                (db.vectorSearchWhereExhaustiveInTxn(txn, qvec, vec_pool_limit, vec_ef, null, null) catch null);
                            if (maybe_res) |vres| {
                                defer db.freeVectorSearchResults(vres);
                                for (vres) |vh| try vec_hits.append(arena, .{ .node_id = vh.node_id, .distance = vh.distance });
                            }
                        }
                    }
                }
            }
        }
    }

    // 4b. Levenshtein typo fallback ONLY when neither exact/quorum lexical nor vector search found hits.
    if (options.enable_lexical and options.fuzzy_fallback and lex_hits.len == 0 and vec_hits.items.len == 0 and resolved_fields.items.len > 0 and query_text.len > 0) {
        var fuzzy_map: std.AutoHashMapUnmanaged(NodeId, LexicalCandidate) = .empty;
        for (resolved_fields.items) |f| {
            if (db.ftsSearchIndexFuzzyWhereInTxn(txn, .node, f.label, f.property, query_text, pool_limit, 2, 4, active_filter)) |fhits| {
                defer db.freeFtsSearchResults(fhits);
                for (fhits) |h| {
                    const gop = try fuzzy_map.getOrPut(arena, h.doc_id);
                    const weighted = h.score * f.weight * 0.55;
                    if (!gop.found_existing) {
                        gop.value_ptr.* = .{ .node_id = h.doc_id, .score = weighted, .matched_terms = 1 };
                    } else {
                        gop.value_ptr.score += weighted;
                    }
                }
            } else |_| {}
        }
        if (fuzzy_map.count() > 0) {
            var f_out = try arena.alloc(LexicalCandidate, fuzzy_map.count());
            var fi: usize = 0;
            var fit = fuzzy_map.valueIterator();
            while (fit.next()) |v| : (fi += 1) f_out[fi] = v.*;
            std.mem.sort(LexicalCandidate, f_out, {}, struct {
                fn desc(_: void, a: LexicalCandidate, b: LexicalCandidate) bool {
                    if (a.score != b.score) return a.score > b.score;
                    return a.node_id < b.node_id;
                }
            }.desc);
            lex_hits = if (f_out.len > pool_limit) f_out[0..pool_limit] else f_out;
        }
    }

    // 5. Fuse Lexical & Vector Candidates (Reciprocal Rank Fusion when hybrid, raw score when single-leg).
    const FusedCandidate = struct {
        node_id: NodeId,
        score: f64,
        lexical_score: f32,
        vector_distance: f32,
        matched_terms: u32,
        in_degree: u32 = 0,
        parent_id: ?NodeId = null,
    };

    var fused_map: std.AutoHashMapUnmanaged(NodeId, usize) = .empty;
    var fused_list: std.ArrayListUnmanaged(FusedCandidate) = .empty;

    const has_lex = lex_hits.len > 0;
    const has_vec = vec_hits.items.len > 0;
    const rrf_k = @max(1.0, options.rrf_k);
    const rrf_scale: f64 = 1.0 / (rrf_k + 1.0);
    const cal_w: f64 = std.math.clamp(options.score_calibration_weight, 0.0, 1.0);
    const max_lex_score: f32 = if (has_lex and lex_hits[0].score > 0.0) lex_hits[0].score else 1.0;

    const active_metric: hnsw_mod.DistanceMetric = if (active_scoped_vec) |sv|
        sv.hnsw_index.config.metric
    else if (db.hnsw_index) |*h|
        h.config.metric
    else
        .cosine;

    for (lex_hits, 0..) |lh, rank| {
        const score_val: f64 = if (has_vec) blk: {
            const rrf_rank = 1.0 / (rrf_k + @as(f64, @floatFromInt(rank + 1)));
            if (cal_w <= 0.0) {
                break :blk options.lexical_weight * rrf_rank +
                    1e-4 * (@as(f64, lh.score) / @as(f64, max_lex_score));
            }
            const bm25_sat = @as(f64, lh.score) / (@as(f64, lh.score) + 6.0);
            var lex_cal = bm25_sat * (0.20 + 0.80 * @as(f64, lh.lex_quality));
            if (lh.present_idf_ratio >= 0.95 and lh.matched_idf >= 6.0 and lh.score >= 14.0) {
                lex_cal *= 1.45;
            }
            const gate_lex = 1.0 - cal_w * (1.0 - std.math.clamp(@as(f64, lh.lex_quality) / 0.50, 0.15, 1.0));
            break :blk options.lexical_weight * ((1.0 - cal_w) * gate_lex * rrf_rank + cal_w * rrf_scale * lex_cal) +
                1e-5 * (@as(f64, lh.score) / @as(f64, max_lex_score));
        } else @as(f64, lh.score);

        try fused_map.put(arena, lh.node_id, fused_list.items.len);
        try fused_list.append(arena, .{
            .node_id = lh.node_id,
            .score = score_val,
            .lexical_score = lh.score,
            .vector_distance = -1.0,
            .matched_terms = lh.matched_terms,
        });
    }

    for (vec_hits.items, 0..) |vh, rank| {
        const vec_score: f64 = if (has_lex) blk: {
            const rrf_rank = 1.0 / (rrf_k + @as(f64, @floatFromInt(rank + 1)));
            if (cal_w <= 0.0) break :blk options.vector_weight * rrf_rank;

            const vec_sim: f64 = switch (active_metric) {
                .cosine => sblk: {
                    const s = std.math.clamp(1.0 - @as(f64, vh.distance), 0.0, 1.0);
                    break :sblk s * s;
                },
                .euclidean => 1.0 / (1.0 + @max(0.0, @as(f64, vh.distance))),
                .inner_product => 1.0 / (1.0 + @exp(std.math.clamp(@as(f64, vh.distance), -20.0, 20.0))),
            };
            const gate_vec = 1.0 - cal_w * (1.0 - std.math.clamp(vec_sim / 0.40, 0.15, 1.0));
            break :blk options.vector_weight * ((1.0 - cal_w) * gate_vec * rrf_rank + cal_w * rrf_scale * vec_sim);
        } else 1.0 / (1.0 + @max(0.0, @as(f64, vh.distance)));

        if (fused_map.get(vh.node_id)) |existing_idx| {
            const item = &fused_list.items[existing_idx];
            item.score += vec_score;
            if (item.vector_distance < 0.0 or vh.distance < item.vector_distance) {
                item.vector_distance = vh.distance;
            }
        } else {
            try fused_map.put(arena, vh.node_id, fused_list.items.len);
            try fused_list.append(arena, .{
                .node_id = vh.node_id,
                .score = vec_score,
                .lexical_score = 0.0,
                .vector_distance = vh.distance,
                .matched_terms = 0,
            });
        }
    }

    if (fused_list.items.len == 0) {
        return .{
            .allocator = allocator,
            .hits = try allocator.alloc(SearchHit, 0),
        };
    }

    std.mem.sort(FusedCandidate, fused_list.items, {}, struct {
        fn desc(_: void, a: FusedCandidate, b: FusedCandidate) bool {
            if (a.score != b.score) return a.score > b.score;
            return a.node_id < b.node_id;
        }
    }.desc);

    // Cap working finalist pool before second-stage rerank / graph authority / MMR.
    const finalist_cap = @min(fused_list.items.len, @as(usize, @max(options.limit *| 6, 64)));
    var finalists = fused_list.items[0..finalist_cap];

    // 6. Optional local GGUF Cross-Encoder reranking over top finalists.
    if ((options.use_local_rerank or options.rerank_model != null) and query_text.len > 0 and finalists.len > 1) {
        const rerank_cap = @min(finalists.len, @as(usize, @max(options.limit *| 3, 24)));
        const doc_texts = try arena.alloc([]const u8, rerank_cap);
        const has_doc = try arena.alloc(bool, rerank_cap);
        var any_text = false;
        for (0..rerank_cap) |idx| {
            if (context_mod.extractNodeRerankTextInTxn(arena, db, txn, finalists[idx].node_id, options.rerank_property)) |txt| {
                doc_texts[idx] = txt;
                has_doc[idx] = true;
                any_text = true;
            } else {
                doc_texts[idx] = "";
                has_doc[idx] = false;
            }
        }
        if (any_text) {
            const ce_scores = try arena.alloc(f32, rerank_cap);
            if (model_registry_mod.rerankBatchGlobal(arena, query_text, doc_texts, ce_scores, options.rerank_model)) |_| {
                for (0..rerank_cap) |idx| {
                    if (has_doc[idx]) {
                        finalists[idx].score *= (0.15 + 1.85 * @as(f64, ce_scores[idx]));
                    }
                }
                std.mem.sort(FusedCandidate, finalists, {}, struct {
                    fn desc(_: void, a: FusedCandidate, b: FusedCandidate) bool {
                        if (a.score != b.score) return a.score > b.score;
                        return a.node_id < b.node_id;
                    }
                }.desc);
            } else |_| {}
        }
    }

    // 7. Graph Structural Authority (`1 + authority_weight * ln(1 + in_degree)`).
    if (options.authority_weight > 0.0) {
        const auth_sym: ?symbols_mod.SymbolId = if (options.authority_edge_type) |et|
            (db.symbol_table.lookup(et) catch null)
        else
            null;

        const missing_explicit_type = options.authority_edge_type != null and auth_sym == null;
        if (!missing_explicit_type) {
            for (finalists) |*cand| {
                const in_deg = countBoundedIncoming(db, cand.node_id, auth_sym, 256);
                cand.in_degree = in_deg;
                if (in_deg > 0) {
                    cand.score *= (1.0 + @as(f64, options.authority_weight) * @log(1.0 + @as(f64, @floatFromInt(in_deg))));
                }
            }
            std.mem.sort(FusedCandidate, finalists, {}, struct {
                fn desc(_: void, a: FusedCandidate, b: FusedCandidate) bool {
                    if (a.score != b.score) return a.score > b.score;
                    return a.node_id < b.node_id;
                }
            }.desc);
        }
    }

    // 8. Diversity Selection: Parent Deduplication (`max_per_parent`) + Vector Cosine MMR (`mmr_lambda < 1.0`).
    const need_parent = options.max_per_parent > 0 or options.parent_edge_type != null;
    if (need_parent) {
        for (finalists) |*cand| {
            cand.parent_id = resolveParentNode(db, cand.node_id, options.parent_edge_type, options.parent_incoming);
        }
    }

    var selected: std.ArrayListUnmanaged(FusedCandidate) = .empty;
    var parent_counts: std.AutoHashMapUnmanaged(NodeId, u32) = .empty;
    const target_k: usize = @min(finalists.len, @as(usize, options.limit));

    if (options.mmr_lambda < 1.0 and finalists.len > 1) {
        const lambda: f64 = std.math.clamp(@as(f64, options.mmr_lambda), 0.0, 1.0);
        const mmr_pool_len = @min(finalists.len, @max(target_k * 4, 32));
        const mmr_pool = finalists[0..mmr_pool_len];

        // Load normalized vectors for MMR cosine similarity penalty.
        const pool_vecs = try arena.alloc(?[]f32, mmr_pool.len);
        for (mmr_pool, 0..) |cand, idx| {
            var maybe_v: ?[]f32 = null;
            if (active_scoped_vec) |sv| {
                if (sv.vector_storage.borrowSq8ById(cand.node_id)) |bsq| {
                    defer bsq.release();
                    if (arena.alloc(f32, sv.definition.dimensions)) |vbuf| {
                        bsq.dequantize(vbuf);
                        maybe_v = vbuf;
                    } else |_| {}
                } else |_| {}
            } else {
                if (!has_pending_writes) {
                    if (db.vector_storage) |*vs| {
                        if (vs.borrowSq8ById(cand.node_id)) |bsq| {
                            defer bsq.release();
                            if (arena.alloc(f32, vs.dimensions)) |vbuf| {
                                bsq.dequantize(vbuf);
                                maybe_v = vbuf;
                            } else |_| {}
                        } else |_| {}
                    }
                }
                if (maybe_v == null) {
                    if (db.getNodeVectorInTxn(txn, cand.node_id) catch null) |gv| {
                        defer db.allocator.free(gv);
                        maybe_v = arena.dupe(f32, gv) catch null;
                    }
                }
            }
            if (maybe_v) |v| simd_distance.normalize(v);
            pool_vecs[idx] = maybe_v;
        }

        const picked = try arena.alloc(bool, mmr_pool.len);
        @memset(picked, false);
        const top_rel = if (mmr_pool[0].score > 0.0) mmr_pool[0].score else 1.0;

        while (selected.items.len < target_k) {
            var best_idx: ?usize = null;
            var best_mmr: f64 = -std.math.inf(f64);

            for (mmr_pool, 0..) |cand, idx| {
                if (picked[idx]) continue;
                if (options.max_per_parent > 0) {
                    if (cand.parent_id) |pid| {
                        if ((parent_counts.get(pid) orelse 0) >= options.max_per_parent) continue;
                    }
                }

                const norm_rel = cand.score / top_rel;
                var max_sim: f64 = 0.0;
                if (pool_vecs[idx]) |v_cand| {
                    for (mmr_pool, 0..) |_, s_idx| {
                        if (!picked[s_idx]) continue;
                        if (pool_vecs[s_idx]) |v_sel| {
                            if (v_cand.len == v_sel.len) {
                                const sim = @as(f64, simd_distance.dotProduct(v_cand, v_sel));
                                if (sim > max_sim) max_sim = sim;
                            }
                        }
                    }
                }

                const mmr_val = lambda * norm_rel - (1.0 - lambda) * max_sim;
                if (mmr_val > best_mmr) {
                    best_mmr = mmr_val;
                    best_idx = idx;
                }
            }

            const chosen = best_idx orelse break;
            picked[chosen] = true;
            var item = mmr_pool[chosen];
            item.score = best_mmr * top_rel;
            if (options.max_per_parent > 0) {
                if (item.parent_id) |pid| {
                    const gop = try parent_counts.getOrPut(arena, pid);
                    gop.value_ptr.* = if (gop.found_existing) gop.value_ptr.* + 1 else 1;
                }
            }
            try selected.append(arena, item);
        }
    } else {
        for (finalists) |cand| {
            if (selected.items.len >= target_k) break;
            if (options.max_per_parent > 0) {
                if (cand.parent_id) |pid| {
                    const cur = parent_counts.get(pid) orelse 0;
                    if (cur >= options.max_per_parent) continue;
                    try parent_counts.put(arena, pid, cur + 1);
                }
            }
            try selected.append(arena, cand);
        }
    }

    // 9. Materialize final `SearchHit` array + optional lazy highlight snippets on winners ONLY.
    const hits = try allocator.alloc(SearchHit, selected.items.len);
    var built: usize = 0;
    errdefer {
        for (hits[0..built]) |h| {
            if (h.snippet.len > 0) allocator.free(h.snippet);
        }
        allocator.free(hits);
    }

    var hl_parsed_opt: ?lattice.fts.query.Query = null;
    var hl_tok_cfg: lattice.fts.tokenizer.TokenizerConfig = .{};
    if (options.highlight_property != null and query_text.len > 0 and resolved_fields.items.len > 0) {
        var idx = db.ftsIndexFor(resolved_fields.items[0].definition);
        hl_tok_cfg = idx.analysis() catch .{};
        hl_parsed_opt = idx.parseQuery(arena, query_text) catch null;
    }

    for (selected.items, 0..) |item, out_i| {
        var snippet_owned: []u8 = &.{};
        if (options.highlight_property) |hprop| {
            if (readNodeTextOwned(arena, db, txn, item.node_id, hprop)) |raw_txt| {
                if (hl_parsed_opt) |hl_q| {
                    if (highlight_mod.highlightQuery(arena, raw_txt, hl_q, hl_tok_cfg, .{
                        .context_chars = 72,
                        .max_snippets = 2,
                    })) |hl_res| {
                        if (hl_res.snippets.len > 0) {
                            var sbuf: std.ArrayListUnmanaged(u8) = .empty;
                            for (hl_res.snippets, 0..) |sn, si| {
                                if (si > 0) sbuf.appendSlice(allocator, " ... ") catch {};
                                sbuf.appendSlice(allocator, sn.text) catch {};
                            }
                            snippet_owned = sbuf.toOwnedSlice(allocator) catch &.{};
                        }
                    } else |_| {}
                }
                if (snippet_owned.len == 0 and raw_txt.len > 0) {
                    const preview_len = @min(raw_txt.len, 140);
                    snippet_owned = allocator.dupe(u8, raw_txt[0..preview_len]) catch &.{};
                }
            }
        }

        hits[out_i] = .{
            .node_id = item.node_id,
            .score = item.score,
            .lexical_score = item.lexical_score,
            .vector_distance = item.vector_distance,
            .matched_terms = item.matched_terms,
            .in_degree = item.in_degree,
            .parent_id = item.parent_id,
            .snippet = snippet_owned,
        };
        built += 1;
    }

    return .{
        .allocator = allocator,
        .hits = hits,
    };
}
