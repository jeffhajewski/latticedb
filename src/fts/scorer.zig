//! BM25 Scoring for Full-Text Search.
//!
//! Implements the Okapi BM25 ranking function with configurable parameters.
//! Also provides document length storage for normalization.

const std = @import("std");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;

const btree = lattice.storage.btree;
const BTree = btree.BTree;
const ScopedTree = @import("scoped_tree.zig").ScopedTree;
const BTreeError = btree.BTreeError;
const NodeId = lattice.core.types.NodeId;
const IdKeyOrder = lattice.core.id_key.IdKeyOrder;

const posting = @import("posting.zig");
const DocId = posting.DocId;
const fuzzy = @import("fuzzy.zig");

/// Scorer errors
pub const ScorerError = error{
    /// Document not found
    NotFound,
    /// I/O error
    IoError,
    /// Out of memory
    OutOfMemory,
    /// B+Tree error
    BTreeError,
};

/// BM25 configuration parameters
pub const Bm25Config = struct {
    /// Term frequency saturation parameter (typical: 1.2-2.0)
    k1: f32 = 1.2,
    /// Length normalization parameter (0 = no normalization, 1 = full normalization)
    b: f32 = 0.75,
};

/// Document statistics for scoring
pub const DocStats = struct {
    /// Total number of documents indexed
    total_docs: u64,
    /// Total tokens across all documents
    total_tokens: u64,
    /// Average document length
    avg_doc_length: f32,

    /// Update average after document changes
    pub fn recalculate(self: *DocStats) void {
        if (self.total_docs > 0) {
            self.avg_doc_length = @as(f32, @floatFromInt(self.total_tokens)) /
                @as(f32, @floatFromInt(self.total_docs));
        } else {
            self.avg_doc_length = 0;
        }
    }
};

/// Document length entry (serialized in B+Tree)
const DocLengthEntry = extern struct {
    length: u32,

    comptime {
        std.debug.assert(@sizeOf(DocLengthEntry) == 4);
    }

    pub fn serialize(self: *const DocLengthEntry, buf: *[@sizeOf(DocLengthEntry)]u8) void {
        @memcpy(buf, std.mem.asBytes(self));
    }

    pub fn deserialize(buf: []const u8) DocLengthEntry {
        return std.mem.bytesAsValue(DocLengthEntry, buf[0..@sizeOf(DocLengthEntry)]).*;
    }
};

/// Document length storage (DocId -> length)
pub const DocLengthStore = struct {
    allocator: Allocator,
    tree: ScopedTree,
    /// How document keys encode document ids; the file decides it.
    id_keys: IdKeyOrder,
    stats: DocStats,

    const Self = @This();

    /// Key the corpus statistics are stored under.
    ///
    /// Document keys are always eight bytes, so a shorter key cannot collide
    /// with one however many documents are indexed.
    pub const STATS_KEY = [_]u8{ 0x00, 's', 't', 'a', 't', 's' };

    /// Statistics as they sit in the tree.
    const StatsEntry = extern struct {
        total_docs: u64,
        total_tokens: u64,
    };

    /// Initialize document length store with a B+Tree.
    ///
    /// Statistics are read back from the tree, because BM25 needs the size and
    /// average length of the whole corpus and neither can be inferred from the
    /// document being scored. Starting them at zero, as this used to, meant every
    /// score after a reopen was computed against an empty corpus: the inverse
    /// document frequency had no document count to work from and the length
    /// normalisation had no average to compare against.
    pub fn init(allocator: Allocator, tree: ScopedTree, id_keys: IdKeyOrder) Self {
        var self = Self{
            .allocator = allocator,
            .tree = tree,
            .id_keys = id_keys,
            .stats = DocStats{
                .total_docs = 0,
                .total_tokens = 0,
                .avg_doc_length = 0,
            },
        };
        self.loadStats();
        return self;
    }

    fn loadStats(self: *Self) void {
        const result = self.tree.get(&STATS_KEY) catch return;
        const value = result orelse return;
        defer self.tree.freeValue(value);
        if (value.len < @sizeOf(StatsEntry)) return;

        const entry = std.mem.bytesAsValue(StatsEntry, value[0..@sizeOf(StatsEntry)]).*;
        self.stats.total_docs = entry.total_docs;
        self.stats.total_tokens = entry.total_tokens;
        self.stats.recalculate();
    }

    /// Write the statistics back so the next reader sees them.
    ///
    /// Called on every change to a document. That is one extra tree write per
    /// indexed document, alongside the several that indexing already performs,
    /// and it buys scores that mean the same thing after a restart.
    ///
    /// A failure is returned rather than dropped: after the delete, a failed
    /// insert leaves no stats at all, and every later open would score
    /// against an empty corpus while the caller believed the write succeeded.
    fn persistStats(self: *Self) ScorerError!void {
        const entry = StatsEntry{
            .total_docs = self.stats.total_docs,
            .total_tokens = self.stats.total_tokens,
        };
        const bytes = std.mem.asBytes(&entry);

        self.tree.delete(&STATS_KEY) catch |err| {
            if (err != BTreeError.KeyNotFound) return mapBTreeError(err);
        };
        self.tree.insert(&STATS_KEY, bytes) catch |err| return mapBTreeError(err);
    }

    /// Whether any document has a length stored here.
    ///
    /// The stats are the cheap answer but not a sure one: an index written
    /// before they were stored (0.14 and earlier) has documents and no stats
    /// until its next write. Scoped indexes reach their first document after
    /// at most the stats and analysis keys; the unscoped view walks past every
    /// scoped index's keys, so callers ask only when the stats say empty.
    pub fn hasDocuments(self: *Self) ScorerError!bool {
        if (self.stats.total_docs != 0) return true;
        var iter: ScopedTree.Iterator = undefined;
        self.tree.iterateAll(&iter) catch |err| return mapBTreeError(err);
        defer iter.deinit();
        while (iter.next() catch |err| return mapBTreeError(err)) |entry| {
            const key = self.tree.callerKey(entry.key) orelse continue;
            if (key.len == 8) return true;
        }
        return false;
    }

    /// Key the index's analyzer settings are stored under (see
    /// `FtsIndex.analysis`). Six bytes, like the stats key, so it cannot
    /// collide with a document key; 0.16.0 never looks it up.
    pub const ANALYSIS_KEY = [_]u8{ 0x00, 'a', 'n', 'l', 'y', 'z' };
    pub const ANALYSIS_LEN = 4;

    /// The analyzer settings recorded for this index, or null if none were.
    pub fn getAnalysis(self: *Self) ScorerError!?[ANALYSIS_LEN]u8 {
        const value = (self.tree.get(&ANALYSIS_KEY) catch |err| return mapBTreeError(err)) orelse return null;
        defer self.tree.freeValue(value);
        if (value.len < ANALYSIS_LEN) return null;
        return value[0..ANALYSIS_LEN].*;
    }

    /// Record the analyzer settings this index's terms are written with.
    pub fn putAnalysis(self: *Self, value: [ANALYSIS_LEN]u8) ScorerError!void {
        self.tree.delete(&ANALYSIS_KEY) catch |err| {
            if (err != BTreeError.KeyNotFound) return mapBTreeError(err);
        };
        self.tree.insert(&ANALYSIS_KEY, &value) catch |err| return mapBTreeError(err);
    }

    /// Set document length (updates stats)
    pub fn setLength(self: *Self, doc_id: DocId, length: u32) ScorerError!void {
        const key_buf = self.id_keys.encode(doc_id);

        // Check if document already exists and get old length
        var old_length: ?u32 = null;
        const existing = self.tree.get(&key_buf) catch |err| {
            return mapBTreeError(err);
        };
        if (existing) |old_value| {
            defer self.tree.freeValue(old_value);
            const old_entry = DocLengthEntry.deserialize(old_value);
            old_length = old_entry.length;
        }

        var value_buf: [@sizeOf(DocLengthEntry)]u8 = undefined;
        const entry = DocLengthEntry{ .length = length };
        entry.serialize(&value_buf);

        // If key exists, delete it first (BTree doesn't support upsert)
        if (old_length != null) {
            self.tree.delete(&key_buf) catch |err| {
                if (err != BTreeError.KeyNotFound) {
                    return mapBTreeError(err);
                }
            };
        }

        self.tree.insert(&key_buf, &value_buf) catch |err| {
            return mapBTreeError(err);
        };

        // Update stats
        if (old_length) |old_len| {
            // Updating existing document
            self.stats.total_tokens -= old_len;
            self.stats.total_tokens += length;
        } else {
            // New document
            self.stats.total_docs += 1;
            self.stats.total_tokens += length;
        }

        self.stats.recalculate();
        try self.persistStats();
    }

    /// Get document length
    pub fn getLength(self: *Self, doc_id: DocId) ScorerError!u32 {
        const key_buf = self.id_keys.encode(doc_id);

        const result = self.tree.get(&key_buf) catch |err| {
            return mapBTreeError(err);
        };

        if (result) |value| {
            defer self.tree.freeValue(value);
            const entry = DocLengthEntry.deserialize(value);
            return entry.length;
        }

        return ScorerError.NotFound;
    }

    /// Look up the lengths of many documents at once.
    ///
    /// `out[i]` receives the length of `doc_ids[i]`, or null when the document
    /// has none. The lookups run in key order through one tree cursor (see
    /// `ScopedTree.SortedLookup`), so scoring a long posting list costs roughly
    /// one leaf visit per leaf of lengths it touches and no allocation per
    /// document, where `getLength` costs a root-to-leaf descent and a copy of
    /// the value each time. `order` is scratch of the same length.
    pub fn getLengths(self: *Self, doc_ids: []const DocId, out: []?u32, order: []u32) ScorerError!void {
        std.debug.assert(doc_ids.len == out.len and doc_ids.len == order.len);
        for (order, 0..) |*o, i| o.* = @intCast(i);
        // In the order of their keys, which is id order only when the
        // file's id keys are big-endian.
        const Context = struct {
            ids: []const DocId,
            id_keys: IdKeyOrder,
            fn lessThan(ctx: @This(), a: u32, b: u32) bool {
                return ctx.id_keys.keyLessThan(ctx.ids[a], ctx.ids[b]);
            }
        };
        std.mem.sort(u32, order, Context{ .ids = doc_ids, .id_keys = self.id_keys }, Context.lessThan);

        var lookup: ScopedTree.SortedLookup = undefined;
        lookup.init(self.tree) catch |err| return mapBTreeError(err);
        defer lookup.deinit();

        for (order) |i| {
            const key_buf = self.id_keys.encode(doc_ids[i]);
            const value = lookup.get(&key_buf) catch |err| return mapBTreeError(err);
            out[i] = if (value) |v| blk: {
                if (v.len < @sizeOf(DocLengthEntry)) break :blk null;
                break :blk DocLengthEntry.deserialize(v).length;
            } else null;
        }
    }

    /// Remove document and update stats
    pub fn removeDoc(self: *Self, doc_id: DocId) ScorerError!void {
        const key_buf = self.id_keys.encode(doc_id);

        // Get current length before removing
        const result = self.tree.get(&key_buf) catch |err| {
            return mapBTreeError(err);
        };

        if (result) |value| {
            defer self.tree.freeValue(value);
            const entry = DocLengthEntry.deserialize(value);

            self.tree.delete(&key_buf) catch |err| {
                return mapBTreeError(err);
            };

            // Update stats
            self.stats.total_docs -= 1;
            self.stats.total_tokens -= entry.length;
            self.stats.recalculate();
            try self.persistStats();
        }
    }

    /// Check if a document exists
    pub fn contains(self: *Self, doc_id: DocId) bool {
        const key_buf = self.id_keys.encode(doc_id);

        return self.tree.contains(&key_buf) catch false;
    }

    /// Get document statistics
    pub fn getStats(self: *Self) DocStats {
        return self.stats;
    }
};

/// Precomputed per-term BM25 parameters so scoring an entire posting list
/// computes `@log(...)` once per query term rather than once per posting, and
/// provides an exact mathematical upper bound for WAND-style `TopK` pruning.
pub const PreparedTermScorer = struct {
    idf: f32,
    avgdl: f32,
    k1: f32,
    k1_plus_one: f32,
    b: f32,
    one_minus_b: f32,
    active: bool,

    pub inline fn score(self: PreparedTermScorer, term_freq: u32, doc_length: u32) f32 {
        if (!self.active) return 0;
        const tf = @as(f32, @floatFromInt(term_freq));
        const dl = @as(f32, @floatFromInt(doc_length));
        const length_norm = self.one_minus_b + self.b * (dl / self.avgdl);
        const tf_norm = (tf * self.k1_plus_one) / (tf + self.k1 * length_norm);
        return self.idf * tf_norm;
    }

    pub inline fn canPruneUpperBound(self: PreparedTermScorer) bool {
        return self.active and self.idf > 0 and self.k1 >= 0 and self.b >= 0;
    }

    /// Strict mathematical upper bound on `score(term_freq, doc_length)` across
    /// all valid indexed documents (`doc_length >= term_freq >= 1`) when
    /// `canPruneUpperBound()` holds.
    pub inline fn maxScore(self: PreparedTermScorer, term_freq: u32) f32 {
        return self.score(term_freq, @max(term_freq, 1));
    }
};

/// BM25 scorer
///
/// Holds no reference to the document store. It used to keep a pointer, and the
/// only caller handed it the address of a local that died when the constructor
/// returned, so every score was computed by reading freed stack memory. Taking
/// the statistics as an argument removes the possibility rather than fixing the
/// one instance of it.
pub const Bm25Scorer = struct {
    config: Bm25Config,

    const Self = @This();

    /// Initialize BM25 scorer
    pub fn init(config: Bm25Config) Self {
        return Self{ .config = config };
    }

    /// Precompute per-term IDF and length-normalization constants once for a posting list.
    pub fn prepareTerm(self: *const Self, stats: DocStats, doc_freq: u32) PreparedTermScorer {
        if (stats.total_docs == 0 or doc_freq == 0) {
            return .{
                .idf = 0,
                .avgdl = 1.0,
                .k1 = self.config.k1,
                .k1_plus_one = self.config.k1 + 1.0,
                .b = self.config.b,
                .one_minus_b = 1.0 - self.config.b,
                .active = false,
            };
        }
        const n = @as(f32, @floatFromInt(stats.total_docs));
        const df = @as(f32, @floatFromInt(doc_freq));
        const idf = @log((n - df + 0.5) / (df + 0.5) + 1.0);
        const avgdl = if (stats.avg_doc_length > 0) stats.avg_doc_length else 1.0;
        return .{
            .idf = idf,
            .avgdl = avgdl,
            .k1 = self.config.k1,
            .k1_plus_one = self.config.k1 + 1.0,
            .b = self.config.b,
            .one_minus_b = 1.0 - self.config.b,
            .active = true,
        };
    }

    /// Calculate BM25 score for a single term in a document
    pub fn scoreTerm(
        self: *Self,
        stats: DocStats,
        term_freq: u32,
        doc_freq: u32,
        doc_length: u32,
    ) f32 {
        return self.prepareTerm(stats, doc_freq).score(term_freq, doc_length);
    }

    /// Calculate BM25 score with fuzzy distance penalty: the term's score
    /// times `fuzzy.distancePenalty`, positive for every match within
    /// `max_distance` and larger the closer the match.
    pub fn scoreTermFuzzy(
        self: *Self,
        stats: DocStats,
        term_freq: u32,
        doc_freq: u32,
        doc_length: u32,
        edit_distance: u32,
        max_distance: u32,
    ) f32 {
        const base_score = self.scoreTerm(stats, term_freq, doc_freq, doc_length);
        return base_score * fuzzy.distancePenalty(edit_distance, max_distance);
    }

    /// Calculate BM25 score for a document with multiple terms
    pub fn scoreDocument(
        self: *Self,
        doc_lengths: *DocLengthStore,
        doc_id: DocId,
        term_scores: []const TermScore,
    ) ScorerError!f32 {
        const doc_length = try doc_lengths.getLength(doc_id);
        const stats = doc_lengths.stats;

        var total: f32 = 0.0;
        for (term_scores) |ts| {
            total += self.scoreTerm(stats, ts.term_freq, ts.doc_freq, doc_length);
        }
        return total;
    }
};

/// Term score input for multi-term scoring
pub const TermScore = struct {
    term_freq: u32,
    doc_freq: u32,
};

/// Scored document result
pub const ScoredDoc = struct {
    doc_id: DocId,
    score: f32,

    /// Compare for sorting (descending by score)
    pub fn lessThan(_: void, a: ScoredDoc, b: ScoredDoc) bool {
        return a.score > b.score; // Higher score first
    }
};

/// Map B+Tree errors to Scorer errors
fn mapBTreeError(err: BTreeError) ScorerError {
    return switch (err) {
        BTreeError.KeyNotFound => ScorerError.NotFound,
        BTreeError.OutOfMemory => ScorerError.OutOfMemory,
        else => ScorerError.BTreeError,
    };
}

// ============================================================================
// Tests
// ============================================================================

test "bm25 score calculation" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_scorer_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var doc_lengths = DocLengthStore.init(allocator, ScopedTree.unscoped(&tree), .big);

    // Add some documents
    try doc_lengths.setLength(1, 100); // Doc 1: 100 tokens
    try doc_lengths.setLength(2, 200); // Doc 2: 200 tokens
    try doc_lengths.setLength(3, 50); // Doc 3: 50 tokens

    // Verify stats
    try std.testing.expectEqual(@as(u64, 3), doc_lengths.stats.total_docs);
    try std.testing.expectEqual(@as(u64, 350), doc_lengths.stats.total_tokens);

    // Average should be ~116.67
    const avg = doc_lengths.stats.avg_doc_length;
    try std.testing.expect(avg > 116.0 and avg < 117.0);

    // Test scorer
    var scorer = Bm25Scorer.init(.{});

    // Score a term that appears in 1 of 3 docs (high IDF)
    const score1 = scorer.scoreTerm(doc_lengths.stats, 2, 1, 100);
    try std.testing.expect(score1 > 0);

    // Score a term that appears in all docs (low IDF)
    const score2 = scorer.scoreTerm(doc_lengths.stats, 2, 3, 100);
    try std.testing.expect(score2 > 0);

    // Rare term should have higher score
    try std.testing.expect(score1 > score2);
}

test "doc length store operations" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_doclength_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var store = DocLengthStore.init(allocator, ScopedTree.unscoped(&tree), .big);

    // Initially empty
    try std.testing.expectEqual(@as(u64, 0), store.stats.total_docs);
    try std.testing.expect(!store.contains(1));

    // Add document
    try store.setLength(1, 100);
    try std.testing.expectEqual(@as(u64, 1), store.stats.total_docs);
    try std.testing.expect(store.contains(1));
    try std.testing.expectEqual(@as(u32, 100), try store.getLength(1));

    // Update document length
    try store.setLength(1, 150);
    try std.testing.expectEqual(@as(u64, 1), store.stats.total_docs); // Still 1 doc
    try std.testing.expectEqual(@as(u64, 150), store.stats.total_tokens);
    try std.testing.expectEqual(@as(u32, 150), try store.getLength(1));

    // Remove document
    try store.removeDoc(1);
    try std.testing.expectEqual(@as(u64, 0), store.stats.total_docs);
    try std.testing.expect(!store.contains(1));
}

test "scored doc sorting" {
    var docs = [_]ScoredDoc{
        .{ .doc_id = 1, .score = 2.5 },
        .{ .doc_id = 2, .score = 5.0 },
        .{ .doc_id = 3, .score = 1.0 },
        .{ .doc_id = 4, .score = 3.5 },
    };

    std.mem.sort(ScoredDoc, &docs, {}, ScoredDoc.lessThan);

    // Should be sorted by score descending
    try std.testing.expectEqual(@as(DocId, 2), docs[0].doc_id); // 5.0
    try std.testing.expectEqual(@as(DocId, 4), docs[1].doc_id); // 3.5
    try std.testing.expectEqual(@as(DocId, 1), docs[2].doc_id); // 2.5
    try std.testing.expectEqual(@as(DocId, 3), docs[3].doc_id); // 1.0
}
