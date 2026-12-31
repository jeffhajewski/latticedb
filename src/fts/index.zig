//! Full-Text Search Index.
//!
//! Coordinates dictionary, posting lists, and scoring for FTS queries.
//! Provides high-level indexing and search operations.

const std = @import("std");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const StringHashMap = std.StringHashMap;
const ArrayListUnmanaged = std.ArrayListUnmanaged;

const btree = lattice.storage.btree;
const buffer_pool = lattice.storage.buffer_pool;
const BTree = btree.BTree;
const scoped_tree = @import("scoped_tree.zig");
const ScopedTree = scoped_tree.ScopedTree;
const BufferPool = buffer_pool.BufferPool;
const NodeId = lattice.core.types.NodeId;
const IdKeyOrder = lattice.core.id_key.IdKeyOrder;

const tokenizer_mod = @import("tokenizer.zig");
const stemmer_mod = @import("stemmer.zig");
const dictionary_mod = @import("dictionary.zig");
const posting_mod = @import("posting.zig");
const scorer_mod = @import("scorer.zig");
const fuzzy_mod = @import("fuzzy.zig");
const prefix_mod = @import("prefix.zig");
const stopwords_mod = @import("stopwords.zig");
const reverse_index_mod = @import("reverse_index.zig");
const query_mod = @import("query.zig");

const Tokenizer = tokenizer_mod.Tokenizer;
const TokenizerConfig = tokenizer_mod.TokenizerConfig;
const Dictionary = dictionary_mod.Dictionary;
const DictionaryEntry = dictionary_mod.DictionaryEntry;
const DictionaryRecord = dictionary_mod.DictionaryRecord;
const TokenId = dictionary_mod.TokenId;
const PostingStore = posting_mod.PostingStore;
const PostingEntry = posting_mod.PostingEntry;
const DocId = posting_mod.DocId;
pub const Filter = lattice.vector.hnsw.Filter;
const DocLengthStore = scorer_mod.DocLengthStore;
const Bm25Scorer = scorer_mod.Bm25Scorer;
const Bm25Config = scorer_mod.Bm25Config;
const ScoredDoc = scorer_mod.ScoredDoc;
const ReverseIndex = reverse_index_mod.ReverseIndex;

/// FTS Index configuration
pub const FtsConfig = struct {
    /// Tokenizer configuration
    tokenizer: TokenizerConfig = .{},
    /// BM25 scoring configuration
    bm25: Bm25Config = .{},
    /// Store term positions, which phrase queries need. Like the tokenizer
    /// settings, this is recorded in an index when its first document goes in
    /// and the record wins from then on (see `FtsIndex.positionsStored`).
    /// Positions cost about 1% more space and 4% more indexing time on short
    /// documents.
    store_positions: bool = true,
    /// Optional explicit override for storing short posting lists (`<= 128 B`)
    /// directly inside `fts_dict` B+Tree leaves. When `null` (default), enabled
    /// automatically for declared scoped indexes on modern ordered-id-key files
    /// (`scope != null and id_keys == .big`) and disabled on legacy little-endian
    /// or unscoped 0.14.x indexes so older formats stay backwards-compatible.
    inline_postings: ?bool = null,
};

/// Query mode for boolean search
pub const QueryMode = enum {
    /// All terms must match (default)
    @"and",
    /// Any term can match
    @"or",
};

/// Parsed query with terms and exclusions
pub const ParsedQuery = struct {
    /// Terms that must/should match (depending on mode)
    terms: [][]const u8,
    /// Terms that must NOT match (documents with these are excluded)
    excluded: [][]const u8,
    /// Phrase queries (terms that must appear adjacent)
    phrases: [][]const []const u8,
    /// How to combine terms
    mode: QueryMode,

    /// Number of allocated term strings
    term_count: usize,
    excluded_count: usize,
    phrase_count: usize,
};

/// FTS Index errors
pub const FtsError = error{
    /// Document not found
    NotFound,
    /// I/O error
    IoError,
    /// Out of memory
    OutOfMemory,
    /// Invalid query
    InvalidQuery,
    /// Tokenizer error
    TokenizerError,
    /// Dictionary error
    DictionaryError,
    /// Posting error
    PostingError,
    /// Scorer error
    ScorerError,
    /// B+Tree error
    BTreeError,
    /// The query has a quoted phrase and the index stores no positions to
    /// check it with. Re-declaring the index stores them.
    PhraseNeedsPositions,
};

/// FTS Index statistics
pub const FtsStats = struct {
    /// Total documents indexed
    total_docs: u64,
    /// Total tokens indexed
    total_tokens: u64,
    /// Unique tokens (vocabulary size)
    unique_tokens: u32,
    /// Average document length
    avg_doc_length: f32,
};

/// The best `limit` scored documents, kept in a bounded min-heap.
///
/// Equal scores rank in the order they were added, which is what a stable
/// descending sort followed by truncation gives, so results match the full sort
/// this replaces exactly.
const TopK = struct {
    items: []Item,
    len: usize = 0,
    limit: usize,
    next_seq: u64 = 0,

    const Item = struct { doc: ScoredDoc, seq: u64 };

    /// `expected` bounds the heap's size when fewer items than `limit` will come.
    fn init(allocator: Allocator, limit: u32, expected: usize) FtsError!TopK {
        const cap = @min(@as(usize, limit), expected);
        return .{
            .items = allocator.alloc(Item, cap) catch return FtsError.OutOfMemory,
            .limit = cap,
        };
    }

    fn deinit(self: *TopK, allocator: Allocator) void {
        allocator.free(self.items);
    }

    /// Whether `a` ranks below `b`: lower score, or equal score added later.
    fn worse(a: Item, b: Item) bool {
        if (a.doc.score != b.doc.score) return a.doc.score < b.doc.score;
        return a.seq > b.seq;
    }

    fn add(self: *TopK, doc: ScoredDoc) void {
        const item = Item{ .doc = doc, .seq = self.next_seq };
        self.next_seq += 1;
        if (self.limit == 0) return;
        if (self.len < self.limit) {
            // Sift up: the root is the worst item kept.
            var i = self.len;
            self.len += 1;
            while (i > 0) {
                const parent = (i - 1) / 2;
                if (!worse(item, self.items[parent])) break;
                self.items[i] = self.items[parent];
                i = parent;
            }
            self.items[i] = item;
            return;
        }
        if (!worse(self.items[0], item)) return;
        self.siftDown(item);
    }

    /// Whether a subsequent posting whose score is at most `upper_bound` could
    /// possibly enter the heap. Since `worse` breaks score ties in favor of
    /// earlier sequence numbers (`a.seq > b.seq`), any later item needs a
    /// strictly greater score (`upper_bound > self.items[0].doc.score`) once
    /// the heap is full.
    fn canBeatRoot(self: *const TopK, upper_bound: f32) bool {
        if (self.limit == 0) return false;
        if (self.len < self.limit) return true;
        return upper_bound > self.items[0].doc.score;
    }

    /// Replace the root with `item` and restore the heap.
    fn siftDown(self: *TopK, item: Item) void {
        var i: usize = 0;
        while (true) {
            const left = 2 * i + 1;
            if (left >= self.len) break;
            var child = left;
            if (left + 1 < self.len and worse(self.items[left + 1], self.items[left])) child = left + 1;
            if (!worse(self.items[child], item)) break;
            self.items[i] = self.items[child];
            i = child;
        }
        self.items[i] = item;
    }

    /// The kept documents, best first. Owned by the caller.
    fn finish(self: *TopK, allocator: Allocator) FtsError![]ScoredDoc {
        if (self.len == 0) return &[_]ScoredDoc{};
        const out = allocator.alloc(ScoredDoc, self.len) catch return FtsError.OutOfMemory;
        // Repeatedly take the worst off the heap into the back of `out`.
        var n = self.len;
        while (n > 0) {
            n -= 1;
            out[n] = self.items[0].doc;
            const last = self.items[self.len - 1];
            self.len -= 1;
            if (self.len > 0) self.siftDown(last);
        }
        return out;
    }
};

/// Full-Text Search Index
pub const FtsIndex = struct {
    allocator: Allocator,
    config: FtsConfig,

    // Component storage
    dictionary: Dictionary,
    posting_store: PostingStore,
    doc_lengths: DocLengthStore,
    scorer: Bm25Scorer,
    reverse_index: ?ReverseIndex,

    // B+Trees (references, not owned)
    dict_tree: *BTree,
    lengths_tree: *BTree,
    reverse_tree: ?*BTree,

    /// The tokenizer settings the stored terms were written with, once read;
    /// see `analysis`.
    analysis_cache: ?TokenizerConfig = null,
    /// Whether postings carry positions, once read; see `positionsStored`.
    positions_cache: ?bool = null,
    /// Whether new rare/medium terms store short posting lists inline inside
    /// `fts_dict` B+Tree leaves before spilling to 4 KB posting pages.
    allow_inline_postings: bool = false,

    const Self = @This();

    /// Initialize a new FTS index
    /// reverse_tree is optional - if provided, enables proper document deletion.
    /// `id_keys` is how the file writes document ids as keys in the lengths
    /// and reverse trees.
    pub fn init(
        allocator: Allocator,
        bp: *BufferPool,
        dict_tree: *BTree,
        lengths_tree: *BTree,
        reverse_tree: ?*BTree,
        config: FtsConfig,
        id_keys: IdKeyOrder,
    ) Self {
        return initScoped(allocator, bp, dict_tree, lengths_tree, reverse_tree, config, id_keys, null);
    }

    /// Initialize an index confined to one declared scope.
    ///
    /// The trees are shared by every declared index, so a scope keeps each one's
    /// terms and documents to itself. Passing null gives the unscoped index,
    /// which is the one built before declarations existed and which still holds
    /// whatever was handed to `indexDocument` directly.
    pub fn initScoped(
        allocator: Allocator,
        bp: *BufferPool,
        dict_tree: *BTree,
        lengths_tree: *BTree,
        reverse_tree: ?*BTree,
        config: FtsConfig,
        id_keys: IdKeyOrder,
        scope: ?[scoped_tree.PREFIX_SIZE]u8,
    ) Self {
        const dict_view = if (scope) |p| ScopedTree.scoped(dict_tree, p) else ScopedTree.unscoped(dict_tree);
        const lengths_view = if (scope) |p| ScopedTree.scoped(lengths_tree, p) else ScopedTree.unscoped(lengths_tree);

        return Self{
            .allocator = allocator,
            .config = config,
            .dictionary = Dictionary.init(allocator, dict_view),
            .posting_store = PostingStore.init(allocator, bp),
            .doc_lengths = DocLengthStore.init(allocator, lengths_view, id_keys),
            .scorer = Bm25Scorer.init(config.bm25),
            .reverse_index = if (reverse_tree) |rt| ReverseIndex.init(
                allocator,
                if (scope) |p| ScopedTree.scoped(rt, p) else ScopedTree.unscoped(rt),
                id_keys,
            ) else null,
            .dict_tree = dict_tree,
            .lengths_tree = lengths_tree,
            .reverse_tree = reverse_tree,
            .allow_inline_postings = config.inline_postings orelse (scope != null and id_keys == .big),
        };
    }

    // ========================================================================
    // Analysis
    // ========================================================================

    /// The tokenizer settings this index's terms are written and read with.
    ///
    /// They are recorded in the index when its first document goes in, from
    /// `config.tokenizer`, and from then on win over the config, so a word is
    /// always looked up as the term it was stored as even if the config
    /// changes between opens. An index 0.16.0 built has no record; its terms
    /// came from the ASCII-only tokenizer, so it keeps that tokenizer
    /// (`ascii_only`) and its stored terms stay findable. An empty index has
    /// nothing stored and uses the config as it is.
    pub fn analysis(self: *Self) FtsError!TokenizerConfig {
        if (self.analysis_cache) |cached| return cached;
        const recorded = self.doc_lengths.getAnalysis() catch return FtsError.ScorerError;
        const result = if (recorded) |r|
            decodeAnalysis(self.config.tokenizer, r)
        else if (!(self.doc_lengths.hasDocuments() catch return FtsError.ScorerError))
            freshAnalysis(self.config.tokenizer)
        else
            legacyAnalysis(self.config.tokenizer);
        self.analysis_cache = result;
        return result;
    }

    /// The settings to index a document with. An empty index (a new one, or
    /// one every document has left) takes the config's settings and records
    /// them; otherwise the recorded or legacy settings stand.
    fn analysisForWrite(self: *Self) FtsError!TokenizerConfig {
        if (self.doc_lengths.hasDocuments() catch return FtsError.ScorerError) return self.analysis();
        const fresh = freshAnalysis(self.config.tokenizer);
        const encoded = encodeAnalysis(fresh, self.config.store_positions);
        const recorded = self.doc_lengths.getAnalysis() catch return FtsError.ScorerError;
        if (recorded == null or !std.mem.eql(u8, &recorded.?, &encoded)) {
            self.doc_lengths.putAnalysis(encoded) catch return FtsError.ScorerError;
        }
        // 0.16.0 appends to a page whose entries carry positions without
        // writing a position count, which garbles the page. It ignores the
        // record's positions bit, so the file has to keep it out.
        if (self.config.store_positions) {
            self.posting_store.bp.pm.requireReaderVersion(lattice.storage.page.FileHeader.ReaderReason.fulltext_positions) catch return FtsError.IoError;
        }
        self.analysis_cache = fresh;
        self.positions_cache = self.config.store_positions;
        return fresh;
    }

    /// Whether this index's postings carry positions, so phrases can be
    /// checked.
    ///
    /// Recorded with the analysis when the first document goes in, from
    /// `config.store_positions`, and fixed from then on: a page's entries
    /// are all encoded one way, and a phrase is only answerable if every
    /// document has positions. An index with no record (0.16.0 built it,
    /// through a database that never stored positions) has none. An empty
    /// index follows the config.
    pub fn positionsStored(self: *Self) FtsError!bool {
        if (self.positions_cache) |cached| return cached;
        const recorded = self.doc_lengths.getAnalysis() catch return FtsError.ScorerError;
        const result = if (recorded) |r|
            r[1] & ANALYSIS_POSITIONS != 0
        else if (!(self.doc_lengths.hasDocuments() catch return FtsError.ScorerError))
            self.config.store_positions
        else
            false;
        self.positions_cache = result;
        return result;
    }

    const ANALYSIS_VERSION: u8 = 1;
    const ANALYSIS_ACCENTS: u8 = 1;
    const ANALYSIS_STEMMING: u8 = 2;
    /// Postings carry positions. Releases before this one ignore the bit.
    const ANALYSIS_POSITIONS: u8 = 4;
    /// Compound identifiers emit `snake_case` / `camelCase` / digit sub-tokens.
    const ANALYSIS_SPLIT_IDENTIFIERS: u8 = 8;
    /// Dictionary holds `\x01`-prefixed 3-gram postings for infix search.
    const ANALYSIS_TRIGRAMS: u8 = 16;

    fn freshAnalysis(config: TokenizerConfig) TokenizerConfig {
        var result = config;
        result.ascii_only = false;
        return result;
    }

    fn legacyAnalysis(config: TokenizerConfig) TokenizerConfig {
        var result = config;
        result.ascii_only = true;
        result.remove_accents = false;
        result.use_stemming = false;
        result.split_identifiers = false;
        result.trigrams = false;
        return result;
    }

    /// Version, flags, language, reserved.
    fn encodeAnalysis(config: TokenizerConfig, positions: bool) [scorer_mod.DocLengthStore.ANALYSIS_LEN]u8 {
        var flags: u8 = 0;
        if (positions) flags |= ANALYSIS_POSITIONS;
        if (config.remove_accents) flags |= ANALYSIS_ACCENTS;
        if (config.use_stemming) flags |= ANALYSIS_STEMMING;
        if (config.split_identifiers) flags |= ANALYSIS_SPLIT_IDENTIFIERS;
        if (config.trigrams) flags |= ANALYSIS_TRIGRAMS;
        return .{ ANALYSIS_VERSION, flags, @intFromEnum(config.language), 0 };
    }

    fn decodeAnalysis(config: TokenizerConfig, recorded: [scorer_mod.DocLengthStore.ANALYSIS_LEN]u8) TokenizerConfig {
        var result = freshAnalysis(config);
        // A later version's record is read as far as this one understands it.
        result.remove_accents = recorded[1] & ANALYSIS_ACCENTS != 0;
        result.use_stemming = recorded[1] & ANALYSIS_STEMMING != 0;
        result.split_identifiers = recorded[1] & ANALYSIS_SPLIT_IDENTIFIERS != 0;
        result.trigrams = recorded[1] & ANALYSIS_TRIGRAMS != 0;
        if (std.enums.fromInt(tokenizer_mod.Language, recorded[2])) |language| result.language = language;
        return result;
    }

    /// Persist this index's configured analysis upfront (used when declaring a
    /// scoped index with explicit `FtsIndexOptions` before documents exist).
    pub fn recordConfiguredAnalysis(self: *Self) FtsError!void {
        const fresh = freshAnalysis(self.config.tokenizer);
        const encoded = encodeAnalysis(fresh, self.config.store_positions);
        self.doc_lengths.putAnalysis(encoded) catch return FtsError.ScorerError;
        if (fresh.trigrams) {
            self.posting_store.bp.pm.requireReaderVersion(
                lattice.storage.page.FileHeader.ReaderReason.fts_subtokens_trigrams,
            ) catch return FtsError.IoError;
        }
        self.analysis_cache = fresh;
        self.positions_cache = self.config.store_positions;
    }

    // ========================================================================
    // Indexing Operations
    // ========================================================================

    /// Term info for indexing (frequency + positions + trigram marker)
    const TermInfo = struct {
        freq: u32,
        positions: ArrayListUnmanaged(u32),
        is_trigram: bool = false,
    };

    /// Index a document's text content
    /// Returns the number of tokens indexed
    pub fn indexDocument(
        self: *Self,
        doc_id: DocId,
        text: []const u8,
    ) FtsError!u32 {
        const tokenizer_config = try self.analysisForWrite();
        return self.indexDocumentAnalyzed(doc_id, text, tokenizer_config, try self.positionsStored());
    }

    /// `indexDocument` with the tokenizer settings given rather than the
    /// index's own; tests use it to build an index the way 0.16.0 did.
    fn indexDocumentAnalyzed(
        self: *Self,
        doc_id: DocId,
        text: []const u8,
        tokenizer_config: TokenizerConfig,
        store_positions: bool,
    ) FtsError!u32 {
        // 1. Tokenize text
        var tok = Tokenizer.init(self.allocator, text, tokenizer_config);
        const tokens = tok.tokenizeAll() catch {
            return FtsError.TokenizerError;
        };
        defer self.allocator.free(tokens);

        if (tokens.len == 0) {
            // Record that the document has no terms. Without an entry,
            // removing it later cannot tell "no terms" from "too many terms
            // to record" and walks every posting list in the index.
            if (self.reverse_index) |*ri| {
                ri.setDocTerms(doc_id, &.{}) catch |err| return switch (err) {
                    reverse_index_mod.ReverseIndexError.OutOfMemory => FtsError.OutOfMemory,
                    else => FtsError.IoError,
                };
            }
            return 0;
        }

        // 2. Count term frequencies and collect positions (+ optional trigrams)
        var term_infos = StringHashMap(TermInfo).init(self.allocator);
        defer {
            var it = term_infos.iterator();
            while (it.next()) |entry| {
                entry.value_ptr.positions.deinit(self.allocator);
                self.allocator.free(entry.key_ptr.*);
            }
            term_infos.deinit();
        }

        var surface_witnesses = StringHashMap(void).init(self.allocator);
        defer {
            var wit = surface_witnesses.keyIterator();
            while (wit.next()) |k| self.allocator.free(k.*);
            surface_witnesses.deinit();
        }

        var used_new_fts_features = false;
        var sub_bufs: [tokenizer_mod.MAX_SUBTOKENS_PER_TOKEN][tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
        var sub_slices: [tokenizer_mod.MAX_SUBTOKENS_PER_TOKEN][]const u8 = undefined;
        var fold_cfg = tokenizer_config;
        fold_cfg.use_stemming = false;

        for (tokens) |token| {
            const emitted = tokenizer_mod.collectIndexedTokenTerms(tokenizer_config, token.text, &sub_bufs, &sub_slices);
            if (emitted.emitted_subtokens) used_new_fts_features = true;

            for (sub_slices[0..emitted.count]) |normalized| {
                const result = term_infos.getOrPut(normalized) catch {
                    return FtsError.OutOfMemory;
                };
                if (result.found_existing) {
                    result.value_ptr.freq += 1;
                    if (store_positions) {
                        result.value_ptr.positions.append(self.allocator, token.position) catch {
                            return FtsError.OutOfMemory;
                        };
                    }
                } else {
                    const key_copy = self.allocator.dupe(u8, normalized) catch {
                        term_infos.removeByPtr(result.key_ptr);
                        return FtsError.OutOfMemory;
                    };
                    result.key_ptr.* = key_copy;
                    result.value_ptr.* = TermInfo{
                        .freq = 1,
                        .positions = .empty,
                        .is_trigram = false,
                    };
                    if (store_positions) {
                        result.value_ptr.positions.append(self.allocator, token.position) catch {
                            return FtsError.OutOfMemory;
                        };
                    }
                }
            }

            if (tokenizer_config.trigrams and !tokenizer_config.ascii_only) {
                var fold_buf: [tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
                if (tokenizer_mod.normalizeTerm(fold_cfg, token.text, &fold_buf)) |folded| {
                    if (folded.len >= 3) {
                        used_new_fts_features = true;
                        var k: usize = 0;
                        while (k + 3 <= folded.len) : (k += 1) {
                            const tg_key = [4]u8{
                                tokenizer_mod.TRIGRAM_KEY_PREFIX,
                                folded[k],
                                folded[k + 1],
                                folded[k + 2],
                            };
                            const tg_res = term_infos.getOrPut(&tg_key) catch return FtsError.OutOfMemory;
                            if (tg_res.found_existing) {
                                tg_res.value_ptr.freq += 1;
                            } else {
                                const tg_copy = self.allocator.dupe(u8, &tg_key) catch {
                                    term_infos.removeByPtr(tg_res.key_ptr);
                                    return FtsError.OutOfMemory;
                                };
                                tg_res.key_ptr.* = tg_copy;
                                tg_res.value_ptr.* = .{
                                    .freq = 1,
                                    .positions = .empty,
                                    .is_trigram = true,
                                };
                            }
                        }
                    }
                    // Record an unstemmed folded witness in `fts_reverse` whenever
                    // stemming modified the primary token (e.g. "purchasing" -> "purchas")
                    // so exact substring verification of `*purchasing*` never loses the tail.
                    if (emitted.count > 0 and !std.mem.eql(u8, folded, sub_slices[0])) {
                        var wit_buf: [tokenizer_mod.MAX_TERM_LEN + 1]u8 = undefined;
                        wit_buf[0] = tokenizer_mod.SURFACE_WITNESS_PREFIX;
                        @memcpy(wit_buf[1..][0..folded.len], folded);
                        const wit_slice = wit_buf[0 .. folded.len + 1];
                        if (!surface_witnesses.contains(wit_slice)) {
                            const wit_copy = self.allocator.dupe(u8, wit_slice) catch return FtsError.OutOfMemory;
                            surface_witnesses.put(wit_copy, {}) catch {
                                self.allocator.free(wit_copy);
                                return FtsError.OutOfMemory;
                            };
                        }
                    }
                }
            }
        }

        if (used_new_fts_features) {
            self.posting_store.bp.pm.requireReaderVersion(
                lattice.storage.page.FileHeader.ReaderReason.fts_subtokens_trigrams,
            ) catch return FtsError.IoError;
        }

        // 3. Update dictionary and posting lists for each term
        const doc_token_len: u32 = @intCast(tokens.len);
        var encode_buf: [posting_mod.PAGE_DATA_CAPACITY]u8 = undefined;
        var iter = term_infos.iterator();
        while (iter.next()) |entry| {
            const term = entry.key_ptr.*;
            const info = entry.value_ptr.*;
            const entry_store_positions = store_positions and !info.is_trigram;

            // One read of the term's record and one write back: short posting
            // lists stay inline inside `fts_dict` leaves until they exceed
            // `MAX_INLINE_POSTING_BYTES` (128 B), then spill seamlessly to a
            // 4 KB `fts_posting` page chain.
            const existing_rec = self.dictionary.getRecord(term) catch {
                return FtsError.DictionaryError;
            };

            const posting_entry = PostingEntry{
                .doc_id = doc_id,
                .term_freq = info.freq,
                .positions = if (entry_store_positions and info.positions.items.len > 0)
                    info.positions.items
                else
                    null,
            };

            if (self.allow_inline_postings) {
                if (existing_rec == null) {
                    const wants_pos = entry_store_positions and posting_entry.positions != null;
                    const enc_len = posting_mod.encodeEntry(posting_entry, wants_pos, &encode_buf);
                    if (enc_len <= dictionary_mod.MAX_INLINE_POSTING_BYTES) {
                        self.posting_store.bp.pm.requireReaderVersion(
                            lattice.storage.page.FileHeader.ReaderReason.inline_fts_postings,
                        ) catch return FtsError.IoError;
                        const inline_entry = DictionaryEntry{
                            .total_freq = info.freq,
                            .token_id = 0,
                            .doc_freq = 1,
                            .posting_page = 0,
                            .tail_page = 0,
                        };
                        self.dictionary.putInline(term, inline_entry, wants_pos, encode_buf[0..enc_len]) catch {
                            return FtsError.DictionaryError;
                        };
                        continue;
                    }
                } else if (existing_rec.?.isInline()) {
                    var rec = existing_rec.?;
                    const enc_len = posting_mod.encodeEntry(posting_entry, rec.inline_has_positions, &encode_buf);
                    const cur_len: usize = rec.inline_len;
                    if (cur_len + enc_len <= dictionary_mod.MAX_INLINE_POSTING_BYTES) {
                        self.posting_store.bp.pm.requireReaderVersion(
                            lattice.storage.page.FileHeader.ReaderReason.inline_fts_postings,
                        ) catch return FtsError.IoError;
                        @memcpy(rec.inline_bytes[cur_len..][0..enc_len], encode_buf[0..enc_len]);
                        rec.entry.doc_freq +|= 1;
                        rec.entry.total_freq +|= info.freq;
                        self.dictionary.putInline(
                            term,
                            rec.entry,
                            rec.inline_has_positions,
                            rec.inline_bytes[0 .. cur_len + enc_len],
                        ) catch {
                            return FtsError.DictionaryError;
                        };
                        continue;
                    }

                    // Spill inline postings + new entry onto a dedicated 4 KB posting page!
                    const spilled = self.posting_store.spillInlineAndAppendWithDocLen(
                        rec.inlineSlice(),
                        rec.entry.doc_freq,
                        rec.inline_has_positions,
                        posting_entry,
                        rec.inline_has_positions,
                        doc_token_len,
                    ) catch {
                        return FtsError.PostingError;
                    };
                    const spilled_entry = DictionaryEntry{
                        .total_freq = rec.entry.total_freq +| info.freq,
                        .token_id = spilled.head,
                        .doc_freq = rec.entry.doc_freq +| 1,
                        .posting_page = spilled.head,
                        .tail_page = spilled.tail,
                    };
                    self.dictionary.put(term, spilled_entry) catch {
                        return FtsError.DictionaryError;
                    };
                    continue;
                }
            }

            var dict_entry: DictionaryEntry = if (existing_rec) |found| found.entry else blk: {
                const head = self.posting_store.createList() catch {
                    return FtsError.PostingError;
                };
                break :blk .{
                    .token_id = head,
                    .doc_freq = 0,
                    .total_freq = 0,
                    .posting_page = head,
                    .tail_page = head,
                };
            };
            // A list an earlier release made, with no head yet, gets one.
            if (dict_entry.posting_page == 0) {
                const head = self.posting_store.createList() catch {
                    return FtsError.PostingError;
                };
                dict_entry.posting_page = head;
                dict_entry.token_id = head;
                dict_entry.tail_page = head;
            }
            // Lists written before the tail was kept carry a counter value as
            // their id; from their first append here they carry the head.
            dict_entry.token_id = dict_entry.posting_page;

            dict_entry.tail_page = self.posting_store.appendAtWithDocLen(
                dict_entry.posting_page,
                dict_entry.token_id,
                dict_entry.tail_page,
                posting_entry,
                entry_store_positions,
                doc_token_len,
            ) catch {
                return FtsError.PostingError;
            };
            dict_entry.doc_freq +|= 1;
            dict_entry.total_freq +|= info.freq;

            self.dictionary.put(term, dict_entry) catch {
                return FtsError.DictionaryError;
            };
        }

        // 4. Store document length
        self.doc_lengths.setLength(doc_id, @intCast(tokens.len)) catch {
            return FtsError.ScorerError;
        };

        // 5. Store reverse index entry for document deletion & substring witness support
        if (self.reverse_index) |*ri| {
            // Collect unique terms (+ any unstemmed surface witnesses)
            const num_terms = term_infos.count() + surface_witnesses.count();
            const term_slice = self.allocator.alloc([]const u8, num_terms) catch {
                return FtsError.OutOfMemory;
            };
            defer self.allocator.free(term_slice);

            var term_iter = term_infos.iterator();
            var idx: usize = 0;
            while (term_iter.next()) |entry| {
                term_slice[idx] = entry.key_ptr.*;
                idx += 1;
            }
            var wit_iter = surface_witnesses.keyIterator();
            while (wit_iter.next()) |k| {
                term_slice[idx] = k.*;
                idx += 1;
            }

            // Skip populating the reverse index when the serialized term
            // list would exceed its 32KB cap (`MAX_VALUE_SIZE` in
            // reverse_index.zig; a list larger than a page is fine). The document
            // stays queryable via the forward posting lists; only future
            // `removeDocument(doc_id)` calls for this specific doc will
            // need to walk the dictionary as a fallback instead of using
            // the reverse-index shortcut. Treating this as fatal used to
            // propagate a bare IoError back to callers that index
            // multi-KiB markdown content, which is precisely the
            // nullclaw onboard-scaffold workload.
            ri.setDocTerms(doc_id, term_slice) catch |err| switch (err) {
                reverse_index_mod.ReverseIndexError.ValueTooLarge => {
                    std.log.warn(
                        "fts: reverse_index too large for doc={d}, terms={d}; " ++
                            "future removeDocument will fall back to dictionary scan",
                        .{ doc_id, num_terms },
                    );
                },
                reverse_index_mod.ReverseIndexError.OutOfMemory => return FtsError.OutOfMemory,
                else => return FtsError.IoError,
            };
        }

        return @intCast(tokens.len);
    }

    /// Empty this index completely.
    ///
    /// Only the entries under this index's own scope go, so the other declared
    /// indexes sharing the same trees are untouched. This is for redeclaring or
    /// rebuilding an index, where walking the documents one at a time would miss
    /// any whose entity no longer exists — exactly the state a crash in the middle
    /// of a write leaves behind.
    ///
    /// The posting lists the dictionary names are freed first. A page that is
    /// not a posting page stops its list's walk instead of being freed, so a
    /// damaged link costs the pages after it, never another structure's page.
    pub fn clearScope(self: *Self) FtsError!void {
        var heads: ArrayListUnmanaged(lattice.core.types.PageId) = .empty;
        defer heads.deinit(self.allocator);
        {
            var iter: Dictionary.DictionaryIterator = undefined;
            self.dictionary.iterate(&iter) catch return FtsError.DictionaryError;
            defer iter.deinit();
            while (iter.next() catch return FtsError.DictionaryError) |item| {
                if (item.entry.posting_page == 0) continue;
                heads.append(self.allocator, item.entry.posting_page) catch return FtsError.OutOfMemory;
            }
        }
        for (heads.items) |head| {
            self.posting_store.freeList(head) catch return FtsError.PostingError;
        }
        self.dictionary.tree.clear(self.allocator) catch return FtsError.BTreeError;
        self.doc_lengths.tree.clear(self.allocator) catch return FtsError.BTreeError;
        self.doc_lengths.stats = .{ .total_docs = 0, .total_tokens = 0, .avg_doc_length = 0 };
        self.analysis_cache = null;
        self.positions_cache = null;
        if (self.reverse_index) |*ri| {
            ri.tree.clear(self.allocator) catch return FtsError.BTreeError;
        }
    }

    /// Remove a document from the index
    /// If reverse_index is available, properly cleans up posting lists and stats
    pub fn removeDocument(self: *Self, doc_id: DocId) FtsError!void {
        // If we have a reverse index, do proper cleanup
        if (self.reverse_index) |*ri| {
            // 1. Get terms from reverse index
            if (ri.getDocTerms(doc_id) catch {
                return FtsError.IoError;
            }) |terms| {
                defer ri.freeTerms(terms);

                // 2. For each term, remove from posting list and update dictionary
                // A storage error stops the removal and is returned: carrying
                // on would leave the document's entries behind unreported.
                for (terms) |term| {
                    const rec = (self.dictionary.getRecord(term) catch {
                        return FtsError.DictionaryError;
                    }) orelse continue;
                    try self.removeFromRecord(term, &rec, doc_id);
                }

                // 3. Remove reverse index entry
                ri.removeDoc(doc_id) catch |err| {
                    return switch (err) {
                        error.OutOfMemory => FtsError.OutOfMemory,
                        else => FtsError.IoError,
                    };
                };
            } else {
                // Reverse index has no entry for this doc. This happens when
                // indexDocument skipped populating it because the serialized
                // term list exceeded a single btree leaf page, or when an
                // earlier release indexed a document with no terms and wrote
                // no entry for it. Fall back to a
                // full dictionary scan so stale posting entries for doc_id do
                // not survive removal (and resurrect on re-index under the
                // same id).
                try self.removeDocumentByDictionaryScan(doc_id);
            }
        }

        // 4. Remove from doc lengths (this updates stats)
        self.doc_lengths.removeDoc(doc_id) catch |err| {
            return switch (err) {
                error.OutOfMemory => FtsError.OutOfMemory,
                else => FtsError.IoError,
            };
        };
    }

    /// Fallback cleanup path used when the reverse index has no terms for
    /// `doc_id` (indexDocument skipped populating it because the term list
    /// was too large for a single btree leaf). Walks the entire dictionary
    /// and removes any posting entries referencing `doc_id`, keeping
    /// dictionary stats consistent.
    ///
    /// We cannot mutate the dictionary tree while iterating it, so this is
    /// done in two phases: collect a snapshot of (term, posting_page) pairs
    /// first, then apply removals afterwards. The work is O(|dictionary|),
    /// but this path only fires for oversized documents on removal.
    fn removeDocumentByDictionaryScan(
        self: *Self,
        doc_id: DocId,
    ) FtsError!void {
        var terms: ArrayListUnmanaged([]u8) = .empty;
        defer {
            for (terms.items) |t| {
                self.allocator.free(t);
            }
            terms.deinit(self.allocator);
        }

        {
            var iter: Dictionary.DictionaryIterator = undefined;
            self.dictionary.iterate(&iter) catch {
                return FtsError.DictionaryError;
            };
            defer iter.deinit();

            while (iter.next() catch {
                return FtsError.DictionaryError;
            }) |item| {
                if (!item.record.hasPostings()) continue;
                const term_copy = self.allocator.dupe(u8, item.term) catch {
                    return FtsError.OutOfMemory;
                };
                terms.append(self.allocator, term_copy) catch {
                    self.allocator.free(term_copy);
                    return FtsError.OutOfMemory;
                };
            }
        }

        for (terms.items) |term| {
            const rec = (self.dictionary.getRecord(term) catch {
                return FtsError.DictionaryError;
            }) orelse continue;
            try self.removeFromRecord(term, &rec, doc_id);
        }
    }

    /// Remove `doc_id` from `term`'s inline or paged posting list and bring the
    /// term's entry up to date. A list left with no entries is freed and its
    /// term leaves the dictionary, so terms no document holds any more take no
    /// space and are not counted.
    fn removeFromRecord(self: *Self, term: []const u8, rec: *const DictionaryRecord, doc_id: DocId) FtsError!void {
        if (rec.isInline()) {
            var buf = rec.inline_bytes;
            const res = posting_mod.removeInlineEntry(
                &buf,
                rec.inline_len,
                rec.entry.doc_freq,
                rec.inline_has_positions,
                doc_id,
            ) catch return FtsError.PostingError;
            if (!res.found) return;
            if (res.new_len == 0 or rec.entry.doc_freq <= 1) {
                self.dictionary.remove(term) catch return FtsError.DictionaryError;
                return;
            }
            var updated = rec.entry;
            updated.doc_freq -|= 1;
            updated.total_freq -|= res.term_freq;
            self.dictionary.putInline(
                term,
                updated,
                rec.inline_has_positions,
                buf[0..res.new_len],
            ) catch return FtsError.DictionaryError;
            return;
        }

        const entry = rec.entry;
        if (entry.posting_page == 0) return;
        const result = self.posting_store.removeEntry(entry.posting_page, doc_id) catch {
            return FtsError.PostingError;
        };
        if (!result.found) return;

        if (result.list_empty) {
            self.posting_store.freeList(entry.posting_page) catch return FtsError.PostingError;
            self.dictionary.remove(term) catch return FtsError.DictionaryError;
            return;
        }
        var updated = entry;
        updated.doc_freq -|= 1;
        updated.total_freq -|= result.term_freq;
        if (result.tail != 0) updated.tail_page = result.tail;
        self.dictionary.put(term, updated) catch return FtsError.DictionaryError;
    }

    // ========================================================================
    // Search Operations
    // ========================================================================

    /// Search with a text query
    /// Returns scored documents sorted by relevance (highest first)
    /// Roughly how many documents this query would match.
    ///
    /// The dictionary already records, for every term, how many documents contain
    /// it. Search is AND by default, so the rarest term bounds the result: a query
    /// for two words cannot match more documents than the scarcer of them appears
    /// in. That makes the minimum a real upper bound rather than a guess.
    ///
    /// A term absent from the dictionary gives zero, which is exact — an AND query
    /// naming a word nobody used matches nothing.
    ///
    /// Null means there is nothing to go on: no usable tokens after the analyzer
    /// has run. Callers should treat that as "no opinion" rather than as zero.
    ///
    /// This is a B-tree lookup per term against data the index already keeps, so
    /// it costs microseconds and needs no counting pass.
    pub fn estimateMatches(self: *Self, query_text: []const u8) FtsError!?u32 {
        var arena_state = std.heap.ArenaAllocator.init(self.allocator);
        defer arena_state.deinit();
        const query = try self.parseQuery(arena_state.allocator(), query_text);

        // A branch can match no more documents than its rarest required term
        // or phrase word; alternatives add up. A branch of only prefixes or
        // fuzzy words gives nothing to go on.
        var total: u32 = 0;
        var any = false;
        for (query.branches) |branch| {
            var estimate: ?u32 = null;
            for (branch.required) |unit| {
                if (unit == .term_compound) {
                    const tc = unit.term_compound;
                    if (tc.allow_substr) continue;
                    const primary_entry = self.dictionary.get(tc.term) catch return FtsError.DictionaryError;
                    const primary_freq: u32 = if (primary_entry) |e| e.doc_freq else 0;
                    var sub_min: ?u32 = null;
                    for (tc.sub_terms) |st| {
                        const se = self.dictionary.get(st) catch return FtsError.DictionaryError;
                        const sf: u32 = if (se) |e| e.doc_freq else 0;
                        sub_min = if (sub_min) |cur| @min(cur, sf) else sf;
                    }
                    const bound = primary_freq +| (sub_min orelse 0);
                    estimate = if (estimate) |current| @min(current, bound) else bound;
                    continue;
                }
                const terms: []const []const u8 = switch (unit) {
                    .term => |t| &.{t},
                    .phrase => |p| p,
                    .prefix, .fuzzy, .infix, .term_substr => continue,
                    .term_compound => unreachable,
                };
                for (terms) |term| {
                    const entry = self.dictionary.get(term) catch return FtsError.DictionaryError;
                    const freq: u32 = if (entry) |e| e.doc_freq else 0;
                    estimate = if (estimate) |current| @min(current, freq) else freq;
                }
            }
            total +|= estimate orelse return null;
            any = true;
        }
        return if (any) total else 0;
    }

    /// Parse a query in this index's analysis (see `query.zig` for the
    /// language).
    pub fn parseQuery(self: *Self, arena: Allocator, query_text: []const u8) FtsError!query_mod.Query {
        return query_mod.parse(arena, query_text, .{
            .analysis = try self.analysis(),
            .store_positions = try self.positionsStored(),
        }) catch |err| switch (err) {
            error.OutOfMemory => FtsError.OutOfMemory,
            error.InvalidQuery => FtsError.InvalidQuery,
        };
    }

    /// Search with a query in the language `query.zig` describes. Results are
    /// the best `limit` by BM25, highest first.
    pub fn search(
        self: *Self,
        query_text: []const u8,
        limit: u32,
    ) FtsError![]ScoredDoc {
        return self.searchFiltered(query_text, limit, null);
    }

    pub fn searchFiltered(
        self: *Self,
        query_text: []const u8,
        limit: u32,
        filter: ?Filter,
    ) FtsError![]ScoredDoc {
        var arena_state = std.heap.ArenaAllocator.init(self.allocator);
        defer arena_state.deinit();
        const query = try self.parseQuery(arena_state.allocator(), query_text);
        return self.searchQueryFiltered(query, limit, filter);
    }

    /// Search for a single term
    ///
    /// Reads the posting list, then looks up every document's length in one
    /// sorted pass over the lengths tree, and keeps the best `limit` in a
    /// bounded heap. Ties keep posting order, as the stable sort this replaces
    /// did.
    pub const TermPostingIterator = union(enum) {
        inline_list: posting_mod.InlinePostingIterator,
        paged_list: posting_mod.PostingIterator,

        pub fn next(self: *TermPostingIterator) posting_mod.PostingError!?PostingEntry {
            return switch (self.*) {
                .inline_list => |*it| it.next(),
                .paged_list => |*it| it.next(),
            };
        }

        pub fn nextWithPositions(self: *TermPostingIterator, allocator: Allocator) posting_mod.PostingError!?PostingEntry {
            return switch (self.*) {
                .inline_list => |*it| it.nextWithPositions(allocator),
                .paged_list => |*it| it.nextWithPositions(allocator),
            };
        }

        pub fn nextFilteredPositions(
            self: *TermPostingIterator,
            allocator: Allocator,
            wanted: *const std.AutoHashMapUnmanaged(DocId, u32),
        ) posting_mod.PostingError!?PostingEntry {
            return switch (self.*) {
                .inline_list => |*it| it.nextFilteredPositions(allocator, wanted),
                .paged_list => |*it| it.nextFilteredPositions(allocator, wanted),
            };
        }

        pub fn deinit(self: *TermPostingIterator) void {
            switch (self.*) {
                .inline_list => {},
                .paged_list => |*it| it.deinit(),
            }
        }
    };

    /// Iterate postings of either an inline dictionary record or a paged list.
    /// Note: `rec` must outlive the returned iterator when `rec.isInline()`.
    pub fn iterateRecord(self: *Self, rec: *const DictionaryRecord) FtsError!TermPostingIterator {
        if (rec.isInline()) {
            return .{
                .inline_list = posting_mod.InlinePostingIterator.init(
                    rec.inlineSlice(),
                    rec.entry.doc_freq,
                    rec.inline_has_positions,
                ),
            };
        }
        return .{
            .paged_list = self.posting_store.iterate(rec.entry.posting_page) catch return FtsError.PostingError,
        };
    }

    fn searchSingleTerm(self: *Self, term: []const u8, limit: u32, filter: ?Filter) FtsError![]ScoredDoc {
        if (limit == 0) return &[_]ScoredDoc{};
        const rec = self.dictionary.getRecord(term) catch {
            return FtsError.DictionaryError;
        } orelse {
            return &[_]ScoredDoc{};
        };

        if (!rec.hasPostings()) {
            return &[_]ScoredDoc{};
        }

        const prepared = self.scorer.prepareTerm(self.doc_lengths.stats, rec.entry.doc_freq);
        const prune_min = @max(@as(usize, @min(limit, 1 << 20)) * 4, 64);

        // Streaming Block-Max WAND (`BMW1`) path on long paged posting lists:
        // seeds `TopK` from the first `seed_len` allowed postings, then skips
        // entire 64-posting varint blocks and entire 4 KB posting pages whose
        // `(max_tf, min_dl)` upper bound cannot beat `top`'s dynamic root threshold!
        if (!rec.isInline() and
            limit < std.math.maxInt(u32) and
            rec.entry.doc_freq > prune_min and
            prepared.canPruneUpperBound())
        {
            var top = try TopK.init(self.allocator, limit, rec.entry.doc_freq);
            defer top.deinit(self.allocator);

            var iter = self.posting_store.iterate(rec.entry.posting_page) catch return FtsError.PostingError;
            defer iter.deinit();

            const seed_cap = @max(@as(usize, limit) * 2, 64);
            var chunk_ids: ArrayListUnmanaged(DocId) = .empty;
            defer chunk_ids.deinit(self.allocator);
            var chunk_tfs: ArrayListUnmanaged(u32) = .empty;
            defer chunk_tfs.deinit(self.allocator);

            while (chunk_ids.items.len < seed_cap) {
                const entry = (iter.next() catch return FtsError.PostingError) orelse break;
                if (filter) |f| {
                    if (!f.allows(entry.doc_id)) continue;
                }
                chunk_ids.append(self.allocator, entry.doc_id) catch return FtsError.OutOfMemory;
                chunk_tfs.append(self.allocator, entry.term_freq) catch return FtsError.OutOfMemory;
            }

            if (chunk_ids.items.len > 0) {
                const seed_lengths = try self.lookupLengths(chunk_ids.items);
                defer self.allocator.free(seed_lengths);
                for (chunk_ids.items, chunk_tfs.items, seed_lengths) |doc_id, tf, len_opt| {
                    const dl = len_opt orelse continue;
                    top.add(.{ .doc_id = doc_id, .score = prepared.score(tf, dl) });
                }
            }

            const wand_chunk_cap: usize = 256;
            while (true) {
                chunk_ids.clearRetainingCapacity();
                chunk_tfs.clearRetainingCapacity();

                while (chunk_ids.items.len < wand_chunk_cap) {
                    const maybe_entry = if (top.len >= top.limit and top.limit > 0)
                        (iter.nextAboveThreshold(prepared, top.items[0].doc.score) catch return FtsError.PostingError)
                    else
                        (iter.next() catch return FtsError.PostingError);
                    const entry = maybe_entry orelse break;
                    if (filter) |f| {
                        if (!f.allows(entry.doc_id)) continue;
                    }
                    if (!top.canBeatRoot(prepared.maxScore(entry.term_freq))) continue;
                    chunk_ids.append(self.allocator, entry.doc_id) catch return FtsError.OutOfMemory;
                    chunk_tfs.append(self.allocator, entry.term_freq) catch return FtsError.OutOfMemory;
                }

                if (chunk_ids.items.len == 0) break;

                const cand_lengths = try self.lookupLengths(chunk_ids.items);
                defer self.allocator.free(cand_lengths);
                for (chunk_ids.items, chunk_tfs.items, cand_lengths) |doc_id, tf, len_opt| {
                    const dl = len_opt orelse continue;
                    top.add(.{ .doc_id = doc_id, .score = prepared.score(tf, dl) });
                }
            }

            return top.finish(self.allocator);
        }

        var postings = try self.readRecordPostingsFiltered(&rec, filter);
        defer postings.deinit(self.allocator);
        if (postings.len == 0) return &[_]ScoredDoc{};

        const doc_ids = postings.items(.doc_id);
        const term_freqs = postings.items(.term_freq);

        var top = try TopK.init(self.allocator, limit, postings.len);
        defer top.deinit(self.allocator);

        // Two-stage exact WAND upper-bound pruning on inline / unpruned posting lists:
        if (limit < std.math.maxInt(u32) and postings.len > prune_min and prepared.canPruneUpperBound()) {
            const seed_len = @min(postings.len, @max(@as(usize, limit) * 2, 32));
            const seed_lengths = try self.lookupLengths(doc_ids[0..seed_len]);
            defer self.allocator.free(seed_lengths);

            for (doc_ids[0..seed_len], term_freqs[0..seed_len], seed_lengths) |doc_id, tf, length| {
                const doc_length = length orelse continue;
                top.add(.{
                    .doc_id = doc_id,
                    .score = prepared.score(tf, doc_length),
                });
            }

            var cand_ids: ArrayListUnmanaged(DocId) = .empty;
            defer cand_ids.deinit(self.allocator);
            var cand_tfs: ArrayListUnmanaged(u32) = .empty;
            defer cand_tfs.deinit(self.allocator);

            for (doc_ids[seed_len..], term_freqs[seed_len..]) |doc_id, tf| {
                if (!top.canBeatRoot(prepared.maxScore(tf))) continue;
                cand_ids.append(self.allocator, doc_id) catch return FtsError.OutOfMemory;
                cand_tfs.append(self.allocator, tf) catch return FtsError.OutOfMemory;
            }

            if (cand_ids.items.len > 0) {
                const cand_lengths = try self.lookupLengths(cand_ids.items);
                defer self.allocator.free(cand_lengths);
                for (cand_ids.items, cand_tfs.items, cand_lengths) |doc_id, tf, length| {
                    const doc_length = length orelse continue;
                    top.add(.{
                        .doc_id = doc_id,
                        .score = prepared.score(tf, doc_length),
                    });
                }
            }
            return top.finish(self.allocator);
        }

        const lengths = try self.lookupLengths(doc_ids);
        defer self.allocator.free(lengths);

        for (doc_ids, term_freqs, lengths) |doc_id, term_freq, length| {
            // No length means the document was removed; it cannot be scored.
            const doc_length = length orelse continue;
            top.add(.{
                .doc_id = doc_id,
                .score = prepared.score(term_freq, doc_length),
            });
        }
        return top.finish(self.allocator);
    }

    const Posting = struct { doc_id: DocId, term_freq: u32 };

    /// Every (doc_id, term_freq) in a dictionary record's posting list, in list order.
    fn readRecordPostings(self: *Self, rec: *const DictionaryRecord) FtsError!std.MultiArrayList(Posting) {
        return self.readRecordPostingsFiltered(rec, null);
    }

    fn readRecordPostingsFiltered(
        self: *Self,
        rec: *const DictionaryRecord,
        filter: ?Filter,
    ) FtsError!std.MultiArrayList(Posting) {
        var postings: std.MultiArrayList(Posting) = .empty;
        errdefer postings.deinit(self.allocator);
        var iter = try self.iterateRecord(rec);
        defer iter.deinit();
        while (iter.next() catch return FtsError.PostingError) |entry| {
            if (filter) |f| {
                if (!f.allows(entry.doc_id)) continue;
            }
            postings.append(self.allocator, .{ .doc_id = entry.doc_id, .term_freq = entry.term_freq }) catch {
                return FtsError.OutOfMemory;
            };
        }
        return postings;
    }

    /// Lengths of the given documents, null where a document has none.
    /// Caller frees the result.
    fn lookupLengths(self: *Self, doc_ids: []const DocId) FtsError![]?u32 {
        const lengths = self.allocator.alloc(?u32, doc_ids.len) catch return FtsError.OutOfMemory;
        errdefer self.allocator.free(lengths);
        const order = self.allocator.alloc(u32, doc_ids.len) catch return FtsError.OutOfMemory;
        defer self.allocator.free(order);
        self.doc_lengths.getLengths(doc_ids, lengths, order) catch |err| return switch (err) {
            error.OutOfMemory => FtsError.OutOfMemory,
            else => FtsError.ScorerError,
        };
        return lengths;
    }

    /// A posting list read into memory with each document's length beside
    /// it, looked up in one sorted pass rather than one tree descent per
    /// posting. A null length means the document was removed.
    const PostingsWithLengths = struct {
        postings: std.MultiArrayList(Posting),
        lengths: []?u32,

        fn deinit(self: *PostingsWithLengths, allocator: Allocator) void {
            self.postings.deinit(allocator);
            allocator.free(self.lengths);
        }
    };

    fn readRecordPostingsWithLengths(self: *Self, rec: *const DictionaryRecord) FtsError!PostingsWithLengths {
        var postings = try self.readRecordPostings(rec);
        errdefer postings.deinit(self.allocator);
        return .{ .postings = postings, .lengths = try self.lookupLengths(postings.items(.doc_id)) };
    }

    /// Search for multiple terms (AND semantics - documents must contain all terms)
    fn searchMultiTerm(self: *Self, terms: []const []const u8, limit: u32) FtsError![]ScoredDoc {
        return self.searchMultiTermAnd(terms, limit, null);
    }

    /// Multi-term AND search.
    ///
    /// The rarest term's list supplies the candidates, and every other list is
    /// read through once and matched against them by doc_id. Nothing here relies
    /// on a posting list being in doc_id order, because they are not: an update
    /// removes the document's postings and appends the new ones at the tail, and
    /// a transaction commits its documents in hash order. Lists written that way
    /// by earlier releases are already on disk, so search has to be correct over
    /// them rather than only over lists written from now on. A merge that walks
    /// the lists in step (what 0.16.0 did, with skip pointers) drops any document stored behind
    /// its cursor.
    fn searchMultiTermAnd(self: *Self, terms: []const []const u8, limit: u32, filter: ?Filter) FtsError![]ScoredDoc {
        if (terms.len == 0) {
            return &[_]ScoredDoc{};
        }

        if (terms.len == 1) {
            return self.searchSingleTerm(terms[0], limit, filter);
        }

        // Gather dictionary records and sort by doc_freq (smallest first)
        const SearchTermInfo = struct {
            term: []const u8,
            record: DictionaryRecord,
        };

        const term_infos = self.allocator.alloc(SearchTermInfo, terms.len) catch return FtsError.OutOfMemory;
        defer self.allocator.free(term_infos);

        for (terms, term_infos) |term, *info| {
            // Every term is required, so one that no document has rules out
            // every document. Skipping it would answer a broader query than the
            // one asked, and disagree with `estimateMatches`, which says zero.
            const rec = (self.dictionary.getRecord(term) catch {
                return FtsError.DictionaryError;
            }) orelse return &[_]ScoredDoc{};
            if (!rec.hasPostings()) return &[_]ScoredDoc{};

            info.* = .{
                .term = term,
                .record = rec,
            };
        }

        // Sort by doc_freq ascending (smallest list first)
        std.mem.sort(SearchTermInfo, term_infos, {}, struct {
            fn lessThan(_: void, a: SearchTermInfo, b: SearchTermInfo) bool {
                return a.record.entry.doc_freq < b.record.entry.doc_freq;
            }
        }.lessThan);

        // A document the rarest term's list names. `matched` counts the terms
        // found for it, in term order, so a document missing one term can never
        // be counted for a later one. Its term frequencies are kept, one row of
        // `term_freqs` per candidate, and only documents that match every term
        // have their lengths looked up and are scored.
        const Candidate = struct {
            doc_id: DocId,
            matched: u32,
        };

        const num_terms = term_infos.len;
        var candidates: ArrayListUnmanaged(Candidate) = .empty;
        defer candidates.deinit(self.allocator);
        var term_freqs: ArrayListUnmanaged(u32) = .empty;
        defer term_freqs.deinit(self.allocator);
        var slot_by_doc: std.AutoHashMapUnmanaged(DocId, u32) = .empty;
        defer slot_by_doc.deinit(self.allocator);

        const driver = &term_infos[0];
        {
            var driver_iter = try self.iterateRecord(&driver.record);
            defer driver_iter.deinit();

            while (driver_iter.next() catch return FtsError.PostingError) |entry| {
                if (filter) |f| {
                    if (!f.allows(entry.doc_id)) continue;
                }
                const slot = slot_by_doc.getOrPut(self.allocator, entry.doc_id) catch {
                    return FtsError.OutOfMemory;
                };
                if (slot.found_existing) continue;
                slot.value_ptr.* = @intCast(candidates.items.len);
                candidates.append(self.allocator, .{
                    .doc_id = entry.doc_id,
                    .matched = 1,
                }) catch return FtsError.OutOfMemory;
                const row = term_freqs.addManyAsSlice(self.allocator, num_terms) catch return FtsError.OutOfMemory;
                row[0] = entry.term_freq;
            }
        }

        var terms_matched: u32 = 1;
        for (term_infos[1..], 1..) |*info, term_index| {
            var iter = try self.iterateRecord(&info.record);
            defer iter.deinit();

            var any_matched = false;
            while (iter.next() catch return FtsError.PostingError) |entry| {
                const slot = slot_by_doc.get(entry.doc_id) orelse continue;
                const candidate = &candidates.items[slot];
                // Missed an earlier term, or already counted for this one.
                if (candidate.matched != terms_matched) continue;
                candidate.matched += 1;
                term_freqs.items[slot * num_terms + term_index] = entry.term_freq;
                any_matched = true;
            }
            terms_matched += 1;
            // Nothing has every term so far, so nothing can have them all.
            if (!any_matched) break;
        }

        // Every match is ranked before the limit applies. Stopping once there
        // were "enough" matches in posting order would keep the first ones
        // stored rather than the best scoring ones.
        var matches: ArrayListUnmanaged(DocId) = .empty;
        defer matches.deinit(self.allocator);
        var match_slots: ArrayListUnmanaged(u32) = .empty;
        defer match_slots.deinit(self.allocator);
        for (candidates.items, 0..) |candidate, slot| {
            if (candidate.matched != terms_matched) continue;
            matches.append(self.allocator, candidate.doc_id) catch return FtsError.OutOfMemory;
            match_slots.append(self.allocator, @intCast(slot)) catch return FtsError.OutOfMemory;
        }

        if (matches.items.len == 0 or limit == 0) return &[_]ScoredDoc{};

        const prepared = self.allocator.alloc(scorer_mod.PreparedTermScorer, num_terms) catch return FtsError.OutOfMemory;
        defer self.allocator.free(prepared);
        var all_prunable = true;
        for (term_infos, prepared) |*info, *p| {
            p.* = self.scorer.prepareTerm(self.doc_lengths.stats, info.record.entry.doc_freq);
            if (!p.canPruneUpperBound()) all_prunable = false;
        }

        var top = try TopK.init(self.allocator, limit, matches.items.len);
        defer top.deinit(self.allocator);

        const prune_min = @max(@as(usize, @min(limit, 1 << 20)) * 4, 64);
        if (limit < std.math.maxInt(u32) and matches.items.len > prune_min and all_prunable) {
            const seed_len = @min(matches.items.len, @max(@as(usize, limit) * 2, 32));
            const seed_lengths = try self.lookupLengths(matches.items[0..seed_len]);
            defer self.allocator.free(seed_lengths);

            for (matches.items[0..seed_len], match_slots.items[0..seed_len], seed_lengths) |doc_id, slot, length| {
                const doc_length = length orelse continue;
                var score: f32 = 0;
                for (prepared, term_freqs.items[slot * num_terms ..][0..num_terms]) |p, tf| {
                    score += p.score(tf, doc_length);
                }
                top.add(.{ .doc_id = doc_id, .score = score });
            }

            var cand_ids: ArrayListUnmanaged(DocId) = .empty;
            defer cand_ids.deinit(self.allocator);
            var cand_slots: ArrayListUnmanaged(u32) = .empty;
            defer cand_slots.deinit(self.allocator);

            for (matches.items[seed_len..], match_slots.items[seed_len..]) |doc_id, slot| {
                var upper_bound: f32 = 0;
                for (prepared, term_freqs.items[slot * num_terms ..][0..num_terms]) |p, tf| {
                    upper_bound += p.maxScore(tf);
                }
                if (!top.canBeatRoot(upper_bound)) continue;
                cand_ids.append(self.allocator, doc_id) catch return FtsError.OutOfMemory;
                cand_slots.append(self.allocator, slot) catch return FtsError.OutOfMemory;
            }

            if (cand_ids.items.len > 0) {
                const cand_lengths = try self.lookupLengths(cand_ids.items);
                defer self.allocator.free(cand_lengths);
                for (cand_ids.items, cand_slots.items, cand_lengths) |doc_id, slot, length| {
                    const doc_length = length orelse continue;
                    var score: f32 = 0;
                    for (prepared, term_freqs.items[slot * num_terms ..][0..num_terms]) |p, tf| {
                        score += p.score(tf, doc_length);
                    }
                    top.add(.{ .doc_id = doc_id, .score = score });
                }
            }
            return top.finish(self.allocator);
        }

        const lengths = try self.lookupLengths(matches.items);
        defer self.allocator.free(lengths);

        for (matches.items, match_slots.items, lengths) |doc_id, slot, length| {
            // No length means the document is gone; it cannot be scored.
            const doc_length = length orelse continue;
            var score: f32 = 0;
            for (prepared, term_freqs.items[slot * num_terms ..][0..num_terms]) |p, tf| {
                score += p.score(tf, doc_length);
            }
            top.add(.{ .doc_id = doc_id, .score = score });
        }
        return top.finish(self.allocator);
    }

    /// Matches text that is not in the index yet against one query.
    ///
    /// The query and the text go through the analysis indexing would apply,
    /// and the query means what it means against the index (`query.zig`
    /// evaluates both). A match is scored with the same BM25 and the index's
    /// corpus statistics as committed documents, so committing a document
    /// changes its score only as far as the statistics change. A term the
    /// index does not hold yet counts as held by one document, the pending
    /// one, rather than scoring nothing. The query is analysed once, so
    /// scoring many pending documents costs only their own tokenizing.
    pub const QueryMatcher = struct {
        index: *FtsIndex,
        query_arena: std.heap.ArenaAllocator,
        scratch: std.heap.ArenaAllocator,
        config: TokenizerConfig,
        query: query_mod.Query,
        /// Document frequencies already looked up, by term.
        doc_freqs: std.StringHashMapUnmanaged(u32) = .empty,
        /// Substring document frequencies already looked up, by folded infix.
        infix_doc_freqs: std.StringHashMapUnmanaged(u32) = .empty,

        pub fn deinit(self: *QueryMatcher) void {
            self.scratch.deinit();
            self.query_arena.deinit();
        }

        /// The text's score, or null when it does not match.
        pub fn score(self: *QueryMatcher, text: []const u8) FtsError!?f32 {
            if (self.query.branches.len == 0) return null;
            _ = self.scratch.reset(.retain_capacity);
            const terms = query_mod.TextTerms.init(self.scratch.allocator(), text, self.config) catch return FtsError.OutOfMemory;
            return query_mod.evaluate(self.query, &terms, Bm25{ .matcher = self }) catch |err| switch (err) {
                error.OutOfMemory => FtsError.OutOfMemory,
                else => |e| e,
            };
        }

        fn docFreq(self: *QueryMatcher, term: []const u8) FtsError!u32 {
            if (self.doc_freqs.get(term)) |freq| return freq;
            const entry = self.index.dictionary.get(term) catch return FtsError.DictionaryError;
            const freq: u32 = if (entry) |e| e.doc_freq else 0;
            const arena = self.query_arena.allocator();
            const key = arena.dupe(u8, term) catch return FtsError.OutOfMemory;
            self.doc_freqs.put(arena, key, freq) catch return FtsError.OutOfMemory;
            return freq;
        }

        fn infixDocFreq(self: *QueryMatcher, sub: []const u8) FtsError!u32 {
            if (self.infix_doc_freqs.get(sub)) |freq| return freq;
            const docs = try self.index.collectSubstringDocIds(sub);
            defer self.index.allocator.free(docs);
            const lengths = try self.index.lookupLengths(docs);
            defer self.index.allocator.free(lengths);
            var live: u32 = 0;
            for (lengths) |len_opt| {
                if (len_opt != null) live += 1;
            }
            const arena = self.query_arena.allocator();
            const key = arena.dupe(u8, sub) catch return FtsError.OutOfMemory;
            self.infix_doc_freqs.put(arena, key, live) catch return FtsError.OutOfMemory;
            return live;
        }

        /// The index's statistics, as they would be with this document in
        /// them if there are none yet.
        fn stats(self: *QueryMatcher, doc_length: u32) scorer_mod.DocStats {
            var result = self.index.doc_lengths.stats;
            if (result.total_docs == 0) {
                result.total_docs = 1;
                result.total_tokens = doc_length;
                result.avg_doc_length = @floatFromInt(@max(doc_length, 1));
            }
            return result;
        }

        const Bm25 = struct {
            matcher: *QueryMatcher,

            pub fn term(self: Bm25, t: []const u8, tf: u32, doc_length: u32) FtsError!f32 {
                const df = @max(try self.matcher.docFreq(t), 1);
                return self.matcher.index.scorer.scoreTerm(self.matcher.stats(doc_length), tf, df, doc_length);
            }

            pub fn fuzzy(self: Bm25, t: []const u8, tf: u32, doc_length: u32, distance: u32, max_distance: u32) FtsError!f32 {
                const df = @max(try self.matcher.docFreq(t), 1);
                return self.matcher.index.scorer.scoreTermFuzzy(self.matcher.stats(doc_length), tf, df, doc_length, distance, max_distance);
            }

            pub fn infix(self: Bm25, sub: []const u8, tf: u32, doc_length: u32, weight: f32) FtsError!f32 {
                const df = @max(try self.matcher.infixDocFreq(sub), 1);
                return self.matcher.index.scorer.scoreTerm(self.matcher.stats(doc_length), tf, df, doc_length) * weight;
            }
        };
    };

    /// A matcher for `query_text` against text this index would take in now.
    /// With `fuzzy`, its plain words are matched as `searchFuzzy` matches
    /// them.
    pub fn queryMatcher(self: *Self, query_text: []const u8, fuzzy: ?fuzzy_mod.FuzzyConfig) FtsError!QueryMatcher {
        // Text that goes in now is analysed as indexing would analyse it.
        const empty = !(self.doc_lengths.hasDocuments() catch return FtsError.ScorerError);
        const tokenizer_config = if (empty) freshAnalysis(self.config.tokenizer) else try self.analysis();
        const has_positions = try self.positionsStored();

        var query_arena = std.heap.ArenaAllocator.init(self.allocator);
        errdefer query_arena.deinit();
        const arena = query_arena.allocator();
        var query = query_mod.parse(arena, query_text, .{
            .analysis = tokenizer_config,
            .store_positions = has_positions,
        }) catch |err| return switch (err) {
            error.OutOfMemory => FtsError.OutOfMemory,
            error.InvalidQuery => FtsError.InvalidQuery,
        };
        if (fuzzy) |config| query = try fuzzyQuery(arena, query, config);
        // The index search refuses this too; a pending document must not
        // answer what committed ones cannot.
        if (query.hasPhrase() and !has_positions) return FtsError.PhraseNeedsPositions;
        return .{
            .index = self,
            .query_arena = query_arena,
            .scratch = std.heap.ArenaAllocator.init(self.allocator),
            .config = tokenizer_config,
            .query = query,
        };
    }

    /// `queryMatcher(query_text, null).score(text)`, for a single document.
    pub fn matchScore(
        self: *Self,
        query_text: []const u8,
        text: []const u8,
    ) FtsError!?f32 {
        var matcher = try self.queryMatcher(query_text, null);
        defer matcher.deinit();
        return matcher.score(text);
    }

    /// Free search results
    pub fn freeResults(self: *Self, results: []ScoredDoc) void {
        // Empty slices from &[_]ScoredDoc{} are compile-time literals, not allocated
        if (results.len == 0) return;
        self.allocator.free(results);
    }

    // ========================================================================
    // Boolean Search Operations
    // ========================================================================

    /// Search with OR semantics (any term matches)
    pub fn searchOr(
        self: *Self,
        query_text: []const u8,
        limit: u32,
    ) FtsError![]ScoredDoc {
        return self.searchWithMode(query_text, .@"or", limit);
    }

    /// Search with typo tolerance: each plain word of the query matches terms
    /// within `max_distance` edits (words shorter than `min_term_length`
    /// exactly), and a document needs to match any one word, as it always
    /// has. Phrases, prefixes and exclusions mean what they do in `search`.
    pub fn searchFuzzy(
        self: *Self,
        query_text: []const u8,
        fuzzy_config: fuzzy_mod.FuzzyConfig,
        limit: u32,
    ) FtsError![]ScoredDoc {
        return self.searchFuzzyFiltered(query_text, fuzzy_config, limit, null);
    }

    pub fn searchFuzzyFiltered(
        self: *Self,
        query_text: []const u8,
        fuzzy_config: fuzzy_mod.FuzzyConfig,
        limit: u32,
        filter: ?Filter,
    ) FtsError![]ScoredDoc {
        var arena_state = std.heap.ArenaAllocator.init(self.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const query = try fuzzyQuery(arena, try self.parseQuery(arena, query_text), fuzzy_config);
        return self.searchQueryFiltered(query, limit, filter);
    }

    fn fuzzyQuery(arena: Allocator, query: query_mod.Query, config: fuzzy_mod.FuzzyConfig) FtsError!query_mod.Query {
        const alone = query.eachUnitAlone(arena) catch return FtsError.OutOfMemory;
        return alone.fuzzyTerms(arena, config.max_distance, config.min_term_length) catch return FtsError.OutOfMemory;
    }

    /// `search`, with prefixes shorter than `min_prefix_length` matching
    /// nothing and each prefix expanding to at most `max_expansions` terms
    /// in term order. `search` itself expands a prefix to every term.
    pub fn searchWithPrefix(
        self: *Self,
        query_text: []const u8,
        prefix_config: prefix_mod.PrefixConfig,
        limit: u32,
    ) FtsError![]ScoredDoc {
        var arena_state = std.heap.ArenaAllocator.init(self.allocator);
        defer arena_state.deinit();
        const query = query_mod.parse(arena_state.allocator(), query_text, .{
            .analysis = try self.analysis(),
            .store_positions = try self.positionsStored(),
            .min_prefix_length = prefix_config.min_prefix_length,
        }) catch |err| return switch (err) {
            error.OutOfMemory => FtsError.OutOfMemory,
            error.InvalidQuery => FtsError.InvalidQuery,
        };
        return self.searchQueryWith(query, limit, prefix_config.max_expansions, null);
    }

    /// Add one dictionary term's BM25 score to every document in its postings.
    fn addTermScores(self: *Self, rec: *const DictionaryRecord, scores: *DocScores) FtsError!void {
        if (!rec.hasPostings()) return;
        var list = try self.readRecordPostingsWithLengths(rec);
        defer list.deinit(self.allocator);
        const prepared = self.scorer.prepareTerm(self.doc_lengths.stats, rec.entry.doc_freq);
        for (list.postings.items(.doc_id), list.postings.items(.term_freq), list.lengths) |doc_id, term_freq, length| {
            const doc_length = length orelse continue;
            const score = prepared.score(term_freq, doc_length);
            const slot = scores.getOrPut(doc_id) catch return FtsError.OutOfMemory;
            slot.value_ptr.* = if (slot.found_existing) slot.value_ptr.* + score else score;
        }
    }

    /// `search`, with side-by-side words read as alternatives in OR mode.
    pub fn searchWithMode(
        self: *Self,
        query_text: []const u8,
        mode: QueryMode,
        limit: u32,
    ) FtsError![]ScoredDoc {
        var arena_state = std.heap.ArenaAllocator.init(self.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var query = try self.parseQuery(arena, query_text);
        if (mode == .@"or") query = query.eachUnitAlone(arena) catch return FtsError.OutOfMemory;
        return self.searchQuery(query, limit);
    }

    const DocScores = std.AutoHashMap(DocId, f32);

    /// Answer a parsed query: every branch's matches, scored, the best
    /// `limit` of them highest first.
    pub fn searchQuery(self: *Self, query: query_mod.Query, limit: u32) FtsError![]ScoredDoc {
        return self.searchQueryWith(query, limit, std.math.maxInt(u32), null);
    }

    pub fn searchQueryFiltered(self: *Self, query: query_mod.Query, limit: u32, filter: ?Filter) FtsError![]ScoredDoc {
        return self.searchQueryWith(query, limit, std.math.maxInt(u32), filter);
    }

    fn searchQueryWith(self: *Self, query: query_mod.Query, limit: u32, max_prefix_expansions: u32, filter: ?Filter) FtsError![]ScoredDoc {
        if (query.branches.len == 0) return &[_]ScoredDoc{};
        if (query.hasPhrase() and !(try self.positionsStored())) return FtsError.PhraseNeedsPositions;

        // Plain words, the commonest query, take the AND search as they
        // always have.
        if (query.branches.len == 1 and query.branches[0].excluded.len == 0) {
            const required = query.branches[0].required;
            const terms = self.allocator.alloc([]const u8, required.len) catch return FtsError.OutOfMemory;
            defer self.allocator.free(terms);
            const plain = for (required, terms) |unit, *t| {
                if (unit != .term) break false;
                t.* = unit.term;
            } else true;
            if (plain) return self.searchMultiTermAnd(terms, limit, filter);
        }

        var total = DocScores.init(self.allocator);
        defer total.deinit();
        for (query.branches) |branch| {
            var scores = try self.branchScores(branch, max_prefix_expansions);
            defer scores.deinit();
            var it = scores.iterator();
            while (it.next()) |hit| {
                if (filter) |f| {
                    if (!f.allows(hit.key_ptr.*)) continue;
                }
                const slot = total.getOrPut(hit.key_ptr.*) catch return FtsError.OutOfMemory;
                slot.value_ptr.* = if (slot.found_existing) slot.value_ptr.* + hit.value_ptr.* else hit.value_ptr.*;
            }
        }

        var top = try TopK.init(self.allocator, limit, total.count());
        defer top.deinit(self.allocator);
        var it = total.iterator();
        while (it.next()) |hit| top.add(.{ .doc_id = hit.key_ptr.*, .score = hit.value_ptr.* });
        return top.finish(self.allocator);
    }

    /// The documents one branch matches, with their scores. Every match is
    /// found before the limit applies: cutting a unit's matches short would
    /// rank and truncate a set that is not yet the answer.
    fn branchScores(self: *Self, branch: query_mod.Branch, max_prefix_expansions: u32) FtsError!DocScores {
        var candidates = DocScores.init(self.allocator);
        errdefer candidates.deinit();
        var seeded = false;

        // The plain terms together, through the AND search, which starts
        // from the rarest.
        var terms: ArrayListUnmanaged([]const u8) = .empty;
        defer terms.deinit(self.allocator);
        for (branch.required) |unit| {
            if (unit == .term) terms.append(self.allocator, unit.term) catch return FtsError.OutOfMemory;
        }
        if (terms.items.len > 0) {
            const found = try self.searchMultiTermAnd(terms.items, std.math.maxInt(u32), null);
            defer self.freeResults(found);
            for (found) |doc| candidates.put(doc.doc_id, doc.score) catch return FtsError.OutOfMemory;
            seeded = true;
        }

        for (branch.required) |unit| {
            if (unit == .term) continue;
            if (seeded and candidates.count() == 0) break;
            var scores = try self.unitScores(unit, max_prefix_expansions);
            if (!seeded) {
                candidates.deinit();
                candidates = scores;
                seeded = true;
                continue;
            }
            defer scores.deinit();
            try intersectInto(&candidates, &scores);
        }

        for (branch.excluded) |group| {
            if (candidates.count() == 0) break;
            var docs = try self.groupScores(group, max_prefix_expansions);
            defer docs.deinit();
            var it = docs.keyIterator();
            while (it.next()) |doc_id| _ = candidates.remove(doc_id.*);
        }
        return candidates;
    }

    /// Keep in `into` only the documents `other` has, adding their scores.
    fn intersectInto(into: *DocScores, other: *const DocScores) FtsError!void {
        var drop: ArrayListUnmanaged(DocId) = .empty;
        defer drop.deinit(into.allocator);
        var it = into.iterator();
        while (it.next()) |hit| {
            if (other.get(hit.key_ptr.*)) |score| {
                hit.value_ptr.* += score;
            } else {
                drop.append(into.allocator, hit.key_ptr.*) catch return FtsError.OutOfMemory;
            }
        }
        for (drop.items) |doc_id| _ = into.remove(doc_id);
    }

    /// The documents matching every unit of an exclusion group.
    fn groupScores(self: *Self, group: []const query_mod.Unit, max_prefix_expansions: u32) FtsError!DocScores {
        var docs = try self.unitScores(group[0], max_prefix_expansions);
        errdefer docs.deinit();
        for (group[1..]) |unit| {
            if (docs.count() == 0) break;
            var more = try self.unitScores(unit, max_prefix_expansions);
            defer more.deinit();
            try intersectInto(&docs, &more);
        }
        return docs;
    }

    /// The documents one unit matches, with what each scores for it.
    fn unitScores(self: *Self, unit: query_mod.Unit, max_prefix_expansions: u32) FtsError!DocScores {
        var scores = DocScores.init(self.allocator);
        errdefer scores.deinit();
        switch (unit) {
            .term => |term| {
                const rec = (self.dictionary.getRecord(term) catch return FtsError.DictionaryError) orelse return scores;
                try self.addTermScores(&rec, &scores);
            },
            .term_substr => |ts| {
                if (self.dictionary.getRecord(ts.term) catch return FtsError.DictionaryError) |rec| {
                    try self.addTermScores(&rec, &scores);
                }
                try self.addSubstringScores(ts.folded, query_mod.SUBSTRING_SCORE_WEIGHT, &scores, true);
                if (ts.term.len >= 3 and !std.mem.eql(u8, ts.term, ts.folded)) {
                    try self.addSubstringScores(ts.term, query_mod.SUBSTRING_SCORE_WEIGHT, &scores, true);
                }
            },
            .term_compound => |tc| {
                if (self.dictionary.getRecord(tc.term) catch return FtsError.DictionaryError) |rec| {
                    try self.addTermScores(&rec, &scores);
                }
                if (try self.positionsStored()) {
                    try self.addCompoundSubtokenScores(tc.sub_terms, &scores, true);
                }
                if (tc.allow_substr) {
                    try self.addSubstringScores(tc.folded, query_mod.SUBSTRING_SCORE_WEIGHT, &scores, true);
                    if (tc.term.len >= 3 and !std.mem.eql(u8, tc.term, tc.folded)) {
                        try self.addSubstringScores(tc.term, query_mod.SUBSTRING_SCORE_WEIGHT, &scores, true);
                    }
                }
            },
            .infix => |sub| {
                try self.addSubstringScores(sub, 1.0, &scores, false);
            },
            .phrase => |terms| {
                const found = try self.searchPhraseTerms(terms, std.math.maxInt(u32));
                defer self.freeResults(found);
                for (found) |doc| scores.put(doc.doc_id, doc.score) catch return FtsError.OutOfMemory;
            },
            // A document's score for a prefix is the sum over the terms it
            // holds that start with it (plus its Porter stem if stemming
            // shortened a matching root below `prefix.len`, e.g. `database*` -> `databas`).
            .prefix => |prefix| {
                const matches = prefix_mod.expandPrefixTerms(self.allocator, prefix, &self.dictionary, .{
                    .min_prefix_length = 0,
                    .max_expansions = max_prefix_expansions,
                }) catch |err| return switch (err) {
                    error.OutOfMemory => FtsError.OutOfMemory,
                    else => FtsError.DictionaryError,
                };
                defer prefix_mod.freeMatches(self.allocator, matches);
                for (matches) |*match| try self.addTermScores(&match.record, &scores);

                const cfg = try self.analysis();
                if (cfg.use_stemming and !cfg.ascii_only and prefix.len <= tokenizer_mod.MAX_TERM_LEN) {
                    var stem_buf: [tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
                    const stemmed = stemmer_mod.stemWithLanguage(prefix, &stem_buf, cfg.language);
                    if (!std.mem.eql(u8, stemmed, prefix) and !std.mem.startsWith(u8, stemmed, prefix)) {
                        if (self.dictionary.getRecord(stemmed) catch return FtsError.DictionaryError) |rec| {
                            try self.addTermScores(&rec, &scores);
                        }
                    }
                }
            },
            // A document's score for a fuzzy word is its best match. Taking
            // the best rather than the sum keeps a document holding several
            // spellings near one word ("databse" -> "database", "databases")
            // from outranking one that matches more of the query.
            .fuzzy => |fuzzy| {
                const matches = fuzzy_mod.expandFuzzyTerms(self.allocator, fuzzy.term, &self.dictionary, fuzzy.distance) catch |err| return switch (err) {
                    error.OutOfMemory => FtsError.OutOfMemory,
                    else => FtsError.DictionaryError,
                };
                defer fuzzy_mod.freeMatches(self.allocator, matches);
                for (matches) |*match| {
                    if (!match.record.hasPostings()) continue;
                    var list = try self.readRecordPostingsWithLengths(&match.record);
                    defer list.deinit(self.allocator);
                    const prepared = self.scorer.prepareTerm(self.doc_lengths.stats, match.entry.doc_freq);
                    const penalty = fuzzy_mod.distancePenalty(match.distance, fuzzy.distance);
                    for (list.postings.items(.doc_id), list.postings.items(.term_freq), list.lengths) |doc_id, term_freq, length| {
                        const doc_length = length orelse continue;
                        const score = prepared.score(term_freq, doc_length) * penalty;
                        const slot = scores.getOrPut(doc_id) catch return FtsError.OutOfMemory;
                        slot.value_ptr.* = if (slot.found_existing) @max(slot.value_ptr.*, score) else score;
                    }
                }
            },
        }
        return scores;
    }

    /// Verify via `fts_reverse` that `doc_id` genuinely holds at least one word
    /// containing `sub`, eliminating multi-word trigram collisions (e.g.
    /// `"cord"` + `"murder"` sharing `"ord"`, `"rde"`, `"der"` without `"order"`).
    fn docContainsSubstringWitness(self: *Self, doc_id: DocId, sub: []const u8) FtsError!bool {
        if (self.reverse_index) |*ri| {
            const terms_opt = ri.getDocTerms(doc_id) catch return FtsError.IoError;
            if (terms_opt) |terms| {
                defer ri.freeTerms(terms);
                for (terms) |t| {
                    if (t.len == 0 or t[0] == tokenizer_mod.TRIGRAM_KEY_PREFIX) continue;
                    const word = if (t[0] == tokenizer_mod.SURFACE_WITNESS_PREFIX) t[1..] else t;
                    if (std.mem.indexOf(u8, word, sub) != null) return true;
                }
                return false;
            }
        }
        return true;
    }

    /// Find every document containing folded substring `sub`. Uses rarest-first
    /// `\x01` trigram posting intersection (+ `fts_reverse` witness check for
    /// `sub.len >= 4`) when the index stores trigrams and `sub.len >= 3`; falls
    /// back to a dictionary scan for explicit `*substr*` on non-trigram indexes
    /// or 2-byte substrings.
    fn collectSubstringDocIds(self: *Self, sub: []const u8) FtsError![]DocId {
        if (sub.len == 0) return self.allocator.alloc(DocId, 0) catch return FtsError.OutOfMemory;
        const cfg = try self.analysis();

        if (cfg.trigrams and !cfg.ascii_only and sub.len >= 3) {
            const TrigramRec = struct {
                key: [4]u8,
                record: DictionaryRecord,
            };
            var tg_recs: ArrayListUnmanaged(TrigramRec) = .empty;
            defer tg_recs.deinit(self.allocator);

            var k: usize = 0;
            while (k + 3 <= sub.len) : (k += 1) {
                const key = [4]u8{ tokenizer_mod.TRIGRAM_KEY_PREFIX, sub[k], sub[k + 1], sub[k + 2] };
                var dup = false;
                for (tg_recs.items) |existing| {
                    if (std.mem.eql(u8, &existing.key, &key)) {
                        dup = true;
                        break;
                    }
                }
                if (dup) continue;

                const rec = (self.dictionary.getRecord(&key) catch return FtsError.DictionaryError) orelse {
                    return self.allocator.alloc(DocId, 0) catch return FtsError.OutOfMemory;
                };
                if (!rec.hasPostings()) {
                    return self.allocator.alloc(DocId, 0) catch return FtsError.OutOfMemory;
                }
                tg_recs.append(self.allocator, .{ .key = key, .record = rec }) catch return FtsError.OutOfMemory;
            }

            std.mem.sort(TrigramRec, tg_recs.items, {}, struct {
                fn lessThan(_: void, a: TrigramRec, b: TrigramRec) bool {
                    return a.record.entry.doc_freq < b.record.entry.doc_freq;
                }
            }.lessThan);

            var candidates: std.AutoHashMapUnmanaged(DocId, u32) = .empty;
            defer candidates.deinit(self.allocator);

            {
                var iter0 = try self.iterateRecord(&tg_recs.items[0].record);
                defer iter0.deinit();
                while (iter0.next() catch return FtsError.PostingError) |entry| {
                    candidates.put(self.allocator, entry.doc_id, 1) catch return FtsError.OutOfMemory;
                }
            }

            var step: u32 = 1;
            for (tg_recs.items[1..]) |*tg| {
                var iter = try self.iterateRecord(&tg.record);
                defer iter.deinit();
                var any_matched = false;
                while (iter.next() catch return FtsError.PostingError) |entry| {
                    if (candidates.getPtr(entry.doc_id)) |matched_ptr| {
                        if (matched_ptr.* == step) {
                            matched_ptr.* = step + 1;
                            any_matched = true;
                        }
                    }
                }
                step += 1;
                if (!any_matched) {
                    return self.allocator.alloc(DocId, 0) catch return FtsError.OutOfMemory;
                }
            }

            var out: ArrayListUnmanaged(DocId) = .empty;
            errdefer out.deinit(self.allocator);
            var cit = candidates.iterator();
            while (cit.next()) |hit| {
                if (hit.value_ptr.* != step) continue;
                if (sub.len >= 4) {
                    if (!(try self.docContainsSubstringWitness(hit.key_ptr.*, sub))) continue;
                }
                out.append(self.allocator, hit.key_ptr.*) catch return FtsError.OutOfMemory;
            }
            return out.toOwnedSlice(self.allocator) catch return FtsError.OutOfMemory;
        }

        // Dictionary scan path (explicit `*substr*` on non-trigram index or 2-byte `*ab*`).
        var matching_records: ArrayListUnmanaged(DictionaryRecord) = .empty;
        defer matching_records.deinit(self.allocator);
        {
            var iter: Dictionary.DictionaryIterator = undefined;
            self.dictionary.iterate(&iter) catch return FtsError.DictionaryError;
            defer iter.deinit();
            while (iter.next() catch return FtsError.DictionaryError) |item| {
                if (!item.record.hasPostings() or item.term.len == 0) continue;
                if (item.term[0] == tokenizer_mod.TRIGRAM_KEY_PREFIX) {
                    if (sub.len < 3 and item.term.len == 4 and std.mem.indexOf(u8, item.term[1..4], sub) != null) {
                        matching_records.append(self.allocator, item.record) catch return FtsError.OutOfMemory;
                    }
                    continue;
                }
                if (item.term[0] < 0x20) continue;
                if (std.mem.indexOf(u8, item.term, sub) != null) {
                    matching_records.append(self.allocator, item.record) catch return FtsError.OutOfMemory;
                }
            }
        }

        var doc_set: std.AutoHashMapUnmanaged(DocId, void) = .empty;
        defer doc_set.deinit(self.allocator);
        for (matching_records.items) |*rec| {
            var p_iter = try self.iterateRecord(rec);
            defer p_iter.deinit();
            while (p_iter.next() catch return FtsError.PostingError) |entry| {
                doc_set.put(self.allocator, entry.doc_id, {}) catch return FtsError.OutOfMemory;
            }
        }

        var out = self.allocator.alloc(DocId, doc_set.count()) catch return FtsError.OutOfMemory;
        var idx: usize = 0;
        var dit = doc_set.keyIterator();
        while (dit.next()) |doc_id| {
            out[idx] = doc_id.*;
            idx += 1;
        }
        return out;
    }

    fn addSubstringScores(
        self: *Self,
        sub: []const u8,
        weight: f32,
        scores: *DocScores,
        skip_existing: bool,
    ) FtsError!void {
        const docs = try self.collectSubstringDocIds(sub);
        defer self.allocator.free(docs);
        if (docs.len == 0) return;

        const lengths = try self.lookupLengths(docs);
        defer self.allocator.free(lengths);

        var live_df: u32 = 0;
        for (lengths) |len_opt| {
            if (len_opt != null) live_df += 1;
        }
        if (live_df == 0) return;

        for (docs, lengths) |doc_id, len_opt| {
            const doc_length = len_opt orelse continue;
            if (skip_existing and scores.contains(doc_id)) continue;
            const score = self.scorer.scoreTerm(self.doc_lengths.stats, 1, live_df, doc_length) * weight;
            const slot = scores.getOrPut(doc_id) catch return FtsError.OutOfMemory;
            slot.value_ptr.* = if (slot.found_existing) @max(slot.value_ptr.*, score) else score;
        }
    }

    /// Match documents where every `sub_term` of a compound query identifier
    /// co-occurs at the exact same token position (i.e. inside the same
    /// whitespace/punctuation-delimited identifier, such as `purchase_order`
    /// matching `PurchaseOrderService` or `PurchaseOrder` matching
    /// `get_purchase_order_v2`, without false-matching separate words in prose).
    fn addCompoundSubtokenScores(
        self: *Self,
        sub_terms: []const []const u8,
        scores: *DocScores,
        skip_existing: bool,
    ) FtsError!void {
        if (sub_terms.len < 2) return;

        const dict_records = self.allocator.alloc(DictionaryRecord, sub_terms.len) catch return FtsError.OutOfMemory;
        defer self.allocator.free(dict_records);

        var anchor_idx: usize = 0;
        for (sub_terms, 0..) |term, idx| {
            const rec = (self.dictionary.getRecord(term) catch return FtsError.DictionaryError) orelse return;
            if (!rec.hasPostings()) return;
            dict_records[idx] = rec;
            if (rec.entry.doc_freq < dict_records[anchor_idx].entry.doc_freq) {
                anchor_idx = idx;
            }
        }

        const Candidate = struct {
            positions: []u32,
            live: usize,
            doc_length: u32,
            score_sum: f32,
        };
        var candidates = std.AutoHashMap(DocId, Candidate).init(self.allocator);
        defer {
            var it = candidates.valueIterator();
            while (it.next()) |c| self.allocator.free(c.positions);
            candidates.deinit();
        }

        const anchor_rec = &dict_records[anchor_idx];
        const anchor_prepared = self.scorer.prepareTerm(self.doc_lengths.stats, anchor_rec.entry.doc_freq);
        {
            var iter = try self.iterateRecord(anchor_rec);
            defer iter.deinit();

            while (iter.nextWithPositions(self.allocator) catch return FtsError.PostingError) |entry| {
                const positions = @constCast(entry.positions orelse continue);
                if (positions.len == 0 or (skip_existing and scores.contains(entry.doc_id))) {
                    self.allocator.free(positions);
                    continue;
                }
                const doc_length = self.doc_lengths.getLength(entry.doc_id) catch {
                    self.allocator.free(positions);
                    continue;
                };
                const slot = candidates.getOrPut(entry.doc_id) catch {
                    self.allocator.free(positions);
                    return FtsError.OutOfMemory;
                };
                if (slot.found_existing) {
                    self.allocator.free(positions);
                    continue;
                }
                slot.value_ptr.* = .{
                    .positions = positions,
                    .live = positions.len,
                    .doc_length = doc_length,
                    .score_sum = anchor_prepared.score(entry.term_freq, doc_length),
                };
            }
        }

        for (dict_records, 0..) |*dict_rec, term_idx| {
            if (term_idx == anchor_idx) continue;
            if (candidates.count() == 0) break;

            var seen = std.AutoHashMap(DocId, void).init(self.allocator);
            defer seen.deinit();

            const prepared = self.scorer.prepareTerm(self.doc_lengths.stats, dict_rec.entry.doc_freq);
            var term_iter = try self.iterateRecord(dict_rec);
            defer term_iter.deinit();

            while (term_iter.nextWithPositions(self.allocator) catch return FtsError.PostingError) |entry| {
                defer if (entry.positions) |p| self.allocator.free(p);
                const candidate = candidates.getPtr(entry.doc_id) orelse continue;
                const positions = entry.positions orelse continue;
                if (seen.contains(entry.doc_id)) continue;

                var kept: usize = 0;
                for (candidate.positions[0..candidate.live]) |pos| {
                    if (std.sort.binarySearch(u32, positions, pos, orderU32) != null) {
                        candidate.positions[kept] = pos;
                        kept += 1;
                    }
                }
                candidate.live = kept;
                if (kept == 0) continue;

                seen.put(entry.doc_id, {}) catch return FtsError.OutOfMemory;
                candidate.score_sum += prepared.score(entry.term_freq, candidate.doc_length);
            }

            var drop: ArrayListUnmanaged(DocId) = .empty;
            defer drop.deinit(self.allocator);
            var it = candidates.iterator();
            while (it.next()) |c| {
                if (!seen.contains(c.key_ptr.*)) {
                    drop.append(self.allocator, c.key_ptr.*) catch return FtsError.OutOfMemory;
                }
            }
            for (drop.items) |doc_id| {
                const removed = candidates.fetchRemove(doc_id).?;
                self.allocator.free(removed.value.positions);
            }
        }

        const scale = query_mod.COMPOUND_SUBTOKEN_SCORE_WEIGHT / @as(f32, @floatFromInt(sub_terms.len));
        var cit = candidates.iterator();
        while (cit.next()) |c| {
            const doc_id = c.key_ptr.*;
            if (skip_existing and scores.contains(doc_id)) continue;
            const score = c.value_ptr.score_sum * scale;
            const slot = scores.getOrPut(doc_id) catch return FtsError.OutOfMemory;
            slot.value_ptr.* = if (slot.found_existing) @max(slot.value_ptr.*, score) else score;
        }
    }

    // ========================================================================
    // Phrase Search
    // ========================================================================

    /// Search for an exact phrase: `search` of the text in quotes. Needs an
    /// index that stores positions (`PhraseNeedsPositions` otherwise).
    pub fn searchPhrase(
        self: *Self,
        phrase_text: []const u8,
        limit: u32,
    ) FtsError![]ScoredDoc {
        var quoted: ArrayListUnmanaged(u8) = .empty;
        defer quoted.deinit(self.allocator);
        quoted.ensureTotalCapacity(self.allocator, phrase_text.len * 2 + 2) catch return FtsError.OutOfMemory;
        quoted.appendAssumeCapacity('"');
        for (phrase_text) |c| {
            if (c == '"' or c == '\\') quoted.appendAssumeCapacity('\\');
            quoted.appendAssumeCapacity(c);
        }
        quoted.appendAssumeCapacity('"');
        return self.search(quoted.items, limit);
    }

    /// Search for phrase with pre-tokenized terms
    ///
    /// A document matches when some occurrence of the first term is followed by
    /// each later term at the next positions in turn. The candidate start
    /// positions are narrowed term by term, so every term has to line up behind
    /// the same start; checking each term against any start independently would
    /// let "a b c" match "a b x a x c".
    fn searchPhraseTerms(self: *Self, terms: []const []const u8, limit: u32) FtsError![]ScoredDoc {
        if (terms.len < 2) {
            return &[_]ScoredDoc{};
        }

        // Look up every phrase term upfront so a missing term returns immediately
        // without scanning postings, and pick the rarest term to seed candidates.
        const dict_records = self.allocator.alloc(DictionaryRecord, terms.len) catch {
            return FtsError.OutOfMemory;
        };
        defer self.allocator.free(dict_records);

        var anchor_idx: usize = 0;
        for (terms, 0..) |term, idx| {
            const rec = (self.dictionary.getRecord(term) catch {
                return FtsError.DictionaryError;
            }) orelse return &[_]ScoredDoc{};
            if (!rec.hasPostings()) return &[_]ScoredDoc{};
            dict_records[idx] = rec;
            if (rec.entry.doc_freq < dict_records[anchor_idx].entry.doc_freq) {
                anchor_idx = idx;
            }
        }

        // Per document: the phrase's possible start positions (the first `live`
        // of `starts`), its cached doc_length, and the BM25 score accumulated so far.
        const Candidate = struct {
            starts: []u32,
            live: usize,
            doc_length: u32,
            score: f32,
        };
        var candidates = std.AutoHashMap(DocId, Candidate).init(self.allocator);
        defer {
            var it = candidates.valueIterator();
            while (it.next()) |c| self.allocator.free(c.starts);
            candidates.deinit();
        }

        const anchor_rec = &dict_records[anchor_idx];
        const anchor_offset: u32 = @intCast(anchor_idx);

        {
            var iter = try self.iterateRecord(anchor_rec);
            defer iter.deinit();

            while (iter.nextWithPositions(self.allocator) catch return FtsError.PostingError) |entry| {
                const positions = @constCast(entry.positions orelse continue);
                var live: usize = 0;
                for (positions) |pos| {
                    if (pos >= anchor_offset) {
                        positions[live] = pos - anchor_offset;
                        live += 1;
                    }
                }
                if (live == 0) {
                    self.allocator.free(positions);
                    continue;
                }
                const doc_length = self.doc_lengths.getLength(entry.doc_id) catch {
                    self.allocator.free(positions);
                    continue;
                };
                const slot = candidates.getOrPut(entry.doc_id) catch {
                    self.allocator.free(positions);
                    return FtsError.OutOfMemory;
                };
                if (slot.found_existing) {
                    self.allocator.free(positions);
                    continue;
                }
                slot.value_ptr.* = .{
                    .starts = positions,
                    .live = live,
                    .doc_length = doc_length,
                    .score = self.scorer.scoreTerm(
                        self.doc_lengths.stats,
                        entry.term_freq,
                        anchor_rec.entry.doc_freq,
                        doc_length,
                    ),
                };
            }
        }

        // Narrow the starts by every other term, which must sit `term_idx` places
        // after a start. A candidate this term's list does not name, or whose
        // starts all fail, is out.
        for (dict_records, 0..) |*dict_rec, term_idx| {
            if (term_idx == anchor_idx) continue;
            if (candidates.count() == 0) break;

            var seen = std.AutoHashMap(DocId, void).init(self.allocator);
            defer seen.deinit();

            var term_iter = try self.iterateRecord(dict_rec);
            defer term_iter.deinit();

            const offset_u32: u32 = @intCast(term_idx);
            while (term_iter.nextWithPositions(self.allocator) catch return FtsError.PostingError) |entry| {
                defer if (entry.positions) |p| self.allocator.free(p);
                const candidate = candidates.getPtr(entry.doc_id) orelse continue;
                const positions = entry.positions orelse continue;
                if (seen.contains(entry.doc_id)) continue;

                var kept: usize = 0;
                for (candidate.starts[0..candidate.live]) |start| {
                    const wanted, const ov = @addWithOverflow(start, offset_u32);
                    if (ov == 0 and std.sort.binarySearch(u32, positions, wanted, orderU32) != null) {
                        candidate.starts[kept] = start;
                        kept += 1;
                    }
                }
                candidate.live = kept;
                if (kept == 0) continue;

                seen.put(entry.doc_id, {}) catch return FtsError.OutOfMemory;
                candidate.score += self.scorer.scoreTerm(
                    self.doc_lengths.stats,
                    entry.term_freq,
                    dict_rec.entry.doc_freq,
                    candidate.doc_length,
                );
            }

            // Drop every candidate this term did not keep.
            var drop: ArrayListUnmanaged(DocId) = .empty;
            defer drop.deinit(self.allocator);
            var it = candidates.iterator();
            while (it.next()) |c| {
                if (!seen.contains(c.key_ptr.*)) {
                    drop.append(self.allocator, c.key_ptr.*) catch return FtsError.OutOfMemory;
                }
            }
            for (drop.items) |doc_id| {
                const removed = candidates.fetchRemove(doc_id).?;
                self.allocator.free(removed.value.starts);
            }
        }

        // Collect results
        var results: ArrayListUnmanaged(ScoredDoc) = .empty;
        errdefer results.deinit(self.allocator);

        var result_iter = candidates.iterator();
        while (result_iter.next()) |entry| {
            results.append(self.allocator, .{
                .doc_id = entry.key_ptr.*,
                .score = entry.value_ptr.score,
            }) catch {
                return FtsError.OutOfMemory;
            };
        }

        // Sort by score descending
        std.mem.sort(ScoredDoc, results.items, {}, ScoredDoc.lessThan);

        // Return top K
        const result_slice = results.toOwnedSlice(self.allocator) catch {
            return FtsError.OutOfMemory;
        };

        if (result_slice.len > limit) {
            const trimmed = self.allocator.alloc(ScoredDoc, limit) catch {
                self.allocator.free(result_slice);
                return FtsError.OutOfMemory;
            };
            @memcpy(trimmed, result_slice[0..limit]);
            self.allocator.free(result_slice);
            return trimmed;
        }
        return result_slice;
    }

    fn orderU32(a: u32, b: u32) std.math.Order {
        return std.math.order(a, b);
    }

    // ========================================================================
    // Statistics
    // ========================================================================

    /// Get FTS index statistics
    ///
    /// `unique_tokens` counts the dictionary, which is a walk over every term:
    /// the count used to come from a counter that restarted at every open.
    pub fn getStats(self: *Self) FtsError!FtsStats {
        const doc_stats = self.doc_lengths.getStats();
        return FtsStats{
            .total_docs = doc_stats.total_docs,
            .total_tokens = doc_stats.total_tokens,
            .unique_tokens = self.dictionary.countTerms() catch return FtsError.DictionaryError,
            .avg_doc_length = doc_stats.avg_doc_length,
        };
    }

    // ========================================================================
    // Advanced Search: Phrase Proximity, Quorum WAND, & Multi-Field BM25F
    // ========================================================================

    pub const AdvancedSearchOptions = struct {
        /// Soft phrase / positional proximity multiplier (`0.0` = disabled).
        proximity_boost: f32 = 0.0,
        /// Number of top lexical finalists rescored for positional proximity.
        proximity_window: u32 = 48,
        /// Fraction of query terms in `(0.0, 1.0]` required to match (`1.0` = strict AND).
        min_should_match: f32 = 1.0,
        /// Minimum query term count at which `< 1.0` quorum relaxes strict AND.
        quorum_min_terms: u32 = 3,
        /// Optional candidate filter pushed directly into posting-list scans.
        filter: ?Filter = null,
    };

    pub const FieldPostingEntry = struct {
        doc_id: DocId,
        term_freq: u32,
        doc_length: u32,
    };

    pub const FieldTermSlice = struct {
        doc_freq: u32,
        entries: []FieldPostingEntry,

        pub fn deinit(self: *FieldTermSlice, allocator: Allocator) void {
            allocator.free(self.entries);
        }
    };

    pub fn corpusStats(self: *const Self) scorer_mod.DocStats {
        return self.doc_lengths.stats;
    }

    pub fn getDictionaryRecord(self: *Self, term: []const u8) FtsError!?DictionaryRecord {
        const rec = (self.dictionary.getRecord(term) catch return FtsError.DictionaryError) orelse return null;
        if (!rec.hasPostings()) return null;
        return rec;
    }

    pub fn lookupDocLengths(self: *Self, allocator: Allocator, doc_ids: []const DocId) FtsError![]?u32 {
        const lengths = allocator.alloc(?u32, doc_ids.len) catch return FtsError.OutOfMemory;
        errdefer allocator.free(lengths);
        if (doc_ids.len == 0) return lengths;
        const order = allocator.alloc(u32, doc_ids.len) catch return FtsError.OutOfMemory;
        defer allocator.free(order);
        self.doc_lengths.getLengths(doc_ids, lengths, order) catch |err| return switch (err) {
            error.OutOfMemory => FtsError.OutOfMemory,
            else => FtsError.ScorerError,
        };
        return lengths;
    }

    /// Read filtered `(doc_id, term_freq, doc_length)` triples for `term` in one
    /// sorted `fts_lengths` pass, for multi-field Robertson `BM25F` scoring.
    pub fn readTermSliceFiltered(
        self: *Self,
        allocator: Allocator,
        term: []const u8,
        filter: ?Filter,
    ) FtsError!?FieldTermSlice {
        const rec = (self.dictionary.getRecord(term) catch return FtsError.DictionaryError) orelse return null;
        if (!rec.hasPostings()) return null;

        var postings = try self.readRecordPostingsFiltered(&rec, filter);
        defer postings.deinit(self.allocator);
        if (postings.len == 0) return null;

        const doc_ids = postings.items(.doc_id);
        const term_freqs = postings.items(.term_freq);
        const lengths = try self.lookupLengths(doc_ids);
        defer self.allocator.free(lengths);

        var list: ArrayListUnmanaged(FieldPostingEntry) = .empty;
        errdefer list.deinit(allocator);
        list.ensureTotalCapacity(allocator, postings.len) catch return FtsError.OutOfMemory;

        for (doc_ids, term_freqs, lengths) |doc_id, tf, len_opt| {
            const dl = len_opt orelse continue;
            list.appendAssumeCapacity(.{
                .doc_id = doc_id,
                .term_freq = tf,
                .doc_length = dl,
            });
        }

        const owned = list.toOwnedSlice(allocator) catch return FtsError.OutOfMemory;
        return .{
            .doc_freq = rec.entry.doc_freq,
            .entries = owned,
        };
    }

    /// Extract ordered analyzed query terms for positional proximity & quorum scoring.
    pub fn extractAnalyzedTerms(
        self: *Self,
        arena: Allocator,
        query_text: []const u8,
    ) FtsError![]const []const u8 {
        const parsed = try self.parseQuery(arena, query_text);
        if (parsed.branches.len == 0) return &.{};
        var out: ArrayListUnmanaged([]const u8) = .empty;
        for (parsed.branches[0].required) |unit| {
            switch (unit) {
                .term => |t| out.append(arena, t) catch return FtsError.OutOfMemory,
                .term_substr => |ts| out.append(arena, ts.term) catch return FtsError.OutOfMemory,
                .term_compound => |tc| {
                    if (tc.sub_terms.len > 0) {
                        for (tc.sub_terms) |st| {
                            out.append(arena, st) catch return FtsError.OutOfMemory;
                        }
                    } else {
                        out.append(arena, tc.term) catch return FtsError.OutOfMemory;
                    }
                },
                .phrase => |ph| {
                    for (ph) |pt| {
                        out.append(arena, pt) catch return FtsError.OutOfMemory;
                    }
                },
                .fuzzy => |fz| out.append(arena, fz.term) catch return FtsError.OutOfMemory,
                .prefix, .infix => {},
            }
        }
        return out.toOwnedSlice(arena) catch return FtsError.OutOfMemory;
    }

    /// Compute normalized positional proximity factors in `[0.0, 1.0]` for a small
    /// set of finalist `doc_ids` without allocating positions for non-finalist docs.
    /// Combines ordered adjacent-pair gap inverse (`0.70`) and minimum covering
    /// token-window compactness (`0.30`).
    pub fn computeProximityFactors(
        self: *Self,
        terms: []const []const u8,
        doc_ids: []const DocId,
        out_factors: []f32,
    ) FtsError!void {
        std.debug.assert(out_factors.len == doc_ids.len);
        @memset(out_factors, 0.0);
        if (terms.len < 2 or doc_ids.len == 0) return;
        if (!(try self.positionsStored())) return;

        var pos_arena = std.heap.ArenaAllocator.init(self.allocator);
        defer pos_arena.deinit();
        const arena = pos_arena.allocator();

        var wanted: std.AutoHashMapUnmanaged(DocId, u32) = .empty;
        wanted.ensureTotalCapacity(arena, @intCast(doc_ids.len)) catch return FtsError.OutOfMemory;
        for (doc_ids, 0..) |did, idx| {
            wanted.putAssumeCapacity(did, @intCast(idx));
        }
        const target_count = wanted.count();
        if (target_count == 0) return;

        const grid_len = doc_ids.len * terms.len;
        const pos_grid = arena.alloc(?[]const u32, grid_len) catch return FtsError.OutOfMemory;
        @memset(pos_grid, null);

        for (terms, 0..) |term, term_idx| {
            const rec = (self.dictionary.getRecord(term) catch return FtsError.DictionaryError) orelse continue;
            if (!rec.hasPostings()) continue;

            var iter = try self.iterateRecord(&rec);
            defer iter.deinit();

            var found: usize = 0;
            while (found < target_count) {
                const entry = (iter.nextFilteredPositions(arena, &wanted) catch return FtsError.PostingError) orelse break;
                const slot = wanted.get(entry.doc_id) orelse continue;
                const cell = &pos_grid[@as(usize, slot) * terms.len + term_idx];
                if (cell.* == null) {
                    cell.* = entry.positions;
                    found += 1;
                }
            }
        }

        const active_lists = arena.alloc([]const u32, terms.len) catch return FtsError.OutOfMemory;
        const cursors = arena.alloc(usize, terms.len) catch return FtsError.OutOfMemory;

        for (0..doc_ids.len) |slot| {
            const row = pos_grid[slot * terms.len ..][0..terms.len];

            // 1. Ordered adjacent bigram/near-bigram proximity: reward `1 / gap` for `1 <= q - p <= 12`.
            var ordered_sum: f32 = 0.0;
            for (0..terms.len - 1) |k| {
                const p_list = row[k] orelse continue;
                const q_list = row[k + 1] orelse continue;
                if (p_list.len == 0 or q_list.len == 0) continue;

                var min_gap: u32 = std.math.maxInt(u32);
                var qi: usize = 0;
                for (p_list) |p| {
                    while (qi < q_list.len and q_list[qi] <= p) : (qi += 1) {}
                    if (qi >= q_list.len) break;
                    const gap = q_list[qi] - p;
                    if (gap < min_gap) {
                        min_gap = gap;
                        if (min_gap == 1) break;
                    }
                }
                if (min_gap >= 1 and min_gap <= 12) {
                    ordered_sum += 1.0 / @as(f32, @floatFromInt(min_gap));
                }
            }
            const ordered_score = ordered_sum / @as(f32, @floatFromInt(terms.len - 1));

            // 2. Minimum covering window across all matched terms in the document.
            var active_count: usize = 0;
            for (row) |maybe_list| {
                if (maybe_list) |lst| {
                    if (lst.len > 0) {
                        active_lists[active_count] = lst;
                        cursors[active_count] = 0;
                        active_count += 1;
                    }
                }
            }

            var span_score: f32 = 0.0;
            if (active_count >= 2) {
                var min_span: u32 = std.math.maxInt(u32);
                while (true) {
                    var min_val: u32 = std.math.maxInt(u32);
                    var max_val: u32 = 0;
                    var min_idx: usize = 0;
                    for (0..active_count) |c| {
                        const v = active_lists[c][cursors[c]];
                        if (v < min_val) {
                            min_val = v;
                            min_idx = c;
                        }
                        if (v > max_val) {
                            max_val = v;
                        }
                    }
                    const span = max_val - min_val;
                    if (span < min_span) {
                        min_span = span;
                        if (@as(usize, min_span) + 1 <= active_count) break;
                    }
                    cursors[min_idx] += 1;
                    if (cursors[min_idx] >= active_lists[min_idx].len) break;
                }
                const span_width: usize = @as(usize, min_span) + 1;
                const excess: usize = if (span_width > active_count) span_width - active_count else 0;
                const coverage = @as(f32, @floatFromInt(active_count)) / @as(f32, @floatFromInt(terms.len));
                span_score = coverage / (1.0 + 0.5 * @as(f32, @floatFromInt(excess)));
            }

            out_factors[slot] = 0.70 * ordered_score + 0.30 * span_score;
        }
    }

    /// Pigeonhole-pruned WAND Quorum search: requires at least `min_required` unique
    /// query terms to match. Only the `(m_present - req + 1)` rarest posting lists
    /// can seed candidates, eliminating common-term scan noise while avoiding the
    /// 0-hit cliff of 100% AND on multi-word natural-language queries.
    pub fn searchMultiTermQuorum(
        self: *Self,
        raw_terms: []const []const u8,
        min_required: usize,
        limit: u32,
        filter: ?Filter,
    ) FtsError![]ScoredDoc {
        if (raw_terms.len == 0 or limit == 0) return &[_]ScoredDoc{};

        // Deduplicate query terms while preserving order.
        var unique_list: ArrayListUnmanaged([]const u8) = .empty;
        defer unique_list.deinit(self.allocator);
        outer: for (raw_terms) |t| {
            for (unique_list.items) |existing| {
                if (std.mem.eql(u8, existing, t)) continue :outer;
            }
            unique_list.append(self.allocator, t) catch return FtsError.OutOfMemory;
        }
        const terms = unique_list.items;
        if (terms.len == 1) return self.searchSingleTerm(terms[0], limit, filter);

        const req = @max(@as(usize, 1), @min(terms.len, min_required));
        if (req >= terms.len) {
            return self.searchMultiTermAnd(terms, limit, filter);
        }

        const SearchTermInfo = struct {
            term: []const u8,
            record: DictionaryRecord,
            prepared: scorer_mod.PreparedTermScorer,
        };

        var present_list: ArrayListUnmanaged(SearchTermInfo) = .empty;
        defer present_list.deinit(self.allocator);

        for (terms) |term| {
            const rec = (self.dictionary.getRecord(term) catch return FtsError.DictionaryError) orelse continue;
            if (!rec.hasPostings()) continue;
            present_list.append(self.allocator, .{
                .term = term,
                .record = rec,
                .prepared = self.scorer.prepareTerm(self.doc_lengths.stats, rec.entry.doc_freq),
            }) catch return FtsError.OutOfMemory;
        }

        const m = present_list.items.len;
        if (m < req) return &[_]ScoredDoc{};

        // Sort rarest first (highest IDF, smallest posting list).
        std.mem.sort(SearchTermInfo, present_list.items, {}, struct {
            fn lessThan(_: void, a: SearchTermInfo, b: SearchTermInfo) bool {
                return a.record.entry.doc_freq < b.record.entry.doc_freq;
            }
        }.lessThan);

        // Pigeonhole bound: any document matching >= `req` of `m` terms MUST appear
        // in at least one of the first `m - req + 1` rarest posting lists!
        const max_seed_idx = m - req;
        const total_docs = self.doc_lengths.stats.total_docs;
        const common_df_cutoff: u64 = if (total_docs >= 20) total_docs / 5 else std.math.maxInt(u64);
        const seed_cap: usize = @max(@as(usize, limit) * 4, 64);

        const Candidate = struct {
            doc_id: DocId,
            matched: u32,
            last_term: u32,
        };

        var candidates: ArrayListUnmanaged(Candidate) = .empty;
        defer candidates.deinit(self.allocator);
        var term_freqs: ArrayListUnmanaged(u32) = .empty;
        defer term_freqs.deinit(self.allocator);
        var slot_by_doc: std.AutoHashMapUnmanaged(DocId, u32) = .empty;
        defer slot_by_doc.deinit(self.allocator);

        const rarest_idf = present_list.items[0].prepared.idf;
        const tail_stop_df: u64 = if (total_docs >= 32) @max(@as(u64, 256), total_docs / 4) else std.math.maxInt(u64);
        var satisfied_count: usize = 0;

        for (present_list.items, 0..) |*info, term_idx| {
            var can_seed = term_idx <= max_seed_idx;
            if (can_seed and term_idx > 0 and candidates.items.len >= seed_cap and info.record.entry.doc_freq > common_df_cutoff) {
                can_seed = false;
            }
            const remaining_including_this: u32 = @intCast(m - term_idx);
            if (!can_seed) {
                if (candidates.items.len == 0) break;
                // MaxScore tail pruning: once high-IDF terms already satisfied quorum (`satisfied_count > 0`),
                // skip scanning corpus-wide stop-like lists (>25% DF, <25% of rarest IDF; or single survivor).
                if (satisfied_count > 0 and
                    (candidates.items.len == 1 or
                        (info.record.entry.doc_freq > tail_stop_df and info.prepared.idf < 0.25 * rarest_idf)))
                {
                    continue;
                }
            }

            var iter = try self.iterateRecord(&info.record);
            defer iter.deinit();

            const tag_u32: u32 = @intCast(term_idx + 1);
            while (iter.next() catch return FtsError.PostingError) |entry| {
                if (can_seed) {
                    if (filter) |f| {
                        if (!f.allows(entry.doc_id)) continue;
                    }
                    const gop = slot_by_doc.getOrPut(self.allocator, entry.doc_id) catch return FtsError.OutOfMemory;
                    if (!gop.found_existing) {
                        const new_slot: u32 = @intCast(candidates.items.len);
                        gop.value_ptr.* = new_slot;
                        candidates.append(self.allocator, .{
                            .doc_id = entry.doc_id,
                            .matched = 1,
                            .last_term = tag_u32,
                        }) catch return FtsError.OutOfMemory;
                        if (req <= 1) satisfied_count += 1;
                        const row = term_freqs.addManyAsSlice(self.allocator, m) catch return FtsError.OutOfMemory;
                        @memset(row, 0);
                        row[term_idx] = entry.term_freq;
                    } else {
                        const slot = gop.value_ptr.*;
                        const cand = &candidates.items[slot];
                        if (cand.last_term == tag_u32) continue;
                        cand.last_term = tag_u32;
                        cand.matched += 1;
                        if (@as(usize, cand.matched) == req) satisfied_count += 1;
                        term_freqs.items[@as(usize, slot) * m + term_idx] = entry.term_freq;
                    }
                } else {
                    const slot = slot_by_doc.get(entry.doc_id) orelse continue;
                    const cand = &candidates.items[slot];
                    if (cand.last_term == tag_u32) continue;
                    if (@as(usize, cand.matched + remaining_including_this) < req) continue;
                    cand.last_term = tag_u32;
                    cand.matched += 1;
                    if (@as(usize, cand.matched) == req) satisfied_count += 1;
                    term_freqs.items[@as(usize, slot) * m + term_idx] = entry.term_freq;
                }
            }
        }

        var match_ids: ArrayListUnmanaged(DocId) = .empty;
        defer match_ids.deinit(self.allocator);
        var match_slots: ArrayListUnmanaged(u32) = .empty;
        defer match_slots.deinit(self.allocator);

        for (candidates.items, 0..) |cand, slot| {
            if (@as(usize, cand.matched) < req) continue;
            match_ids.append(self.allocator, cand.doc_id) catch return FtsError.OutOfMemory;
            match_slots.append(self.allocator, @intCast(slot)) catch return FtsError.OutOfMemory;
        }
        if (match_ids.items.len == 0) return &[_]ScoredDoc{};

        var top = try TopK.init(self.allocator, limit, match_ids.items.len);
        defer top.deinit(self.allocator);

        const total_q_f: f32 = @floatFromInt(terms.len);
        var all_prunable = true;
        for (present_list.items) |*info| {
            if (!info.prepared.canPruneUpperBound()) {
                all_prunable = false;
                break;
            }
        }

        const prune_min = @max(@as(usize, @min(limit, 1 << 20)) * 4, 64);
        if (limit < std.math.maxInt(u32) and match_ids.items.len > prune_min and all_prunable) {
            const seed_len = @min(match_ids.items.len, @max(@as(usize, limit) * 2, 32));
            const seed_lengths = try self.lookupLengths(match_ids.items[0..seed_len]);
            defer self.allocator.free(seed_lengths);

            for (match_ids.items[0..seed_len], match_slots.items[0..seed_len], seed_lengths) |doc_id, slot, len_opt| {
                const dl = len_opt orelse continue;
                const row = term_freqs.items[@as(usize, slot) * m ..][0..m];
                var bm25_sum: f32 = 0.0;
                for (present_list.items, row) |*info, tf| {
                    if (tf == 0) continue;
                    bm25_sum += info.prepared.score(tf, dl);
                }
                const coord = 0.70 + 0.30 * (@as(f32, @floatFromInt(candidates.items[slot].matched)) / total_q_f);
                top.add(.{ .doc_id = doc_id, .score = bm25_sum * coord });
            }

            var cand_ids: ArrayListUnmanaged(DocId) = .empty;
            defer cand_ids.deinit(self.allocator);
            var cand_slots: ArrayListUnmanaged(u32) = .empty;
            defer cand_slots.deinit(self.allocator);

            for (match_ids.items[seed_len..], match_slots.items[seed_len..]) |doc_id, slot| {
                const row = term_freqs.items[@as(usize, slot) * m ..][0..m];
                var max_bm25: f32 = 0.0;
                for (present_list.items, row) |*info, tf| {
                    if (tf == 0) continue;
                    max_bm25 += info.prepared.maxScore(tf);
                }
                const coord = 0.70 + 0.30 * (@as(f32, @floatFromInt(candidates.items[slot].matched)) / total_q_f);
                if (!top.canBeatRoot(max_bm25 * coord)) continue;
                cand_ids.append(self.allocator, doc_id) catch return FtsError.OutOfMemory;
                cand_slots.append(self.allocator, slot) catch return FtsError.OutOfMemory;
            }

            if (cand_ids.items.len > 0) {
                const cand_lengths = try self.lookupLengths(cand_ids.items);
                defer self.allocator.free(cand_lengths);
                for (cand_ids.items, cand_slots.items, cand_lengths) |doc_id, slot, len_opt| {
                    const dl = len_opt orelse continue;
                    const row = term_freqs.items[@as(usize, slot) * m ..][0..m];
                    var bm25_sum: f32 = 0.0;
                    for (present_list.items, row) |*info, tf| {
                        if (tf == 0) continue;
                        bm25_sum += info.prepared.score(tf, dl);
                    }
                    const coord = 0.70 + 0.30 * (@as(f32, @floatFromInt(candidates.items[slot].matched)) / total_q_f);
                    top.add(.{ .doc_id = doc_id, .score = bm25_sum * coord });
                }
            }
            return top.finish(self.allocator);
        }

        const lengths = try self.lookupLengths(match_ids.items);
        defer self.allocator.free(lengths);

        for (match_ids.items, match_slots.items, lengths) |doc_id, slot, len_opt| {
            const dl = len_opt orelse continue;
            const row = term_freqs.items[@as(usize, slot) * m ..][0..m];
            var bm25_sum: f32 = 0.0;
            for (present_list.items, row) |*info, tf| {
                if (tf == 0) continue;
                bm25_sum += info.prepared.score(tf, dl);
            }
            const coord = 0.70 + 0.30 * (@as(f32, @floatFromInt(candidates.items[slot].matched)) / total_q_f);
            top.add(.{ .doc_id = doc_id, .score = bm25_sum * coord });
        }

        return top.finish(self.allocator);
    }

    /// Search with optional Quorum WAND relaxation and top-window positional
    /// phrase proximity boosting.
    pub fn searchAdvanced(
        self: *Self,
        query_text: []const u8,
        limit: u32,
        opts: AdvancedSearchOptions,
    ) FtsError![]ScoredDoc {
        if (limit == 0) return &[_]ScoredDoc{};

        var arena_state = std.heap.ArenaAllocator.init(self.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        const parsed = try self.parseQuery(arena, query_text);
        if (parsed.branches.len == 0) return &[_]ScoredDoc{};

        const need_prox = opts.proximity_boost > 0.0 and (try self.positionsStored());
        const fetch_limit: u32 = if (need_prox and limit < std.math.maxInt(u32))
            @max(limit, @min(opts.proximity_window, 256))
        else
            limit;

        // Check if query is a single non-exclusion plain/compound branch eligible for Quorum WAND.
        var analyzed_terms: []const []const u8 = &.{};
        var can_quorum = false;
        if (parsed.branches.len == 1 and parsed.branches[0].excluded.len == 0) {
            var plain_only = true;
            var tlist: ArrayListUnmanaged([]const u8) = .empty;
            for (parsed.branches[0].required) |u| {
                switch (u) {
                    .term => |t| tlist.append(arena, t) catch return FtsError.OutOfMemory,
                    .term_substr => |ts| {
                        plain_only = false;
                        tlist.append(arena, ts.term) catch return FtsError.OutOfMemory;
                    },
                    .term_compound => |tc| {
                        if (tc.sub_terms.len > 0) {
                            for (tc.sub_terms) |st| tlist.append(arena, st) catch return FtsError.OutOfMemory;
                        } else {
                            tlist.append(arena, tc.term) catch return FtsError.OutOfMemory;
                        }
                    },
                    .phrase => |ph| {
                        plain_only = false;
                        for (ph) |pt| tlist.append(arena, pt) catch return FtsError.OutOfMemory;
                    },
                    else => plain_only = false,
                }
            }
            analyzed_terms = tlist.items;
            if (plain_only and opts.min_should_match < 1.0 and analyzed_terms.len >= @max(@as(usize, 2), opts.quorum_min_terms)) {
                can_quorum = true;
            }
        } else {
            analyzed_terms = try self.extractAnalyzedTerms(arena, query_text);
        }

        const raw_hits = if (can_quorum) blk: {
            const ratio = std.math.clamp(opts.min_should_match, 0.01, 1.0);
            var present_unique: ArrayListUnmanaged([]const u8) = .empty;
            var min_df: u64 = std.math.maxInt(u64);
            outer_q: for (analyzed_terms) |qt| {
                for (present_unique.items) |ex| {
                    if (std.mem.eql(u8, ex, qt)) continue :outer_q;
                }
                if (self.getDictionaryRecord(qt) catch null) |rec| {
                    present_unique.append(arena, qt) catch return FtsError.OutOfMemory;
                    if (rec.entry.doc_freq < min_df) min_df = rec.entry.doc_freq;
                }
            }
            const mp = present_unique.items.len;
            if (mp == 0) break :blk @as([]ScoredDoc, &[_]ScoredDoc{});
            const total_docs = self.doc_lengths.stats.total_docs;
            if (total_docs >= 20 and ((mp == 1 and analyzed_terms.len >= 3) or (mp == 2 and analyzed_terms.len >= 5)) and min_df > total_docs / 4) {
                break :blk @as([]ScoredDoc, &[_]ScoredDoc{});
            }
            const all_common = total_docs >= 20 and min_df > total_docs / 10;
            const req: usize = if (mp == 1)
                1
            else if (mp == 2)
                (if (ratio <= 0.55 and !all_common) 1 else 2)
            else
                @max(
                    @as(usize, 2),
                    @min(mp, @as(usize, @intFromFloat(@ceil(ratio * @as(f32, @floatFromInt(mp)))))),
                );
            break :blk try self.searchMultiTermQuorum(present_unique.items, req, fetch_limit, opts.filter);
        } else try self.searchQueryFiltered(parsed, fetch_limit, opts.filter);

        if (!need_prox or raw_hits.len <= 1 or analyzed_terms.len < 2) {
            if (raw_hits.len <= limit) return raw_hits;
            const trimmed = self.allocator.alloc(ScoredDoc, limit) catch {
                self.freeResults(raw_hits);
                return FtsError.OutOfMemory;
            };
            @memcpy(trimmed, raw_hits[0..limit]);
            self.freeResults(raw_hits);
            return trimmed;
        }

        // Rescore top `raw_hits` finalists using positional proximity.
        const doc_ids = arena.alloc(DocId, raw_hits.len) catch {
            self.freeResults(raw_hits);
            return FtsError.OutOfMemory;
        };
        const prox_factors = arena.alloc(f32, raw_hits.len) catch {
            self.freeResults(raw_hits);
            return FtsError.OutOfMemory;
        };
        for (raw_hits, doc_ids) |h, *did| did.* = h.doc_id;

        self.computeProximityFactors(analyzed_terms, doc_ids, prox_factors) catch |err| {
            self.freeResults(raw_hits);
            return err;
        };

        for (raw_hits, prox_factors) |*h, pf| {
            h.score *= (1.0 + opts.proximity_boost * pf);
        }
        std.mem.sort(ScoredDoc, raw_hits, {}, ScoredDoc.lessThan);

        if (raw_hits.len <= limit) return raw_hits;
        const trimmed = self.allocator.alloc(ScoredDoc, limit) catch {
            self.freeResults(raw_hits);
            return FtsError.OutOfMemory;
        };
        @memcpy(trimmed, raw_hits[0..limit]);
        self.freeResults(raw_hits);
        return trimmed;
    }
};

// ============================================================================
// Tests
// ============================================================================

test "fts index basic" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_fts_index_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var dict_tree = try BTree.init(allocator, &bp);
    var lengths_tree = try BTree.init(allocator, &bp);

    var index = FtsIndex.init(allocator, &bp, &dict_tree, &lengths_tree, null, .{}, .big);

    // Index some documents
    const doc1_tokens = try index.indexDocument(1, "The quick brown fox jumps over the lazy dog");
    try std.testing.expect(doc1_tokens > 0);

    const doc2_tokens = try index.indexDocument(2, "A quick brown rabbit hops through the garden");
    try std.testing.expect(doc2_tokens > 0);

    const doc3_tokens = try index.indexDocument(3, "The lazy cat sleeps all day");
    try std.testing.expect(doc3_tokens > 0);

    // Check stats
    const stats = try index.getStats();
    try std.testing.expectEqual(@as(u64, 3), stats.total_docs);
    try std.testing.expect(stats.unique_tokens > 0);

    // Search for "quick"
    const results1 = try index.search("quick", 10);
    defer index.freeResults(results1);
    try std.testing.expectEqual(@as(usize, 2), results1.len); // doc1 and doc2

    // Search for "lazy"
    const results2 = try index.search("lazy", 10);
    defer index.freeResults(results2);
    try std.testing.expectEqual(@as(usize, 2), results2.len); // doc1 and doc3

    // Search for multi-term "quick brown"
    const results3 = try index.search("quick brown", 10);
    defer index.freeResults(results3);
    try std.testing.expectEqual(@as(usize, 2), results3.len); // doc1 and doc2 have both

    // Search for non-existent term
    const results4 = try index.search("elephant", 10);
    defer index.freeResults(results4);
    try std.testing.expectEqual(@as(usize, 0), results4.len);
}

test "fts indexDocument survives large (>=9 KiB) documents" {
    // Regression: a ~9 KiB document tripped an integer-overflow panic
    // somewhere in the tokenize→posting→dictionary pipeline when called
    // from nullclaw's memory engine (SOUL.md → AGENTS.md scaffold).
    // This test indexes progressively larger synthetic documents and
    // asserts that each completes cleanly so the panic surfaces in CI.
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_fts_large_doc_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var dict_tree = try BTree.init(allocator, &bp);
    var lengths_tree = try BTree.init(allocator, &bp);

    var index = FtsIndex.init(allocator, &bp, &dict_tree, &lengths_tree, null, .{}, .big);

    // Build a synthetic document whose token vocabulary and total token
    // count both scale with `word_count`, so any cumulative-state bug in
    // posting lists, dictionary BTree inserts, or skip-pointer rollover
    // becomes visible.
    var doc: std.ArrayListUnmanaged(u8) = .empty;
    defer doc.deinit(allocator);

    const sizes = [_]usize{ 256, 1024, 4096, 9242, 16384 };
    var doc_id: u64 = 1;
    for (sizes) |target_bytes| {
        doc.clearRetainingCapacity();
        var seed: usize = 0;
        while (doc.items.len < target_bytes) : (seed += 1) {
            // Vocabulary grows with seed (`wordXXXX`), so each run adds
            // fresh dictionary entries plus repeats of earlier words.
            var word_buf: [32]u8 = undefined;
            const word = std.fmt.bufPrint(&word_buf, "word{d} ", .{seed}) catch unreachable;
            try doc.appendSlice(allocator, word);
        }
        const n = try index.indexDocument(doc_id, doc.items[0..@min(doc.items.len, target_bytes)]);
        try std.testing.expect(n > 0);
        doc_id += 1;
    }

    const stats = try index.getStats();
    try std.testing.expect(stats.total_docs == sizes.len);
}

test "fts OR query" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_fts_or_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var dict_tree = try BTree.init(allocator, &bp);
    var lengths_tree = try BTree.init(allocator, &bp);

    var index = FtsIndex.init(allocator, &bp, &dict_tree, &lengths_tree, null, .{}, .big);

    // Index documents with distinct terms
    _ = try index.indexDocument(1, "apple banana cherry");
    _ = try index.indexDocument(2, "banana date elderberry");
    _ = try index.indexDocument(3, "cherry fig grape");
    _ = try index.indexDocument(4, "date apple fig");

    // OR search: "apple banana" should match docs 1, 2, 4
    // doc1 has both, doc2 has banana, doc4 has apple
    const results1 = try index.searchOr("apple banana", 10);
    defer index.freeResults(results1);
    try std.testing.expectEqual(@as(usize, 3), results1.len);

    // AND search: "apple banana" should match only doc1
    const results2 = try index.search("apple banana", 10);
    defer index.freeResults(results2);
    try std.testing.expectEqual(@as(usize, 1), results2.len);
    try std.testing.expectEqual(@as(DocId, 1), results2[0].doc_id);

    // OR with non-existent term: "apple zebra" should match docs 1, 4
    const results3 = try index.searchOr("apple zebra", 10);
    defer index.freeResults(results3);
    try std.testing.expectEqual(@as(usize, 2), results3.len);
}

test "fts NOT query (exclusions)" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_fts_not_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var dict_tree = try BTree.init(allocator, &bp);
    var lengths_tree = try BTree.init(allocator, &bp);

    var index = FtsIndex.init(allocator, &bp, &dict_tree, &lengths_tree, null, .{}, .big);

    // Index documents
    _ = try index.indexDocument(1, "apple banana cherry");
    _ = try index.indexDocument(2, "apple date elderberry");
    _ = try index.indexDocument(3, "apple fig grape");
    _ = try index.indexDocument(4, "banana cherry date");

    // Search "apple" without exclusion: should match 1, 2, 3
    const results1 = try index.search("apple", 10);
    defer index.freeResults(results1);
    try std.testing.expectEqual(@as(usize, 3), results1.len);

    // Search "apple -banana": should match 2, 3 (exclude 1 which has banana)
    const results2 = try index.searchWithMode("apple -banana", .@"and", 10);
    defer index.freeResults(results2);
    try std.testing.expectEqual(@as(usize, 2), results2.len);

    // Verify neither result is doc1
    for (results2) |doc| {
        try std.testing.expect(doc.doc_id != 1);
    }

    // Search "apple -banana -fig": should match only doc2
    const results3 = try index.searchWithMode("apple -banana -fig", .@"and", 10);
    defer index.freeResults(results3);
    try std.testing.expectEqual(@as(usize, 1), results3.len);
    try std.testing.expectEqual(@as(DocId, 2), results3[0].doc_id);
}

test "fts phrase query" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_fts_phrase_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var dict_tree = try BTree.init(allocator, &bp);
    var lengths_tree = try BTree.init(allocator, &bp);

    // Enable position storage for phrase queries
    var index = FtsIndex.init(allocator, &bp, &dict_tree, &lengths_tree, null, .{
        .store_positions = true,
    }, .big);

    // Index documents with specific word ordering
    _ = try index.indexDocument(1, "quick brown fox"); // has "quick brown"
    _ = try index.indexDocument(2, "brown quick dog"); // has both but NOT adjacent as "quick brown"
    _ = try index.indexDocument(3, "the quick brown rabbit"); // has "quick brown"
    _ = try index.indexDocument(4, "very brown and quick"); // has both but NOT adjacent

    // Phrase search "quick brown" should only match docs where words are adjacent
    const results1 = try index.searchPhrase("quick brown", 10);
    defer index.freeResults(results1);

    // Should match doc1 and doc3 (where "quick brown" appears as a phrase)
    try std.testing.expectEqual(@as(usize, 2), results1.len);

    // Verify results are doc1 and doc3
    var found_doc1 = false;
    var found_doc3 = false;
    for (results1) |doc| {
        if (doc.doc_id == 1) found_doc1 = true;
        if (doc.doc_id == 3) found_doc3 = true;
    }
    try std.testing.expect(found_doc1);
    try std.testing.expect(found_doc3);

    // Compare with AND search which should match all 4 docs
    const results2 = try index.search("quick brown", 10);
    defer index.freeResults(results2);
    try std.testing.expectEqual(@as(usize, 4), results2.len);
}

test "fts quoted phrase syntax" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_fts_quoted_phrase_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var dict_tree = try BTree.init(allocator, &bp);
    var lengths_tree = try BTree.init(allocator, &bp);

    // Enable position storage for phrase queries
    var index = FtsIndex.init(allocator, &bp, &dict_tree, &lengths_tree, null, .{
        .store_positions = true,
    }, .big);

    // Index documents
    _ = try index.indexDocument(1, "quick brown fox jumps");
    _ = try index.indexDocument(2, "brown quick dog runs");
    _ = try index.indexDocument(3, "the quick brown rabbit hops");
    _ = try index.indexDocument(4, "lazy brown dog sleeps");

    // Test 1: Quoted phrase "quick brown" via searchWithMode
    // Should match doc1 and doc3 where "quick brown" appears adjacently
    const results1 = try index.searchWithMode("\"quick brown\"", .@"and", 10);
    defer index.freeResults(results1);
    try std.testing.expectEqual(@as(usize, 2), results1.len);

    // Test 2: Quoted phrase with additional term: "quick brown" jumps
    // Should match doc1 (has both phrase AND term "jumps")
    const results2 = try index.searchWithMode("\"quick brown\" jumps", .@"and", 10);
    defer index.freeResults(results2);
    try std.testing.expectEqual(@as(usize, 1), results2.len);
    try std.testing.expectEqual(@as(DocId, 1), results2[0].doc_id);

    // Test 3: Quoted phrase with exclusion: "quick brown" -fox
    // Should match doc3 (has phrase, excludes doc1 with "fox")
    const results3 = try index.searchWithMode("\"quick brown\" -fox", .@"and", 10);
    defer index.freeResults(results3);
    try std.testing.expectEqual(@as(usize, 1), results3.len);
    try std.testing.expectEqual(@as(DocId, 3), results3[0].doc_id);

    // Test 4: Single word in quotes treated as regular term
    // "fox" should match doc1
    const results4 = try index.searchWithMode("\"fox\"", .@"and", 10);
    defer index.freeResults(results4);
    try std.testing.expectEqual(@as(usize, 1), results4.len);
    try std.testing.expectEqual(@as(DocId, 1), results4[0].doc_id);

    // Test 5: OR mode with quoted phrase
    // "quick brown" OR dog should match doc1, doc2, doc3, doc4
    const results5 = try index.searchWithMode("\"quick brown\" dog", .@"or", 10);
    defer index.freeResults(results5);
    try std.testing.expectEqual(@as(usize, 4), results5.len);
}

test "fts fuzzy search" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_fts_fuzzy_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var dict_tree = try BTree.init(allocator, &bp);
    var lengths_tree = try BTree.init(allocator, &bp);

    var index = FtsIndex.init(allocator, &bp, &dict_tree, &lengths_tree, null, .{}, .big);

    // Index documents with specific terms
    _ = try index.indexDocument(1, "database systems and optimization");
    _ = try index.indexDocument(2, "datastore management");
    _ = try index.indexDocument(3, "the quick brown fox");
    _ = try index.indexDocument(4, "advanced algorithms");

    // Test 1: Exact match still works
    const results1 = try index.searchFuzzy("database", .{ .max_distance = 2, .min_term_length = 4 }, 10);
    defer index.freeResults(results1);
    try std.testing.expectEqual(@as(usize, 1), results1.len);
    try std.testing.expectEqual(@as(DocId, 1), results1[0].doc_id);

    // Test 2: Typo "databse" should match "database" (edit distance 1)
    const results2 = try index.searchFuzzy("databse", .{ .max_distance = 2, .min_term_length = 4 }, 10);
    defer index.freeResults(results2);
    try std.testing.expectEqual(@as(usize, 1), results2.len);
    try std.testing.expectEqual(@as(DocId, 1), results2[0].doc_id);

    // Test 3: Typo "quikc" should match "quick" (edit distance 2)
    const results3 = try index.searchFuzzy("quikc", .{ .max_distance = 2, .min_term_length = 4 }, 10);
    defer index.freeResults(results3);
    try std.testing.expectEqual(@as(usize, 1), results3.len);
    try std.testing.expectEqual(@as(DocId, 3), results3[0].doc_id);

    // Test 4: No match for too distant terms
    const results4 = try index.searchFuzzy("zebra", .{ .max_distance = 2, .min_term_length = 4 }, 10);
    defer index.freeResults(results4);
    try std.testing.expectEqual(@as(usize, 0), results4.len);

    // Test 5: Multiple fuzzy matches - "datastore" and "database" both within distance 2 of "databas"
    const results5 = try index.searchFuzzy("databas", .{ .max_distance = 2, .min_term_length = 4 }, 10);
    defer index.freeResults(results5);
    // Should match doc1 (database) - datastore is distance 3 from databas
    try std.testing.expect(results5.len >= 1);
}

test "fts prefix search" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_fts_prefix_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var dict_tree = try BTree.init(allocator, &bp);
    var lengths_tree = try BTree.init(allocator, &bp);

    var index = FtsIndex.init(allocator, &bp, &dict_tree, &lengths_tree, null, .{}, .big);

    // Index documents with terms that share prefixes
    _ = try index.indexDocument(1, "database systems");
    _ = try index.indexDocument(2, "datastore management");
    _ = try index.indexDocument(3, "data analysis");
    _ = try index.indexDocument(4, "optimize performance");
    _ = try index.indexDocument(5, "optimization techniques");
    _ = try index.indexDocument(6, "optimizer settings");
    _ = try index.indexDocument(7, "unrelated content");

    // Test 1: Prefix "data*" should match docs 1, 2, 3
    const results1 = try index.searchWithPrefix("data*", .{ .min_prefix_length = 2, .max_expansions = 50 }, 10);
    defer index.freeResults(results1);
    try std.testing.expectEqual(@as(usize, 3), results1.len);

    // Test 2: Prefix "optim*" should match docs 4, 5, 6
    const results2 = try index.searchWithPrefix("optim*", .{ .min_prefix_length = 2, .max_expansions = 50 }, 10);
    defer index.freeResults(results2);
    try std.testing.expectEqual(@as(usize, 3), results2.len);

    // Test 3: Mixed query - regular term + prefix
    // "systems data*" should only match doc 1 (has both "systems" and "database")
    const results3 = try index.searchWithPrefix("systems data*", .{ .min_prefix_length = 2, .max_expansions = 50 }, 10);
    defer index.freeResults(results3);
    try std.testing.expectEqual(@as(usize, 1), results3.len);
    try std.testing.expectEqual(@as(DocId, 1), results3[0].doc_id);

    // Test 4: No match for non-existent prefix
    const results4 = try index.searchWithPrefix("xyz*", .{ .min_prefix_length = 2, .max_expansions = 50 }, 10);
    defer index.freeResults(results4);
    try std.testing.expectEqual(@as(usize, 0), results4.len);

    // Test 5: Prefix too short (below min_prefix_length) returns no results
    const results5 = try index.searchWithPrefix("d*", .{ .min_prefix_length = 2, .max_expansions = 50 }, 10);
    defer index.freeResults(results5);
    try std.testing.expectEqual(@as(usize, 0), results5.len);

    // Test 6: Exact term without wildcard still works
    const results6 = try index.searchWithPrefix("database", .{ .min_prefix_length = 2, .max_expansions = 50 }, 10);
    defer index.freeResults(results6);
    try std.testing.expectEqual(@as(usize, 1), results6.len);
    try std.testing.expectEqual(@as(DocId, 1), results6[0].doc_id);
}

/// An index over a scratch file, with a reverse index so documents can be
/// removed and re-indexed the way the database does on update.
const AndSearchFixture = struct {
    posix_vfs: lattice.storage.vfs.PosixVfs,
    pm: lattice.storage.page_manager.PageManager,
    bp: BufferPool,
    dict_tree: BTree,
    lengths_tree: BTree,
    reverse_tree: BTree,
    index: FtsIndex,
    db_path: []const u8,

    fn create(allocator: Allocator, db_path: []const u8) !*AndSearchFixture {
        return createWithPool(allocator, db_path, 256);
    }

    fn createWithPool(allocator: Allocator, db_path: []const u8, frames: usize) !*AndSearchFixture {
        const self = try allocator.create(AndSearchFixture);
        errdefer allocator.destroy(self);
        self.db_path = db_path;
        self.posix_vfs = lattice.storage.vfs.PosixVfs.init(allocator);
        const vfs_impl = self.posix_vfs.vfs();
        vfs_impl.delete(db_path) catch {};
        self.pm = try lattice.storage.page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
        errdefer self.pm.deinit();
        self.bp = try BufferPool.init(allocator, &self.pm, frames * 4096);
        errdefer self.bp.deinit();
        self.dict_tree = try BTree.init(allocator, &self.bp);
        self.lengths_tree = try BTree.init(allocator, &self.bp);
        self.reverse_tree = try BTree.init(allocator, &self.bp);
        self.index = FtsIndex.init(allocator, &self.bp, &self.dict_tree, &self.lengths_tree, &self.reverse_tree, .{}, .big);
        return self;
    }

    fn destroy(self: *AndSearchFixture, allocator: Allocator) void {
        self.bp.deinit();
        self.pm.deinit();
        self.posix_vfs.vfs().delete(self.db_path) catch {};
        allocator.destroy(self);
    }

    /// What the database does when an indexed property changes.
    fn replace(self: *AndSearchFixture, doc_id: DocId, text: []const u8) !void {
        try self.index.removeDocument(doc_id);
        _ = try self.index.indexDocument(doc_id, text);
    }

    fn postingDocIds(self: *AndSearchFixture, allocator: Allocator, term: []const u8) ![]DocId {
        var norm_buf: [tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
        const key = tokenizer_mod.normalizeTerm(try self.index.analysis(), term, &norm_buf) orelse term;
        const entry = (try self.index.dictionary.get(key)).?;
        var ids: ArrayListUnmanaged(DocId) = .empty;
        errdefer ids.deinit(allocator);
        var iter = try self.index.posting_store.iterate(entry.posting_page);
        defer iter.deinit();
        while (try iter.next()) |posting| try ids.append(allocator, posting.doc_id);
        return ids.toOwnedSlice(allocator);
    }
};

fn resultsContain(results: []const ScoredDoc, doc_id: DocId) bool {
    for (results) |result| {
        if (result.doc_id == doc_id) return true;
    }
    return false;
}

test "fts AND search finds a document re-indexed after an update" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_and_update_test.db");
    defer fx.destroy(allocator);

    _ = try fx.index.indexDocument(1, "banana");
    _ = try fx.index.indexDocument(2, "apple banana");
    _ = try fx.index.indexDocument(3, "apple");
    try fx.replace(1, "apple banana");

    // An update appends the re-indexed document at the tail, so the lists are
    // no longer in doc_id order. Databases written by 0.16.0 already hold lists
    // like this, so search has to cope with them rather than assume order.
    const apple = try fx.postingDocIds(allocator, "apple");
    defer allocator.free(apple);
    try std.testing.expectEqualSlices(DocId, &[_]DocId{ 2, 3, 1 }, apple);

    const results = try fx.index.search("apple banana", 10);
    defer fx.index.freeResults(results);
    try std.testing.expectEqual(@as(usize, 2), results.len);
    try std.testing.expect(resultsContain(results, 1));
    try std.testing.expect(resultsContain(results, 2));
}

test "fts AND search over unordered multi-page posting lists matches a scan" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_and_unordered_test.db");
    defer fx.destroy(allocator);

    // Enough documents that "alpha" spans more than one posting page.
    const doc_count = 3000;
    var has_alpha = [_]bool{false} ** (doc_count + 1);
    var has_beta = [_]bool{false} ** (doc_count + 1);

    var text_buf: [64]u8 = undefined;
    for (1..doc_count + 1) |i| {
        has_alpha[i] = i % 2 == 0;
        has_beta[i] = i % 3 == 0;
        const text = try std.fmt.bufPrint(&text_buf, "{s} {s} filler", .{
            if (has_alpha[i]) "alpha" else "gamma",
            if (has_beta[i]) "beta" else "delta",
        });
        _ = try fx.index.indexDocument(@intCast(i), text);
    }

    // Rewrite a spread of documents, flipping which terms they hold, so both
    // lists end up with re-added documents far out of order.
    var i: usize = 1;
    while (i <= doc_count) : (i += 7) {
        has_alpha[i] = !has_alpha[i];
        has_beta[i] = i % 5 != 0;
        const text = try std.fmt.bufPrint(&text_buf, "{s} {s} filler", .{
            if (has_alpha[i]) "alpha" else "gamma",
            if (has_beta[i]) "beta" else "delta",
        });
        try fx.replace(@intCast(i), text);
    }

    const results = try fx.index.search("alpha beta", std.math.maxInt(u32));
    defer fx.index.freeResults(results);

    var expected: usize = 0;
    for (1..doc_count + 1) |doc| {
        if (has_alpha[doc] and has_beta[doc]) {
            expected += 1;
            try std.testing.expect(resultsContain(results, @intCast(doc)));
        }
    }
    try std.testing.expectEqual(expected, results.len);
}

test "fts search finds documents behind a posting page that deletes emptied" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/s3_lattice_fts_empty_head_test.db");
    defer fx.destroy(allocator);

    // "common" spans several posting pages; deleting the earliest documents
    // empties the first of them.
    const doc_count = 4000;
    const removed = 2000;
    var text_buf: [64]u8 = undefined;
    for (1..doc_count + 1) |i| {
        const text = try std.fmt.bufPrint(&text_buf, "common {s}", .{if (i % 2 == 0) "even" else "odd"});
        _ = try fx.index.indexDocument(@intCast(i), text);
    }
    for (1..removed + 1) |i| try fx.index.removeDocument(@intCast(i));

    const single = try fx.index.search("common", std.math.maxInt(u32));
    defer fx.index.freeResults(single);
    try std.testing.expectEqual(@as(usize, doc_count - removed), single.len);

    const both = try fx.index.search("common even", std.math.maxInt(u32));
    defer fx.index.freeResults(both);
    try std.testing.expectEqual(@as(usize, (doc_count - removed) / 2), both.len);
}

/// `count` distinct letter-only words ("wxaa wxab ..."), separated by spaces.
fn s3DistinctWords(buf: []u8, count: usize) []const u8 {
    var len: usize = 0;
    for (0..count) |i| {
        if (i > 0) {
            buf[len] = ' ';
            len += 1;
        }
        const word = [_]u8{ 'w', 'x', @intCast('a' + i / 26), @intCast('a' + i % 26) };
        @memcpy(buf[len..][0..word.len], &word);
        len += word.len;
    }
    return buf[0..len];
}

test "fts AND search and phrase search require every term of a long query" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/s3_lattice_fts_long_query_test.db");
    defer fx.destroy(allocator);
    fx.index.config.store_positions = true;

    var all_buf: [512]u8 = undefined;
    var some_buf: [512]u8 = undefined;
    const all = s3DistinctWords(&all_buf, 40);
    const first_32 = s3DistinctWords(&some_buf, 32);

    // Document 2 has the first 32 words and none of the rest.
    _ = try fx.index.indexDocument(1, all);
    _ = try fx.index.indexDocument(2, first_32);

    const and_results = try fx.index.search(all, 10);
    defer fx.index.freeResults(and_results);
    try std.testing.expectEqual(@as(usize, 1), and_results.len);
    try std.testing.expectEqual(@as(DocId, 1), and_results[0].doc_id);

    const phrase_results = try fx.index.searchPhrase(all, 10);
    defer fx.index.freeResults(phrase_results);
    try std.testing.expectEqual(@as(usize, 1), phrase_results.len);
    try std.testing.expectEqual(@as(DocId, 1), phrase_results[0].doc_id);
}

test "fts searchWithMode requires every phrase and every phrase word, however many" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/s3_lattice_fts_many_phrases_test.db");
    defer fx.destroy(allocator);
    fx.index.config.store_positions = true;

    const nine_phrases = "\"alpha able\" \"bravo baker\" \"charlie cable\" \"delta dandy\" " ++
        "\"echo eager\" \"foxtrot fable\" \"golf gable\" \"hotel habit\" \"india ideal\"";
    // Document 2 has the first eight phrases, and the ninth's words apart.
    _ = try fx.index.indexDocument(1, "alpha able bravo baker charlie cable delta dandy " ++
        "echo eager foxtrot fable golf gable hotel habit india ideal");
    _ = try fx.index.indexDocument(2, "alpha able bravo baker charlie cable delta dandy " ++
        "echo eager foxtrot fable golf gable hotel habit ideal india");

    const phrases = try fx.index.searchWithMode(nine_phrases, .@"and", 10);
    defer fx.index.freeResults(phrases);
    try std.testing.expectEqual(@as(usize, 1), phrases.len);
    try std.testing.expectEqual(@as(DocId, 1), phrases[0].doc_id);

    // A nine-word phrase; document 4 has only its first eight in order.
    _ = try fx.index.indexDocument(3, "kilo lima mike november oscar papa quebec romeo sierra");
    _ = try fx.index.indexDocument(4, "kilo lima mike november oscar papa quebec romeo tango sierra");
    const long = try fx.index.searchWithMode("\"kilo lima mike november oscar papa quebec romeo sierra\"", .@"and", 10);
    defer fx.index.freeResults(long);
    try std.testing.expectEqual(@as(usize, 1), long.len);
    try std.testing.expectEqual(@as(DocId, 3), long[0].doc_id);
}

test "fts searchWithMode excludes a phrase rather than requiring it" {
    const allocator = std.testing.allocator;
    for ([_]bool{ true, false }) |store_positions| {
        const fx = try AndSearchFixture.create(allocator, "/tmp/s3_lattice_fts_excluded_phrase_test.db");
        defer fx.destroy(allocator);
        fx.index.config.store_positions = store_positions;

        _ = try fx.index.indexDocument(1, "quick brown fox");
        _ = try fx.index.indexDocument(2, "brown quick fox");
        _ = try fx.index.indexDocument(3, "quick fox");

        for ([_]QueryMode{ .@"and", .@"or" }) |mode| {
            if (!store_positions) {
                // Without positions the phrase cannot be checked, and an
                // excluded one is refused like a required one.
                try std.testing.expectError(FtsError.PhraseNeedsPositions, fx.index.searchWithMode("fox -\"quick brown\"", mode, 10));
                continue;
            }
            const results = try fx.index.searchWithMode("fox -\"quick brown\"", mode, 10);
            defer fx.index.freeResults(results);
            // Only document 1 holds the phrase.
            try std.testing.expectEqual(@as(usize, 2), results.len);
            try std.testing.expect(resultsContain(results, 2));
            try std.testing.expect(resultsContain(results, 3));
        }
    }
}

test "fts a document with no terms is removed without walking the dictionary" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/s3_lattice_fts_no_terms_test.db");
    defer fx.destroy(allocator);

    _ = try fx.index.indexDocument(1, "apple banana");
    // Empty, and nothing but stop words: both analyse to no terms.
    try std.testing.expectEqual(@as(u32, 0), try fx.index.indexDocument(2, ""));
    try std.testing.expectEqual(@as(u32, 0), try fx.index.indexDocument(3, "the of and"));

    // An entry with no terms tells removal there is nothing to clean up;
    // without one it has to look through every posting list.
    const ri = &fx.index.reverse_index.?;
    for ([_]DocId{ 2, 3 }) |doc_id| {
        const terms = (try ri.getDocTerms(doc_id)) orelse return error.TestExpectedReverseEntry;
        defer ri.freeTerms(terms);
        try std.testing.expectEqual(@as(usize, 0), terms.len);
    }

    try fx.index.removeDocument(2);
    try fx.index.removeDocument(3);
    try std.testing.expect(!ri.contains(2));
    try std.testing.expect(!ri.contains(3));

    const results = try fx.index.search("apple", 10);
    defer fx.index.freeResults(results);
    try std.testing.expectEqual(@as(usize, 1), results.len);
}

test "fts indexing that runs out of memory returns the error and frees what it took" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/s3_lattice_fts_index_oom_test.db");
    defer fx.destroy(allocator);

    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(allocator, .{ .fail_index = fail_index });
        var index = FtsIndex.init(failing.allocator(), &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{}, .big);
        if (index.indexDocument(@intCast(fail_index + 1), "alpha beta gamma alpha")) |_| {
            break;
        } else |err| switch (err) {
            // A tree or page operation reports the allocation it could not make
            // as its own kind of failure.
            FtsError.OutOfMemory, FtsError.TokenizerError, FtsError.DictionaryError, FtsError.PostingError, FtsError.IoError, FtsError.ScorerError => {},
            else => return err,
        }
    }
}

test "fts AND search with a term no document contains matches nothing" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_and_unknown_term_test.db");
    defer fx.destroy(allocator);

    _ = try fx.index.indexDocument(1, "apple pie");
    _ = try fx.index.indexDocument(2, "apple banana");

    // Search is AND, so a word that is in no document rules every one out.
    // Dropping it instead would answer a different, broader query.
    for ([_][]const u8{ "apple zebra", "zebra apple", "apple pie zebra" }) |query| {
        const results = try fx.index.search(query, 10);
        defer fx.index.freeResults(results);
        try std.testing.expectEqual(@as(usize, 0), results.len);
    }

    // A term whose every document was removed has a dictionary entry but no
    // postings left, which has to mean the same thing.
    try fx.index.removeDocument(1);
    const results = try fx.index.search("apple pie", 10);
    defer fx.index.freeResults(results);
    try std.testing.expectEqual(@as(usize, 0), results.len);
}

test "fts AND search ranks every match before applying the limit" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_and_ranking_test.db");
    defer fx.destroy(allocator);

    // Every document has both terms; the last one in doc_id order is the
    // shortest, so BM25 ranks it first.
    _ = try fx.index.indexDocument(1, "apple banana cherry grape lemon mango olive");
    _ = try fx.index.indexDocument(2, "apple banana cherry grape lemon mango");
    _ = try fx.index.indexDocument(3, "apple banana cherry grape lemon");
    _ = try fx.index.indexDocument(4, "apple banana cherry grape");
    _ = try fx.index.indexDocument(5, "apple banana");

    const all = try fx.index.search("apple banana", std.math.maxInt(u32));
    defer fx.index.freeResults(all);
    try std.testing.expectEqual(@as(usize, 5), all.len);
    try std.testing.expectEqual(@as(DocId, 5), all[0].doc_id);

    for (1..5) |limit| {
        const top = try fx.index.search("apple banana", @intCast(limit));
        defer fx.index.freeResults(top);
        try std.testing.expectEqual(limit, top.len);
        for (top, all[0..limit]) |got, want| {
            try std.testing.expectEqual(want.doc_id, got.doc_id);
            try std.testing.expectEqual(want.score, got.score);
        }
    }
}

test "fts searchWithMode applies exclusions before the limit" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_mode_exclusion_limit_test.db");
    defer fx.destroy(allocator);

    // The three short documents outscore the long one for "apple", and every
    // one of them has the excluded word. The long one is the only answer.
    _ = try fx.index.indexDocument(1, "apple banana");
    _ = try fx.index.indexDocument(2, "apple banana");
    _ = try fx.index.indexDocument(3, "apple banana");
    _ = try fx.index.indexDocument(4, "apple cherry grape lemon mango olive peach");

    for ([_]QueryMode{ .@"and", .@"or" }) |mode| {
        const results = try fx.index.searchWithMode("apple -banana", mode, 1);
        defer fx.index.freeResults(results);
        try std.testing.expectEqual(@as(usize, 1), results.len);
        try std.testing.expectEqual(@as(DocId, 4), results[0].doc_id);
    }
}

test "fts searchWithMode intersects a phrase with terms before the limit" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_mode_phrase_limit_test.db");
    defer fx.destroy(allocator);
    fx.index.config.store_positions = true;

    // Five short documents hold the phrase and outscore the long one, which is
    // the only document that also holds "zebra".
    for (1..6) |id| _ = try fx.index.indexDocument(@intCast(id), "quick brown");
    _ = try fx.index.indexDocument(6, "quick brown cherry grape lemon mango olive zebra");

    const results = try fx.index.searchWithMode("\"quick brown\" zebra", .@"and", 1);
    defer fx.index.freeResults(results);
    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqual(@as(DocId, 6), results[0].doc_id);
}

test "fts a phrase on an index without positions is refused, not answered as its words" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lse_fts_phrase_no_positions_test.db");
    defer fx.destroy(allocator);

    fx.index.config.store_positions = false;
    _ = try fx.index.indexDocument(1, "quick brown fox");
    _ = try fx.index.indexDocument(2, "brown quick fox");

    // The record wins over a later config.
    var reopened = FtsIndex.init(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{}, .big);
    try std.testing.expect(!try reopened.positionsStored());
    try std.testing.expectError(FtsError.PhraseNeedsPositions, reopened.search("\"quick brown\"", 10));
    try std.testing.expectError(FtsError.PhraseNeedsPositions, reopened.searchWithMode("fox -\"quick brown\"", .@"and", 10));
    try std.testing.expectError(FtsError.PhraseNeedsPositions, reopened.matchScore("\"quick brown\"", "quick brown"));
    // Words, and a quoted single word, still work.
    const words = try reopened.search("quick \"brown\"", 10);
    defer reopened.freeResults(words);
    try std.testing.expectEqual(@as(usize, 2), words.len);

    // An index 0.16.0 built has no record and no positions.
    const legacy_fx = try AndSearchFixture.create(allocator, "/tmp/lse_fts_phrase_legacy_test.db");
    defer legacy_fx.destroy(allocator);
    _ = try legacy_fx.index.indexDocumentAnalyzed(1, "quick brown", FtsIndex.legacyAnalysis(.{}), false);
    var legacy = FtsIndex.init(allocator, &legacy_fx.bp, &legacy_fx.dict_tree, &legacy_fx.lengths_tree, &legacy_fx.reverse_tree, .{}, .big);
    try std.testing.expect(!try legacy.positionsStored());

    // A new index stores positions by default, and phrases work.
    const new_fx = try AndSearchFixture.create(allocator, "/tmp/lse_fts_phrase_default_test.db");
    defer new_fx.destroy(allocator);
    _ = try new_fx.index.indexDocument(1, "quick brown fox");
    _ = try new_fx.index.indexDocument(2, "brown quick fox");
    var again = FtsIndex.init(allocator, &new_fx.bp, &new_fx.dict_tree, &new_fx.lengths_tree, &new_fx.reverse_tree, .{ .store_positions = false }, .big);
    try std.testing.expect(try again.positionsStored());
    const phrase = try again.search("\"quick brown\"", 10);
    defer again.freeResults(phrase);
    try std.testing.expectEqual(@as(usize, 1), phrase.len);
    try std.testing.expectEqual(@as(DocId, 1), phrase[0].doc_id);
}

/// Text with `word` repeated `count` times, separated by spaces.
fn repeatedWords(allocator: Allocator, word: []const u8, count: usize) ![]u8 {
    var text: ArrayListUnmanaged(u8) = .empty;
    errdefer text.deinit(allocator);
    for (0..count) |i| {
        if (i > 0) try text.append(allocator, ' ');
        try text.appendSlice(allocator, word);
    }
    return text.toOwnedSlice(allocator);
}

test "fts posting entry with more positions than a page holds is stored" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_many_positions_test.db");
    defer fx.destroy(allocator);
    fx.index.config.store_positions = true;

    // 3000 occurrences encode to about 6 KB of positions: past the 512-byte
    // buffer the entry used to be encoded into, and past a whole page.
    const text = try repeatedWords(allocator, "echo", 3000);
    defer allocator.free(text);
    _ = try fx.index.indexDocument(1, text);
    _ = try fx.index.indexDocument(2, "echo chamber");
    _ = try fx.index.indexDocument(3, "echo chamber");

    const results = try fx.index.search("echo", 10);
    defer fx.index.freeResults(results);
    try std.testing.expectEqual(@as(usize, 3), results.len);

    const phrase = try fx.index.searchPhrase("echo chamber", 10);
    defer fx.index.freeResults(phrase);
    try std.testing.expectEqual(@as(usize, 2), phrase.len);
    try std.testing.expect(resultsContain(phrase, 2));
    try std.testing.expect(resultsContain(phrase, 3));

    // The first positions are kept, so a phrase near the start still matches.
    const echoes = try fx.index.searchPhrase("echo echo", 10);
    defer fx.index.freeResults(echoes);
    try std.testing.expectEqual(@as(usize, 1), echoes.len);
    try std.testing.expectEqual(@as(DocId, 1), echoes[0].doc_id);
}

test "fts removing from a page that holds a long entry" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_skip_rebuild_long_entry_test.db");
    defer fx.destroy(allocator);
    fx.index.config.store_positions = true;

    // One entry of about 400 bytes among enough short ones that the page held
    // skip pointers when they were kept, which removal rebuilt by measuring
    // every entry, the long one included.
    const text = try repeatedWords(allocator, "delta", 200);
    defer allocator.free(text);
    _ = try fx.index.indexDocument(1, text);
    for (2..200) |id| _ = try fx.index.indexDocument(@intCast(id), "delta");

    try fx.index.removeDocument(150);
    const results = try fx.index.search("delta", std.math.maxInt(u32));
    defer fx.index.freeResults(results);
    try std.testing.expectEqual(@as(usize, 198), results.len);
    try std.testing.expect(!resultsContain(results, 150));
}

test "fts posting page keeps one encoding when store_positions changes" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_positions_flip_test.db");
    defer fx.destroy(allocator);

    // A database opened first without positions and later with them appends
    // entries of both kinds to the same pages.
    _ = try fx.index.indexDocument(1, "kilo lima");
    _ = try fx.index.indexDocument(2, "kilo kilo lima");
    fx.index.config.store_positions = true;
    _ = try fx.index.indexDocument(3, "kilo kilo kilo lima");
    fx.index.config.store_positions = false;
    _ = try fx.index.indexDocument(4, "kilo lima");

    var iter = try fx.index.posting_store.iterate((try fx.index.dictionary.get("kilo")).?.posting_page);
    defer iter.deinit();
    var seen: [4]struct { doc: DocId, tf: u32 } = undefined;
    var n: usize = 0;
    while (try iter.next()) |posting| : (n += 1) {
        try std.testing.expect(n < seen.len);
        seen[n] = .{ .doc = posting.doc_id, .tf = posting.term_freq };
    }
    try std.testing.expectEqual(@as(usize, 4), n);
    for (seen, [_]u32{ 1, 2, 3, 1 }, 1..) |got, tf, doc| {
        try std.testing.expectEqual(@as(DocId, @intCast(doc)), got.doc);
        try std.testing.expectEqual(tf, got.tf);
    }
}

test "fts phrase terms must all follow the same occurrence of the first" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_phrase_same_start_test.db");
    defer fx.destroy(allocator);
    fx.index.config.store_positions = true;

    // Each later word follows some "alpha", but never the same one.
    _ = try fx.index.indexDocument(1, "alpha bravo xray alpha xray charlie");
    _ = try fx.index.indexDocument(2, "xray alpha bravo charlie");

    const results = try fx.index.searchPhrase("alpha bravo charlie", 10);
    defer fx.index.freeResults(results);
    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqual(@as(DocId, 2), results[0].doc_id);

    const mode = try fx.index.searchWithMode("\"alpha bravo charlie\"", .@"and", 10);
    defer fx.index.freeResults(mode);
    try std.testing.expectEqual(@as(usize, 1), mode.len);
    try std.testing.expectEqual(@as(DocId, 2), mode[0].doc_id);
}

test "fts quoted phrase with a stop word matches as indexed" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_phrase_stop_word_test.db");
    defer fx.destroy(allocator);
    fx.index.config.store_positions = true;

    _ = try fx.index.indexDocument(1, "Bank of America branch");
    _ = try fx.index.indexDocument(2, "America bank holiday");

    const results = try fx.index.searchWithMode("\"bank of america\"", .@"and", 10);
    defer fx.index.freeResults(results);
    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqual(@as(DocId, 1), results[0].doc_id);
}

test "fts prefix search counts a document once per query word" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_prefix_count_test.db");
    defer fx.destroy(allocator);

    // Doc 1 has two words under "optim" and no "zebra"; it must not stand in
    // for a document holding both query words.
    _ = try fx.index.indexDocument(1, "optimize optimization");
    _ = try fx.index.indexDocument(2, "zebra optimizer");

    for ([_][]const u8{ "zebra optim*", "optim* zebra" }) |query| {
        const results = try fx.index.searchWithPrefix(query, .{}, 10);
        defer fx.index.freeResults(results);
        try std.testing.expectEqual(@as(usize, 1), results.len);
        try std.testing.expectEqual(@as(DocId, 2), results[0].doc_id);
    }
}

test "fts prefix search splits words the way the tokenizer does" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_prefix_split_test.db");
    defer fx.destroy(allocator);

    _ = try fx.index.indexDocument(1, "database systems");
    _ = try fx.index.indexDocument(2, "datastore management");

    // Punctuation is not part of a word, and a stop word asks for nothing.
    const results = try fx.index.searchWithPrefix("the systems, data*", .{}, 10);
    defer fx.index.freeResults(results);
    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqual(@as(DocId, 1), results[0].doc_id);
}

test "fts prefix and fuzzy matches keep their terms after the walk" {
    const allocator = std.testing.allocator;
    // A pool small enough that the dictionary's leaves are evicted while a
    // search reads posting pages.
    const fx = try AndSearchFixture.createWithPool(allocator, "/tmp/lattice_fts_expansion_terms_test.db", 24);
    defer fx.destroy(allocator);

    var text_buf: [64]u8 = undefined;
    for (0..400) |i| {
        const text = try std.fmt.bufPrint(&text_buf, "optim{d:0>4} filler{d:0>4}", .{ i, i });
        _ = try fx.index.indexDocument(@intCast(i + 1), text);
    }

    const prefix_matches = try prefix_mod.expandPrefixTerms(allocator, "optim", &fx.index.dictionary, .{ .max_expansions = 1000 });
    defer prefix_mod.freeMatches(allocator, prefix_matches);
    const fuzzy_matches = try fuzzy_mod.expandFuzzyTerms(allocator, "optim0001", &fx.index.dictionary, 1);
    defer fuzzy_mod.freeMatches(allocator, fuzzy_matches);

    // Read every posting page to push the dictionary leaves out of the pool.
    const churn = try fx.index.search("filler0000", 10);
    defer fx.index.freeResults(churn);
    for (0..400) |i| {
        const term = try std.fmt.bufPrint(&text_buf, "filler{d:0>4}", .{i});
        const r = try fx.index.search(term, 1);
        fx.index.freeResults(r);
    }

    // 400 `optimNNNN` tokens + 1 shared `optim` sub-token = 401 `"optim*"` entries
    try std.testing.expectEqual(@as(usize, 401), prefix_matches.len);
    for (prefix_matches) |m| try std.testing.expect(std.mem.startsWith(u8, m.term, "optim"));
    try std.testing.expect(fuzzy_matches.len >= 10);
    for (fuzzy_matches) |m| try std.testing.expect(std.mem.startsWith(u8, m.term, "optim"));
}

test "fts fuzzy search scores a query word by its best match" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_fuzzy_best_test.db");
    defer fx.destroy(allocator);

    // "databse" is one edit from "database" and two from "databases"; doc 1
    // holds both and must not score above its exact match for one of them.
    _ = try fx.index.indexDocument(1, "databases database");
    _ = try fx.index.indexDocument(2, "unrelated words");
    _ = try fx.index.indexDocument(3, "more unrelated words");

    const exact = try fx.index.search("database", 10);
    defer fx.index.freeResults(exact);
    try std.testing.expectEqual(@as(usize, 1), exact.len);

    const fuzzy = try fx.index.searchFuzzy("databse", .{ .max_distance = 3, .min_term_length = 3 }, 10);
    defer fx.index.freeResults(fuzzy);
    try std.testing.expectEqual(@as(usize, 1), fuzzy.len);
    try std.testing.expectEqual(@as(DocId, 1), fuzzy[0].doc_id);
    try std.testing.expect(fuzzy[0].score <= exact[0].score);
}

test "fts term presence matches whole terms the way search does" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_term_presence_test.db");
    defer fx.destroy(allocator);
    const index = &fx.index;

    try std.testing.expectEqual(@as(?f32, null), try index.matchScore("cat", "concatenate strings"));
    try std.testing.expect(try index.matchScore("Cat", "the cat sat") != null);
    // Punctuation is not part of a term, and stop words ask for nothing.
    try std.testing.expect(try index.matchScore("bread,", "about bread") != null);
    try std.testing.expectEqual(try index.matchScore("bread", "about bread"), try index.matchScore("the bread", "about bread"));
    try std.testing.expectEqual(@as(?f32, null), try index.matchScore("bread butter", "about bread"));
    // A repeated word counts once.
    try std.testing.expectEqual(try index.matchScore("bread butter", "butter on bread"), try index.matchScore("bread butter bread", "butter on bread"));
}

/// What a single-term search should return: every posting scored with its
/// length looked up one at a time, stably sorted, then cut to `limit`.
fn referenceSearch(allocator: Allocator, index: *FtsIndex, terms: []const []const u8, limit: usize) ![]ScoredDoc {
    var scores: std.AutoArrayHashMapUnmanaged(DocId, struct { score: f32, matched: usize }) = .empty;
    defer scores.deinit(allocator);
    var records: [8]DictionaryRecord = undefined;
    for (terms, 0..) |term, t| records[t] = (try index.dictionary.getRecord(term)).?;
    // Score in the order search does: rarest term first, ties by query order.
    var order: [8]usize = undefined;
    for (0..terms.len) |t| order[t] = t;
    std.mem.sort(usize, order[0..terms.len], records[0..terms.len], struct {
        fn lessThan(r: []const DictionaryRecord, a: usize, b: usize) bool {
            return r[a].entry.doc_freq < r[b].entry.doc_freq;
        }
    }.lessThan);
    for (order[0..terms.len]) |t| {
        var iter = try index.iterateRecord(&records[t]);
        defer iter.deinit();
        while (try iter.next()) |p| {
            const len = index.doc_lengths.getLength(p.doc_id) catch continue;
            const s = index.scorer.scoreTerm(index.doc_lengths.stats, p.term_freq, records[t].entry.doc_freq, len);
            const slot = try scores.getOrPut(allocator, p.doc_id);
            if (!slot.found_existing) slot.value_ptr.* = .{ .score = 0, .matched = 0 };
            slot.value_ptr.score += s;
            slot.value_ptr.matched += 1;
        }
    }
    var out: ArrayListUnmanaged(ScoredDoc) = .empty;
    errdefer out.deinit(allocator);
    var it = scores.iterator();
    while (it.next()) |e| {
        if (e.value_ptr.matched == terms.len) try out.append(allocator, .{ .doc_id = e.key_ptr.*, .score = e.value_ptr.score });
    }
    std.mem.sort(ScoredDoc, out.items, {}, ScoredDoc.lessThan);
    _ = limit;
    return out.toOwnedSlice(allocator);
}

/// `got` must be the first `limit` of `want` up to the order of documents
/// that tie on score: the same scores in the same order, and each document
/// one that `want` scores the same.
fn expectSameRanking(want: []const ScoredDoc, got: []const ScoredDoc, limit: usize) !void {
    try std.testing.expectEqual(@min(want.len, limit), got.len);
    for (want[0..got.len], got) |x, y| try std.testing.expectEqual(x.score, y.score);
    var seen = std.AutoHashMap(DocId, void).init(std.testing.allocator);
    defer seen.deinit();
    for (got) |y| {
        try std.testing.expect(!(try seen.getOrPut(y.doc_id)).found_existing);
        var found = false;
        for (want) |x| {
            if (x.doc_id == y.doc_id) {
                try std.testing.expectEqual(x.score, y.score);
                found = true;
                break;
            }
        }
        try std.testing.expect(found);
    }
}

test "fts batched scoring and bounded ranking match a full scan and sort" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_topk_equivalence_test.db");
    defer fx.destroy(allocator);

    // Two scoped indexes over the same trees with the same doc ids, so a
    // lookup that strayed out of its scope would read the other's lengths.
    var a = FtsIndex.initScoped(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{}, .big, .{ 0, 1, 0, 1 });
    var b = FtsIndex.initScoped(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{}, .big, .{ 0, 1, 0, 2 });

    var prng = std.Random.DefaultPrng.init(7);
    const rnd = prng.random();
    var text_buf: [256]u8 = undefined;
    for (1..2500) |id| {
        var w: std.Io.Writer = .fixed(&text_buf);
        // Few distinct lengths, so many documents tie on score.
        const words = 1 + rnd.uintLessThan(usize, 4);
        for (0..words) |_| try w.print("{s} ", .{([_][]const u8{ "red", "green", "blue", "cyan" })[rnd.uintLessThan(usize, 4)]});
        _ = try a.indexDocument(@intCast(id * 7919 % 100_003), w.buffered());
        _ = try b.indexDocument(@intCast(id * 7919 % 100_003), "red red red red red red red red red");
    }
    // Updates put documents out of order in the posting lists.
    for (1..400) |id| {
        const doc: DocId = @intCast(id * 7919 % 100_003);
        try a.removeDocument(doc);
        _ = try a.indexDocument(doc, if (id % 2 == 0) "red green" else "blue");
    }

    const queries = [_][]const []const u8{
        &.{"red"},  &.{"green"},          &.{"blue"},
        &.{"cyan"}, &.{ "red", "green" }, &.{ "green", "blue", "cyan" },
    };
    for (queries) |terms| {
        var text: [64]u8 = undefined;
        var w: std.Io.Writer = .fixed(&text);
        for (terms) |t| try w.print("{s} ", .{t});
        for ([_]u32{ 1, 3, 10, 100, std.math.maxInt(u32) }) |limit| {
            const got = try a.search(w.buffered(), limit);
            defer a.freeResults(got);
            const want = try referenceSearch(allocator, &a, terms, limit);
            defer allocator.free(want);
            try expectSameRanking(want, got, limit);
        }
    }
}

test "fts a new index finds non-ASCII words whole, however they are cased or accented" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_unicode_words_test.db");
    defer fx.destroy(allocator);

    _ = try fx.index.indexDocument(1, "Herr Müller wohnt in München");
    _ = try fx.index.indexDocument(2, "Frau Zöller wohnt in Köln");
    _ = try fx.index.indexDocument(3, "Встреча в Москве");

    const Case = struct { query: []const u8, want: []const DocId };
    const cases = [_]Case{
        .{ .query = "Müller", .want = &.{1} },
        .{ .query = "MULLER", .want = &.{1} },
        .{ .query = "muenchen munchen", .want = &.{} },
        .{ .query = "münchen", .want = &.{1} },
        // 0.16.0 stored "ller" for both names, so each found the other.
        .{ .query = "ller", .want = &.{} },
        .{ .query = "москве", .want = &.{3} },
    };
    for (cases) |c| {
        const got = try fx.index.search(c.query, 10);
        defer fx.index.freeResults(got);
        try std.testing.expectEqual(c.want.len, got.len);
        for (c.want, got) |w, g| try std.testing.expectEqual(w, g.doc_id);
    }

    // The same analysis reaches every query form.
    const fuzzy = try fx.index.searchFuzzy("Mûller", .{ .max_distance = 1 }, 10);
    defer fx.index.freeResults(fuzzy);
    try std.testing.expectEqual(@as(usize, 1), fuzzy.len);
    const prefix = try fx.index.searchWithPrefix("MÜN*", .{}, 10);
    defer fx.index.freeResults(prefix);
    try std.testing.expectEqual(@as(usize, 1), prefix.len);
    const mode = try fx.index.searchWithMode("Köln -Müller", .@"and", 10);
    defer fx.index.freeResults(mode);
    try std.testing.expectEqual(@as(usize, 1), mode.len);
    try std.testing.expectEqual(@as(DocId, 2), mode[0].doc_id);
    try std.testing.expect(try fx.index.matchScore("MÜLLER", "müller") != null);
}

test "fts an index 0.16.0 built keeps its ASCII tokenizer until it is emptied" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_legacy_analysis_test.db");
    defer fx.destroy(allocator);

    // Written as 0.16.0 wrote it: ASCII-only terms and no recorded analysis.
    const legacy = FtsIndex.legacyAnalysis(fx.index.config.tokenizer);
    _ = try fx.index.indexDocumentAnalyzed(1, "Herr Müller", legacy, false);
    _ = try fx.index.indexDocumentAnalyzed(2, "Frau Zöller", legacy, false);

    // Reopened by this version.
    var reopened = FtsIndex.init(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{}, .big);
    try std.testing.expect((try reopened.analysis()).ascii_only);
    // Its stored terms are still found, by the same queries as before.
    {
        const got = try reopened.search("Müller", 10);
        defer reopened.freeResults(got);
        try std.testing.expectEqual(@as(usize, 2), got.len);
    }
    // New documents go in the same way, so old and new stay consistent.
    _ = try reopened.indexDocument(3, "Herr Müller");
    {
        const got = try reopened.search("Müller", 10);
        defer reopened.freeResults(got);
        try std.testing.expectEqual(@as(usize, 3), got.len);
    }

    // Once every document has left, the next one records this version's
    // analysis and the index splits words properly from then on.
    for ([_]DocId{ 1, 2, 3 }) |doc| try reopened.removeDocument(doc);
    _ = try reopened.indexDocument(4, "Herr Müller");
    _ = try reopened.indexDocument(5, "Frau Zöller");
    var again = FtsIndex.init(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{}, .big);
    try std.testing.expect(!(try again.analysis()).ascii_only);
    const got = try again.search("Müller", 10);
    defer again.freeResults(got);
    try std.testing.expectEqual(@as(usize, 1), got.len);
    try std.testing.expectEqual(@as(DocId, 4), got[0].doc_id);
}

test "fts the recorded analysis wins over a changed config" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_recorded_analysis_test.db");
    defer fx.destroy(allocator);

    var stemming = FtsIndex.init(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{
        .tokenizer = .{ .use_stemming = true },
    }, .big);
    _ = try stemming.indexDocument(1, "she runs daily");

    // Opened with stemming off: the stored term is "run", and the query must
    // still be stemmed to find it.
    var plain = FtsIndex.init(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{
        .tokenizer = .{ .use_stemming = false },
    }, .big);
    try std.testing.expect((try plain.analysis()).use_stemming);
    const got = try plain.search("running", 10);
    defer plain.freeResults(got);
    try std.testing.expectEqual(@as(usize, 1), got.len);

    // And highlighting with the index's analysis marks the word search matched.
    var term_buf: [tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
    const term = tokenizer_mod.normalizeTerm(try plain.analysis(), "running", &term_buf).?;
    const highlight = @import("highlight.zig");
    const matches = try highlight.findMatches(allocator, "she runs daily", &.{term}, try plain.analysis());
    defer allocator.free(matches);
    try std.testing.expectEqual(@as(usize, 1), matches.len);
    try std.testing.expectEqual(@as(u32, 4), matches[0].start);
}

test "fts query words split on punctuation and non-ASCII without stalling" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_mode_punctuation_test.db");
    defer fx.destroy(allocator);

    _ = try fx.index.indexDocument(1, "bread and butter");
    _ = try fx.index.indexDocument(2, "bread and jam");

    // A comma, or a byte the query parser did not treat as a word or a
    // separator, used to leave it looping on the same character.
    const got = try fx.index.searchWithMode("bread, butter", .@"and", 10);
    defer fx.index.freeResults(got);
    try std.testing.expectEqual(@as(usize, 1), got.len);
    try std.testing.expectEqual(@as(DocId, 1), got[0].doc_id);

    const accented = try fx.index.searchWithMode("bread café", .@"or", 10);
    defer fx.index.freeResults(accented);
    try std.testing.expectEqual(@as(usize, 2), accented.len);
}

test "fts an index with documents but no stored stats is not taken for empty" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_no_stats_analysis_test.db");
    defer fx.destroy(allocator);

    // Built as 0.14 built it: ASCII terms, and neither stats nor analysis.
    const legacy = FtsIndex.legacyAnalysis(fx.index.config.tokenizer);
    _ = try fx.index.indexDocumentAnalyzed(1, "Herr Müller", legacy, false);
    _ = try fx.index.indexDocumentAnalyzed(2, "Frau Zöller", legacy, false);
    try fx.lengths_tree.delete(&[_]u8{ 0x00, 's', 't', 'a', 't', 's' });

    var reopened = FtsIndex.init(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{}, .big);
    try std.testing.expectEqual(@as(u64, 0), reopened.doc_lengths.stats.total_docs);
    try std.testing.expect((try reopened.analysis()).ascii_only);
    // A new document is written the way the stored ones were, not recorded
    // as a fresh index over terms it cannot read.
    _ = try reopened.indexDocument(3, "Herr Müller");
    var again = FtsIndex.init(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{}, .big);
    try std.testing.expect((try again.analysis()).ascii_only);
    const got = try again.search("ller", 10);
    defer again.freeResults(got);
    try std.testing.expectEqual(@as(usize, 3), got.len);
}

test "fts dictionary entries keep their counts, their tail and the term count across opens" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lse_fts_dictionary_counts_test.db");
    defer fx.destroy(allocator);

    // Enough documents that "alpha" spans several posting pages.
    for (1..1501) |id| {
        _ = try fx.index.indexDocument(@intCast(id), if (id % 2 == 0) "alpha alpha beta" else "alpha gamma");
    }
    var entry = (try fx.index.dictionary.get("alpha")).?;
    try std.testing.expectEqual(@as(u32, 1500), entry.doc_freq);
    // total_freq used to stay at 0.
    try std.testing.expectEqual(@as(u64, 2250), entry.total_freq);
    try std.testing.expect(entry.tail_page != 0 and entry.tail_page != entry.posting_page);

    // The term count no longer restarts when the index is opened again.
    var reopened = FtsIndex.init(allocator, &fx.bp, &fx.dict_tree, &fx.lengths_tree, &fx.reverse_tree, .{}, .big);
    try std.testing.expectEqual(@as(u64, 3), (try reopened.getStats()).unique_tokens);

    // 0.16.0 rewrites an entry it updates with no tail and a counter id;
    // the next append here walks from the head and finds the tail again.
    entry.tail_page = 0;
    entry.token_id = 3;
    try reopened.dictionary.put("alpha", entry);
    _ = try reopened.indexDocument(2000, "alpha");
    const after = (try reopened.dictionary.get("alpha")).?;
    try std.testing.expectEqual(@as(u32, 1501), after.doc_freq);
    try std.testing.expect(after.tail_page != 0);
    try std.testing.expectEqual(after.posting_page, after.token_id);

    const got = try reopened.search("alpha", std.math.maxInt(u32));
    defer reopened.freeResults(got);
    try std.testing.expectEqual(@as(usize, 1501), got.len);

    try reopened.removeDocument(2000);
    try reopened.removeDocument(2);
    const removed = (try reopened.dictionary.get("alpha")).?;
    try std.testing.expectEqual(@as(u32, 1499), removed.doc_freq);
    try std.testing.expectEqual(@as(u64, 2248), removed.total_freq);
}

test "fts the index and the pending-text matcher agree on every query form, and on scores" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lse_fts_query_agreement_test.db");
    defer fx.destroy(allocator);

    const docs = [_][]const u8{
        "the quick brown fox jumps over the lazy dog",
        "a quick red fox and a slow brown bear",
        "databases store graphs and documents",
        "a graph database stores nodes and edges",
        "brown bread with butter",
        "the fox, the dog and the database",
        "quick quick quick",
        "network latency and packet loss",
    };
    for (docs, 1..) |text, id| _ = try fx.index.indexDocument(@intCast(id), text);

    const queries = [_][]const u8{
        "quick",                  "quick fox",          "quick OR database",
        "fox -dog",               "\"quick brown\"",    "brown -\"brown bear\"",
        "data*",                  "databse~",           "databse~1 OR graph",
        "fox dog OR bread",       "\"lazy dog\" quick", "-",
        "the",                    "quick \\-fox",       "graph* -edges",
        "packet~ network OR qu*", "\"fox the\"",        "co-op",
    };
    for (queries) |q| {
        const got = try fx.index.search(q, 100);
        defer fx.index.freeResults(got);
        var matched: usize = 0;
        for (docs, 1..) |text, id| {
            const pending = try fx.index.matchScore(q, text);
            const found = for (got) |r| {
                if (r.doc_id == id) break r.score;
            } else null;
            if ((pending == null) != (found == null)) {
                std.debug.print("query \"{s}\" doc {d}: index {?d}, pending {?d}\n", .{ q, id, found, pending });
                return error.TestUnexpectedResult;
            }
            if (pending) |p| {
                matched += 1;
                try std.testing.expectApproxEqRel(found.?, p, 1e-4);
            }
        }
        try std.testing.expectEqual(got.len, matched);
    }

    // Only exclusions is refused by both.
    try std.testing.expectError(FtsError.InvalidQuery, fx.index.search("-fox", 10));
    try std.testing.expectError(FtsError.InvalidQuery, fx.index.matchScore("-fox", "fox"));
}

test "phrase search anchored on rarest term matches and scores identically" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_phrase_anchor_test.db");
    defer fx.destroy(allocator);

    // "common" appears in 40 docs; "needle" appears at the end of only 2 docs
    // (and also at position 0 of a non-matching doc to test pos < anchor_offset).
    for (1..39) |i| {
        _ = try fx.index.indexDocument(@intCast(i), "common filler alpha beta");
    }
    _ = try fx.index.indexDocument(39, "needle without prefix");
    _ = try fx.index.indexDocument(40, "intro common rare needle outro");
    _ = try fx.index.indexDocument(41, "common rare needle");

    const hits = try fx.index.search("\"common rare needle\"", 10);
    defer fx.index.freeResults(hits);
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    // Shorter doc 41 scores higher than doc 40, and both match pending scorer.
    try std.testing.expectEqual(@as(DocId, 41), hits[0].doc_id);
    try std.testing.expectEqual(@as(DocId, 40), hits[1].doc_id);
    const s41 = (try fx.index.matchScore("\"common rare needle\"", "common rare needle")).?;
    try std.testing.expectApproxEqRel(s41, hits[0].score, 1e-4);

    // Phrase with nonexistent trailing term returns empty immediately.
    const miss = try fx.index.search("\"common nonexistent\"", 10);
    defer fx.index.freeResults(miss);
    try std.testing.expectEqual(@as(usize, 0), miss.len);
}

test "inline short postings: search parity, seamless spill, removal, and page savings" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_inline_postings_test.db");
    defer fx.destroy(allocator);

    var scoped = FtsIndex.initScoped(
        allocator,
        &fx.bp,
        &fx.dict_tree,
        &fx.lengths_tree,
        &fx.reverse_tree,
        .{},
        .big,
        .{ 0, 7, 0, 1 },
    );

    // 1. Index 60 documents where "frequent" appears in all 60 (spills to 4 KB
    // posting page) while each "rare_NNNN" appears in only 1-2 documents (stays inline!).
    var text_buf: [128]u8 = undefined;
    for (1..61) |i| {
        const text = try std.fmt.bufPrint(
            &text_buf,
            "frequent exact phrase needle_{d:0>4} shared_{d:0>4}",
            .{ i, i / 2 },
        );
        _ = try scoped.indexDocument(@intCast(i), text);
    }

    // Verify lazy ReaderReason.inline_fts_postings was raised on the header
    const hdr = fx.pm.getHeader();
    try std.testing.expect(hdr.requiresReaderFor(lattice.storage.page.FileHeader.ReaderReason.inline_fts_postings));
    try std.testing.expect(hdr.min_reader_version >= lattice.core.types.INLINE_FTS_READER_VERSION);

    // Verify rare & pair terms stayed inline (posting_page == 0) while "frequent" spilled!
    const rare_rec = (try scoped.dictionary.getRecord("needle_0007")).?;
    try std.testing.expect(rare_rec.isInline());
    try std.testing.expectEqual(@as(lattice.core.types.PageId, 0), rare_rec.entry.posting_page);
    try std.testing.expectEqual(@as(u32, 1), rare_rec.entry.doc_freq);

    const pair_rec = (try scoped.dictionary.getRecord("shared_0005")).?;
    try std.testing.expect(pair_rec.isInline());
    try std.testing.expectEqual(@as(u32, 2), pair_rec.entry.doc_freq);

    const freq_rec = (try scoped.dictionary.getRecord("frequent")).?;
    try std.testing.expect(!freq_rec.isInline());
    try std.testing.expect(freq_rec.entry.posting_page != 0);
    try std.testing.expectEqual(@as(u32, 60), freq_rec.entry.doc_freq);

    // 2. Verify single-term, multi-term AND (inline + spilled), phrase, prefix, and fuzzy search
    {
        const s1 = try scoped.search("needle_0007", 10);
        defer scoped.freeResults(s1);
        try std.testing.expectEqual(@as(usize, 1), s1.len);
        try std.testing.expectEqual(@as(DocId, 7), s1[0].doc_id);
    }
    {
        const sand = try scoped.search("frequent shared_0005", 10);
        defer scoped.freeResults(sand);
        try std.testing.expectEqual(@as(usize, 2), sand.len);
    }
    {
        const sphr = try scoped.search("\"exact phrase needle_0012\"", 10);
        defer scoped.freeResults(sphr);
        try std.testing.expectEqual(@as(usize, 1), sphr.len);
        try std.testing.expectEqual(@as(DocId, 12), sphr[0].doc_id);
    }
    {
        const spfx = try scoped.search("needle_001*", 20);
        defer scoped.freeResults(spfx);
        try std.testing.expectEqual(@as(usize, 10), spfx.len);
    }
    {
        const sfz = try scoped.searchFuzzy("needle_0007", .{ .max_distance = 1 }, 20);
        defer scoped.freeResults(sfz);
        try std.testing.expect(sfz.len >= 9);
    }

    // 3. Remove documents from inline terms (partial removal -> full removal)
    try scoped.removeDocument(10);
    const pair_after_1 = (try scoped.dictionary.getRecord("shared_0005")).?;
    try std.testing.expect(pair_after_1.isInline());
    try std.testing.expectEqual(@as(u32, 1), pair_after_1.entry.doc_freq);

    try scoped.removeDocument(11);
    try std.testing.expect((try scoped.dictionary.getRecord("shared_0005")) == null);

    // 4. Dictionary-scan fallback removal (simulating missing reverse_index entry)
    try scoped.reverse_index.?.removeDoc(7);
    try scoped.removeDocument(7);
    try std.testing.expect((try scoped.dictionary.getRecord("needle_0007")) == null);

    // 5. Total file pages stay tiny (< 30 pages instead of > 120 1-page-per-token pages!)
    try std.testing.expect(fx.pm.pageCount() < 35);
}

test "fts cross-convention compound identifier matching and same-position isolation" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_compound_cross_convention.db");
    defer fx.destroy(allocator);

    const scope = [scoped_tree.PREFIX_SIZE]u8{ 0, 11, 0, 22 };
    var idx = FtsIndex.initScoped(
        allocator,
        &fx.bp,
        &fx.dict_tree,
        &fx.lengths_tree,
        &fx.reverse_tree,
        .{},
        .big,
        scope,
    );

    // Doc 1: exact snake_case identifier
    _ = try idx.indexDocument(1, "fn purchase_order(ctx) handles checkout");
    // Doc 2: PascalCase composite identifier
    _ = try idx.indexDocument(2, "class PurchaseOrderService processes invoices");
    // Doc 3: prefixed snake_case versioned identifier
    _ = try idx.indexDocument(3, "pub fn get_purchase_order_v2(req) returns status");
    // Doc 4: prose with separate words (must NOT false-match compound identifier queries!)
    _ = try idx.indexDocument(4, "customers purchase an order online");
    // Doc 5: separate versioned identifiers (must NOT false-match `needle_0007`!)
    _ = try idx.indexDocument(5, "needle_0014 shared_0007");
    // Doc 6: exact `needle_0007`
    _ = try idx.indexDocument(6, "needle_0007 exact");

    // 1. `purchase_order` matches Doc 1 (exact, highest score), Doc 2 (`PurchaseOrderService`), and Doc 3 (`get_purchase_order_v2`), NOT Doc 4
    {
        const got = try idx.search("purchase_order", 10);
        defer idx.freeResults(got);
        try std.testing.expectEqual(@as(usize, 3), got.len);
        try std.testing.expectEqual(@as(DocId, 1), got[0].doc_id);
        for (got) |hit| try std.testing.expect(hit.doc_id != 4);
    }

    // 2. `PurchaseOrder` matches Doc 1, Doc 2, and Doc 3 across conventions, NOT Doc 4
    {
        const got = try idx.search("PurchaseOrder", 10);
        defer idx.freeResults(got);
        try std.testing.expectEqual(@as(usize, 3), got.len);
        for (got) |hit| try std.testing.expect(hit.doc_id != 4);
    }

    // 3. `needle_0007` matches ONLY Doc 6, never Doc 5 (`needle_0014 shared_0007`)
    {
        const got = try idx.search("needle_0007", 10);
        defer idx.freeResults(got);
        try std.testing.expectEqual(@as(usize, 1), got.len);
        try std.testing.expectEqual(@as(DocId, 6), got[0].doc_id);
    }

    // 4. Uncommitted overlay `matchScore` agrees 100% with committed index semantics
    try std.testing.expect((try idx.matchScore("purchase_order", "PurchaseOrderHandler")) != null);
    try std.testing.expect((try idx.matchScore("PurchaseOrder", "customers purchase every order")) == null);
    try std.testing.expect((try idx.matchScore("needle_0007", "needle_0014 shared_0007")) == null);
}

test "fts WAND upper-bound TopK pruning matches full unbounded ranking bit-for-bit" {
    const allocator = std.testing.allocator;
    const fx = try AndSearchFixture.create(allocator, "/tmp/lattice_fts_wand_pruning_test.db");
    defer fx.destroy(allocator);

    var doc_buf: ArrayListUnmanaged(u8) = .empty;
    defer doc_buf.deinit(allocator);
    var num_buf: [32]u8 = undefined;
    for (1..181) |i| {
        doc_buf.clearRetainingCapacity();
        // Vary term frequency (1..5) and padding length (1..25) across 180 documents
        const tf = (i % 5) + 1;
        for (0..tf) |_| try doc_buf.appendSlice(allocator, "kernel scheduler ");
        const pad = ((i * 7) % 25) + 1;
        for (0..pad) |p| {
            const word = try std.fmt.bufPrint(&num_buf, "filler{d} ", .{p});
            try doc_buf.appendSlice(allocator, word);
        }
        _ = try fx.index.indexDocument(@intCast(i), doc_buf.items);
    }

    // Single-term bounded search (`limit = 5`, triggering WAND pruning at > 64 postings)
    const bounded1 = try fx.index.search("kernel", 5);
    defer fx.index.freeResults(bounded1);
    const full1 = try fx.index.search("kernel", 1000);
    defer fx.index.freeResults(full1);
    try std.testing.expectEqual(@as(usize, 5), bounded1.len);
    for (bounded1, full1[0..5]) |b, f| {
        try std.testing.expectEqual(f.doc_id, b.doc_id);
        try std.testing.expectEqual(f.score, b.score);
    }

    // Multi-term AND bounded search (`limit = 7`, triggering multi-term WAND pruning)
    const bounded2 = try fx.index.search("kernel scheduler", 7);
    defer fx.index.freeResults(bounded2);
    const full2 = try fx.index.search("kernel scheduler", 1000);
    defer fx.index.freeResults(full2);
    try std.testing.expectEqual(@as(usize, 7), bounded2.len);
    for (bounded2, full2[0..7]) |b, f| {
        try std.testing.expectEqual(f.doc_id, b.doc_id);
        try std.testing.expectEqual(f.score, b.score);
    }
}
