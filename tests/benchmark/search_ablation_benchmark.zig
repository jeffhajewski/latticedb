//! Independent Search Relevance & Latency Ablation Suite (`zig build search-ablation-benchmark`).
//!
//! Evaluates each of the 5 search improvements in strict isolation against the
//! single-field BM25 AND baseline across a 10,000-symbol Span-backed graph corpus
//! (1,000 parent `:File` nodes, 10,000 `:Symbol` nodes, ~24,000 `:DEFINES`/`:CALLS`
//! edges, 3 FTS indexes `name`/`summary`/`body`, and 64-D semantic vectors, with
//! the query cache disabled).
//!
//! To prevent cross-category distractor masking (where e.g. a 20-word test-mock
//! stub from Q5 would cap Q1/Q2/Q3 at rank 4 when Graph Authority is off), each of
//! the 5 categories owns 25 dedicated concept families (125 canonical targets total)
//! sharing the same 10,000-symbol database:
//!   Q1 (25 queries): Unquoted Multi-Word Phrases (contiguous phrase vs TF=2 scattered long files)
//!   Q2 (25 queries): Multi-Field & Cross-Field Queries (`name`/`summary` vs comment-stuffed `body`)
//!   Q3 (25 queries): 7-8 Word Natural-Language Questions (domain words + conversational padding)
//!   Q4 (25 queries): Semantic Paraphrases & Hybrid Concept + Exact Variant Queries
//!   Q5 (25 queries): Core-API (36 callers) vs 0-Caller Short Test Mocks & Same-File Sibling Chunks

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const Database = lattice.storage.database.Database;
const NodeId = lattice.core.types.NodeId;
const Span = lattice.core.types.Span;
const search_mod = lattice.graph.search;
const SearchOptions = search_mod.SearchOptions;
const FieldWeight = search_mod.FieldWeight;

const VEC_DIMS: usize = 64;
const NUM_BASE_TOPICS: usize = 25;
const NUM_CATEGORIES: usize = 5;
const TOTAL_QUERIES: usize = NUM_BASE_TOPICS * NUM_CATEGORIES; // 125
const TOTAL_SYMBOLS: usize = 10_000;
const TOTAL_FILES: usize = 1_000;

const SLICE_PREFIX = [NUM_CATEGORIES][]const u8{ "qa", "qb", "qc", "qd", "qe" };

const TopicSeed = struct {
    w1: []const u8,
    w2: []const u8,
    w3: []const u8,
    ident_tok: []const u8,
    para_query: []const u8,
};

const SEEDS = [NUM_BASE_TOPICS]TopicSeed{
    .{ .w1 = "readonly", .w2 = "overlay", .w3 = "replay", .ident_tok = "vfs", .para_query = "recover dirty uncheckpointed mount inside immutable container" },
    .{ .w1 = "recycled", .w2 = "cold", .w3 = "slot", .ident_tok = "eviction", .para_query = "prevent large streaming payload scans from displacing hot graph memory" },
    .{ .w1 = "stateless", .w2 = "random", .w3 = "nonce", .ident_tok = "xchacha", .para_query = "authenticated cipher preventing block tampering and swapping" },
    .{ .w1 = "keyfree", .w2 = "ciphertext", .w3 = "delta", .ident_tok = "lsd", .para_query = "upload only modified encrypted blocks to untrusted object store" },
    .{ .w1 = "speculative", .w2 = "branch", .w3 = "horizon", .ident_tok = "cow", .para_query = "clone writable sandbox in microseconds and fold winning edits atomically" },
    .{ .w1 = "continuation", .w2 = "boundary", .w3 = "slice", .ident_tok = "subspan", .para_query = "share deduplicated parent source file across nested functions without copying" },
    .{ .w1 = "fragmented", .w2 = "packed", .w3 = "survivors", .ident_tok = "lzpack", .para_query = "reclaim deleted small payload space online without rewriting entities" },
    .{ .w1 = "torn", .w2 = "sector", .w3 = "barrier", .ident_tok = "journal", .para_query = "survive midflight power loss and reordered disk writes cleanly" },
    .{ .w1 = "quantized", .w2 = "beam", .w3 = "rescore", .ident_tok = "sqtier", .para_query = "fast approximate nearest neighbor walk over compact eight bit vectors" },
    .{ .w1 = "mathematical", .w2 = "heap", .w3 = "ceiling", .ident_tok = "wand", .para_query = "prune low scoring candidates early before looking up document lengths" },
    .{ .w1 = "residual", .w2 = "teleport", .w3 = "diffusion", .ident_tok = "ppr", .para_query = "expand seed entities across neighborhood while penalizing dense hubs" },
    .{ .w1 = "modularity", .w2 = "partition", .w3 = "refinement", .ident_tok = "leiden", .para_query = "cluster connected entities into multi level global thematic summaries" },
    .{ .w1 = "unseparated", .w2 = "character", .w3 = "triplet", .ident_tok = "trigram", .para_query = "match partial inner identifier substrings inside concatenated code names" },
    .{ .w1 = "acronym", .w2 = "mixedcase", .w3 = "subtoken", .ident_tok = "camel", .para_query = "bridge naming conventions between underscore symbols and mixed capitalization" },
    .{ .w1 = "varint", .w2 = "dictionary", .w3 = "leaf", .ident_tok = "inlinedict", .para_query = "embed short rare word lists directly inside index leaves" },
    .{ .w1 = "supersede", .w2 = "validity", .w3 = "epoch", .ident_tok = "bitemporal", .para_query = "inspect historical truth intervals as of an earlier timestamp" },
    .{ .w1 = "exponential", .w2 = "halflife", .w3 = "salience", .ident_tok = "ebbinghaus", .para_query = "downweight stale conversational facts smoothly as time passes" },
    .{ .w1 = "monotonic", .w2 = "consumer", .w3 = "sequence", .ident_tok = "changefeed", .para_query = "tail committed mutations reliably from durable offset positions" },
    .{ .w1 = "subword", .w2 = "attention", .w3 = "pooling", .ident_tok = "gguf", .para_query = "compute neural sentence representations offline on local processor" },
    .{ .w1 = "joint", .w2 = "pair", .w3 = "logit", .ident_tok = "reranker", .para_query = "rescore candidate passages jointly alongside user question for precision" },
    .{ .w1 = "rightmost", .w2 = "sequential", .w3 = "append", .ident_tok = "bigendian", .para_query = "keep consecutive identifiers physically adjacent inside ninety percent full leaves" },
    .{ .w1 = "concurrent", .w2 = "reader", .w3 = "preimage", .ident_tok = "mvcc", .para_query = "isolate active read transactions from ongoing single writer updates" },
    .{ .w1 = "composite", .w2 = "lexicographic", .w3 = "range", .ident_tok = "bindex", .para_query = "accelerate numeric and string inequality predicates without full scans" },
    .{ .w1 = "framed", .w2 = "jsonrpc", .w3 = "dispatch", .ident_tok = "mcp", .para_query = "expose persistent memory recall tools to coding assistants over stdio" },
    .{ .w1 = "merkle", .w2 = "rollback", .w3 = "digest", .ident_tok = "sealed", .para_query = "detect stale whole file replay attacks from untrusted cloud relays" },
};

const FILLER_WORDS = [_][]const u8{
    "page",    "buffer",  "node",    "edge",    "tree",     "index",
    "record",  "storage", "table",   "cursor",  "header",   "offset",
    "length",  "pointer", "cache",   "flush",   "commit",   "batch",
    "state",   "handle",  "lookup",  "entry",   "value",    "schema",
    "column",  "planner", "filter",  "scanner", "iterator", "frame",
    "segment", "arena",   "vector",  "token",   "counter",  "status",
    "latency", "metric",  "config",  "option",  "thread",   "mutex",
    "atomic",  "format",  "version", "context", "driver",   "module",
};

const QueryCategory = enum(u8) {
    q1_phrase = 0,
    q2_multifield = 1,
    q3_nl_question = 2,
    q4_paraphrase_hybrid = 3,
    q5_authority_diversity = 4,

    pub fn label(self: QueryCategory) []const u8 {
        return switch (self) {
            .q1_phrase => "Q1 Phrase",
            .q2_multifield => "Q2 Field",
            .q3_nl_question => "Q3 NL-7w",
            .q4_paraphrase_hybrid => "Q4 Hybrid",
            .q5_authority_diversity => "Q5 Graph",
        };
    }
};

const EvalQuery = struct {
    category: QueryCategory,
    text: []const u8,
    query_vec: [VEC_DIMS]f32,
    targets: [2]NodeId,
    target_count: u8,
};

fn generateBasisVectors() [TOTAL_QUERIES * 2][VEC_DIMS]f32 {
    var prng = std.Random.DefaultPrng.init(0xA7C2_7001);
    const rng = prng.random();
    var basis: [TOTAL_QUERIES * 2][VEC_DIMS]f32 = undefined;
    for (0..basis.len) |t| {
        var norm_sq: f32 = 0.0;
        for (0..VEC_DIMS) |d| {
            const v = rng.float(f32) * 2.0 - 1.0;
            basis[t][d] = v;
            norm_sq += v * v;
        }
        const inv = 1.0 / @sqrt(norm_sq);
        for (0..VEC_DIMS) |d| basis[t][d] *= inv;
    }
    return basis;
}

fn makeNoisyVec(
    rng: std.Random,
    primary: *const [VEC_DIMS]f32,
    secondary: ?*const [VEC_DIMS]f32,
    sec_weight: f32,
    noise_scale: f32,
) [VEC_DIMS]f32 {
    var out: [VEC_DIMS]f32 = undefined;
    var norm_sq: f32 = 0.0;
    const pw = 1.0 - sec_weight;
    for (0..VEC_DIMS) |d| {
        var v = pw * primary[d];
        if (secondary) |s| v += sec_weight * s[d];
        v += noise_scale * (rng.float(f32) * 2.0 - 1.0);
        out[d] = v;
        norm_sq += v * v;
    }
    const inv = if (norm_sq > 1e-12) 1.0 / @sqrt(norm_sq) else 1.0;
    for (0..VEC_DIMS) |d| out[d] *= inv;
    return out;
}

fn appendFillerWords(buf: *std.ArrayListUnmanaged(u8), alloc: Allocator, rng: std.Random, count: usize) !void {
    for (0..count) |_| {
        const w = FILLER_WORDS[rng.uintLessThan(usize, FILLER_WORDS.len)];
        try buf.append(alloc, ' ');
        try buf.appendSlice(alloc, w);
    }
}

fn appendFmt(buf: *std.ArrayListUnmanaged(u8), alloc: Allocator, comptime fmt: []const u8, args: anytype) !void {
    var tmp: [384]u8 = undefined;
    const s = try std.fmt.bufPrint(&tmp, fmt, args);
    try buf.appendSlice(alloc, s);
}

fn sliceWord(buf: []u8, cat: usize, root: []const u8) ![]const u8 {
    // Pure lowercase alphabetical concatenation so `split_identifiers` keeps it a single token.
    return std.fmt.bufPrint(buf, "{s}{s}", .{ SLICE_PREFIX[cat], root });
}

const CorpusFixture = struct {
    db: *Database,
    db_path: []const u8,
    queries: [TOTAL_QUERIES]EvalQuery,

    fn deinit(self: *CorpusFixture, alloc: Allocator) void {
        for (self.queries) |q| alloc.free(q.text);
        self.db.close();
        compat.fs.cwd().deleteFile(self.db_path) catch {};
        compat.fs.cwd().deleteFile("/tmp/lattice_search_ablation_bench.ltdb-wal") catch {};
    }
};

fn insertSymbol(
    db: *Database,
    txn: *lattice.transaction.manager.Transaction,
    parent_file: NodeId,
    name: []const u8,
    summary: []const u8,
    body: []const u8,
) !NodeId {
    const nid = try db.createNode(txn, &.{"Symbol"});
    try db.setNodeProperty(txn, nid, "name", .{ .string_val = name });
    try db.setNodeProperty(txn, nid, "summary", .{ .string_val = summary });
    const sp: Span = try db.putBlob(txn, body, true);
    try db.setNodeProperty(txn, nid, "body", .{ .span_val = sp });
    try db.createEdge(txn, parent_file, nid, "DEFINES");
    return nid;
}

fn buildCorpus(alloc: Allocator) !CorpusFixture {
    const db_path = "/tmp/lattice_search_ablation_bench.ltdb";
    compat.fs.cwd().deleteFile(db_path) catch {};
    compat.fs.cwd().deleteFile("/tmp/lattice_search_ablation_bench.ltdb-wal") catch {};
    compat.fs.cwd().deleteFile("/tmp/lattice_search_ablation_bench.ltdb-journal") catch {};

    const db = try Database.open(alloc, db_path, .{
        .create = true,
        .config = .{
            .enable_wal = true,
            .enable_fts = true,
            .enable_vector = true,
            .vector_dimensions = VEC_DIMS,
            .buffer_pool_size = 128 * 1024 * 1024,
            .enable_query_cache = false,
        },
    });

    try db.createNodeFtsIndex("Symbol", "name");
    try db.createNodeFtsIndex("Symbol", "summary");
    try db.createNodeFtsIndex("Symbol", "body");

    const basis = generateBasisVectors();
    var prng = std.Random.DefaultPrng.init(0x5EA2_C4AB);
    const rng = prng.random();

    var parent_files: [TOTAL_FILES]NodeId = undefined;
    {
        var txn = try db.beginTransaction(.read_write);
        for (0..TOTAL_FILES) |fi| {
            const fid = try db.createNode(&txn, &.{"File"});
            var pbuf: [64]u8 = undefined;
            const path_str = try std.fmt.bufPrint(&pbuf, "src/module_{d:0>4}.zig", .{fi});
            try db.setNodeProperty(&txn, fid, "path", .{ .string_val = path_str });
            parent_files[fi] = fid;
        }
        try db.commitTransaction(&txn);
    }

    const VecQueueItem = struct { nid: NodeId, vec: [VEC_DIMS]f32 };
    var vec_queue = try std.ArrayList(VecQueueItem).initCapacity(alloc, TOTAL_SYMBOLS);
    defer vec_queue.deinit(alloc);

    var high_authority_nodes: std.ArrayListUnmanaged(NodeId) = .empty;
    defer high_authority_nodes.deinit(alloc);

    var all_symbol_ids = try alloc.alloc(NodeId, TOTAL_SYMBOLS);
    defer alloc.free(all_symbol_ids);
    var sym_cursor: usize = 0;

    var queries: [TOTAL_QUERIES]EvalQuery = undefined;
    var qi: usize = 0;

    var text_buf: std.ArrayListUnmanaged(u8) = .empty;
    defer text_buf.deinit(alloc);

    // =========================================================================
    // Build the 5 clean category slices (25 topics each = 125 ground-truth queries)
    // =========================================================================
    {
        var txn = try db.beginTransaction(.read_write);

        // --- SLICE 0: Q1 Phrase Proximity (contiguous ordered phrase vs 8 TF=2 scattered long files) ---
        for (SEEDS, 0..) |seed, c| {
            var b1: [48]u8 = undefined;
            var b2: [48]u8 = undefined;
            var b3: [48]u8 = undefined;
            const w1 = try sliceWord(&b1, 0, seed.w1);
            const w2 = try sliceWord(&b2, 0, seed.w2);
            const w3 = try sliceWord(&b3, 0, seed.w3);
            const b_idx = c;

            // Create the 8 scattered-word TF=2 distractors FIRST (so tie-breaks never favor canonical!)
            for (0..8) |sc| {
                var sname_buf: [96]u8 = undefined;
                const sname = try std.fmt.bufPrint(&sname_buf, "background_sweep_q1_{d}_{d}", .{ c, sc });
                text_buf.clearRetainingCapacity();
                try appendFmt(&text_buf, alloc, "{s} ", .{w3});
                try appendFillerWords(&text_buf, alloc, rng, 42);
                try appendFmt(&text_buf, alloc, " {s} ", .{w1});
                try appendFillerWords(&text_buf, alloc, rng, 42);
                try appendFmt(&text_buf, alloc, " {s} ", .{w2});
                try appendFillerWords(&text_buf, alloc, rng, 38);
                try appendFmt(&text_buf, alloc, " {s} ", .{w2});
                try appendFillerWords(&text_buf, alloc, rng, 30);
                try appendFmt(&text_buf, alloc, " {s} ", .{w3});
                try appendFillerWords(&text_buf, alloc, rng, 30);
                try appendFmt(&text_buf, alloc, " {s}", .{w1});

                const dfile = parent_files[200 + (c * 13 + sc * 7) % 700];
                const did = try insertSymbol(db, &txn, dfile, sname, "Subsystem maintenance sweep over diagnostic counters", text_buf.items);
                all_symbol_ids[sym_cursor] = did;
                sym_cursor += 1;
                const other_b = (b_idx + sc + 3) % (TOTAL_QUERIES * 2);
                try vec_queue.append(alloc, .{ .nid = did, .vec = makeNoisyVec(rng, &basis[other_b], &basis[b_idx], 0.35, 0.25) });
            }

            // Canonical symbol: single contiguous ordered phrase `w1 w2 w3` in a 145-word body
            var cname_buf: [96]u8 = undefined;
            const cname = try std.fmt.bufPrint(&cname_buf, "core_handler_q1_{d}", .{c});
            text_buf.clearRetainingCapacity();
            try appendFillerWords(&text_buf, alloc, rng, 40);
            try appendFmt(&text_buf, alloc, " {s} {s} {s} ", .{ w1, w2, w3 });
            try appendFillerWords(&text_buf, alloc, rng, 102);

            const cid = try insertSymbol(db, &txn, parent_files[c], cname, "Primary storage execution routine", text_buf.items);
            all_symbol_ids[sym_cursor] = cid;
            sym_cursor += 1;
            try high_authority_nodes.append(alloc, cid);
            try vec_queue.append(alloc, .{ .nid = cid, .vec = makeNoisyVec(rng, &basis[b_idx], null, 0.0, 0.08) });

            const other_q = (b_idx + 17) % (TOTAL_QUERIES * 2);
            queries[qi] = .{
                .category = .q1_phrase,
                .text = try std.fmt.allocPrint(alloc, "{s} {s} {s}", .{ w1, w2, w3 }),
                .query_vec = makeNoisyVec(rng, &basis[b_idx], &basis[other_q], 0.28, 0.25),
                .targets = .{ cid, 0 },
                .target_count = 1,
            };
            qi += 1;
        }

        // --- SLICE 1: Q2 Multi-Field & Cross-Field BM25F (`name^4, summary^2, body^1` vs comment-stuffed `body`) ---
        for (SEEDS, 0..) |seed, c| {
            var b1: [48]u8 = undefined;
            var b2: [48]u8 = undefined;
            var bi: [48]u8 = undefined;
            const w1 = try sliceWord(&b1, 1, seed.w1);
            const w2 = try sliceWord(&b2, 1, seed.w2);
            const id_tok = try sliceWord(&bi, 1, seed.ident_tok);
            const b_idx = 25 + c;

            // 8 legacy shim distractors whose `body` repeats the target words 6 times in noisy comments,
            // while `name` and `summary` are unrelated migration adapters!
            for (0..8) |nb| {
                var nname_buf: [96]u8 = undefined;
                const nname = try std.fmt.bufPrint(&nname_buf, "legacy_migration_shim_{d}_{d}", .{ c, nb });
                text_buf.clearRetainingCapacity();
                for (0..6) |_| {
                    try appendFillerWords(&text_buf, alloc, rng, 14);
                    if (c < 13) {
                        try appendFmt(&text_buf, alloc, " {s} {s} ", .{ id_tok, w1 });
                    } else {
                        try appendFmt(&text_buf, alloc, " {s} {s} ", .{ w1, w2 });
                    }
                }
                const dfile = parent_files[220 + (c * 17 + nb * 11) % 700];
                const did = try insertSymbol(db, &txn, dfile, nname, "Deprecated flag compatibility wrapper", text_buf.items);
                all_symbol_ids[sym_cursor] = did;
                sym_cursor += 1;
                const other_b = (b_idx + nb + 5) % (TOTAL_QUERIES * 2);
                try vec_queue.append(alloc, .{ .nid = did, .vec = makeNoisyVec(rng, &basis[other_b], &basis[b_idx], 0.35, 0.25) });
            }

            if (c < 13) {
                // Sub-case 2A (13 queries): Field importance — canonical symbol holds `id_tok` & `w1` in `name`
                // and `summary` + once in a 160-word `body`, vs 8 shims repeating `id_tok w1` 6x in shorter `body`!
                var cname_buf: [96]u8 = undefined;
                const cname = try std.fmt.bufPrint(&cname_buf, "{s}_{s}_engine", .{ id_tok, w1 });
                var csum_buf: [160]u8 = undefined;
                const csum = try std.fmt.bufPrint(&csum_buf, "Implements {s} {s} coordination", .{ id_tok, w1 });
                text_buf.clearRetainingCapacity();
                try appendFillerWords(&text_buf, alloc, rng, 75);
                try appendFmt(&text_buf, alloc, " {s} ", .{id_tok});
                try appendFillerWords(&text_buf, alloc, rng, 40);
                try appendFmt(&text_buf, alloc, " {s} ", .{w1});
                try appendFillerWords(&text_buf, alloc, rng, 55);

                const cid = try insertSymbol(db, &txn, parent_files[25 + c], cname, csum, text_buf.items);
                all_symbol_ids[sym_cursor] = cid;
                sym_cursor += 1;
                try high_authority_nodes.append(alloc, cid);
                try vec_queue.append(alloc, .{ .nid = cid, .vec = makeNoisyVec(rng, &basis[b_idx], null, 0.0, 0.08) });

                const other_q = (b_idx + 19) % (TOTAL_QUERIES * 2);
                queries[qi] = .{
                    .category = .q2_multifield,
                    .text = try std.fmt.allocPrint(alloc, "{s} {s}", .{ id_tok, w1 }),
                    .query_vec = makeNoisyVec(rng, &basis[b_idx], &basis[other_q], 0.30, 0.25),
                    .targets = .{ cid, 0 },
                    .target_count = 1,
                };
            } else {
                // Sub-case 2B (12 queries): Cross-Field Split — `id_tok` is ONLY in `name`, `w1` is ONLY in `summary`,
                // and `w2` is ONLY in `body`! Neither single-field search nor naive per-field AND can match `id_tok w1 w2`!
                var cname_buf: [96]u8 = undefined;
                const cname = try std.fmt.bufPrint(&cname_buf, "{s}_controller_{d}", .{ id_tok, c });
                var csum_buf: [160]u8 = undefined;
                const csum = try std.fmt.bufPrint(&csum_buf, "Coordinates {s} lifecycle transitions", .{w1});
                text_buf.clearRetainingCapacity();
                try appendFillerWords(&text_buf, alloc, rng, 65);
                try appendFmt(&text_buf, alloc, " {s} ", .{w2});
                try appendFillerWords(&text_buf, alloc, rng, 70);

                const cid = try insertSymbol(db, &txn, parent_files[25 + c], cname, csum, text_buf.items);
                all_symbol_ids[sym_cursor] = cid;
                sym_cursor += 1;
                try high_authority_nodes.append(alloc, cid);
                try vec_queue.append(alloc, .{ .nid = cid, .vec = makeNoisyVec(rng, &basis[b_idx], null, 0.0, 0.08) });

                const other_q = (b_idx + 23) % (TOTAL_QUERIES * 2);
                queries[qi] = .{
                    .category = .q2_multifield,
                    .text = try std.fmt.allocPrint(alloc, "{s} {s} {s}", .{ id_tok, w1, w2 }),
                    .query_vec = makeNoisyVec(rng, &basis[b_idx], &basis[other_q], 0.30, 0.25),
                    .targets = .{ cid, 0 },
                    .target_count = 1,
                };
            }
            qi += 1;
        }

        // --- SLICE 2: Q3 7-8 Word Natural-Language Questions (3 domain words + 4 conversational/filler words) ---
        for (SEEDS, 0..) |seed, c| {
            var b1: [48]u8 = undefined;
            var b2: [48]u8 = undefined;
            var b3: [48]u8 = undefined;
            const w1 = try sliceWord(&b1, 2, seed.w1);
            const w2 = try sliceWord(&b2, 2, seed.w2);
            const w3 = try sliceWord(&b3, 2, seed.w3);
            const b_idx = 50 + c;

            // Partial 1-word distractors so naive 1-term OR gets flooded unless Quorum requires >=2-3 rare terms
            for (0..6) |pd| {
                var pname_buf: [96]u8 = undefined;
                const pname = try std.fmt.bufPrint(&pname_buf, "partial_helper_q3_{d}_{d}", .{ c, pd });
                text_buf.clearRetainingCapacity();
                const single_w = switch (pd % 3) {
                    0 => w1,
                    1 => w2,
                    else => w3,
                };
                try appendFmt(&text_buf, alloc, "{s} {s} ", .{ single_w, single_w });
                try appendFillerWords(&text_buf, alloc, rng, 35);
                const dfile = parent_files[250 + (c * 19 + pd * 5) % 700];
                const did = try insertSymbol(db, &txn, dfile, pname, "Auxiliary single-aspect routine", text_buf.items);
                all_symbol_ids[sym_cursor] = did;
                sym_cursor += 1;
                const other_b = (b_idx + pd + 9) % (TOTAL_QUERIES * 2);
                try vec_queue.append(alloc, .{ .nid = did, .vec = makeNoisyVec(rng, &basis[other_b], &basis[b_idx], 0.30, 0.25) });
            }

            var cname_buf: [96]u8 = undefined;
            const cname = try std.fmt.bufPrint(&cname_buf, "subsystem_service_q3_{d}", .{c});
            text_buf.clearRetainingCapacity();
            try appendFillerWords(&text_buf, alloc, rng, 45);
            try appendFmt(&text_buf, alloc, " {s} {s} {s} ", .{ w1, w2, w3 });
            try appendFillerWords(&text_buf, alloc, rng, 90);

            const cid = try insertSymbol(db, &txn, parent_files[50 + c], cname, "Core transactional service workflow", text_buf.items);
            all_symbol_ids[sym_cursor] = cid;
            sym_cursor += 1;
            try high_authority_nodes.append(alloc, cid);
            try vec_queue.append(alloc, .{ .nid = cid, .vec = makeNoisyVec(rng, &basis[b_idx], null, 0.0, 0.08) });

            const other_q = (b_idx + 29) % (TOTAL_QUERIES * 2);
            // 7 non-stopword natural-language question: 3 domain words + 2 corpus-present filler words (`cache`, `commit`) + 2 absent conversational words (`explain`, `safely`)
            queries[qi] = .{
                .category = .q3_nl_question,
                .text = try std.fmt.allocPrint(alloc, "explain how {s} {s} {s} handles cache commit safely", .{ w1, w2, w3 }),
                .query_vec = makeNoisyVec(rng, &basis[b_idx], &basis[other_q], 0.32, 0.26),
                .targets = .{ cid, 0 },
                .target_count = 1,
            };
            qi += 1;
        }

        // --- SLICE 3: Q4 Semantic Paraphrases & Hybrid Concept + Exact Pin ---
        for (SEEDS, 0..) |seed, c| {
            var bi: [48]u8 = undefined;
            var b1: [48]u8 = undefined;
            const pin_tok = try sliceWord(&bi, 3, seed.ident_tok);
            const w1 = try sliceWord(&b1, 3, seed.w1);
            const b_idx = 75 + c;

            // 6 near-identical semantic sibling variants sharing almost the exact same 64-D vector (`noise = 0.05`)
            // so Vector-only search confuses the 7 variants (`Top-1 ~ 14%`), while Hybrid RRF uses the exact lexical pin!
            for (0..6) |sv| {
                var vname_buf: [96]u8 = undefined;
                const vname = try std.fmt.bufPrint(&vname_buf, "protocol_variant_{d}_{d}", .{ c, sv });
                text_buf.clearRetainingCapacity();
                try appendFillerWords(&text_buf, alloc, rng, 55);
                try appendFmt(&text_buf, alloc, " {s} ", .{w1});
                try appendFillerWords(&text_buf, alloc, rng, 65);
                const dfile = parent_files[300 + (c * 11 + sv * 13) % 650];
                const did = try insertSymbol(db, &txn, dfile, vname, "Alternative protocol revision handler", text_buf.items);
                all_symbol_ids[sym_cursor] = did;
                sym_cursor += 1;
                const vec_noise: f32 = if (c < 10) 0.22 else 0.04;
                try vec_queue.append(alloc, .{ .nid = did, .vec = makeNoisyVec(rng, &basis[b_idx], null, 0.0, vec_noise) });
            }

            var cname_buf: [96]u8 = undefined;
            const cname = try std.fmt.bufPrint(&cname_buf, "canonical_impl_q4_{d}", .{c});
            text_buf.clearRetainingCapacity();
            try appendFillerWords(&text_buf, alloc, rng, 50);
            try appendFmt(&text_buf, alloc, " {s} {s} ", .{ pin_tok, w1 });
            try appendFillerWords(&text_buf, alloc, rng, 70);

            const cid = try insertSymbol(db, &txn, parent_files[75 + c], cname, "Canonical implementation routine", text_buf.items);
            all_symbol_ids[sym_cursor] = cid;
            sym_cursor += 1;
            try high_authority_nodes.append(alloc, cid);
            try vec_queue.append(alloc, .{ .nid = cid, .vec = makeNoisyVec(rng, &basis[b_idx], null, 0.0, 0.05) });

            // First 10 queries: pure zero-overlap semantic paraphrase; remaining 15: paraphrase + exact `pin_tok`
            const qtxt = if (c < 10)
                try alloc.dupe(u8, seed.para_query)
            else
                try std.fmt.allocPrint(alloc, "{s} {s}", .{ seed.para_query, pin_tok });

            queries[qi] = .{
                .category = .q4_paraphrase_hybrid,
                .text = qtxt,
                .query_vec = makeNoisyVec(rng, &basis[b_idx], null, 0.0, 0.09),
                .targets = .{ cid, 0 },
                .target_count = 1,
            };
            qi += 1;
        }

        // --- SLICE 4: Q5 Graph Incoming-Edge Authority (36 callers vs 0-caller short test mocks)
        //              & Multi-Target Parent-File / Cosine-MMR Diversity ---
        for (SEEDS, 0..) |seed, c| {
            var b1: [48]u8 = undefined;
            var b2: [48]u8 = undefined;
            var b3: [48]u8 = undefined;
            const w1 = try sliceWord(&b1, 4, seed.w1);
            const w2 = try sliceWord(&b2, 4, seed.w2);
            const w3 = try sliceWord(&b3, 4, seed.w3);
            const b_idx_a = 100 + c;
            const b_idx_b = 125 + c; // Orthogonal second aspect vector for target B!
            const file_a = parent_files[100 + c];
            const file_b = parent_files[125 + c];

            // 1. 3 tiny 22-word 0-caller Test-Mock stubs in a shared test file (short length makes raw BM25
            //    rank all 3 test mocks at #1, #2, #3 ahead of the real 155-word core APIs unless Graph Authority runs!)
            const test_file = parent_files[950 + c];
            for (0..3) |tm| {
                var tname_buf: [96]u8 = undefined;
                const tname = try std.fmt.bufPrint(&tname_buf, "mock_q5_{d}_stub_{d}", .{ c, tm });
                text_buf.clearRetainingCapacity();
                try appendFmt(&text_buf, alloc, "stub {s} {s} {s} ", .{ w1, w2, w3 });
                try appendFillerWords(&text_buf, alloc, rng, 18);
                const tmid = try insertSymbol(db, &txn, test_file, tname, "Unit test mock stub", text_buf.items);
                all_symbol_ids[sym_cursor] = tmid;
                sym_cursor += 1;
                try vec_queue.append(alloc, .{ .nid = tmid, .vec = makeNoisyVec(rng, &basis[b_idx_a], null, 0.0, 0.08) });
            }

            // 2. Canonical Target A (in `file_a`, 36 incoming `:CALLS` edges, 150-word body)
            var aname_buf: [96]u8 = undefined;
            const aname = try std.fmt.bufPrint(&aname_buf, "core_api_primary_q5_{d}", .{c});
            text_buf.clearRetainingCapacity();
            try appendFillerWords(&text_buf, alloc, rng, 42);
            try appendFmt(&text_buf, alloc, " {s} {s} {s} ", .{ w1, w2, w3 });
            try appendFillerWords(&text_buf, alloc, rng, 105);
            const cid_a = try insertSymbol(db, &txn, file_a, aname, "Primary public API entrypoint", text_buf.items);
            all_symbol_ids[sym_cursor] = cid_a;
            sym_cursor += 1;
            try high_authority_nodes.append(alloc, cid_a);
            try vec_queue.append(alloc, .{ .nid = cid_a, .vec = makeNoisyVec(rng, &basis[b_idx_a], null, 0.0, 0.06) });

            // 3. 7 near-duplicate sibling chunks ALSO inside `file_a` (with slightly shorter 142-word bodies &
            //    vectors tightly clustered around `basis[b_idx_a]`, crowding Target B out of Top-10 unless
            //    Parent File Dedup OR Vector Cosine MMR diversifies the result set!)
            for (0..7) |chk| {
                var chname_buf: [96]u8 = undefined;
                const chname = try std.fmt.bufPrint(&chname_buf, "file_a_internal_chunk_{d}_{d}", .{ c, chk });
                text_buf.clearRetainingCapacity();
                try appendFillerWords(&text_buf, alloc, rng, 38);
                try appendFmt(&text_buf, alloc, " {s} {s} {s} ", .{ w1, w2, w3 });
                try appendFillerWords(&text_buf, alloc, rng, 104);
                const chid = try insertSymbol(db, &txn, file_a, chname, "Internal helper chunk in same module", text_buf.items);
                all_symbol_ids[sym_cursor] = chid;
                sym_cursor += 1;
                try vec_queue.append(alloc, .{ .nid = chid, .vec = makeNoisyVec(rng, &basis[b_idx_a], null, 0.0, 0.05) });
            }

            // 4. Canonical Target B (in distinct `file_b`, 36 incoming `:CALLS` edges, 168-word body so it sits at
            //    Rank 12 in raw BM25 behind 3 test mocks + Target A + 7 `file_a` chunks, with orthogonal vector `basis[b_idx_b]`!)
            var bname_buf: [96]u8 = undefined;
            const bname = try std.fmt.bufPrint(&bname_buf, "core_api_partner_q5_{d}", .{c});
            text_buf.clearRetainingCapacity();
            try appendFillerWords(&text_buf, alloc, rng, 48);
            try appendFmt(&text_buf, alloc, " {s} {s} {s} ", .{ w1, w2, w3 });
            try appendFillerWords(&text_buf, alloc, rng, 117);
            const cid_b = try insertSymbol(db, &txn, file_b, bname, "Partner subsystem public API", text_buf.items);
            all_symbol_ids[sym_cursor] = cid_b;
            sym_cursor += 1;
            try high_authority_nodes.append(alloc, cid_b);
            try vec_queue.append(alloc, .{ .nid = cid_b, .vec = makeNoisyVec(rng, &basis[b_idx_b], null, 0.0, 0.06) });

            queries[qi] = .{
                .category = .q5_authority_diversity,
                .text = try std.fmt.allocPrint(alloc, "{s} {s} {s}", .{ w1, w2, w3 }),
                .query_vec = makeNoisyVec(rng, &basis[b_idx_a], &basis[b_idx_b], 0.45, 0.12),
                .targets = .{ cid_a, cid_b },
                .target_count = 2,
            };
            qi += 1;
        }

        try db.commitTransaction(&txn);
    }

    const foreground_count = sym_cursor;

    // 2. Fill remaining symbols up to 10,000 in batches of 1,000 for realistic 10K-symbol FTS & HNSW scale.
    while (sym_cursor < TOTAL_SYMBOLS) {
        const batch_end = @min(TOTAL_SYMBOLS, sym_cursor + 1000);
        var txn = try db.beginTransaction(.read_write);
        while (sym_cursor < batch_end) : (sym_cursor += 1) {
            const pfile = parent_files[160 + (sym_cursor % (TOTAL_FILES - 220))];
            const fw1 = FILLER_WORDS[rng.uintLessThan(usize, FILLER_WORDS.len)];
            const fw2 = FILLER_WORDS[rng.uintLessThan(usize, FILLER_WORDS.len)];
            var bname_buf: [96]u8 = undefined;
            const bname = try std.fmt.bufPrint(&bname_buf, "{s}_{s}_worker_{d}", .{ fw1, fw2, sym_cursor });
            var bsum_buf: [128]u8 = undefined;
            const bsum = try std.fmt.bufPrint(&bsum_buf, "Background routine updating {s} and {s}", .{ fw1, fw2 });

            text_buf.clearRetainingCapacity();
            try appendFillerWords(&text_buf, alloc, rng, 115);

            const bid = try insertSymbol(db, &txn, pfile, bname, bsum, text_buf.items);
            all_symbol_ids[sym_cursor] = bid;

            const t1 = sym_cursor % (TOTAL_QUERIES * 2);
            const t2 = (sym_cursor * 11 + 7) % (TOTAL_QUERIES * 2);
            try vec_queue.append(alloc, .{ .nid = bid, .vec = makeNoisyVec(rng, &basis[t1], &basis[t2], 0.48, 0.45) });
        }
        try db.commitTransaction(&txn);
    }

    // 3. Build call graph (~22,000 `:CALLS` edges):
    //    - Each canonical core API node receives 36 incoming `:CALLS` edges.
    //    - Test-mock stubs and internal chunks receive 0 incoming `:CALLS` edges.
    //    - Background symbols form a sparse 2-out-degree call graph.
    {
        var txn = try db.beginTransaction(.read_write);
        for (high_authority_nodes.items, 0..) |auth_id, ai| {
            for (0..36) |caller_k| {
                const caller_idx = foreground_count + ((ai * 131 + caller_k * 79) % (TOTAL_SYMBOLS - foreground_count));
                try db.createEdge(&txn, all_symbol_ids[caller_idx], auth_id, "CALLS");
            }
        }
        var edge_i: usize = foreground_count;
        while (edge_i < TOTAL_SYMBOLS) : (edge_i += 1) {
            const src = all_symbol_ids[edge_i];
            const dst1 = all_symbol_ids[foreground_count + ((edge_i * 31 + 17) % (TOTAL_SYMBOLS - foreground_count))];
            const dst2 = all_symbol_ids[foreground_count + ((edge_i * 73 + 41) % (TOTAL_SYMBOLS - foreground_count))];
            if (src != dst1) try db.createEdge(&txn, src, dst1, "CALLS");
            if (src != dst2 and dst1 != dst2) try db.createEdge(&txn, src, dst2, "CALLS");
            if (edge_i % 2500 == 0) {
                try db.commitTransaction(&txn);
                txn = try db.beginTransaction(.read_write);
            }
        }
        try db.commitTransaction(&txn);
    }

    // 4. Populate all 10,000 64-D HNSW vectors.
    for (vec_queue.items) |item| {
        try db.setNodeVector(item.nid, &item.vec);
    }

    return .{
        .db = db,
        .db_path = db_path,
        .queries = queries,
    };
}

const AblationMetrics = struct {
    name: []const u8,
    mrr10: f64,
    top1_pct: f64,
    ndcg10: f64,
    recall10: f64,
    zero_hit_pct: f64,
    parent_div10: f64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    cat_mrr: [5]f64,
    q5_recall10: f64,
    q5_file_div: f64,
};

fn percentileUs(lat_ns: []u64, pct: f64) f64 {
    if (lat_ns.len == 0) return 0.0;
    const idx_f = (pct / 100.0) * @as(f64, @floatFromInt(lat_ns.len - 1));
    const idx: usize = @intFromFloat(idx_f);
    return @as(f64, @floatFromInt(lat_ns[@min(idx, lat_ns.len - 1)])) / 1000.0;
}

fn evalConfig(
    alloc: Allocator,
    fixture: *const CorpusFixture,
    name: []const u8,
    base_opts: SearchOptions,
    via_cypher: bool,
) !AblationMetrics {
    const num_q = fixture.queries.len;
    var timings = try alloc.alloc(u64, num_q);
    defer alloc.free(timings);

    // Warmup first 10 queries so buffer-pool state is steady across every row.
    for (fixture.queries[0..10]) |q| {
        var opts = base_opts;
        opts.query_vector = &q.query_vec;
        var res = try fixture.db.search(alloc, q.text, opts);
        res.deinit();
    }

    var sum_mrr: f64 = 0.0;
    var sum_top1: f64 = 0.0;
    var sum_ndcg: f64 = 0.0;
    var sum_recall: f64 = 0.0;
    var zero_hits: usize = 0;
    var sum_parent_div: f64 = 0.0;
    var div_queries: usize = 0;
    var cat_mrr_sum = [_]f64{ 0, 0, 0, 0, 0 };
    var cat_counts = [_]usize{ 0, 0, 0, 0, 0 };
    var q5_recall_sum: f64 = 0.0;
    var q5_div_sum: f64 = 0.0;
    var q5_div_cnt: usize = 0;

    const defines_sym = try fixture.db.symbol_table.lookup("DEFINES");

    for (fixture.queries, 0..) |q, qi| {
        var hit_ids_buf: [10]NodeId = undefined;
        var hit_len: usize = 0;

        if (!via_cypher) {
            var opts = base_opts;
            opts.query_vector = &q.query_vec;
            opts.limit = 10;

            const t0 = compat.nanoTimestamp();
            var res = try fixture.db.search(alloc, q.text, opts);
            const t1 = compat.nanoTimestamp();
            defer res.deinit();

            timings[qi] = @intCast(@max(0, t1 - t0));
            hit_len = @min(res.hits.len, 10);
            for (0..hit_len) |hi| hit_ids_buf[hi] = res.hits[hi].node_id;
        } else {
            var params = std.StringHashMap(lattice.core.types.PropertyValue).init(alloc);
            defer params.deinit();

            var vec_vals: [VEC_DIMS]lattice.core.types.PropertyValue = undefined;
            for (q.query_vec, 0..) |vf, vi| vec_vals[vi] = .{ .float_val = @as(f64, vf) };

            var map_entries = [_]lattice.core.types.PropertyValue.MapEntry{
                .{ .key = "label", .value = .{ .string_val = "Symbol" } },
                .{ .key = "limit", .value = .{ .int_val = 10 } },
                .{ .key = "proximity_boost", .value = .{ .float_val = @as(f64, base_opts.proximity_boost) } },
                .{ .key = "min_should_match", .value = .{ .float_val = @as(f64, base_opts.min_should_match) } },
                .{ .key = "quorum_min_terms", .value = .{ .int_val = @intCast(base_opts.quorum_min_terms) } },
                .{ .key = "authority_weight", .value = .{ .float_val = @as(f64, base_opts.authority_weight) } },
                .{ .key = "authority_edge", .value = .{ .string_val = "CALLS" } },
                .{ .key = "parent_edge", .value = .{ .string_val = "DEFINES" } },
                .{ .key = "max_per_parent", .value = .{ .int_val = @intCast(base_opts.max_per_parent) } },
                .{ .key = "query_vector", .value = .{ .list_val = &vec_vals } },
            };
            try params.put("q", .{ .string_val = q.text });
            try params.put("opts", .{ .map_val = &map_entries });

            const cypher = "CALL db.search($q, $opts) YIELD nodeId RETURN nodeId";
            const t0 = compat.nanoTimestamp();
            var qres = try fixture.db.queryWithParams(cypher, &params);
            const t1 = compat.nanoTimestamp();
            defer qres.deinit();

            timings[qi] = @intCast(@max(0, t1 - t0));
            hit_len = @min(qres.rows.len, 10);
            for (0..hit_len) |hi| {
                hit_ids_buf[hi] = @intCast(qres.rows[hi].values[0].int_val);
            }
        }

        const hits = hit_ids_buf[0..hit_len];
        if (hits.len == 0) zero_hits += 1;

        var first_rr: f64 = 0.0;
        var top1: f64 = 0.0;
        for (hits, 0..) |hid, rank| {
            var is_target = false;
            for (q.targets[0..q.target_count]) |tid| {
                if (hid == tid) {
                    is_target = true;
                    break;
                }
            }
            if (is_target) {
                if (rank == 0) top1 = 1.0;
                first_rr = 1.0 / @as(f64, @floatFromInt(rank + 1));
                break;
            }
        }

        var found_targets: usize = 0;
        var dcg: f64 = 0.0;
        for (q.targets[0..q.target_count]) |tid| {
            for (hits, 0..) |hid, rank| {
                if (hid == tid) {
                    found_targets += 1;
                    dcg += 1.0 / (@log(@as(f64, @floatFromInt(rank + 2))) / @log(2.0));
                    break;
                }
            }
        }
        var idcg: f64 = 0.0;
        for (0..q.target_count) |ri| {
            idcg += 1.0 / (@log(@as(f64, @floatFromInt(ri + 2))) / @log(2.0));
        }
        const ndcg = if (idcg > 0.0) dcg / idcg else 0.0;
        const recall = @as(f64, @floatFromInt(found_targets)) / @as(f64, @floatFromInt(q.target_count));

        if (hits.len > 0) {
            var unique_parents: [10]NodeId = undefined;
            var up_len: usize = 0;
            for (hits) |hid| {
                var p_id: NodeId = hid;
                if (fixture.db.edge_store.getIncomingRefsByType(hid, defines_sym)) |it_val| {
                    var it = it_val;
                    defer it.deinit();
                    if (it.next() catch null) |ref| p_id = ref.source;
                } else |_| {}
                var seen = false;
                for (unique_parents[0..up_len]) |existing| {
                    if (existing == p_id) {
                        seen = true;
                        break;
                    }
                }
                if (!seen) {
                    unique_parents[up_len] = p_id;
                    up_len += 1;
                }
            }
            const div_ratio = @as(f64, @floatFromInt(up_len)) / @as(f64, @floatFromInt(hits.len));
            sum_parent_div += div_ratio;
            div_queries += 1;
            if (q.category == .q5_authority_diversity) {
                q5_div_sum += div_ratio;
                q5_div_cnt += 1;
            }
        }

        if (q.category == .q5_authority_diversity) {
            q5_recall_sum += recall;
        }

        sum_mrr += first_rr;
        sum_top1 += top1;
        sum_ndcg += ndcg;
        sum_recall += recall;

        const c_idx = @intFromEnum(q.category);
        cat_mrr_sum[c_idx] += first_rr;
        cat_counts[c_idx] += 1;
    }

    std.mem.sort(u64, timings, {}, std.sort.asc(u64));
    const n_f = @as(f64, @floatFromInt(num_q));

    var cat_mrr: [5]f64 = undefined;
    for (0..5) |ci| {
        cat_mrr[ci] = if (cat_counts[ci] > 0) cat_mrr_sum[ci] / @as(f64, @floatFromInt(cat_counts[ci])) else 0.0;
    }

    return .{
        .name = name,
        .mrr10 = sum_mrr / n_f,
        .top1_pct = 100.0 * (sum_top1 / n_f),
        .ndcg10 = sum_ndcg / n_f,
        .recall10 = 100.0 * (sum_recall / n_f),
        .zero_hit_pct = 100.0 * (@as(f64, @floatFromInt(zero_hits)) / n_f),
        .parent_div10 = if (div_queries > 0) 100.0 * (sum_parent_div / @as(f64, @floatFromInt(div_queries))) else 0.0,
        .p50_us = percentileUs(timings, 50.0),
        .p95_us = percentileUs(timings, 95.0),
        .p99_us = percentileUs(timings, 99.0),
        .cat_mrr = cat_mrr,
        .q5_recall10 = 100.0 * (q5_recall_sum / 25.0),
        .q5_file_div = if (q5_div_cnt > 0) 100.0 * (q5_div_sum / @as(f64, @floatFromInt(q5_div_cnt))) else 0.0,
    };
}

pub fn main() !void {
    const alloc = std.heap.c_allocator;

    const build_t0 = compat.nanoTimestamp();
    var fixture = try buildCorpus(alloc);
    defer fixture.deinit(alloc);
    const build_ms = @as(f64, @floatFromInt(@max(0, compat.nanoTimestamp() - build_t0))) / 1_000_000.0;

    const body_only = [_]FieldWeight{.{ .property = "body", .weight = 1.0, .b = 0.75 }};
    const unweighted_fields = [_]FieldWeight{
        .{ .property = "name", .weight = 1.0, .b = 0.75 },
        .{ .property = "summary", .weight = 1.0, .b = 0.75 },
        .{ .property = "body", .weight = 1.0, .b = 0.75 },
    };
    const bm25f_fields = [_]FieldWeight{
        .{ .property = "name", .weight = 4.0, .b = 0.35 },
        .{ .property = "summary", .weight = 2.0, .b = 0.55 },
        .{ .property = "body", .weight = 1.0, .b = 0.75 },
    };

    const baseline_opts = SearchOptions{
        .label = "Symbol",
        .fields = &body_only,
        .enable_lexical = true,
        .enable_bm25f = false,
        .proximity_boost = 0.0,
        .min_should_match = 1.0,
        .quorum_min_terms = 3,
        .fuzzy_fallback = false,
        .enable_vector = false,
        .authority_weight = 0.0,
        .max_per_parent = 0,
        .mmr_lambda = 1.0,
        .limit = 10,
    };

    var results: [13]AblationMetrics = undefined;

    // 0. Baseline (Single-Field BM25 AND on `body`)
    results[0] = try evalConfig(alloc, &fixture, "0. Baseline (Single-Field BM25 AND on body)", baseline_opts, false);

    // 1. + (#1) Phrase Proximity Boost ONLY
    {
        var o = baseline_opts;
        o.proximity_boost = 0.45;
        results[1] = try evalConfig(alloc, &fixture, "1. + (#1) Phrase Proximity Boost ONLY", o, false);
    }

    // 2. + (#4) Quorum WAND (min_should_match = 0.45) ONLY
    {
        var o = baseline_opts;
        o.min_should_match = 0.45;
        o.quorum_min_terms = 3;
        results[2] = try evalConfig(alloc, &fixture, "2. + (#4) Quorum WAND (min_match=0.45) ONLY", o, false);
    }

    // 3. + (#2a) Naive Unweighted Multi-Field Per-Field-AND Sum (no BM25F)
    {
        var o = baseline_opts;
        o.fields = &unweighted_fields;
        o.enable_bm25f = false;
        results[3] = try evalConfig(alloc, &fixture, "3. + (#2a) Naive Unweighted 3-Field Sum", o, false);
    }

    // 4. + (#2b) True Multi-Field BM25F (name^4, summary^2, body^1) ONLY
    {
        var o = baseline_opts;
        o.fields = &bm25f_fields;
        o.enable_bm25f = true;
        results[4] = try evalConfig(alloc, &fixture, "4. + (#2b) Multi-Field BM25F (4/2/1) ONLY", o, false);
    }

    // 5. + (#5a) Graph Incoming-Edge Authority ONLY
    {
        var o = baseline_opts;
        o.authority_weight = 0.20;
        o.authority_edge_type = "CALLS";
        results[5] = try evalConfig(alloc, &fixture, "5. + (#5a) Graph Incoming CALLS Authority ONLY", o, false);
    }

    // 6. + (#5b) Parent File Dedup (max_per_parent=1) ONLY
    {
        var o = baseline_opts;
        o.parent_edge_type = "DEFINES";
        o.max_per_parent = 1;
        results[6] = try evalConfig(alloc, &fixture, "6. + (#5b) Parent File Dedup (max=1) ONLY", o, false);
    }

    // 7. + (#5c) Vector Cosine MMR (lambda=0.65) ONLY
    {
        var o = baseline_opts;
        o.mmr_lambda = 0.65;
        results[7] = try evalConfig(alloc, &fixture, "7. + (#5c) Vector Cosine MMR (0.65) ONLY", o, false);
    }

    // 8. Pure Vector HNSW ONLY (SQ8 + exact rescore)
    {
        var o = baseline_opts;
        o.enable_lexical = false;
        o.enable_vector = true;
        results[8] = try evalConfig(alloc, &fixture, "8. Vector HNSW ONLY (64-D SQ8 + f32 rescore)", o, false);
    }

    // 9. + (#3) Hybrid RRF (Baseline BM25 + Vector HNSW) ONLY
    {
        var o = baseline_opts;
        o.enable_vector = true;
        results[9] = try evalConfig(alloc, &fixture, "9. + (#3) Hybrid RRF (Base BM25 + Vector) ONLY", o, false);
    }

    // 10. Full Lexical Stack (#1 Proximity + #2 BM25F + #4 Quorum — NO vectors)
    {
        var o = baseline_opts;
        o.fields = &bm25f_fields;
        o.enable_bm25f = true;
        o.proximity_boost = 0.45;
        o.min_should_match = 0.45;
        o.quorum_min_terms = 3;
        results[10] = try evalConfig(alloc, &fixture, "10. Full Lexical (#1 Prox + #2 BM25F + #4 Quorum)", o, false);
    }

    // 11. Full Hybrid + Graph Stack (All 5 Combined in Zig `db.search`)
    const full_opts = SearchOptions{
        .label = "Symbol",
        .fields = &bm25f_fields,
        .enable_lexical = true,
        .enable_bm25f = true,
        .proximity_boost = 0.45,
        .min_should_match = 0.45,
        .quorum_min_terms = 3,
        .fuzzy_fallback = true,
        .enable_vector = true,
        .authority_weight = 0.20,
        .authority_edge_type = "CALLS",
        .parent_edge_type = "DEFINES",
        .max_per_parent = 1,
        .mmr_lambda = 1.0,
        .limit = 10,
    };
    results[11] = try evalConfig(alloc, &fixture, "11. Full Stack (All 5 Combined: Zig db.search)", full_opts, false);

    // 12. Full Hybrid + Graph Stack via Cypher `CALL db.search($q, $opts)`
    results[12] = try evalConfig(alloc, &fixture, "12. Full Stack via Cypher CALL db.search(...)", full_opts, true);

    std.debug.print("\n========================================================================================================================================\n", .{});
    std.debug.print("LatticeDB Search Relevance & Latency Independent Ablation Suite (ReleaseFast, Query Cache OFF)\n", .{});
    std.debug.print(" Corpus: 1,000 :File nodes, 10,000 Span-backed :Symbol nodes, ~24,000 :CALLS edges, 3 FTS fields (name/summary/body), 64-D HNSW\n", .{});
    std.debug.print(" Queries: 125 ground-truth queries across 5 disjoint failure-mode slices (25 each) | Corpus build + index time: {d:.1} ms\n", .{build_ms});
    std.debug.print("========================================================================================================================================\n\n", .{});

    std.debug.print("--- Table 1: Overall IR Quality & Latency Across All 125 Queries (Each Mechanism Ablated Independently vs Baseline) ---\n", .{});
    std.debug.print(
        "{s:<49} | {s:>6} | {s:>6} | {s:>7} | {s:>8} | {s:>7} | {s:>8} | {s:>16} | {s:>8}\n",
        .{ "Configuration", "MRR@10", "Top-1%", "NDCG@10", "Recall10", "0-Hit%", "FileDiv%", "p50 / p95 (us)", "+p50 us" },
    );
    std.debug.print("----------------------------------------------------------------------------------------------------------------------------------------\n", .{});

    const base_p50 = results[0].p50_us;
    for (results) |r| {
        const delta_p50 = r.p50_us - base_p50;
        var lat_buf: [32]u8 = undefined;
        const lat_s = try std.fmt.bufPrint(&lat_buf, "{d:5.0} / {d:5.0} us", .{ r.p50_us, r.p95_us });
        var delta_buf: [24]u8 = undefined;
        const sign_c: u8 = if (delta_p50 >= -0.5) '+' else '-';
        const delta_s = try std.fmt.bufPrint(&delta_buf, "{c}{d:.0}", .{ sign_c, @abs(delta_p50) });
        std.debug.print(
            "{s:<49} | {d:6.3} | {d:5.1}% | {d:7.3} | {d:7.1}% | {d:6.1}% | {d:7.1}% | {s:>16} | {s:>8}\n",
            .{ r.name, r.mrr10, r.top1_pct, r.ndcg10, r.recall10, r.zero_hit_pct, r.parent_div10, lat_s, delta_s },
        );
    }

    std.debug.print("\n--- Table 2: Per-Category MRR@10 & Q5 Multi-Target Diversity Breakdown (Checking Exact Mechanism Wins & Zero Cross-Category Regressions) ---\n", .{});
    std.debug.print(
        "{s:<49} | {s:>10} | {s:>10} | {s:>10} | {s:>10} | {s:>10} || {s:>10} | {s:>10}\n",
        .{
            "Configuration",
            QueryCategory.q1_phrase.label(),
            QueryCategory.q2_multifield.label(),
            QueryCategory.q3_nl_question.label(),
            QueryCategory.q4_paraphrase_hybrid.label(),
            QueryCategory.q5_authority_diversity.label(),
            "Q5 Rec@10",
            "Q5 FileDiv",
        },
    );
    std.debug.print("--------------------------------------------------------------------------------------------------------------------------------------------\n", .{});
    for (results) |r| {
        std.debug.print(
            "{s:<49} | {d:10.3} | {d:10.3} | {d:10.3} | {d:10.3} | {d:10.3} || {d:9.1}% | {d:9.1}%\n",
            .{ r.name, r.cat_mrr[0], r.cat_mrr[1], r.cat_mrr[2], r.cat_mrr[3], r.cat_mrr[4], r.q5_recall10, r.q5_file_div },
        );
    }
    std.debug.print("\n", .{});
}
