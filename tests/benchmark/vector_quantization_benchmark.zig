//! Vector Quantization Trade-off & Working-Set Evaluation Suite
//! (`zig build vector-quantization-benchmark`)
//!
//! Deep empirical evaluation comparing LatticeDB's four vector index configurations:
//!   1. `f32`  — Single-tier exact 32-bit float HNSW (opt-in baseline, no quantized hot tier)
//!   2. `SQ8`  — Default 8-bit affine scalar-quantized hot tier + analytical branch-and-bound `f32` rescore
//!   3. `SQ4`  — Opt-in 4-bit Hadamard-rotated nibble hot tier + analytical branch-and-bound `f32` rescore
//!   4. `BQ1`  — Opt-in 1-bit base-4 Walsh-Hadamard + 8-bit bit-sliced query `@popCount` hot tier
//!               + oversampled cold `f32` finalist rescore (public API gated to `dimensions >= 1024`)
//!
//! Runs three self-contained experiments:
//!   - Experiment 1: Dimension x Quantization Matrix (`384-D`, `768-D`, `1024-D`, `1536-D`) on
//!     clustered semantic manifolds (`ef_search = 64` and `ef_search = 128`), including internal
//!     `< 1024-D` `BQ1*` runs to demonstrate why the public API restricts `BQ1` to `>= 1024-D`.
//!   - Experiment 2: Transformer Anisotropy & Rogue Outlier-Dimension Stress Test (shared cone bias
//!     + 8 high-kurtosis 10x rogue outlier coordinates), plus unrotated 4-bit and 1-bit ablations
//!     demonstrating why zero-training base-4 Walsh-Hadamard rotation preserves recall.
//!   - Experiment 3: Memory-Constrained On-Disk `.ltdb` Buffer Pool Cliff (`12,000` x `1536-D`
//!     vectors persisted via `Database.open` and reopened under `6.5 MiB`, `14 MiB`, and `36 MiB`
//!     buffer pools), measuring exact buffer-pool hit rates, disk page faults/query, cold rescore
//!     frame recycles/query, `p50`/`p95` latency, and `Recall@10`.

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const Database = lattice.Database;
const VectorQuantization = lattice.VectorQuantization;
const hnsw_mod = lattice.vector.hnsw;
const vec_storage = lattice.vector.storage;
const dist_mod = lattice.vector.distance;
const buffer_pool_mod = lattice.storage.buffer_pool;
const page_manager_mod = lattice.storage.page_manager;
const vfs_mod = lattice.storage.vfs;
const types = lattice.core.types;

const HnswIndex = hnsw_mod.HnswIndex;
const HnswConfig = hnsw_mod.HnswConfig;
const SearchResult = hnsw_mod.SearchResult;
const VectorStorage = vec_storage.VectorStorage;
const BufferPool = buffer_pool_mod.BufferPool;
const PageManager = page_manager_mod.PageManager;
const PosixVfs = vfs_mod.PosixVfs;
const PageId = types.PageId;
const NULL_PAGE = types.NULL_PAGE;

const DIMENSIONS = [_]u16{ 384, 768, 1024, 1536 };
const MODES = [_]VectorQuantization{ .f32, .sq8, .sq4, .bq1 };

const K: u32 = 10;
const M: u16 = 16;
const M_MAX0: u16 = 32;
const EF_CONSTRUCTION: u16 = 128;
const NUM_WARMUP: usize = 20;

const CorpusConfig = struct {
    scale: usize = 10_000,
    cliff_scale: usize = 12_000,
    num_queries: usize = 150,
    cliff_queries: usize = 100,
    cliff_only: bool = false,
};

fn parseArgs(allocator: Allocator, init: std.process.Init) !CorpusConfig {
    var cfg = CorpusConfig{};
    var args = try init.minimal.args.iterateAllocator(allocator);
    defer args.deinit();
    _ = args.skip();
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--quick")) {
            cfg.scale = 4_000;
            cfg.cliff_scale = 6_000;
            cfg.num_queries = 80;
            cfg.cliff_queries = 60;
        } else if (std.mem.eql(u8, arg, "--cliff-only")) {
            cfg.cliff_only = true;
        }
    }
    return cfg;
}

fn gaussianRandom(rng: std.Random) f32 {
    while (true) {
        const u = rng.float(f32) * 2.0 - 1.0;
        const v = rng.float(f32) * 2.0 - 1.0;
        const s = u * u + v * v;
        if (s > 0.0 and s < 1.0) {
            const factor: f32 = @floatCast(@sqrt(-2.0 * @log(@as(f64, s)) / @as(f64, s)));
            return u * factor;
        }
    }
}

fn normalizeInPlace(vec: []f32) void {
    var norm_sq: f32 = 0.0;
    for (vec) |x| norm_sq += x * x;
    if (norm_sq > 1.0e-20) {
        const inv = 1.0 / @sqrt(norm_sq);
        for (vec) |*x| x.* *= inv;
    }
}

const Distribution = enum {
    clustered,
    anisotropic_rogue,
};

const Dataset = struct {
    vectors: [][]f32,
    queries: [][]f32,
    ground_truth: [][K]u64,

    fn deinit(self: *Dataset, allocator: Allocator) void {
        for (self.vectors) |v| allocator.free(v);
        allocator.free(self.vectors);
        for (self.queries) |q| allocator.free(q);
        allocator.free(self.queries);
        allocator.free(self.ground_truth);
    }
};

const IdDist = struct {
    id: u64,
    dist: f32,
};

fn buildDataset(
    allocator: Allocator,
    scale: usize,
    num_queries: usize,
    dimensions: u16,
    distribution: Distribution,
    seed: u64,
) !Dataset {
    var prng = std.Random.DefaultPrng.init(seed);
    const rng = prng.random();
    const dims: usize = dimensions;

    const num_clusters = @max(scale / 80, 25);
    const centers = try allocator.alloc([]f32, num_clusters);
    defer {
        for (centers) |c| allocator.free(c);
        allocator.free(centers);
    }

    const cone_dir = try allocator.alloc(f32, dims);
    defer allocator.free(cone_dir);
    for (0..dims) |d| cone_dir[d] = gaussianRandom(rng);
    normalizeInPlace(cone_dir);

    for (0..num_clusters) |ci| {
        const c = try allocator.alloc(f32, dims);
        for (0..dims) |d| {
            var v = gaussianRandom(rng);
            if (distribution == .anisotropic_rogue) {
                // 8 rogue outlier dimensions with 10x standard deviation + shared global cone bias,
                // mirroring pretrained Transformer embedding anisotropy (BERT / BGE / OpenAI).
                if (d < 8) v *= 10.0;
                v += 0.35 * cone_dir[d] * @sqrt(@as(f32, @floatFromInt(dims)));
            }
            c[d] = v;
        }
        normalizeInPlace(c);
        centers[ci] = c;
    }

    const vectors = try allocator.alloc([]f32, scale);
    errdefer allocator.free(vectors);
    for (0..scale) |i| {
        const center = centers[i % num_clusters];
        const v = try allocator.alloc(f32, dims);
        for (0..dims) |d| {
            const sigma: f32 = if (distribution == .anisotropic_rogue and d < 8) 0.90 else 0.14;
            v[d] = center[d] + gaussianRandom(rng) * sigma / @sqrt(@as(f32, @floatFromInt(dims))) * 8.0;
        }
        normalizeInPlace(v);
        vectors[i] = v;
    }

    const queries = try allocator.alloc([]f32, num_queries);
    errdefer allocator.free(queries);
    for (0..num_queries) |qi| {
        const base = vectors[rng.intRangeLessThan(usize, 0, scale)];
        const q = try allocator.alloc(f32, dims);
        for (0..dims) |d| {
            const q_sigma: f32 = if (distribution == .anisotropic_rogue and d < 8) 0.45 else 0.08;
            q[d] = base[d] + gaussianRandom(rng) * q_sigma / @sqrt(@as(f32, @floatFromInt(dims))) * 8.0;
        }
        normalizeInPlace(q);
        queries[qi] = q;
    }

    // Precompute exact brute-force top-K once per (dimension, distribution).
    const gt = try allocator.alloc([K]u64, num_queries);
    const all_dists = try allocator.alloc(IdDist, scale);
    defer allocator.free(all_dists);

    for (0..num_queries) |qi| {
        const q = queries[qi];
        for (0..scale) |vi| {
            all_dists[vi] = .{
                .id = @intCast(vi + 1),
                .dist = 1.0 - dist_mod.dotProduct(q, vectors[vi]),
            };
        }
        std.mem.sort(IdDist, all_dists, {}, struct {
            fn lessThan(_: void, a: IdDist, b: IdDist) bool {
                if (a.dist != b.dist) return a.dist < b.dist;
                return a.id < b.id;
            }
        }.lessThan);
        for (0..K) |ki| gt[qi][ki] = all_dists[ki].id;
    }

    return .{
        .vectors = vectors,
        .queries = queries,
        .ground_truth = gt,
    };
}

fn percentileUs(timings: []u64, p: f64) f64 {
    std.mem.sort(u64, timings, {}, std.sort.asc(u64));
    const idx_f = (p / 100.0) * @as(f64, @floatFromInt(timings.len - 1));
    const idx: usize = @intFromFloat(idx_f);
    return @as(f64, @floatFromInt(timings[@min(idx, timings.len - 1)])) / 1_000.0;
}

const EvalStats = struct {
    p50_us: f64,
    p95_us: f64,
    recall10: f64,
    recall1: f64,
    mrr10: f64,
};

fn evaluateResults(
    results: []const SearchResult,
    gt: *const [K]u64,
) struct { rec10: f64, rec1: f64, rr: f64 } {
    var hits: usize = 0;
    for (gt) |truth_id| {
        for (results) |r| {
            if (r.node_id == truth_id) {
                hits += 1;
                break;
            }
        }
    }
    const rec1: f64 = if (results.len > 0 and results[0].node_id == gt[0]) 1.0 else 0.0;
    var rr: f64 = 0.0;
    for (results, 0..) |r, rank_idx| {
        if (r.node_id == gt[0]) {
            rr = 1.0 / @as(f64, @floatFromInt(rank_idx + 1));
            break;
        }
    }
    return .{
        .rec10 = @as(f64, @floatFromInt(hits)) / @as(f64, @floatFromInt(K)),
        .rec1 = rec1,
        .rr = rr,
    };
}

fn countChainPages(bp: *BufferPool, first_page: PageId) !u64 {
    var count: u64 = 0;
    var cur = first_page;
    while (cur != NULL_PAGE) {
        count += 1;
        const frame = try bp.fetchPage(cur, .shared);
        const next_page = std.mem.readInt(u32, frame.data[16..20], .little);
        bp.unpinPage(frame, false);
        cur = next_page;
    }
    return count;
}

const ModeRow = struct {
    dimensions: u16,
    mode: VectorQuantization,
    hot_bytes_per_vec: u32,
    hot_vecs_per_page: u16,
    hot_vec_pages: u64,
    hot_vec_mib: f64,
    total_vec_mib: f64,
    build_vec_per_sec: f64,
    ef64: EvalStats,
    ef128: EvalStats,
};

fn runLowLevelMode(
    allocator: Allocator,
    ds: *const Dataset,
    dimensions: u16,
    mode: VectorQuantization,
) !ModeRow {
    const scale = ds.vectors.len;
    var path_buf: [160]u8 = undefined;
    const path = try std.fmt.bufPrint(
        &path_buf,
        "/tmp/lattice_vqbench_{d}_{s}_{d}_{x}.db",
        .{ dimensions, @tagName(mode), compat.milliTimestamp(), compat.randomInt(u32) },
    );

    var posix_vfs = PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    vfs_impl.delete(path) catch {};
    defer vfs_impl.delete(path) catch {};

    var pm = try PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer pm.deinit();

    // Generous warm buffer pool so Experiment 1 & 2 isolate pure algorithmic / SIMD / cache-density speed & recall.
    const pool_bytes: usize = 256 * 1024 * 1024;
    var bp = try BufferPool.init(allocator, &pm, pool_bytes);
    defer bp.deinit();

    var vs = if (mode == .f32)
        try VectorStorage.init(allocator, &bp, dimensions)
    else
        try VectorStorage.initTwoTierQuantized(allocator, &bp, dimensions, .cosine, mode);
    defer vs.deinit();

    var index = HnswIndex.init(allocator, &bp, &vs, .{
        .dimensions = dimensions,
        .m = M,
        .m_max0 = M_MAX0,
        .ef_construction = EF_CONSTRUCTION,
        .ef_search = 64,
        .metric = .cosine,
    });
    defer index.deinit();

    const t_build0 = compat.nanoTimestamp();
    for (ds.vectors, 0..) |vec, idx| {
        try index.insert(@intCast(idx + 1), vec);
    }
    const build_ns: u64 = @intCast(@max(1, compat.nanoTimestamp() - t_build0));
    const build_vps = (@as(f64, @floatFromInt(scale)) * 1.0e9) / @as(f64, @floatFromInt(build_ns));

    const f32_head_pages = try countChainPages(&bp, vs.first_page);
    const f32_overflow_pages = @as(u64, @intCast(scale)) * vs.overflowPagesPerVector();
    const f32_total_pages = f32_head_pages + f32_overflow_pages;

    var hot_bytes_per_vec: u32 = vs.bytes_per_vector + @as(u32, @intCast(vs.overflowPagesPerVector() * 4096));
    var hot_vecs_per_page: u16 = if (vs.usesOverflowPages()) 0 else vs.vectors_per_page;
    var hot_vec_pages: u64 = f32_total_pages;
    var total_vec_pages: u64 = f32_total_pages;

    if (vs.sq8) |tier| {
        hot_bytes_per_vec = tier.bytes_per_vector;
        hot_vecs_per_page = tier.vectors_per_page;
        hot_vec_pages = try countChainPages(&bp, tier.first_page);
        total_vec_pages = f32_total_pages + hot_vec_pages;
    }

    const ef64 = try evalIndexAtEf(allocator, &index, ds, 64);
    const ef128 = try evalIndexAtEf(allocator, &index, ds, 128);

    return .{
        .dimensions = dimensions,
        .mode = mode,
        .hot_bytes_per_vec = hot_bytes_per_vec,
        .hot_vecs_per_page = hot_vecs_per_page,
        .hot_vec_pages = hot_vec_pages,
        .hot_vec_mib = @as(f64, @floatFromInt(hot_vec_pages * 4096)) / (1024.0 * 1024.0),
        .total_vec_mib = @as(f64, @floatFromInt(total_vec_pages * 4096)) / (1024.0 * 1024.0),
        .build_vec_per_sec = build_vps,
        .ef64 = ef64,
        .ef128 = ef128,
    };
}

fn evalIndexAtEf(
    allocator: Allocator,
    index: *HnswIndex,
    ds: *const Dataset,
    ef: u16,
) !EvalStats {
    const nq = ds.queries.len;
    const warmup = @min(NUM_WARMUP, nq);
    for (0..warmup) |i| {
        const res = try index.search(ds.queries[i], K, ef);
        index.freeResults(res);
    }

    const timings = try allocator.alloc(u64, nq);
    defer allocator.free(timings);

    var sum_rec10: f64 = 0.0;
    var sum_rec1: f64 = 0.0;
    var sum_rr: f64 = 0.0;

    for (0..nq) |qi| {
        const t0 = compat.nanoTimestamp();
        const res = try index.search(ds.queries[qi], K, ef);
        const t1 = compat.nanoTimestamp();
        defer index.freeResults(res);

        timings[qi] = @intCast(@max(0, t1 - t0));
        const ev = evaluateResults(res, &ds.ground_truth[qi]);
        sum_rec10 += ev.rec10;
        sum_rec1 += ev.rec1;
        sum_rr += ev.rr;
    }

    const n_f = @as(f64, @floatFromInt(nq));
    return .{
        .p50_us = percentileUs(timings, 50.0),
        .p95_us = percentileUs(timings, 95.0),
        .recall10 = 100.0 * (sum_rec10 / n_f),
        .recall1 = 100.0 * (sum_rec1 / n_f),
        .mrr10 = sum_rr / n_f,
    };
}

/// Diagnostic ablation: evaluate unrotated naive 4-bit min-max and unrotated naive 1-bit sign
/// (shortlisting top-48 candidates across the corpus + exact `f32` rescoring, i.e., an upper bound
/// with zero HNSW graph-navigation loss!) to show why Hadamard rotation is essential on rogue spikes.
fn evalUnrotatedAblations(
    allocator: Allocator,
    ds: *const Dataset,
    dimensions: u16,
) !struct { naive_sq4_rec10: f64, naive_bq1_rec10: f64 } {
    const scale = ds.vectors.len;
    const dims: usize = dimensions;
    const words = (dims + 63) / 64;
    const SHORTLIST: usize = 48;

    // 1. Pre-encode corpus in unrotated 4-bit min-max and unrotated 1-bit sign(x_d >= 0).
    const sq4_offsets = try allocator.alloc(f32, scale);
    defer allocator.free(sq4_offsets);
    const sq4_scales = try allocator.alloc(f32, scale);
    defer allocator.free(sq4_scales);
    const sq4_codes = try allocator.alloc(u8, scale * dims);
    defer allocator.free(sq4_codes);

    const bq1_bits = try allocator.alloc(u64, scale * words);
    defer allocator.free(bq1_bits);
    @memset(bq1_bits, 0);

    for (0..scale) |vi| {
        const v = ds.vectors[vi];
        var min_v: f32 = std.math.inf(f32);
        var max_v: f32 = -std.math.inf(f32);
        for (v) |x| {
            if (x < min_v) min_v = x;
            if (x > max_v) max_v = x;
        }
        const span = max_v - min_v;
        const sc = if (span > 0.0) span / 15.0 else 0.0;
        const inv = if (span > 0.0) 15.0 / span else 0.0;
        sq4_offsets[vi] = min_v;
        sq4_scales[vi] = sc;

        for (0..dims) |d| {
            const qf = if (inv > 0.0) std.math.clamp((v[d] - min_v) * inv, 0.0, 15.0) else 0.0;
            sq4_codes[vi * dims + d] = @intFromFloat(@round(qf));
            if (v[d] >= 0.0) {
                bq1_bits[vi * words + (d >> 6)] |= @as(u64, 1) << @intCast(d & 63);
            }
        }
    }

    const candidates_sq4 = try allocator.alloc(IdDist, scale);
    defer allocator.free(candidates_sq4);
    const candidates_bq1 = try allocator.alloc(IdDist, scale);
    defer allocator.free(candidates_bq1);
    const q_bits = try allocator.alloc(u64, words);
    defer allocator.free(q_bits);

    var sum_sq4_rec10: f64 = 0.0;
    var sum_bq1_rec10: f64 = 0.0;

    for (0..ds.queries.len) |qi| {
        const q = ds.queries[qi];
        var q_sum: f32 = 0.0;
        @memset(q_bits, 0);
        for (0..dims) |d| {
            q_sum += q[d];
            if (q[d] >= 0.0) {
                q_bits[d >> 6] |= @as(u64, 1) << @intCast(d & 63);
            }
        }

        for (0..scale) |vi| {
            var dot_q: f32 = 0.0;
            const row = sq4_codes[vi * dims ..][0..dims];
            for (0..dims) |d| {
                dot_q += q[d] * @as(f32, @floatFromInt(row[d]));
            }
            const approx_dot = sq4_offsets[vi] * q_sum + sq4_scales[vi] * dot_q;
            candidates_sq4[vi] = .{ .id = @intCast(vi + 1), .dist = 1.0 - approx_dot };

            var hamming: u32 = 0;
            const brow = bq1_bits[vi * words ..][0..words];
            for (0..words) |w| {
                hamming += @popCount(q_bits[w] ^ brow[w]);
            }
            candidates_bq1[vi] = .{ .id = @intCast(vi + 1), .dist = @floatFromInt(hamming) };
        }

        const less = struct {
            fn lt(_: void, a: IdDist, b: IdDist) bool {
                if (a.dist != b.dist) return a.dist < b.dist;
                return a.id < b.id;
            }
        }.lt;

        std.mem.sort(IdDist, candidates_sq4, {}, less);
        std.mem.sort(IdDist, candidates_bq1, {}, less);

        const sl = @min(SHORTLIST, scale);
        for (0..sl) |si| {
            const vid4 = candidates_sq4[si].id - 1;
            candidates_sq4[si].dist = 1.0 - dist_mod.dotProduct(q, ds.vectors[vid4]);
            const vid1 = candidates_bq1[si].id - 1;
            candidates_bq1[si].dist = 1.0 - dist_mod.dotProduct(q, ds.vectors[vid1]);
        }
        std.mem.sort(IdDist, candidates_sq4[0..sl], {}, less);
        std.mem.sort(IdDist, candidates_bq1[0..sl], {}, less);

        var hits4: usize = 0;
        var hits1: usize = 0;
        for (ds.ground_truth[qi]) |truth_id| {
            for (candidates_sq4[0..K]) |c| {
                if (c.id == truth_id) {
                    hits4 += 1;
                    break;
                }
            }
            for (candidates_bq1[0..K]) |c| {
                if (c.id == truth_id) {
                    hits1 += 1;
                    break;
                }
            }
        }
        sum_sq4_rec10 += @as(f64, @floatFromInt(hits4)) / @as(f64, @floatFromInt(K));
        sum_bq1_rec10 += @as(f64, @floatFromInt(hits1)) / @as(f64, @floatFromInt(K));
    }

    const n_f = @as(f64, @floatFromInt(ds.queries.len));
    return .{
        .naive_sq4_rec10 = 100.0 * (sum_sq4_rec10 / n_f),
        .naive_bq1_rec10 = 100.0 * (sum_bq1_rec10 / n_f),
    };
}

const CliffRow = struct {
    pool_label: []const u8,
    mode: VectorQuantization,
    file_mib: f64,
    hot_working_mib: f64,
    hit_pct: f64,
    misses_per_q: f64,
    cold_recycles_per_q: f64,
    p50_us: f64,
    p95_us: f64,
    recall10: f64,
};

fn deleteDbArtifacts(vfs_impl: vfs_mod.Vfs, path: []const u8) void {
    var buf1: [256]u8 = undefined;
    var buf2: [256]u8 = undefined;
    vfs_impl.delete(path) catch {};
    if (std.fmt.bufPrint(&buf1, "{s}-wal", .{path})) |wal_p| vfs_impl.delete(wal_p) catch {} else |_| {}
    if (std.fmt.bufPrint(&buf2, "{s}-journal", .{path})) |j_p| vfs_impl.delete(j_p) catch {} else |_| {}
}

fn runBufferPoolCliffExperiment(
    allocator: Allocator,
    cfg: CorpusConfig,
) !void {
    const dims: u16 = 1536;
    var ds = try buildDataset(allocator, cfg.cliff_scale, cfg.cliff_queries, dims, .clustered, 0x2026_C11F_1536);
    defer ds.deinit(allocator);

    var posix_vfs = PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    var path_bufs: [MODES.len][160]u8 = undefined;
    var paths: [MODES.len][]const u8 = undefined;
    var file_mibs: [MODES.len]f64 = undefined;
    var hot_working_mibs: [MODES.len]f64 = undefined;

    // Build all 4 persisted 1536-D `.ltdb` databases once with WAL disabled for fast bulk load.
    for (MODES, 0..) |mode, mi| {
        paths[mi] = try std.fmt.bufPrint(
            &path_bufs[mi],
            "/tmp/lattice_vqcliff_{s}_{d}_{x}.ltdb",
            .{ @tagName(mode), compat.milliTimestamp(), compat.randomInt(u32) },
        );
        deleteDbArtifacts(vfs_impl, paths[mi]);

        const db = try Database.open(allocator, paths[mi], .{
            .create = true,
            .config = .{
                .buffer_pool_size = 256 * 1024 * 1024,
                .enable_wal = false,
                .enable_fts = false,
                .enable_vector = true,
                .vector_dimensions = dims,
                .vector_metric = .cosine,
                .vector_m = 16,
                .vector_ef_construction = 96,
                .vector_quantization = mode,
            },
        });

        for (ds.vectors) |vec| {
            const nid = try db.createNode(null, &.{"Chunk"});
            try db.setNodeVector(nid, vec);
        }

        const vs = &db.vector_storage.?;
        const f32_head = try countChainPages(&db.buffer_pool, vs.first_page);
        const f32_ovf = @as(u64, @intCast(ds.vectors.len)) * vs.overflowPagesPerVector();
        const hot_vec_pages: u64 = if (vs.sq8) |tier|
            try countChainPages(&db.buffer_pool, tier.first_page)
        else
            (f32_head + f32_ovf);

        // Estimate HNSW graph pages (total file pages minus non-hot cold pages).
        const total_pages: u64 = db.page_manager.pageCount();
        const cold_only_pages: u64 = if (vs.sq8 != null) (f32_head + f32_ovf) else 0;
        const hot_total_pages: u64 = if (total_pages > cold_only_pages)
            (total_pages - cold_only_pages)
        else
            hot_vec_pages;

        file_mibs[mi] = @as(f64, @floatFromInt(total_pages * 4096)) / (1024.0 * 1024.0);
        hot_working_mibs[mi] = @as(f64, @floatFromInt(hot_total_pages * 4096)) / (1024.0 * 1024.0);
        db.close();
    }
    defer {
        for (paths) |p| deleteDbArtifacts(vfs_impl, p);
    }

    const PoolTier = struct {
        label: []const u8,
        bytes: usize,
    };
    const scale_ratio: f64 = @as(f64, @floatFromInt(cfg.cliff_scale)) / 12_000.0;
    const tiers = [_]PoolTier{
        .{
            .label = "6.5 MiB Pool (Edge / Tight)",
            .bytes = @max(64 * 4096, (@as(usize, @intFromFloat(6.5 * 1024.0 * 1024.0 * scale_ratio)) / 4096) * 4096),
        },
        .{
            .label = "14 MiB Pool (Constrained)",
            .bytes = @max(64 * 4096, (@as(usize, @intFromFloat(14.0 * 1024.0 * 1024.0 * scale_ratio)) / 4096) * 4096),
        },
        .{
            .label = "36 MiB Pool (Desktop)",
            .bytes = @max(64 * 4096, (@as(usize, @intFromFloat(36.0 * 1024.0 * 1024.0 * scale_ratio)) / 4096) * 4096),
        },
    };

    std.debug.print("\n==================================================================================================================================================\n", .{});
    std.debug.print("Experiment 3: Memory-Constrained On-Disk .ltdb Buffer Pool Cliff ({d} x 1536-D Vectors, ef_search=64)\n", .{cfg.cliff_scale});
    std.debug.print("  Persisted .ltdb files reopened cold under 3 BufferPool budgets; measures steady-state page faults, cold rescore recycles, latency, and Recall@10\n", .{});
    std.debug.print("==================================================================================================================================================\n", .{});
    std.debug.print(
        "{s:<28} | {s:<5} | {s:>8} | {s:>9} | {s:>8} | {s:>10} | {s:>10} | {s:>16} | {s:>8}\n",
        .{ "BufferPool Budget", "Mode", "File MiB", "HotWS MiB", "Hit %", "Misses/q", "ColdRec/q", "p50 / p95 (us)", "Rec@10" },
    );
    std.debug.print("--------------------------------------------------------------------------------------------------------------------------------------------------\n", .{});

    const timings = try allocator.alloc(u64, ds.queries.len);
    defer allocator.free(timings);

    for (tiers, 0..) |tier, ti| {
        if (ti > 0) {
            std.debug.print("--------------------------------------------------------------------------------------------------------------------------------------------------\n", .{});
        }
        for (MODES, 0..) |mode, mi| {
            const db = try Database.open(allocator, paths[mi], .{
                .read_only = true,
                .config = .{
                    .buffer_pool_size = tier.bytes,
                },
            });
            defer db.close();

            // Warm steady-state working set up to the configured BufferPool budget.
            const warm = @min(30, ds.queries.len);
            for (0..warm) |wi| {
                const res = try db.vectorSearch(ds.queries[wi], K, 64);
                db.freeVectorSearchResults(res);
            }

            const hits0 = db.buffer_pool.hits.load(.monotonic);
            const misses0 = db.buffer_pool.misses.load(.monotonic);
            const cold0 = db.buffer_pool.cold_recycles.load(.monotonic);

            var sum_rec10: f64 = 0.0;
            for (0..ds.queries.len) |qi| {
                const t0 = compat.nanoTimestamp();
                const res = try db.vectorSearch(ds.queries[qi], K, 64);
                const t1 = compat.nanoTimestamp();
                defer db.freeVectorSearchResults(res);

                timings[qi] = @intCast(@max(0, t1 - t0));

                var h: usize = 0;
                for (ds.ground_truth[qi]) |truth_id| {
                    for (res) |r| {
                        if (r.node_id == truth_id) {
                            h += 1;
                            break;
                        }
                    }
                }
                sum_rec10 += @as(f64, @floatFromInt(h)) / @as(f64, @floatFromInt(K));
            }

            const hits_d = db.buffer_pool.hits.load(.monotonic) - hits0;
            const misses_d = db.buffer_pool.misses.load(.monotonic) - misses0;
            const cold_d = db.buffer_pool.cold_recycles.load(.monotonic) - cold0;
            const total_fetches = hits_d + misses_d;
            const nq_f = @as(f64, @floatFromInt(ds.queries.len));

            const row = CliffRow{
                .pool_label = tier.label,
                .mode = mode,
                .file_mib = file_mibs[mi],
                .hot_working_mib = hot_working_mibs[mi],
                .hit_pct = if (total_fetches > 0) 100.0 * (@as(f64, @floatFromInt(hits_d)) / @as(f64, @floatFromInt(total_fetches))) else 100.0,
                .misses_per_q = @as(f64, @floatFromInt(misses_d)) / nq_f,
                .cold_recycles_per_q = @as(f64, @floatFromInt(cold_d)) / nq_f,
                .p50_us = percentileUs(timings, 50.0),
                .p95_us = percentileUs(timings, 95.0),
                .recall10 = 100.0 * (sum_rec10 / nq_f),
            };

            var lat_buf: [32]u8 = undefined;
            const lat_s = try std.fmt.bufPrint(&lat_buf, "{d:6.0} / {d:6.0}", .{ row.p50_us, row.p95_us });
            std.debug.print(
                "{s:<28} | {s:<5} | {d:8.2} | {d:9.2} | {d:7.2}% | {d:10.1} | {d:10.1} | {s:>16} | {d:7.2}%\n",
                .{
                    row.pool_label,
                    @tagName(row.mode),
                    row.file_mib,
                    row.hot_working_mib,
                    row.hit_pct,
                    row.misses_per_q,
                    row.cold_recycles_per_q,
                    lat_s,
                    row.recall10,
                },
            );
        }
    }
}

fn modeLabel(dimensions: u16, mode: VectorQuantization) []const u8 {
    return switch (mode) {
        .f32 => "f32 (single-tier)",
        .sq8 => "SQ8 (default)",
        .sq4 => "SQ4 (Hadamard 4b)",
        .bq1 => if (dimensions < 1024) "BQ1* [gated <1024]" else "BQ1 (Hadamard 1b)",
        _ => "unknown",
    };
}

pub fn main(init: std.process.Init) !void {
    const allocator = std.heap.c_allocator;
    const cfg = try parseArgs(allocator, init);

    std.debug.print("\n==========================================================================================================================================================\n", .{});
    std.debug.print("LatticeDB Vector Quantization Deep Trade-Off Evaluation (ReleaseFast, M=16, ef_construction=128, k=10)\n", .{});
    std.debug.print("  Corpus per dimension: {d} vectors, {d} exact-ground-truth queries | Comparing f32 vs SQ8 vs Hadamard SQ4 vs Hadamard+8x1 BQ1\n", .{ cfg.scale, cfg.num_queries });
    std.debug.print("  Note: BQ1* at 384-D and 768-D exercises the internal storage layer directly to show WHY the public API gates BQ1 to dimensions >= 1024.\n", .{});
    std.debug.print("==========================================================================================================================================================\n", .{});

    if (cfg.cliff_only) {
        try runBufferPoolCliffExperiment(allocator, cfg);
        std.debug.print("\n", .{});
        return;
    }

    std.debug.print("\n--- Experiment 1: Dimension x Quantization Matrix on Clustered Semantic Manifolds ---\n", .{});
    std.debug.print(
        "{s:>6} | {s:<18} | {s:>7} | {s:>6} | {s:>8} | {s:>8} | {s:>9} | {s:>14} | {s:>7} | {s:>7} | {s:>14} | {s:>7} | {s:>6}\n",
        .{
            "Dims",
            "Quantization Mode",
            "Hot B/v",
            "Vec/Pg",
            "Hot MiB",
            "Tot MiB",
            "Build v/s",
            "ef64 p50/p95us",
            "Rec@10",
            "Rec@1",
            "ef128 p50/95us",
            "Rec@10",
            "MRR@10",
        },
    );
    std.debug.print("----------------------------------------------------------------------------------------------------------------------------------------------------------\n", .{});

    for (DIMENSIONS, 0..) |dims, di| {
        if (di > 0) {
            std.debug.print("----------------------------------------------------------------------------------------------------------------------------------------------------------\n", .{});
        }
        var ds = try buildDataset(allocator, cfg.scale, cfg.num_queries, dims, .clustered, 0x2026_0001 + @as(u64, dims));
        defer ds.deinit(allocator);

        for (MODES) |mode| {
            const row = try runLowLevelMode(allocator, &ds, dims, mode);
            var lat64_buf: [32]u8 = undefined;
            var lat128_buf: [32]u8 = undefined;
            const lat64 = try std.fmt.bufPrint(&lat64_buf, "{d:5.0} / {d:5.0}", .{ row.ef64.p50_us, row.ef64.p95_us });
            const lat128 = try std.fmt.bufPrint(&lat128_buf, "{d:5.0} / {d:5.0}", .{ row.ef128.p50_us, row.ef128.p95_us });

            std.debug.print(
                "{d:>6} | {s:<18} | {d:>7} | {d:>6} | {d:8.2} | {d:8.2} | {d:9.0} | {s:>14} | {d:6.2}% | {d:6.2}% | {s:>14} | {d:6.2}% | {d:6.3}\n",
                .{
                    dims,
                    modeLabel(dims, mode),
                    row.hot_bytes_per_vec,
                    row.hot_vecs_per_page,
                    row.hot_vec_mib,
                    row.total_vec_mib,
                    row.build_vec_per_sec,
                    lat64,
                    row.ef64.recall10,
                    row.ef64.recall1,
                    lat128,
                    row.ef128.recall10,
                    row.ef128.mrr10,
                },
            );
        }
    }

    std.debug.print("\n--- Experiment 2: Transformer Anisotropy + 10x Rogue Outlier Spikes (Why Zero-Training Base-4 Walsh-Hadamard Rotation Matters) ---\n", .{});
    std.debug.print(
        "{s:>6} | {s:>10} | {s:>10} | {s:>15} | {s:>18} | {s:>16} | {s:>18}\n",
        .{
            "Dims",
            "f32 Rec@10",
            "SQ8 Rec@10",
            "SQ4 (Hadamard)",
            "Naive 4b (No Rot)",
            "BQ1 (Hadamard)",
            "Naive 1b (No Rot)",
        },
    );
    std.debug.print("-------------------------------------------------------------------------------------------------------------\n", .{});

    for (DIMENSIONS) |dims| {
        var ds = try buildDataset(allocator, cfg.scale, cfg.num_queries, dims, .anisotropic_rogue, 0x2026_A115 + @as(u64, dims));
        defer ds.deinit(allocator);

        const r_f32 = try runLowLevelMode(allocator, &ds, dims, .f32);
        const r_sq8 = try runLowLevelMode(allocator, &ds, dims, .sq8);
        const r_sq4 = try runLowLevelMode(allocator, &ds, dims, .sq4);
        const r_bq1 = try runLowLevelMode(allocator, &ds, dims, .bq1);
        const abl = try evalUnrotatedAblations(allocator, &ds, dims);

        var bq1_buf: [24]u8 = undefined;
        const bq1_s = if (dims < 1024)
            try std.fmt.bufPrint(&bq1_buf, "{d:6.2}%* [gated]", .{r_bq1.ef128.recall10})
        else
            try std.fmt.bufPrint(&bq1_buf, "{d:6.2}%", .{r_bq1.ef128.recall10});

        std.debug.print(
            "{d:>6} | {d:9.2}% | {d:9.2}% | {d:14.2}% | {d:17.2}% | {s:>16} | {d:17.2}%\n",
            .{
                dims,
                r_f32.ef128.recall10,
                r_sq8.ef128.recall10,
                r_sq4.ef128.recall10,
                abl.naive_sq4_rec10,
                bq1_s,
                abl.naive_bq1_rec10,
            },
        );
    }

    try runBufferPoolCliffExperiment(allocator, cfg);
    std.debug.print("\n", .{});
}
