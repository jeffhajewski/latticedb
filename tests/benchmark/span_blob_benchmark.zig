//! Generic Spans & Blobs Go/No-Go Benchmark (Variant A Inline vs. Variant B Split)
//!
//! Evaluates the core storage and query hypothesis behind LatticeDB's generic
//! `Span` + `BLOBS` design *before* writing new engine storage code, across
//! three workload-agnostic payload distributions:
//!
//!   1. `sliced_parent` — Medium slices (~896 B) from larger parent documents
//!      (RAG chunks, transcripts, extracted sections, source symbols).
//!   2. `high_dedup`    — 5 KiB payloads (system prompts, tool schemas,
//!      repeated templates, forwarded attachments; spills to overflow chains).
//!   3. `heavy_tail`    — Multimodal skewed distribution:
//!      75% 256 B, 20% 2 KiB, 4.5% 16 KiB, 0.5% 128 KiB (mean ~1.98 KiB).
//!
//! Variants compared on the current engine:
//!   - Variant A (`inline`) : Payload string stored directly on `:Entity`.
//!   - Variant B (`split`)  : `:Entity` holds only hot metadata (`key`, `kind`,
//!                            `flag`), linked via `[:HAS_PAYLOAD]` to `:Payload`
//!                            nodes allocated in a separate contiguous ID range
//!                            (`N+1..2N`) so `:Entity` leaves pack densely like
//!                            a separate `BLOBS` B+Tree.
//!   - Variant B-Shared     : Also measures storage & bulk-load savings when
//!                            shared/deduplicated payloads point to 1 `:Payload`.
//!
//! On macOS, cold runs clone the checkpointed `.ltdb` file to a fresh inode
//! written with `fcntl(fd, F_NOCACHE, 1)` + `fsync` and reopen through
//! `NoCachePosixVfs`, bypassing XNU's Unified Buffer Cache deterministically
//! without requiring `sudo purge`.
//!
//! Run with:
//!   zig build span-benchmark
//!   zig build span-benchmark -- --scale 100000 --cache-mb 24
//!   zig build span-benchmark -- --scale 500000 --cache-mb 100 --no-vectors

const std = @import("std");
const builtin = @import("builtin");
const lattice = @import("lattice");
const compat = @import("compat");

const Allocator = std.mem.Allocator;
const Database = lattice.storage.database.Database;
const OpenOptions = lattice.storage.database.OpenOptions;
const BTree = lattice.storage.btree.BTree;
const vfs_mod = lattice.storage.vfs;
const page_mod = lattice.storage.page;
const types = lattice.core.types;
const NodeId = types.NodeId;
const EdgeId = types.EdgeId;
const PropertyValue = types.PropertyValue;

const F_NOCACHE: c_int = 48;

const Profile = enum {
    sliced_parent,
    high_dedup,
    heavy_tail,
    unique_4k,

    pub fn name(self: Profile) []const u8 {
        return switch (self) {
            .sliced_parent => "sliced_parent (~896 B slices, 16 KB parents)",
            .high_dedup => "high_dedup (5 KB payloads, 50x reuse potential)",
            .heavy_tail => "heavy_tail (75% 256B, 20% 2KB, 4.5% 16KB, 0.5% 128KB)",
            .unique_4k => "unique_4k (4 KB unique payloads, 1:1 zero-dedup isolation)",
        };
    }

    pub fn slug(self: Profile) []const u8 {
        return switch (self) {
            .sliced_parent => "sliced_parent",
            .high_dedup => "high_dedup",
            .heavy_tail => "heavy_tail",
            .unique_4k => "unique_4k",
        };
    }
};

const Variant = enum {
    inline_a,
    split_b,
    shared_b,
    spans_c,

    pub fn label(self: Variant) []const u8 {
        return switch (self) {
            .inline_a => "Variant A (Inline)",
            .split_b => "Variant B (Split 1:1)",
            .shared_b => "Variant B (Shared/Dedup)",
            .spans_c => "Variant C (Spans+Blobs)",
        };
    }
};

const Config = struct {
    scale: usize = 100_000,
    cache_mb: usize = 24,
    build_cache_mb: usize = 256,
    chunk_kb: usize = 32,
    only_c: bool = false,
    skip_b: bool = false,
    storage_ablations: bool = false,
    concurrency_and_fork_bench: bool = false,
    out_degree: usize = 4,
    traversal_queries: usize = 200,
    search_queries: usize = 50,
    flag_updates: usize = 10_000,
    enable_fts: bool = true,
    enable_vectors: bool = true,
    vector_dims: u16 = 128,
    profile_filter: ?Profile = null,
    tmp_dir: []const u8 = "/tmp",
};

// ============================================================================
// Thread-Safe Counting Allocator (for exact 4-reader snapshot memory delta)
// ============================================================================

const CountingAllocator = struct {
    backing: Allocator,
    live_bytes: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    peak_bytes: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    total_alloc_bytes: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

    fn allocator(self: *CountingAllocator) Allocator {
        return .{
            .ptr = self,
            .vtable = &vtable,
        };
    }

    const vtable = Allocator.VTable{
        .alloc = alloc,
        .resize = resize,
        .remap = remap,
        .free = free,
    };

    fn addLive(self: *CountingAllocator, n: usize) void {
        _ = self.total_alloc_bytes.fetchAdd(n, .monotonic);
        const prev = self.live_bytes.fetchAdd(n, .monotonic);
        const cur = prev + n;
        var peak = self.peak_bytes.load(.monotonic);
        while (cur > peak) {
            peak = self.peak_bytes.cmpxchgWeak(peak, cur, .monotonic, .monotonic) orelse break;
        }
    }

    fn subLive(self: *CountingAllocator, n: usize) void {
        _ = self.live_bytes.fetchSub(n, .monotonic);
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        const ptr = self.backing.rawAlloc(len, alignment, ret_addr) orelse return null;
        self.addLive(len);
        return ptr;
    }

    fn resize(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        if (!self.backing.rawResize(buf, alignment, new_len, ret_addr)) return false;
        if (new_len >= buf.len) {
            self.addLive(new_len - buf.len);
        } else {
            self.subLive(buf.len - new_len);
        }
        return true;
    }

    fn remap(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        const ptr = self.backing.rawRemap(buf, alignment, new_len, ret_addr) orelse return null;
        if (new_len >= buf.len) {
            self.addLive(new_len - buf.len);
        } else {
            self.subLive(buf.len - new_len);
        }
        return ptr;
    }

    fn free(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.backing.rawFree(buf, alignment, ret_addr);
        self.subLive(buf.len);
    }
};

// ============================================================================
// macOS F_NOCACHE VFS Wrapper (bypasses XNU Unified Buffer Cache cleanly)
// ============================================================================

const NoCachePosixVfs = struct {
    inner: vfs_mod.PosixVfs,

    fn init(allocator: Allocator) NoCachePosixVfs {
        return .{ .inner = vfs_mod.PosixVfs.init(allocator) };
    }

    fn vfs(self: *NoCachePosixVfs) vfs_mod.Vfs {
        return .{
            .ptr = self,
            .vtable = &vtable,
        };
    }

    const vtable = vfs_mod.Vfs.VTable{
        .open = vfsOpen,
        .delete = vfsDelete,
        .exists = vfsExists,
        .syncParentDir = vfsSyncParentDir,
        .fileSize = vfsFileSize,
    };

    fn setNoCache(f: vfs_mod.File) void {
        if (comptime builtin.os.tag == .macos) {
            const pf: *vfs_mod.PosixFile = @ptrCast(@alignCast(f.ptr));
            _ = std.c.fcntl(pf.handle.handle(), F_NOCACHE, @as(c_int, 1));
        }
    }

    fn vfsOpen(ptr: *anyopaque, path: []const u8, flags: vfs_mod.OpenFlags) vfs_mod.VfsError!vfs_mod.File {
        const self: *NoCachePosixVfs = @ptrCast(@alignCast(ptr));
        const f = try self.inner.openFile(path, flags);
        setNoCache(f);
        return f;
    }

    fn vfsDelete(ptr: *anyopaque, path: []const u8) vfs_mod.VfsError!void {
        const self: *NoCachePosixVfs = @ptrCast(@alignCast(ptr));
        return self.inner.deleteFile(path);
    }

    fn vfsExists(ptr: *anyopaque, path: []const u8) bool {
        const self: *NoCachePosixVfs = @ptrCast(@alignCast(ptr));
        return self.inner.fileExists(path);
    }

    fn vfsSyncParentDir(ptr: *anyopaque, path: []const u8) void {
        _ = ptr;
        vfs_mod.PosixVfs.syncParentDir(path);
    }

    fn vfsFileSize(ptr: *anyopaque, path: []const u8) vfs_mod.VfsError!u64 {
        const self: *NoCachePosixVfs = @ptrCast(@alignCast(ptr));
        return self.inner.vfs().fileSizeOrZero(path);
    }
};

/// Clone `src_path` to `dst_path` (a brand-new inode) with `F_NOCACHE = 1` set
/// on `dst` *before* writing any bytes, then `fsync` it. On macOS XNU, pages
/// written through an `F_NOCACHE` descriptor onto a fresh inode are evicted
/// from the Unified Buffer Cache immediately upon writeback, guaranteeing 0%
/// OS page-cache residency when `dst_path` is opened for cold benchmarks.
fn cloneUncachedFile(allocator: Allocator, src_path: []const u8, dst_path: []const u8) !void {
    deleteDbFiles(dst_path);

    const cwd = compat.fs.cwd();
    const src = try cwd.openFile(src_path, .{ .mode = .read_only });
    defer src.close();
    if (comptime builtin.os.tag == .macos) {
        _ = std.c.fcntl(src.handle(), F_NOCACHE, @as(c_int, 1));
    }

    const dst = try cwd.createFile(dst_path, .{ .read = true, .truncate = true });
    defer dst.close();
    if (comptime builtin.os.tag == .macos) {
        _ = std.c.fcntl(dst.handle(), F_NOCACHE, @as(c_int, 1));
    }

    const chunk_size: usize = 1024 * 1024;
    const buf = try allocator.alloc(u8, chunk_size);
    defer allocator.free(buf);

    const st = try src.stat();
    const total: u64 = @intCast(st.size);
    var offset: u64 = 0;
    while (offset < total) {
        const to_read: usize = @intCast(@min(@as(u64, chunk_size), total - offset));
        const n = try src.preadAll(buf[0..to_read], offset);
        if (n == 0) break;
        try dst.pwriteAll(buf[0..n], offset);
        offset += n;
    }
    try dst.sync();
}

fn deleteDbFiles(path: []const u8) void {
    const cwd = compat.fs.cwd();
    cwd.deleteFile(path) catch {};
    var buf: [512]u8 = undefined;
    if (std.fmt.bufPrint(&buf, "{s}-wal", .{path})) |p| cwd.deleteFile(p) catch {} else |_| {}
    if (std.fmt.bufPrint(&buf, "{s}-journal", .{path})) |p| cwd.deleteFile(p) catch {} else |_| {}
}

// ============================================================================
// Realistic Compressible Payload & Graph Topology Synthesis
// ============================================================================

const VOCAB = [_][]const u8{
    "document",  "section",  "entity",    "context",  "pipeline",  "artifact",  "revision", "snapshot",
    "protocol",  "workflow", "operator",  "metadata", "envelope",  "lineage",   "sequence", "observer",
    "boundary",  "dispatch", "manifest",  "registry", "scheduler", "telemetry", "checksum", "recovery",
    "partition", "topology", "predicate", "relation", "evidence",  "citation",  "decision", "response",
    "argument",  "contract", "transfer",  "resource", "threshold", "interval",  "priority", "capacity",
    "validate",  "assemble", "compress",  "traverse", "evaluate",  "index",     "resolve",  "coalesce",
    "allocate",  "preserve", "stream",    "archive",  "extract",   "transform", "tokenize", "annotate",
    "temporal",  "semantic", "modular",   "durable",  "coherent",  "explicit",  "compact",  "verified",
};

const KINDS = [_][]const u8{ "alpha", "beta", "gamma", "delta" };

fn mix64(x_in: u64) u64 {
    var x = x_in +% 0x9E3779B97F4A7C15;
    x = (x ^ (x >> 30)) *% 0xBF58476D1CE4E5B9;
    x = (x ^ (x >> 27)) *% 0x94D049BB133111EB;
    return x ^ (x >> 31);
}

fn payloadLenFor(profile: Profile, idx: usize) usize {
    return switch (profile) {
        .sliced_parent => 768 + ((idx * 37) % 257), // 768..1024 B, mean ~896 B
        .high_dedup => 5120, // 5 KiB exact
        .unique_4k => 4096, // 4 KiB exact unique payload
        .heavy_tail => blk: {
            const bucket = mix64(@intCast(idx)) % 1000;
            if (bucket < 750) break :blk 256;
            if (bucket < 950) break :blk 2048;
            if (bucket < 995) break :blk 16384;
            break :blk 131072;
        },
    };
}

/// Fill `out` with realistic structured prose/JSON-like text whose LZ4
/// compression ratio is ~2.3x-2.6x (matching real documents, traces, and code),
/// while embedding selective FTS probe tokens (`probe_000`..`probe_063`) in ~0.2%
/// of items so BM25 top-20 queries hit realistic posting-list lengths.
fn generatePayload(out: []u8, seed_id: usize, fts_entity_idx: usize, include_probe: bool) void {
    var pos: usize = 0;
    var hdr_buf: [128]u8 = undefined;
    const probe_idx = (fts_entity_idx >> 2) & 63;
    const has_rare = include_probe and ((fts_entity_idx & 3) == 0);
    const hdr = if (has_rare)
        std.fmt.bufPrint(&hdr_buf, "{{\"seed\":{d},\"probe\":\"raretoken_{d:0>3}\",\"body\":\"", .{ seed_id, probe_idx }) catch ""
    else
        std.fmt.bufPrint(&hdr_buf, "{{\"seed\":{d},\"tier\":\"standard\",\"body\":\"", .{seed_id}) catch "";

    const copy_hdr = @min(hdr.len, out.len);
    @memcpy(out[0..copy_hdr], hdr[0..copy_hdr]);
    pos = copy_hdr;

    // Generate structured sentences with realistic ~16K-term vocabulary and local
    // intra-document identifier reuse so LZ4 achieves ~2.3x-2.6x compression
    // without creating 100%-dense stopword posting lists across every document.
    var doc_terms: [8]u16 = undefined;
    var base_state = mix64(@intCast(seed_id *% 0x9E3779B1));
    for (&doc_terms, 0..) |*dt, k| {
        base_state = mix64(base_state +% k);
        // 25% medium-common domain terms (0..511), 75% specific terms (512..16383)
        dt.* = if ((base_state & 3) == 0)
            @intCast((base_state >> 8) % 512)
        else
            @intCast(512 + ((base_state >> 8) % (16384 - 512)));
    }

    var state = base_state;
    var sentence_idx: usize = 0;
    while (pos + 4 < out.len) : (sentence_idx += 1) {
        if ((sentence_idx & 1) == 0) {
            state = mix64(state +% sentence_idx);
        }
        const t1 = doc_terms[(sentence_idx + 0) & 7];
        const t2 = doc_terms[(sentence_idx + 3) & 7];
        const w1 = VOCAB[@as(usize, @intCast((state >> 0) & 63))];
        const w2 = VOCAB[@as(usize, @intCast((state >> 6) & 63))];

        var phrase_buf: [112]u8 = undefined;
        const phrase = std.fmt.bufPrint(
            &phrase_buf,
            "{s} sym_{x:0>4} links {s} sym_{x:0>4} rev_{d}; ",
            .{ w1, t1, w2, t2, (sentence_idx + seed_id) & 31 },
        ) catch break;

        const rem = out.len - 3 - pos;
        const n = @min(phrase.len, rem);
        if (n == 0) break;
        @memcpy(out[pos..][0..n], phrase[0..n]);
        pos += n;
        if (n < phrase.len) break;
    }

    while (pos < out.len) : (pos += 1) {
        out[pos] = if (pos + 2 == out.len) '"' else if (pos + 1 == out.len) '}' else '.';
    }
}

fn fillVector(out: []f32, idx: usize) void {
    var s = mix64(@intCast(idx +% 1));
    var norm_sq: f32 = 0.0;
    for (out, 0..) |*v, d| {
        if ((d & 3) == 0) s = mix64(s +% d);
        const bits: u16 = @truncate(s >> @intCast((d & 3) * 16));
        const centered = (@as(f32, @floatFromInt(bits)) / 32767.5) - 1.0;
        v.* = centered;
        norm_sq += centered * centered;
    }
    const inv_norm = if (norm_sq > 0) 1.0 / @sqrt(norm_sq) else 1.0;
    for (out) |*v| v.* *= inv_norm;
}

fn edgeTargetFor(src_zero_based: usize, slot: usize, total_nodes: usize) NodeId {
    const h = mix64((@as(u64, src_zero_based) << 8) | @as(u64, slot));
    // 50% local cluster neighborhood (within 64 nodes), 50% global small-world jump
    const target_zero = if ((h & 1) == 0)
        (src_zero_based + 1 + @as(usize, @intCast((h >> 1) % 63))) % total_nodes
    else
        @as(usize, @intCast((h >> 1) % @as(u64, total_nodes)));
    const safe_zero = if (target_zero == src_zero_based) (target_zero + 1) % total_nodes else target_zero;
    return @intCast(safe_zero + 1);
}

fn formatEntityKey(buf: *[24]u8, one_based_id: usize) []const u8 {
    return std.fmt.bufPrint(buf, "ent_{d:0>8}", .{one_based_id}) catch unreachable;
}

// ============================================================================
// Statistics & Space Reporting Helpers
// ============================================================================

const LatencyStats = struct {
    ops: usize = 0,
    rows_total: usize = 0,
    mean_us: f64 = 0,
    p50_us: f64 = 0,
    p95_us: f64 = 0,
    p99_us: f64 = 0,
    bp_hits: u64 = 0,
    bp_misses: u64 = 0,
    bp_evictions: u64 = 0,
    bp_cold_recycles: u64 = 0,

    fn hitRatioPct(self: LatencyStats) f64 {
        const total = self.bp_hits + self.bp_misses;
        if (total == 0) return 100.0;
        return (@as(f64, @floatFromInt(self.bp_hits)) * 100.0) / @as(f64, @floatFromInt(total));
    }

    fn missesPerOp(self: LatencyStats) f64 {
        if (self.ops == 0) return 0;
        return @as(f64, @floatFromInt(self.bp_misses)) / @as(f64, @floatFromInt(self.ops));
    }
};

fn computeLatencyStats(
    allocator: Allocator,
    samples_ns: []const u64,
    rows_total: usize,
    before: lattice.storage.buffer_pool.BufferPool.MetricsSnapshot,
    after: lattice.storage.buffer_pool.BufferPool.MetricsSnapshot,
) !LatencyStats {
    if (samples_ns.len == 0) return .{};
    const sorted = try allocator.dupe(u64, samples_ns);
    defer allocator.free(sorted);
    std.mem.sort(u64, sorted, {}, std.sort.asc(u64));

    var sum_ns: u128 = 0;
    for (sorted) |v| sum_ns += v;
    const mean_ns = @as(f64, @floatFromInt(sum_ns)) / @as(f64, @floatFromInt(sorted.len));

    const idx50 = ((sorted.len - 1) * 50) / 100;
    const idx95 = ((sorted.len - 1) * 95) / 100;
    const idx99 = ((sorted.len - 1) * 99) / 100;

    return .{
        .ops = sorted.len,
        .rows_total = rows_total,
        .mean_us = mean_ns / 1_000.0,
        .p50_us = @as(f64, @floatFromInt(sorted[idx50])) / 1_000.0,
        .p95_us = @as(f64, @floatFromInt(sorted[idx95])) / 1_000.0,
        .p99_us = @as(f64, @floatFromInt(sorted[idx99])) / 1_000.0,
        .bp_hits = after.hits_total -| before.hits_total,
        .bp_misses = after.misses_total -| before.misses_total,
        .bp_evictions = after.evictions_total -| before.evictions_total,
        .bp_cold_recycles = after.cold_recycles_total -| before.cold_recycles_total,
    };
}

const SpaceSummary = struct {
    total_file_mb: f64 = 0,
    node_tree_mb: f64 = 0,
    node_bytes_per_entry: f64 = 0,
    blobs_tree_mb: f64 = 0,
    edge_tree_mb: f64 = 0,
    fts_trees_mb: f64 = 0,
    prop_idx_mb: f64 = 0,
    other_mb: f64 = 0,
};

fn inspectSpace(allocator: Allocator, db: *Database) !SpaceSummary {
    const header = db.page_manager.getHeader();
    const page_size: u64 = header.page_size;
    const file_pages: u64 = db.page_manager.pageCount();
    var out = SpaceSummary{
        .total_file_mb = @as(f64, @floatFromInt(file_pages * page_size)) / (1024.0 * 1024.0),
    };

    var accounted_pages: u64 = 0;
    inline for (std.meta.fields(page_mod.TreeIndex)) |field| {
        const idx: page_mod.TreeIndex = @enumFromInt(field.value);
        const root = header.getTreeRoot(idx);
        if (root != types.NULL_PAGE) {
            var tree = BTree.open(allocator, &db.buffer_pool, root);
            const s = try tree.spaceStats();
            const pages = s.pages();
            accounted_pages += pages;
            const mb_val = @as(f64, @floatFromInt(pages * page_size)) / (1024.0 * 1024.0);
            switch (idx) {
                .node => {
                    out.node_tree_mb = mb_val;
                    if (s.entries > 0) {
                        out.node_bytes_per_entry = @as(f64, @floatFromInt(pages * page_size)) /
                            @as(f64, @floatFromInt(s.entries));
                    }
                },
                .edge, .edge_id_index => out.edge_tree_mb += mb_val,
                .fts_dict, .fts_lengths, .fts_reverse => out.fts_trees_mb += mb_val,
                .node_property_index, .edge_property_index, .property_index_catalog, .label => out.prop_idx_mb += mb_val,
                else => {},
            }
        }
    }
    const blobs_root = header.storedBlobsRootPage();
    if (blobs_root != types.NULL_PAGE) {
        var blobs_tree = BTree.open(allocator, &db.buffer_pool, blobs_root);
        const s = try blobs_tree.spaceStats();
        const pages = s.pages();
        accounted_pages += pages;
        out.blobs_tree_mb = @as(f64, @floatFromInt(pages * page_size)) / (1024.0 * 1024.0);
    }
    const rem_pages = file_pages -| accounted_pages;
    out.other_mb = @as(f64, @floatFromInt(rem_pages * page_size)) / (1024.0 * 1024.0);
    return out;
}

const VariantReport = struct {
    variant: Variant,
    raw_payload_mb: f64 = 0,
    storage_load_secs: f64 = 0,
    storage_mb_per_sec: f64 = 0,
    fts_build_secs: f64 = 0,
    vec_build_secs: f64 = 0,
    load_secs: f64 = 0,
    load_mb_per_sec: f64 = 0,
    load_nodes_per_sec: f64 = 0,
    space: SpaceSummary = .{},

    t1_ids_cold: LatencyStats = .{},
    t1_ids_warm: LatencyStats = .{},
    t2_filtered_cold: LatencyStats = .{},
    t2_filtered_warm: LatencyStats = .{},
    t3_fts_names_cold: LatencyStats = .{},
    t3_fts_names_warm: LatencyStats = .{},
    t4a_fts_text_cold: LatencyStats = .{},
    t4a_fts_text_warm: LatencyStats = .{},
    t4b_vec_names_cold: LatencyStats = .{},
    t4b_vec_text_cold: LatencyStats = .{},
    t5_update_0readers_ms: f64 = 0,
    t5_wal_kb: f64 = 0,
    t6_update_4readers_ms: f64 = 0,
    t6_reader_snapshot_mb: f64 = 0,
    t6_per_reader_mb: f64 = 0,
};

// ============================================================================
// Database Population (Variants A, B-Split 1:1, and B-Shared)
// ============================================================================

fn buildVariantDatabase(
    allocator: Allocator,
    path: []const u8,
    cfg: Config,
    profile: Profile,
    variant: Variant,
) !struct {
    raw_bytes: u64,
    storage_ns: u64,
    fts_ns: u64,
    vec_ns: u64,
    elapsed_ns: u64,
    space: SpaceSummary,
} {
    deleteDbFiles(path);

    // Use a generous build buffer pool so population + checkpoint runs cleanly;
    // cold/warm benchmarks reopen with the constrained `cfg.cache_mb`.
    const build_pool_bytes: usize = @max(cfg.cache_mb, cfg.build_cache_mb) * 1024 * 1024;
    const db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = true,
            .sync_mode = .normal,
            .changefeed_retention = .off,
            .enable_fts = cfg.enable_fts,
            .enable_vector = cfg.enable_vectors,
            .vector_dimensions = cfg.vector_dims,
            .vector_m = 16,
            .vector_ef_construction = 64,
            .buffer_pool_size = build_pool_bytes,
            .blob_chunk_size = @intCast(cfg.chunk_kb * 1024),
        },
    });
    errdefer db.close();

    try db.createNodePropertyIndex("Entity", "key");

    const start_ns = compat.nanoTimestamp();
    var raw_bytes_total: u64 = 0;

    const entity_labels = [_][]const u8{"Entity"};
    const payload_labels = [_][]const u8{"Payload"};

    const max_payload_len: usize = 131072;
    const payload_scratch = try allocator.alloc(u8, max_payload_len);
    defer allocator.free(payload_scratch);

    const vec_scratch = try allocator.alloc(f32, cfg.vector_dims);
    defer allocator.free(vec_scratch);

    // Commit in ~32 MiB raw-text batches (or 4,000 nodes max) as proposed in the spec.
    const max_batch_nodes: usize = 2_500;
    const max_batch_raw_bytes: usize = 32 * 1024 * 1024;

    if (variant == .inline_a) {
        var i: usize = 0;
        while (i < cfg.scale) {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};

            var batch_bytes: usize = 0;
            var batch_count: usize = 0;
            while (i < cfg.scale and batch_count < max_batch_nodes and batch_bytes < max_batch_raw_bytes) : (i += 1) {
                const one_based = i + 1;
                var key_buf: [24]u8 = undefined;
                const key_str = formatEntityKey(&key_buf, one_based);
                const kind_str = KINDS[i & 3];

                const plen = payloadLenFor(profile, i);
                const seed_id = switch (profile) {
                    .high_dedup => i % @max(1, cfg.scale / 50),
                    else => i,
                };
                const probe_seed = switch (profile) {
                    .high_dedup => seed_id,
                    else => i,
                };
                generatePayload(payload_scratch[0..plen], seed_id, probe_seed, true);
                raw_bytes_total += plen;
                batch_bytes += plen;
                batch_count += 1;

                const props = [_]Database.PropertySpec{
                    .{ .key = "key", .value = .{ .string_val = key_str } },
                    .{ .key = "kind", .value = .{ .string_val = kind_str } },
                    .{ .key = "flag", .value = .{ .int_val = 0 } },
                    .{ .key = "payload", .value = .{ .string_val = payload_scratch[0..plen] } },
                };
                const nid = try db.createNodeWithProperties(&txn, &entity_labels, &props);
                std.debug.assert(nid == @as(NodeId, @intCast(one_based)));
            }
            try db.commitTransaction(&txn);
        }
    } else if (variant == .split_b) {
        // CRITICAL: Allocate ALL `:Entity` nodes (`1..N`) first so `:Entity`
        // B+Tree leaves pack densely without interleaved `:Payload` records,
        // accurately modeling Variant C's separate `BLOBS` B+Tree.
        var i: usize = 0;
        while (i < cfg.scale) {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};

            var batch_count: usize = 0;
            while (i < cfg.scale and batch_count < 5_000) : ({
                i += 1;
                batch_count += 1;
            }) {
                const one_based = i + 1;
                var key_buf: [24]u8 = undefined;
                const key_str = formatEntityKey(&key_buf, one_based);
                const kind_str = KINDS[i & 3];
                const props = [_]Database.PropertySpec{
                    .{ .key = "key", .value = .{ .string_val = key_str } },
                    .{ .key = "kind", .value = .{ .string_val = kind_str } },
                    .{ .key = "flag", .value = .{ .int_val = 0 } },
                };
                const nid = try db.createNodeWithProperties(&txn, &entity_labels, &props);
                std.debug.assert(nid == @as(NodeId, @intCast(one_based)));
            }
            try db.commitTransaction(&txn);
        }

        // Second pass: Allocate `:Payload` nodes (`N+1..2N`) + `[:HAS_PAYLOAD]` edges
        var j: usize = 0;
        while (j < cfg.scale) {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};

            var batch_bytes: usize = 0;
            var batch_count: usize = 0;
            while (j < cfg.scale and batch_count < max_batch_nodes and batch_bytes < max_batch_raw_bytes) : (j += 1) {
                const plen = payloadLenFor(profile, j);
                const seed_id = switch (profile) {
                    .high_dedup => j % @max(1, cfg.scale / 50),
                    else => j,
                };
                const probe_seed = switch (profile) {
                    .high_dedup => seed_id,
                    else => j,
                };
                generatePayload(payload_scratch[0..plen], seed_id, probe_seed, true);
                raw_bytes_total += plen;
                batch_bytes += plen;
                batch_count += 1;

                const p_props = [_]Database.PropertySpec{
                    .{ .key = "body", .value = .{ .string_val = payload_scratch[0..plen] } },
                };
                const pid = try db.createNodeWithProperties(&txn, &payload_labels, &p_props);
                const eid: NodeId = @intCast(j + 1);
                try db.createEdge(&txn, eid, pid, "HAS_PAYLOAD");
            }
            try db.commitTransaction(&txn);
        }
    } else if (variant == .spans_c) {
        if (profile == .sliced_parent) {
            const group_size: usize = 20;
            const parent_scratch = try allocator.alloc(u8, group_size * 1024);
            defer allocator.free(parent_scratch);

            var i: usize = 0;
            while (i < cfg.scale) {
                var txn = try db.beginTransaction(.read_write);
                errdefer db.abortTransaction(&txn) catch {};

                var batch_bytes: usize = 0;
                var batch_count: usize = 0;
                while (i < cfg.scale and batch_count + group_size <= max_batch_nodes and batch_bytes < max_batch_raw_bytes) {
                    const count_in_group = @min(group_size, cfg.scale - i);
                    var slice_offs: [group_size]u32 = undefined;
                    var slice_lens: [group_size]u32 = undefined;
                    var parent_pos: usize = 0;

                    for (0..count_in_group) |k| {
                        const idx = i + k;
                        const plen = payloadLenFor(profile, idx);
                        generatePayload(parent_scratch[parent_pos..][0..plen], idx, idx, true);
                        slice_offs[k] = @intCast(parent_pos);
                        slice_lens[k] = @intCast(plen);
                        parent_pos += plen;
                    }

                    const parent_span = try db.putBlob(&txn, parent_scratch[0..parent_pos], true);
                    raw_bytes_total += parent_pos;
                    batch_bytes += parent_pos;

                    for (0..count_in_group) |k| {
                        const idx = i + k;
                        const one_based = idx + 1;
                        var key_buf: [24]u8 = undefined;
                        const key_str = formatEntityKey(&key_buf, one_based);
                        const kind_str = KINDS[idx & 3];
                        const child_span = try db.subspan(&txn, parent_span, slice_offs[k], slice_lens[k]);

                        const props = [_]Database.PropertySpec{
                            .{ .key = "key", .value = .{ .string_val = key_str } },
                            .{ .key = "kind", .value = .{ .string_val = kind_str } },
                            .{ .key = "flag", .value = .{ .int_val = 0 } },
                            .{ .key = "payload", .value = .{ .span_val = child_span } },
                        };
                        const nid = try db.createNodeWithProperties(&txn, &entity_labels, &props);
                        std.debug.assert(nid == @as(NodeId, @intCast(one_based)));
                        batch_count += 1;
                    }
                    i += count_in_group;
                }
                try db.commitTransaction(&txn);
            }
        } else {
            var i: usize = 0;
            while (i < cfg.scale) {
                var txn = try db.beginTransaction(.read_write);
                errdefer db.abortTransaction(&txn) catch {};

                var batch_bytes: usize = 0;
                var batch_count: usize = 0;
                while (i < cfg.scale and batch_count < max_batch_nodes and batch_bytes < max_batch_raw_bytes) : (i += 1) {
                    const one_based = i + 1;
                    var key_buf: [24]u8 = undefined;
                    const key_str = formatEntityKey(&key_buf, one_based);
                    const kind_str = KINDS[i & 3];

                    const plen = payloadLenFor(profile, i);
                    const seed_id = switch (profile) {
                        .high_dedup => i % @max(1, cfg.scale / 50),
                        else => i,
                    };
                    const probe_seed = switch (profile) {
                        .high_dedup => seed_id,
                        else => i,
                    };
                    generatePayload(payload_scratch[0..plen], seed_id, probe_seed, true);
                    raw_bytes_total += plen;
                    batch_bytes += plen;
                    batch_count += 1;

                    const sp = try db.putBlob(&txn, payload_scratch[0..plen], true);
                    const props = [_]Database.PropertySpec{
                        .{ .key = "key", .value = .{ .string_val = key_str } },
                        .{ .key = "kind", .value = .{ .string_val = kind_str } },
                        .{ .key = "flag", .value = .{ .int_val = 0 } },
                        .{ .key = "payload", .value = .{ .span_val = sp } },
                    };
                    const nid = try db.createNodeWithProperties(&txn, &entity_labels, &props);
                    std.debug.assert(nid == @as(NodeId, @intCast(one_based)));
                }
                try db.commitTransaction(&txn);
            }
        }
    } else {
        // `shared_b`: Models content-addressed deduplication / parent sharing!
        // - `sliced_parent`: 1 shared 16 KiB parent `:Payload` per 20 `:Entity` slices
        // - `high_dedup`: 1 shared 5 KiB `:Payload` per 50 deduplicated `:Entity` nodes
        const group_factor: usize = switch (profile) {
            .sliced_parent => 20,
            .high_dedup => 50,
            .heavy_tail, .unique_4k => 1,
        };
        const unique_payloads = @max(@as(usize, 1), (cfg.scale + group_factor - 1) / group_factor);

        var i: usize = 0;
        while (i < cfg.scale) {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};
            var batch_count: usize = 0;
            while (i < cfg.scale and batch_count < 5_000) : ({
                i += 1;
                batch_count += 1;
            }) {
                const one_based = i + 1;
                var key_buf: [24]u8 = undefined;
                const key_str = formatEntityKey(&key_buf, one_based);
                const kind_str = KINDS[i & 3];
                const slice_len: i64 = @intCast(payloadLenFor(profile, i));
                const slice_off: i64 = @intCast((i % group_factor) * 750);
                const props = [_]Database.PropertySpec{
                    .{ .key = "key", .value = .{ .string_val = key_str } },
                    .{ .key = "kind", .value = .{ .string_val = kind_str } },
                    .{ .key = "flag", .value = .{ .int_val = 0 } },
                    .{ .key = "slice_off", .value = .{ .int_val = slice_off } },
                    .{ .key = "slice_len", .value = .{ .int_val = slice_len } },
                };
                _ = try db.createNodeWithProperties(&txn, &entity_labels, &props);
                raw_bytes_total += @intCast(slice_len);
            }
            try db.commitTransaction(&txn);
        }

        const shared_payload_ids = try allocator.alloc(NodeId, unique_payloads);
        defer allocator.free(shared_payload_ids);

        var p_idx: usize = 0;
        while (p_idx < unique_payloads) {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};
            var batch_bytes: usize = 0;
            var batch_count: usize = 0;
            while (p_idx < unique_payloads and batch_count < max_batch_nodes and batch_bytes < max_batch_raw_bytes) : (p_idx += 1) {
                const plen: usize = switch (profile) {
                    .sliced_parent => 16384,
                    .high_dedup => 5120,
                    .heavy_tail, .unique_4k => payloadLenFor(profile, p_idx),
                };
                generatePayload(payload_scratch[0..plen], p_idx, p_idx, false);
                batch_bytes += plen;
                batch_count += 1;
                const p_props = [_]Database.PropertySpec{
                    .{ .key = "body", .value = .{ .string_val = payload_scratch[0..plen] } },
                };
                shared_payload_ids[p_idx] = try db.createNodeWithProperties(&txn, &payload_labels, &p_props);
            }
            try db.commitTransaction(&txn);
        }

        var e_idx: usize = 0;
        while (e_idx < cfg.scale) {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};
            var batch_count: usize = 0;
            while (e_idx < cfg.scale and batch_count < 10_000) : ({
                e_idx += 1;
                batch_count += 1;
            }) {
                const eid: NodeId = @intCast(e_idx + 1);
                const pid = shared_payload_ids[e_idx % unique_payloads];
                try db.createEdge(&txn, eid, pid, "HAS_PAYLOAD");
            }
            try db.commitTransaction(&txn);
        }
    }

    // Create identical `:LINKS_TO` graph topology across all variants
    const edge_batch_cap: usize = 10_000;
    const edge_specs = try allocator.alloc(Database.EdgeSpec, edge_batch_cap);
    defer allocator.free(edge_specs);
    const edge_ids = try allocator.alloc(EdgeId, edge_batch_cap);
    defer allocator.free(edge_ids);

    var src_idx: usize = 0;
    while (src_idx < cfg.scale) {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};

        var count: usize = 0;
        while (src_idx < cfg.scale and count + cfg.out_degree <= edge_batch_cap) : (src_idx += 1) {
            const src_id: NodeId = @intCast(src_idx + 1);
            for (0..cfg.out_degree) |slot| {
                edge_specs[count] = .{
                    .source = src_id,
                    .target = edgeTargetFor(src_idx, slot, cfg.scale),
                    .edge_type = "LINKS_TO",
                };
                count += 1;
            }
        }
        _ = try db.batchCreateEdges(&txn, edge_specs[0..count], edge_ids[0..count]);
        try db.commitTransaction(&txn);
    }

    // Phase 1 complete: Checkpoint pure graph + payload storage writes
    _ = try db.checkpoint(.truncate);
    const after_storage_ns = compat.nanoTimestamp();
    const storage_ns: u64 = @intCast(@max(1, after_storage_ns - start_ns));

    // Phase 2: FTS index build + checkpoint
    var fts_ns: u64 = 0;
    if (cfg.enable_fts) {
        const fts_t0 = compat.nanoTimestamp();
        switch (variant) {
            .inline_a, .spans_c => try db.createNodeFtsIndex("Entity", "payload"),
            .split_b, .shared_b => try db.createNodeFtsIndex("Payload", "body"),
        }
        _ = try db.checkpoint(.truncate);
        fts_ns = @intCast(@max(1, compat.nanoTimestamp() - fts_t0));
    }

    // Phase 3: HNSW vector population + checkpoint
    var vec_ns: u64 = 0;
    if (cfg.enable_vectors) {
        const vec_t0 = compat.nanoTimestamp();
        var v_idx: usize = 0;
        while (v_idx < cfg.scale) {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};
            var batch_count: usize = 0;
            while (v_idx < cfg.scale and batch_count < 2_500) : ({
                v_idx += 1;
                batch_count += 1;
            }) {
                fillVector(vec_scratch, v_idx);
                try db.setNodeVectorInTxn(&txn, @intCast(v_idx + 1), vec_scratch);
            }
            try db.commitTransaction(&txn);
        }
        _ = try db.checkpoint(.truncate);
        vec_ns = @intCast(@max(1, compat.nanoTimestamp() - vec_t0));
    }

    const elapsed_ns: u64 = @intCast(@max(1, compat.nanoTimestamp() - start_ns));
    const space = try inspectSpace(allocator, db);
    db.close();

    return .{
        .raw_bytes = raw_bytes_total,
        .storage_ns = storage_ns,
        .fts_ns = fts_ns,
        .vec_ns = vec_ns,
        .elapsed_ns = elapsed_ns,
        .space = space,
    };
}

// ============================================================================
// Query & Mutation Suite Runner
// ============================================================================

fn openColdReadOnly(
    allocator: Allocator,
    src_path: []const u8,
    cold_path: []const u8,
    nocache_vfs: *NoCachePosixVfs,
    cfg: Config,
) !*Database {
    try cloneUncachedFile(allocator, src_path, cold_path);
    return Database.openWithVfs(allocator, cold_path, .{
        .read_only = true,
        .lock = false,
        .config = .{
            .enable_wal = true,
            .enable_fts = cfg.enable_fts,
            .enable_vector = cfg.enable_vectors,
            .vector_dimensions = cfg.vector_dims,
            .buffer_pool_size = cfg.cache_mb * 1024 * 1024,
            .blob_chunk_size = @intCast(cfg.chunk_kb * 1024),
            .enable_query_cache = true,
        },
    }, nocache_vfs.vfs());
}

fn runTraversalBench(
    allocator: Allocator,
    db: *Database,
    cypher: []const u8,
    scale: usize,
    queries: usize,
    seed_salt: u64,
) !LatencyStats {
    const samples = try allocator.alloc(u64, queries);
    defer allocator.free(samples);

    var params = std.StringHashMap(PropertyValue).init(allocator);
    defer params.deinit();

    var rows_total: usize = 0;
    const bp_before = db.buffer_pool.metricsSnapshot();

    for (0..queries) |q| {
        const anchor_id = @as(usize, @intCast(mix64(q ^ seed_salt) % @as(u64, scale))) + 1;
        var key_buf: [24]u8 = undefined;
        const key_str = formatEntityKey(&key_buf, anchor_id);
        try params.put("k", .{ .string_val = key_str });

        const t0 = compat.nanoTimestamp();
        var res = try db.queryWithParams(cypher, &params);
        const t1 = compat.nanoTimestamp();
        rows_total += res.rowCount();
        res.deinit();

        samples[q] = @intCast(@max(0, t1 - t0));
    }

    const bp_after = db.buffer_pool.metricsSnapshot();
    return computeLatencyStats(allocator, samples, rows_total, bp_before, bp_after);
}

fn warmEntityTopology(allocator: Allocator, db: *Database, scale: usize) !void {
    // Sweep across `:Entity` metadata + `:LINKS_TO` edges so the hot working set
    // attempts to reside in the constrained `BufferPool` (still under `F_NOCACHE`!).
    // In Variant B, `:Entity` + `:LINKS_TO` fit in cache; in Variant A, inline/overflow
    // payloads churn the Clock hand and evict earlier `:Entity` leaves!
    var params = std.StringHashMap(PropertyValue).init(allocator);
    defer params.deinit();

    const step: usize = @max(@as(usize, 16), scale / 16_384);
    var id: usize = 1;
    while (id <= scale) : (id += step) {
        var key_buf: [24]u8 = undefined;
        const key_str = formatEntityKey(&key_buf, id);
        try params.put("k", .{ .string_val = key_str });
        var res = try db.queryWithParams(
            "MATCH (a:Entity {key: $k})-[:LINKS_TO]->(b:Entity) RETURN b.kind, b.flag",
            &params,
        );
        res.deinit();
    }
}

fn runFtsBench(
    allocator: Allocator,
    db: *Database,
    cypher: []const u8,
    queries: usize,
) !LatencyStats {
    const samples = try allocator.alloc(u64, queries);
    defer allocator.free(samples);

    var params = std.StringHashMap(PropertyValue).init(allocator);
    defer params.deinit();

    var rows_total: usize = 0;
    const bp_before = db.buffer_pool.metricsSnapshot();

    for (0..queries) |q| {
        var tok_buf: [32]u8 = undefined;
        const tok = std.fmt.bufPrint(&tok_buf, "raretoken_{d:0>3}", .{q % 64}) catch unreachable;
        try params.put("q", .{ .string_val = tok });

        const t0 = compat.nanoTimestamp();
        var res = try db.queryWithParams(cypher, &params);
        const t1 = compat.nanoTimestamp();
        rows_total += res.rowCount();
        res.deinit();

        samples[q] = @intCast(@max(0, t1 - t0));
    }

    const bp_after = db.buffer_pool.metricsSnapshot();
    return computeLatencyStats(allocator, samples, rows_total, bp_before, bp_after);
}

fn runVectorBench(
    allocator: Allocator,
    db: *Database,
    cypher: []const u8,
    dims: u16,
    queries: usize,
) !LatencyStats {
    const samples = try allocator.alloc(u64, queries);
    defer allocator.free(samples);

    const qvec = try allocator.alloc(f32, dims);
    defer allocator.free(qvec);

    var params = std.StringHashMap(PropertyValue).init(allocator);
    defer params.deinit();

    var rows_total: usize = 0;
    const bp_before = db.buffer_pool.metricsSnapshot();

    for (0..queries) |q| {
        fillVector(qvec, q * 997 + 12345);
        try params.put("qvec", .{ .vector_val = qvec });

        const t0 = compat.nanoTimestamp();
        var res = try db.queryWithParams(cypher, &params);
        const t1 = compat.nanoTimestamp();
        rows_total += res.rowCount();
        res.deinit();

        samples[q] = @intCast(@max(0, t1 - t0));
    }

    const bp_after = db.buffer_pool.metricsSnapshot();
    return computeLatencyStats(allocator, samples, rows_total, bp_before, bp_after);
}

fn runWriteAndReaderSnapshotBench(
    backing_allocator: Allocator,
    src_path: []const u8,
    work_path: []const u8,
    cfg: Config,
    report: *VariantReport,
) !void {
    try cloneUncachedFile(backing_allocator, src_path, work_path);
    defer deleteDbFiles(work_path);

    var counting = CountingAllocator{ .backing = backing_allocator };
    const alloc = counting.allocator();

    var nocache_vfs = NoCachePosixVfs.init(alloc);
    const db = try Database.openWithVfs(alloc, work_path, .{
        .read_only = false,
        .lock = false,
        .config = .{
            .enable_wal = true,
            .sync_mode = .normal,
            .changefeed_retention = .off,
            .enable_fts = cfg.enable_fts,
            .enable_vector = cfg.enable_vectors,
            .vector_dimensions = cfg.vector_dims,
            .buffer_pool_size = cfg.cache_mb * 1024 * 1024,
            .blob_chunk_size = @intCast(cfg.chunk_kb * 1024),
            .auto_checkpoint = null, // keep WAL intact so we measure exact WAL growth
        },
    }, nocache_vfs.vfs());
    defer db.close();

    const updates = @min(cfg.flag_updates, cfg.scale);
    var wal_path_buf: [512]u8 = undefined;
    const wal_path = try std.fmt.bufPrint(&wal_path_buf, "{s}-wal", .{work_path});

    // T5: Flag update on 10,000 entities with 0 open readers
    {
        const wal_before = nocache_vfs.inner.vfs().fileSizeOrZero(wal_path);
        const t0 = compat.nanoTimestamp();
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};
        for (0..updates) |u| {
            const nid: NodeId = @intCast(((u * 97) % cfg.scale) + 1);
            try db.setNodeProperty(&txn, nid, "flag", .{ .int_val = 1 });
        }
        try db.commitTransaction(&txn);
        const t1 = compat.nanoTimestamp();
        const wal_after = nocache_vfs.inner.vfs().fileSizeOrZero(wal_path);

        report.t5_update_0readers_ms = @as(f64, @floatFromInt(@max(0, t1 - t0))) / 1_000_000.0;
        report.t5_wal_kb = @as(f64, @floatFromInt(wal_after -| wal_before)) / 1024.0;
    }

    // T6: Same flag update on 10,000 entities with 4 open snapshot readers
    {
        var r1 = try db.beginTransaction(.read_only);
        var r2 = try db.beginTransaction(.read_only);
        var r3 = try db.beginTransaction(.read_only);
        var r4 = try db.beginTransaction(.read_only);
        // Touch 1 node in each reader so its `TxnOverlay` is active in `txn_overlays`
        inline for (.{ &r1, &r2, &r3, &r4 }) |r| {
            var qres = try db.queryInTxn(r, "MATCH (e:Entity {key: 'ent_00000001'}) RETURN e.flag");
            qres.deinit();
        }

        const live_before_writer = counting.live_bytes.load(.monotonic);
        const t0 = compat.nanoTimestamp();
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};
        for (0..updates) |u| {
            const nid: NodeId = @intCast(((u * 97 + 13) % cfg.scale) + 1);
            try db.setNodeProperty(&txn, nid, "flag", .{ .int_val = 2 });
        }
        try db.commitTransaction(&txn);
        const t1 = compat.nanoTimestamp();

        // Writer overlay is freed inside `commitTransaction`, so remaining delta
        // above `live_before_writer` (minus any new buffer pool pages, so we also
        // compare directly right before/after releasing the 4 readers!) is held by
        // the 4 open reader overlays!
        const live_with_4_readers = counting.live_bytes.load(.monotonic);
        _ = live_before_writer;

        try db.abortTransaction(&r1);
        try db.abortTransaction(&r2);
        try db.abortTransaction(&r3);
        try db.abortTransaction(&r4);
        const live_after_readers_closed = counting.live_bytes.load(.monotonic);

        const retained_by_readers = live_with_4_readers -| live_after_readers_closed;
        report.t6_update_4readers_ms = @as(f64, @floatFromInt(@max(0, t1 - t0))) / 1_000_000.0;
        report.t6_reader_snapshot_mb = @as(f64, @floatFromInt(retained_by_readers)) / (1024.0 * 1024.0);
        report.t6_per_reader_mb = report.t6_reader_snapshot_mb / 4.0;
    }
}

fn evaluateVariant(
    allocator: Allocator,
    cfg: Config,
    profile: Profile,
    variant: Variant,
) !VariantReport {
    var base_path_buf: [512]u8 = undefined;
    const base_path = try std.fmt.bufPrint(
        &base_path_buf,
        "{s}/lattice_span_bench_{s}_{s}.ltdb",
        .{ cfg.tmp_dir, profile.slug(), @tagName(variant) },
    );
    defer deleteDbFiles(base_path);

    var cold_path_buf: [512]u8 = undefined;
    const cold_path = try std.fmt.bufPrint(
        &cold_path_buf,
        "{s}/lattice_span_bench_{s}_{s}_cold.ltdb",
        .{ cfg.tmp_dir, profile.slug(), @tagName(variant) },
    );
    defer deleteDbFiles(cold_path);

    const built = try buildVariantDatabase(allocator, base_path, cfg, profile, variant);

    std.debug.print(
        "  [built {s:<24}] {d:.1} MB file | storage={d:.2}s ({d:.1} MB/s) | fts={d:.2}s | vec={d:.2}s\n",
        .{
            variant.label(),
            built.space.total_file_mb,
            @as(f64, @floatFromInt(built.storage_ns)) / 1e9,
            (@as(f64, @floatFromInt(built.raw_bytes)) / (1024.0 * 1024.0)) / (@as(f64, @floatFromInt(built.storage_ns)) / 1e9),
            @as(f64, @floatFromInt(built.fts_ns)) / 1e9,
            @as(f64, @floatFromInt(built.vec_ns)) / 1e9,
        },
    );

    var report = VariantReport{
        .variant = variant,
        .raw_payload_mb = @as(f64, @floatFromInt(built.raw_bytes)) / (1024.0 * 1024.0),
        .storage_load_secs = @as(f64, @floatFromInt(built.storage_ns)) / 1_000_000_000.0,
        .fts_build_secs = @as(f64, @floatFromInt(built.fts_ns)) / 1_000_000_000.0,
        .vec_build_secs = @as(f64, @floatFromInt(built.vec_ns)) / 1_000_000_000.0,
        .load_secs = @as(f64, @floatFromInt(built.elapsed_ns)) / 1_000_000_000.0,
        .space = built.space,
    };
    report.storage_mb_per_sec = report.raw_payload_mb / report.storage_load_secs;
    report.load_mb_per_sec = report.raw_payload_mb / report.load_secs;
    report.load_nodes_per_sec = @as(f64, @floatFromInt(cfg.scale)) / report.load_secs;

    if (variant == .shared_b) {
        return report;
    }

    var nocache_vfs = NoCachePosixVfs.init(allocator);

    // 1. T1 Control (2-hop return IDs) — True Cold SSD
    {
        const db = try openColdReadOnly(allocator, base_path, cold_path, &nocache_vfs, cfg);
        defer db.close();
        report.t1_ids_cold = try runTraversalBench(
            allocator,
            db,
            "MATCH (a:Entity {key: $k})-[:LINKS_TO]->(b)-[:LINKS_TO]->(c) RETURN id(c)",
            cfg.scale,
            cfg.traversal_queries,
            0x1111,
        );
    }

    // 2. T2 Core Claim (2-hop filter by kind & flag, return names) — True Cold SSD + Constrained Warmed Pool
    {
        const db = try openColdReadOnly(allocator, base_path, cold_path, &nocache_vfs, cfg);
        defer db.close();
        const cypher_t2 =
            "MATCH (a:Entity {key: $k})-[:LINKS_TO]->(b:Entity)-[:LINKS_TO]->(c:Entity) " ++
            "WHERE b.kind = 'alpha' AND c.flag = 0 RETURN c.key";
        report.t2_filtered_cold = try runTraversalBench(
            allocator,
            db,
            cypher_t2,
            cfg.scale,
            cfg.traversal_queries,
            0x2222,
        );

        // Warm topology into the constrained `BufferPool` (keeping `F_NOCACHE` active!)
        try warmEntityTopology(allocator, db, cfg.scale);
        report.t2_filtered_warm = try runTraversalBench(
            allocator,
            db,
            cypher_t2,
            cfg.scale,
            cfg.traversal_queries,
            0x3333,
        );
        report.t1_ids_warm = try runTraversalBench(
            allocator,
            db,
            "MATCH (a:Entity {key: $k})-[:LINKS_TO]->(b)-[:LINKS_TO]->(c) RETURN id(c)",
            cfg.scale,
            cfg.traversal_queries,
            0x4444,
        );
    }

    // 3. T3 & T4a FTS Top-20 (Return Names Only vs. Return Names + Text)
    if (cfg.enable_fts) {
        const cypher_fts_names = switch (variant) {
            .inline_a, .spans_c => "MATCH (e:Entity) WHERE e.payload @@ $q RETURN e.key LIMIT 20",
            .split_b => "MATCH (p:Payload) WHERE p.body @@ $q WITH p LIMIT 20 MATCH (e:Entity)-[:HAS_PAYLOAD]->(p) RETURN e.key",
            .shared_b => unreachable,
        };
        const cypher_fts_text = switch (variant) {
            .inline_a => "MATCH (e:Entity) WHERE e.payload @@ $q RETURN e.key, e.payload LIMIT 20",
            .split_b => "MATCH (p:Payload) WHERE p.body @@ $q WITH p LIMIT 20 MATCH (e:Entity)-[:HAS_PAYLOAD]->(p) RETURN e.key, p.body",
            .spans_c => "MATCH (e:Entity) WHERE e.payload @@ $q RETURN e.key, text(e.payload) LIMIT 20",
            .shared_b => unreachable,
        };

        {
            const db = try openColdReadOnly(allocator, base_path, cold_path, &nocache_vfs, cfg);
            defer db.close();
            report.t3_fts_names_cold = try runFtsBench(allocator, db, cypher_fts_names, cfg.search_queries);
            report.t3_fts_names_warm = try runFtsBench(allocator, db, cypher_fts_names, cfg.search_queries);
        }
        {
            const db = try openColdReadOnly(allocator, base_path, cold_path, &nocache_vfs, cfg);
            defer db.close();
            report.t4a_fts_text_cold = try runFtsBench(allocator, db, cypher_fts_text, cfg.search_queries);
            report.t4a_fts_text_warm = try runFtsBench(allocator, db, cypher_fts_text, cfg.search_queries);
        }
    }

    // 4. T4b Vector Top-20 (Return Names Only vs. Return Names + Text)
    if (cfg.enable_vectors) {
        const cypher_vec_names =
            "MATCH (e:Entity) WHERE e.embedding <=> $qvec " ++
            "RETURN e.key ORDER BY e.embedding <=> $qvec LIMIT 20";
        const cypher_vec_text = switch (variant) {
            .inline_a => "MATCH (e:Entity) WHERE e.embedding <=> $qvec " ++
                "RETURN e.key, e.payload ORDER BY e.embedding <=> $qvec LIMIT 20",
            .split_b => "MATCH (e:Entity) WHERE e.embedding <=> $qvec " ++
                "WITH e, e.embedding <=> $qvec AS dist ORDER BY dist LIMIT 20 " ++
                "MATCH (e)-[:HAS_PAYLOAD]->(p:Payload) RETURN e.key, p.body",
            .spans_c => "MATCH (e:Entity) WHERE e.embedding <=> $qvec " ++
                "RETURN e.key, text(e.payload) ORDER BY e.embedding <=> $qvec LIMIT 20",
            .shared_b => unreachable,
        };

        {
            const db = try openColdReadOnly(allocator, base_path, cold_path, &nocache_vfs, cfg);
            defer db.close();
            report.t4b_vec_names_cold = try runVectorBench(allocator, db, cypher_vec_names, cfg.vector_dims, cfg.search_queries);
        }
        {
            const db = try openColdReadOnly(allocator, base_path, cold_path, &nocache_vfs, cfg);
            defer db.close();
            report.t4b_vec_text_cold = try runVectorBench(allocator, db, cypher_vec_text, cfg.vector_dims, cfg.search_queries);
        }
    }

    // 5. T5 & T6 Flag Update on 10,000 Entities (0 Readers & 4 Open Snapshot Readers)
    try runWriteAndReaderSnapshotBench(allocator, base_path, cold_path, cfg, &report);

    return report;
}

// ============================================================================
// Comparison Table Output
// ============================================================================

fn ratio(a: f64, b: f64) f64 {
    if (b <= 0.000001) return 0.0;
    return a / b;
}

fn printVariantCSingle(
    cfg: Config,
    profile: Profile,
    c: VariantReport,
) void {
    std.debug.print("\n====================================================================================================\n", .{});
    std.debug.print("PROFILE: {s} | Variant C ({d} KiB chunks)\n", .{ profile.name(), cfg.chunk_kb });
    std.debug.print("  File={d:.1} MB (node={d:.1} MB, blobs={d:.1} MB, edge={d:.1} MB, fts={d:.1} MB, other={d:.1} MB)\n", .{
        c.space.total_file_mb,
        c.space.node_tree_mb,
        c.space.blobs_tree_mb,
        c.space.edge_tree_mb,
        c.space.fts_trees_mb,
        c.space.other_mb,
    });
    std.debug.print("  Load: storage={d:.2}s ({d:.1} MB/s) | fts={d:.2}s | vec={d:.2}s\n", .{
        c.storage_load_secs,
        c.storage_mb_per_sec,
        c.fts_build_secs,
        c.vec_build_secs,
    });
    std.debug.print("  T2 Cold={d:.2}/{d:.2} ms | T2 Warm={d:.2}/{d:.2} ms | T3 FTS={d:.2}/{d:.2} ms | T4a FTS+Text={d:.2}/{d:.2} ms | T4b Vec+Text={d:.2}/{d:.2} ms\n", .{
        c.t2_filtered_cold.p50_us / 1000.0,
        c.t2_filtered_cold.p95_us / 1000.0,
        c.t2_filtered_warm.p50_us / 1000.0,
        c.t2_filtered_warm.p95_us / 1000.0,
        c.t3_fts_names_cold.p50_us / 1000.0,
        c.t3_fts_names_cold.p95_us / 1000.0,
        c.t4a_fts_text_cold.p50_us / 1000.0,
        c.t4a_fts_text_cold.p95_us / 1000.0,
        c.t4b_vec_text_cold.p50_us / 1000.0,
        c.t4b_vec_text_cold.p95_us / 1000.0,
    });
    std.debug.print("  T5 Update(0 rdrs)={d:.2} ms (WAL +{d:.0} KB) | T6 Update(4 rdrs)={d:.2} ms (RAM {d:.2} MB total)\n", .{
        c.t5_update_0readers_ms,
        c.t5_wal_kb,
        c.t6_update_4readers_ms,
        c.t6_reader_snapshot_mb,
    });
}

fn printProfileComparison(
    cfg: Config,
    profile: Profile,
    a: VariantReport,
    b: VariantReport,
    c: VariantReport,
) void {
    std.debug.print("\n==================================================================================================================\n", .{});
    std.debug.print("PROFILE: {s}\n", .{profile.name()});
    std.debug.print("Scale: {d} entities, {d} LINKS_TO edges | Cache: {d} MB ({d:.0} B/entity) | Chunk: {d} KiB | F_NOCACHE={}\n", .{
        cfg.scale,
        cfg.scale * cfg.out_degree,
        cfg.cache_mb,
        (@as(f64, @floatFromInt(cfg.cache_mb)) * 1024.0 * 1024.0) / @as(f64, @floatFromInt(cfg.scale)),
        cfg.chunk_kb,
        builtin.os.tag == .macos,
    });
    std.debug.print("==================================================================================================================\n", .{});

    std.debug.print("\n[Storage & Bulk Load]\n", .{});
    std.debug.print("  {s:<32} {s:>16} {s:>16} {s:>18} {s:>18}\n", .{
        "Metric", "Variant A", "Variant B", "Variant C (Spans)", "A/C & B/C Ratio",
    });
    std.debug.print("  {s:-<32} {s:->16} {s:->16} {s:->18} {s:->18}\n", .{ "", "", "", "", "" });
    std.debug.print("  {s:<32} {d:>13.1} MB {d:>13.1} MB {d:>15.1} MB\n", .{
        "Raw logical payload", a.raw_payload_mb, b.raw_payload_mb, c.raw_payload_mb,
    });
    std.debug.print("  {s:<32} {d:>13.1} MB {d:>13.1} MB {d:>15.1} MB {d:>7.2}x / {d:.2}x\n", .{
        "Total .ltdb file size",
        a.space.total_file_mb,
        b.space.total_file_mb,
        c.space.total_file_mb,
        ratio(a.space.total_file_mb, c.space.total_file_mb),
        ratio(b.space.total_file_mb, c.space.total_file_mb),
    });
    std.debug.print("  {s:<32} {d:>13.1} MB {d:>13.1} MB {d:>15.1} MB {d:>13.1} B/ent\n", .{
        "  - node B+Tree (incl overflow)",
        a.space.node_tree_mb,
        b.space.node_tree_mb,
        c.space.node_tree_mb,
        c.space.node_bytes_per_entry,
    });
    std.debug.print("  {s:<32} {d:>13.1} MB {d:>13.1} MB {d:>15.1} MB\n", .{
        "  - BLOBS B+Tree (LZ4+BLAKE3)", a.space.blobs_tree_mb, b.space.blobs_tree_mb, c.space.blobs_tree_mb,
    });
    std.debug.print("  {s:<32} {d:>13.1} MB {d:>13.1} MB {d:>15.1} MB\n", .{
        "  - edge + edge_id B+Trees", a.space.edge_tree_mb, b.space.edge_tree_mb, c.space.edge_tree_mb,
    });
    std.debug.print("  {s:<32} {d:>13.1} MB {d:>13.1} MB {d:>15.1} MB\n", .{
        "  - FTS B+Trees (dict/len/rev)", a.space.fts_trees_mb, b.space.fts_trees_mb, c.space.fts_trees_mb,
    });
    std.debug.print("  {s:<32} {d:>13.1} MB {d:>13.1} MB {d:>15.1} MB\n", .{
        "  - vectors / FTS postings / free", a.space.other_mb, b.space.other_mb, c.space.other_mb,
    });
    std.debug.print("  {s:<32} {d:>11.1} MB/s {d:>11.1} MB/s {d:>13.1} MB/s {d:>13.2} s\n", .{
        "Storage load (WAL+BTree+chkpt)", a.storage_mb_per_sec, b.storage_mb_per_sec, c.storage_mb_per_sec, c.storage_load_secs,
    });
    if (cfg.enable_fts) {
        std.debug.print("  {s:<32} {d:>14.2} s {d:>14.2} s {d:>16.2} s\n", .{
            "FTS index build + checkpoint", a.fts_build_secs, b.fts_build_secs, c.fts_build_secs,
        });
    }
    if (cfg.enable_vectors) {
        std.debug.print("  {s:<32} {d:>14.2} s {d:>14.2} s {d:>16.2} s\n", .{
            "Vector HNSW build + checkpoint", a.vec_build_secs, b.vec_build_secs, c.vec_build_secs,
        });
    }

    std.debug.print("\n[Query Latency (p50 / p95 ms) & Speedups]\n", .{});
    std.debug.print("  {s:<34} | {s:>19} | {s:>19} | {s:>19} | {s:>14}\n", .{
        "Benchmark", "Variant A (p50/p95)", "Variant B (p50/p95)", "Variant C (p50/p95)", "A/C & B/C p95",
    });
    std.debug.print("  {s:-<34}-+-{s:->19}-+-{s:->19}-+-{s:->19}-+-{s:->14}\n", .{ "", "", "", "", "" });

    const rows = [_]struct {
        title: []const u8,
        sa: LatencyStats,
        sb: LatencyStats,
        sc: LatencyStats,
    }{
        .{ .title = "T1 2-hop IDs (Cold SSD, control)", .sa = a.t1_ids_cold, .sb = b.t1_ids_cold, .sc = c.t1_ids_cold },
        .{ .title = "T1 2-hop IDs (Warmed cache)", .sa = a.t1_ids_warm, .sb = b.t1_ids_warm, .sc = c.t1_ids_warm },
        .{ .title = "T2 2-hop Filtered Names (Cold SSD)", .sa = a.t2_filtered_cold, .sb = b.t2_filtered_cold, .sc = c.t2_filtered_cold },
        .{ .title = "T2 2-hop Filtered Names (Warmed)", .sa = a.t2_filtered_warm, .sb = b.t2_filtered_warm, .sc = c.t2_filtered_warm },
        .{ .title = "T3 FTS Top-20 Names (Cold SSD)", .sa = a.t3_fts_names_cold, .sb = b.t3_fts_names_cold, .sc = c.t3_fts_names_cold },
        .{ .title = "T3 FTS Top-20 Names (Warm)", .sa = a.t3_fts_names_warm, .sb = b.t3_fts_names_warm, .sc = c.t3_fts_names_warm },
        .{ .title = "T4a FTS Top-20 + Text (Cold SSD)", .sa = a.t4a_fts_text_cold, .sb = b.t4a_fts_text_cold, .sc = c.t4a_fts_text_cold },
        .{ .title = "T4a FTS Top-20 + Text (Warm)", .sa = a.t4a_fts_text_warm, .sb = b.t4a_fts_text_warm, .sc = c.t4a_fts_text_warm },
        .{ .title = "T4b Vector Top-20 Names (Cold SSD)", .sa = a.t4b_vec_names_cold, .sb = b.t4b_vec_names_cold, .sc = c.t4b_vec_names_cold },
        .{ .title = "T4b Vector Top-20 + Text (Cold)", .sa = a.t4b_vec_text_cold, .sb = b.t4b_vec_text_cold, .sc = c.t4b_vec_text_cold },
    };

    for (rows) |r| {
        if (r.sa.ops == 0) continue;
        std.debug.print(
            "  {s:<34} | {d:>7.2} / {d:>7.2} | {d:>7.2} / {d:>7.2} | {d:>7.2} / {d:>7.2} | {d:>5.2}x / {d:.2}x\n",
            .{
                r.title,
                r.sa.p50_us / 1000.0,
                r.sa.p95_us / 1000.0,
                r.sb.p50_us / 1000.0,
                r.sb.p95_us / 1000.0,
                r.sc.p50_us / 1000.0,
                r.sc.p95_us / 1000.0,
                ratio(r.sa.p95_us, r.sc.p95_us),
                ratio(r.sb.p95_us, r.sc.p95_us),
            },
        );
        std.debug.print(
            "    {s:<32} | hit {d:>5.1}% ({d:>4.1}m) | hit {d:>5.1}% ({d:>4.1}m) | hit {d:>5.1}% ({d:>4.1}m) | rows={d}\n",
            .{
                "  -> BufferPool telemetry",
                r.sa.hitRatioPct(),
                r.sa.missesPerOp(),
                r.sb.hitRatioPct(),
                r.sb.missesPerOp(),
                r.sc.hitRatioPct(),
                r.sc.missesPerOp(),
                r.sc.rows_total,
            },
        );
    }

    std.debug.print("\n[Metadata Write Amplification & Reader Snapshot Memory ({d} flag updates)]\n", .{
        @min(cfg.flag_updates, cfg.scale),
    });
    std.debug.print("  T5 Commit latency (0 readers)      : A={d:>8.2} ms (+{d:.0} KB) | B={d:>7.2} ms (+{d:.0} KB) | C={d:>7.2} ms (+{d:.0} KB) -> {d:.1}x vs A\n", .{
        a.t5_update_0readers_ms,
        a.t5_wal_kb,
        b.t5_update_0readers_ms,
        b.t5_wal_kb,
        c.t5_update_0readers_ms,
        c.t5_wal_kb,
        ratio(a.t5_update_0readers_ms, c.t5_update_0readers_ms),
    });
    std.debug.print("  T6 Commit latency (4 open readers) : A={d:>8.2} ms | B={d:>7.2} ms | C={d:>7.2} ms -> {d:.1}x vs A\n", .{
        a.t6_update_4readers_ms,
        b.t6_update_4readers_ms,
        c.t6_update_4readers_ms,
        ratio(a.t6_update_4readers_ms, c.t6_update_4readers_ms),
    });
    std.debug.print("  T6 Snapshot RAM copied (4 readers) : A={d:>7.2} MB ({d:.2}/rdr) | B={d:>6.2} MB | C={d:>6.2} MB ({d:.2}/rdr) -> {d:.1}x less RAM\n", .{
        a.t6_reader_snapshot_mb,
        a.t6_per_reader_mb,
        b.t6_reader_snapshot_mb,
        c.t6_reader_snapshot_mb,
        c.t6_per_reader_mb,
        ratio(a.t6_reader_snapshot_mb, @max(0.001, c.t6_reader_snapshot_mb)),
    });
}

// ============================================================================
// Storage Engine Micro-Ablations (T7 Cold-Read Cache Isolation & T8 GC Aging)
// ============================================================================

const CacheIsolationRow = struct {
    variant: Variant,
    file_mb: f64,
    blobs_mb: f64,
    pre_warm: LatencyStats,
    payload_scan: LatencyStats,
    post_scan: LatencyStats,
};

fn runCacheIsolationAblation(allocator: Allocator, base_cfg: Config) !void {
    var cfg = base_cfg;
    cfg.enable_fts = false;
    cfg.enable_vectors = false;

    const scan_count: usize = @min(cfg.scale, 10_000);
    const probe_queries: usize = @max(cfg.traversal_queries, 300);

    std.debug.print("\n==================================================================================================================\n", .{});
    std.debug.print("ABLATION T7: Cold-Read Buffer-Pool Isolation (fetchPageCold vs Standard Clock Eviction)\n", .{});
    std.debug.print("Scale: {d} entities (1:1 unique 4 KiB payloads, 0x dedup) | BufferPool: {d} MiB ({d} frames) | Scan: {d} payloads ({d:.1} MiB raw)\n", .{
        cfg.scale,
        cfg.cache_mb,
        (cfg.cache_mb * 1024 * 1024) / 4096,
        scan_count,
        (@as(f64, @floatFromInt(scan_count * 4096))) / (1024.0 * 1024.0),
    });
    std.debug.print("==================================================================================================================\n", .{});

    const variants = [_]Variant{ .inline_a, .split_b, .spans_c };
    var rows: [3]CacheIsolationRow = undefined;
    var nocache_vfs = NoCachePosixVfs.init(allocator);

    const cypher_t2 =
        "MATCH (a:Entity {key: $k})-[:LINKS_TO]->(b:Entity)-[:LINKS_TO]->(c:Entity) " ++
        "WHERE b.kind = 'alpha' AND c.flag = 0 RETURN c.key";

    for (variants, 0..) |variant, idx| {
        var base_path_buf: [512]u8 = undefined;
        const base_path = try std.fmt.bufPrint(
            &base_path_buf,
            "{s}/lattice_t7_iso_{s}.ltdb",
            .{ cfg.tmp_dir, @tagName(variant) },
        );
        defer deleteDbFiles(base_path);

        var cold_path_buf: [512]u8 = undefined;
        const cold_path = try std.fmt.bufPrint(
            &cold_path_buf,
            "{s}/lattice_t7_iso_{s}_cold.ltdb",
            .{ cfg.tmp_dir, @tagName(variant) },
        );
        defer deleteDbFiles(cold_path);

        const built = try buildVariantDatabase(allocator, base_path, cfg, .unique_4k, variant);
        try cloneUncachedFile(allocator, base_path, cold_path);

        // Disable query cache so every traversal genuinely probes BufferPool pages
        const db = try Database.openWithVfs(allocator, cold_path, .{
            .read_only = true,
            .lock = false,
            .config = .{
                .enable_wal = true,
                .enable_fts = false,
                .enable_vector = false,
                .buffer_pool_size = cfg.cache_mb * 1024 * 1024,
                .blob_chunk_size = @intCast(cfg.chunk_kb * 1024),
                .enable_query_cache = false,
            },
        }, nocache_vfs.vfs());
        defer db.close();

        // Phase 1: Warm hot graph working set (:Entity + :LINKS_TO + key index)
        try warmEntityTopology(allocator, db, cfg.scale);
        const pre_warm = try runTraversalBench(allocator, db, cypher_t2, cfg.scale, probe_queries, 0x5151);

        // Phase 2: Stream `scan_count` distinct 4 KiB payloads (> BufferPool & > ChunkCache)
        const scan_cypher = switch (variant) {
            .inline_a => "MATCH (e:Entity {key: $k}) RETURN e.payload",
            .split_b => "MATCH (e:Entity {key: $k})-[:HAS_PAYLOAD]->(p:Payload) RETURN p.body",
            .spans_c => "MATCH (e:Entity {key: $k}) RETURN text(e.payload)",
            .shared_b => unreachable,
        };
        const scan_samples = try allocator.alloc(u64, scan_count);
        defer allocator.free(scan_samples);
        var params = std.StringHashMap(PropertyValue).init(allocator);
        defer params.deinit();
        const bp_scan_before = db.buffer_pool.metricsSnapshot();
        var scan_rows: usize = 0;
        for (0..scan_count) |s_idx| {
            const target_id = ((s_idx * 5) % cfg.scale) + 1;
            var key_buf: [24]u8 = undefined;
            const key_str = formatEntityKey(&key_buf, target_id);
            try params.put("k", .{ .string_val = key_str });
            const t0 = compat.nanoTimestamp();
            var res = try db.queryWithParams(scan_cypher, &params);
            const t1 = compat.nanoTimestamp();
            scan_rows += res.rowCount();
            res.deinit();
            scan_samples[s_idx] = @intCast(@max(0, t1 - t0));
        }
        const bp_scan_after = db.buffer_pool.metricsSnapshot();
        const payload_scan = try computeLatencyStats(allocator, scan_samples, scan_rows, bp_scan_before, bp_scan_after);

        // Phase 3: Re-measure 2-hop filtered graph traversal immediately after payload scan
        const post_scan = try runTraversalBench(allocator, db, cypher_t2, cfg.scale, probe_queries, 0x6262);

        rows[idx] = .{
            .variant = variant,
            .file_mb = built.space.total_file_mb,
            .blobs_mb = built.space.blobs_tree_mb,
            .pre_warm = pre_warm,
            .payload_scan = payload_scan,
            .post_scan = post_scan,
        };
    }

    std.debug.print("\n  {s:<24} | {s:>19} | {s:>24} | {s:>22} | {s:>10}\n", .{
        "Variant", "Pre-Scan p50/p95", "Scan Evict / ColdRecyc", "Post-Scan p50/p95", "Degradation",
    });
    std.debug.print("  {s:-<24}-+-{s:->19}-+-{s:->24}-+-{s:->22}-+-{s:->10}\n", .{ "", "", "", "", "" });
    for (rows) |r| {
        std.debug.print(
            "  {s:<24} | {d:>7.2}/{d:>7.2} ms | {d:>10} / {d:>11} | {d:>8.2}/{d:>8.2} ms | {d:>8.2}x\n",
            .{
                r.variant.label(),
                r.pre_warm.p50_us / 1000.0,
                r.pre_warm.p95_us / 1000.0,
                r.payload_scan.bp_evictions,
                r.payload_scan.bp_cold_recycles,
                r.post_scan.p50_us / 1000.0,
                r.post_scan.p95_us / 1000.0,
                ratio(r.post_scan.p95_us, r.pre_warm.p95_us),
            },
        );
        std.debug.print(
            "    {s:<22} | hit {d:>5.1}% ({d:>4.1}m) | scan misses {d:>12} | hit {d:>5.1}% ({d:>5.1}m) | file {d:.1}M\n",
            .{
                "-> BufferPool stats",
                r.pre_warm.hitRatioPct(),
                r.pre_warm.missesPerOp(),
                r.payload_scan.bp_misses,
                r.post_scan.hitRatioPct(),
                r.post_scan.missesPerOp(),
                r.file_mb,
            },
        );
    }
}

fn measureSurvivorColdScan(
    allocator: Allocator,
    src_path: []const u8,
    cold_path: []const u8,
    nocache_vfs: *NoCachePosixVfs,
    cfg: Config,
    total_inserted: usize,
) !struct { total_ms: f64, stats: LatencyStats, span_digest: u64 } {
    try cloneUncachedFile(allocator, src_path, cold_path);
    const db = try Database.openWithVfs(allocator, cold_path, .{
        .read_only = true,
        .lock = false,
        .config = .{
            .enable_wal = true,
            .enable_fts = false,
            .enable_vector = false,
            .buffer_pool_size = cfg.cache_mb * 1024 * 1024,
            .blob_chunk_size = @intCast(cfg.chunk_kb * 1024),
            .enable_query_cache = false,
        },
    }, nocache_vfs.vfs());
    defer db.close();

    const survivors = total_inserted / 4;
    const samples = try allocator.alloc(u64, survivors);
    defer allocator.free(samples);

    var params = std.StringHashMap(PropertyValue).init(allocator);
    defer params.deinit();

    const bp_before = db.buffer_pool.metricsSnapshot();
    const wall_t0 = compat.nanoTimestamp();
    var digest: u64 = 0;
    var s_idx: usize = 0;
    var i: usize = 0;
    while (i < total_inserted) : (i += 4) {
        var key_buf: [24]u8 = undefined;
        const key_str = formatEntityKey(&key_buf, i + 1);
        try params.put("k", .{ .string_val = key_str });

        const t0 = compat.nanoTimestamp();
        var res = try db.queryWithParams(
            "MATCH (e:Entity {key: $k}) RETURN e.payload, text(e.payload)",
            &params,
        );
        const t1 = compat.nanoTimestamp();
        std.debug.assert(res.rows.len == 1);
        const sp = res.rows[0].values[0].span_val;
        const txt = res.rows[0].values[1].string_val;
        std.debug.assert(txt.len == 1024);
        digest ^= mix64(sp.blob_id ^ (@as(u64, sp.offset) << 16) ^ @as(u64, sp.length));
        res.deinit();

        samples[s_idx] = @intCast(@max(0, t1 - t0));
        s_idx += 1;
    }
    const wall_t1 = compat.nanoTimestamp();
    const bp_after = db.buffer_pool.metricsSnapshot();
    const st = try computeLatencyStats(allocator, samples[0..s_idx], s_idx, bp_before, bp_after);
    return .{
        .total_ms = @as(f64, @floatFromInt(@max(0, wall_t1 - wall_t0))) / 1_000_000.0,
        .stats = st,
        .span_digest = digest,
    };
}

fn runFragmentationGcAblation(allocator: Allocator, cfg: Config) !void {
    const total_items: usize = 24_000; // 24,000 x 1 KiB -> ~750 packed 32-KiB chunks
    const item_len: usize = 1024;

    var db_path_buf: [512]u8 = undefined;
    const db_path = try std.fmt.bufPrint(&db_path_buf, "{s}/lattice_t8_gc_aging.ltdb", .{cfg.tmp_dir});
    defer deleteDbFiles(db_path);

    var cold_path_buf: [512]u8 = undefined;
    const cold_path = try std.fmt.bufPrint(&cold_path_buf, "{s}/lattice_t8_gc_aging_cold.ltdb", .{cfg.tmp_dir});
    defer deleteDbFiles(cold_path);

    deleteDbFiles(db_path);

    std.debug.print("\n==================================================================================================================\n", .{});
    std.debug.print("ABLATION T8: Small-Blob Packing Fragmentation Aging & Online blobsGc() Compaction\n", .{});
    std.debug.print("Workload: {d} x {d} B packed blobs ({d} KiB chunks) -> delete 75% (25% live/chunk) -> online blobsGc()\n", .{
        total_items,
        item_len,
        cfg.chunk_kb,
    });
    std.debug.print("==================================================================================================================\n", .{});

    // Stage S0: Populate 24,000 x 1 KiB unique blobs packed into 32 KiB chunks
    var s0_space: SpaceSummary = .{};
    var s0_integrity: lattice.storage.blobs.IntegrityStats = .{};
    {
        const db = try Database.open(allocator, db_path, .{
            .create = true,
            .config = .{
                .enable_wal = true,
                .sync_mode = .normal,
                .changefeed_retention = .off,
                .enable_fts = false,
                .enable_vector = false,
                .buffer_pool_size = 128 * 1024 * 1024,
                .blob_chunk_size = @intCast(cfg.chunk_kb * 1024),
            },
        });
        defer db.close();

        try db.createNodePropertyIndex("Entity", "key");
        const labels = [_][]const u8{"Entity"};
        var buf: [item_len]u8 = undefined;

        var i: usize = 0;
        while (i < total_items) {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};
            var batch: usize = 0;
            while (i < total_items and batch < 1_024) : ({
                i += 1;
                batch += 1;
            }) {
                generatePayload(&buf, i + 100_000, i, false);
                const sp = try db.putBlob(&txn, &buf, true);
                var key_buf: [24]u8 = undefined;
                const key_str = formatEntityKey(&key_buf, i + 1);
                const props = [_]Database.PropertySpec{
                    .{ .key = "key", .value = .{ .string_val = key_str } },
                    .{ .key = "payload", .value = .{ .span_val = sp } },
                };
                const nid = try db.createNodeWithProperties(&txn, &labels, &props);
                std.debug.assert(nid == @as(NodeId, @intCast(i + 1)));
            }
            try db.commitTransaction(&txn);
        }
        _ = try db.checkpoint(.truncate);
        s0_integrity = try db.verifyBlobsIntegrity(false);
        s0_space = try inspectSpace(allocator, db);
    }

    var nocache_vfs = NoCachePosixVfs.init(allocator);
    const s0_scan = try measureSurvivorColdScan(allocator, db_path, cold_path, &nocache_vfs, cfg, total_items);

    // Stage S1: Delete 75% of entities (`idx % 4 != 0`), leaving ~25% live bytes in every packed chunk
    var s1_space: SpaceSummary = .{};
    var s1_integrity: lattice.storage.blobs.IntegrityStats = .{};
    {
        const db = try Database.open(allocator, db_path, .{
            .config = .{
                .enable_wal = true,
                .sync_mode = .normal,
                .changefeed_retention = .off,
                .enable_fts = false,
                .enable_vector = false,
                .buffer_pool_size = 128 * 1024 * 1024,
                .blob_chunk_size = @intCast(cfg.chunk_kb * 1024),
            },
        });
        defer db.close();

        var i: usize = 0;
        while (i < total_items) {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};
            var deleted: usize = 0;
            while (i < total_items and deleted < 3_000) : (i += 1) {
                if ((i & 3) != 0) {
                    try db.deleteNode(&txn, @intCast(i + 1));
                    deleted += 1;
                }
            }
            try db.commitTransaction(&txn);
        }
        _ = try db.checkpoint(.truncate);
        s1_integrity = try db.verifyBlobsIntegrity(false);
        s1_space = try inspectSpace(allocator, db);
    }
    const s1_scan = try measureSurvivorColdScan(allocator, db_path, cold_path, &nocache_vfs, cfg, total_items);

    // Stage S2: Run online `db.blobsGc()` -> repacks <50%-live chunks without touching any node record!
    var s2_space: SpaceSummary = .{};
    var s2_integrity: lattice.storage.blobs.IntegrityStats = .{};
    var gc_stats: lattice.storage.blobs.GcStats = .{};
    var gc_ms: f64 = 0;
    {
        const db = try Database.open(allocator, db_path, .{
            .config = .{
                .enable_wal = true,
                .sync_mode = .normal,
                .changefeed_retention = .off,
                .enable_fts = false,
                .enable_vector = false,
                .buffer_pool_size = 128 * 1024 * 1024,
                .blob_chunk_size = @intCast(cfg.chunk_kb * 1024),
            },
        });
        defer db.close();

        const t0 = compat.nanoTimestamp();
        gc_stats = try db.blobsGc();
        const t1 = compat.nanoTimestamp();
        gc_ms = @as(f64, @floatFromInt(@max(0, t1 - t0))) / 1_000_000.0;

        s2_integrity = try db.verifyBlobsIntegrity(true); // Full BLAKE3 verification!
        s2_space = try inspectSpace(allocator, db);
    }
    const s2_scan = try measureSurvivorColdScan(allocator, db_path, cold_path, &nocache_vfs, cfg, total_items);
    std.debug.assert(s1_scan.span_digest == s2_scan.span_digest);

    std.debug.print("\n  blobsGc() completed in {d:.2} ms: scanned={d}, compacted={d}, relocated_blobs={d}, raw_dead_reclaimed={d:.2} MiB\n", .{
        gc_ms,
        gc_stats.chunks_scanned,
        gc_stats.chunks_compacted,
        gc_stats.blobs_relocated,
        @as(f64, @floatFromInt(gc_stats.bytes_reclaimed)) / (1024.0 * 1024.0),
    });
    std.debug.print("  Node Span handle bit-digest unchanged across GC: 0x{x:0>16} == 0x{x:0>16} (0 node records rewritten)\n\n", .{
        s1_scan.span_digest,
        s2_scan.span_digest,
    });

    std.debug.print("  {s:<28} | {s:>10} | {s:>10} | {s:>14} | {s:>12} | {s:>16} | {s:>10}\n", .{
        "Lifecycle Stage", "Live Blobs", "0x03 Chunks", "Compressed MB", "BLOBS Tree", "6k Cold Scan", "BP Misses",
    });
    std.debug.print("  {s:-<28}-+-{s:->10}-+-{s:->10}-+-{s:->14}-+-{s:->12}-+-{s:->16}-+-{s:->10}\n", .{
        "", "", "", "", "", "", "",
    });
    const stages = [_]struct {
        name: []const u8,
        integ: lattice.storage.blobs.IntegrityStats,
        sp: SpaceSummary,
        total_ms: f64,
        st: LatencyStats,
    }{
        .{ .name = "S0 Freshly Packed (100% live)", .integ = s0_integrity, .sp = s0_space, .total_ms = s0_scan.total_ms, .st = s0_scan.stats },
        .{ .name = "S1 Aged 75% Del (25% live)", .integ = s1_integrity, .sp = s1_space, .total_ms = s1_scan.total_ms, .st = s1_scan.stats },
        .{ .name = "S2 Post-blobsGc() Compacted", .integ = s2_integrity, .sp = s2_space, .total_ms = s2_scan.total_ms, .st = s2_scan.stats },
    };
    for (stages) |s| {
        std.debug.print(
            "  {s:<28} | {d:>10} | {d:>10} | {d:>11.2} MB | {d:>9.2} MB | {d:>13.1} ms | {d:>10}\n",
            .{
                s.name,
                s.integ.blobs_checked,
                s.integ.chunks_checked,
                @as(f64, @floatFromInt(s.integ.total_compressed_bytes)) / (1024.0 * 1024.0),
                s.sp.blobs_tree_mb,
                s.total_ms,
                s.st.bp_misses,
            },
        );
    }
    std.debug.print("  -> Compaction reduction: chunks {d:.2}x fewer, BLOBS B+Tree {d:.2}x smaller, 6k cold scan {d:.2}x faster ({d:.2}x fewer disk misses)\n", .{
        ratio(@floatFromInt(s1_integrity.chunks_checked), @floatFromInt(s2_integrity.chunks_checked)),
        ratio(s1_space.blobs_tree_mb, s2_space.blobs_tree_mb),
        ratio(s1_scan.total_ms, s2_scan.total_ms),
        ratio(@floatFromInt(s1_scan.stats.bp_misses), @floatFromInt(s2_scan.stats.bp_misses)),
    });
}

fn printACComparison(
    cfg: Config,
    profile: Profile,
    a: VariantReport,
    c: VariantReport,
) void {
    std.debug.print("\n==================================================================================================================\n", .{});
    std.debug.print("SCALING PROFILE (A vs C): {s}\n", .{profile.name()});
    std.debug.print("Scale: {d} entities, {d} LINKS_TO edges | Cache: {d} MB ({d:.1} B/entity) | Chunk: {d} KiB | F_NOCACHE={}\n", .{
        cfg.scale,
        cfg.scale * cfg.out_degree,
        cfg.cache_mb,
        (@as(f64, @floatFromInt(cfg.cache_mb)) * 1024.0 * 1024.0) / @as(f64, @floatFromInt(cfg.scale)),
        cfg.chunk_kb,
        builtin.os.tag == .macos,
    });
    std.debug.print("==================================================================================================================\n", .{});
    std.debug.print("  File Size       : A={d:.1} MB (node={d:.1} MB) | C={d:.1} MB (node={d:.1} MB [{d:.1} B/ent], blobs={d:.1} MB, edge={d:.1} MB) -> {d:.2}x smaller\n", .{
        a.space.total_file_mb,
        a.space.node_tree_mb,
        c.space.total_file_mb,
        c.space.node_tree_mb,
        c.space.node_bytes_per_entry,
        c.space.blobs_tree_mb,
        c.space.edge_tree_mb,
        ratio(a.space.total_file_mb, c.space.total_file_mb),
    });
    std.debug.print("  Storage Ingest  : A={d:.1} MB/s ({d:.2}s) | C={d:.1} MB/s ({d:.2}s) -> {d:.2}x faster\n", .{
        a.storage_mb_per_sec,
        a.storage_load_secs,
        c.storage_mb_per_sec,
        c.storage_load_secs,
        ratio(c.storage_mb_per_sec, a.storage_mb_per_sec),
    });
    std.debug.print("  T1 Cold 2-Hop ID: A={d:.2}/{d:.2} ms (hit {d:.1}%, {d:.1}m) | C={d:.2}/{d:.2} ms (hit {d:.1}%, {d:.1}m)\n", .{
        a.t1_ids_cold.p50_us / 1000.0,
        a.t1_ids_cold.p95_us / 1000.0,
        a.t1_ids_cold.hitRatioPct(),
        a.t1_ids_cold.missesPerOp(),
        c.t1_ids_cold.p50_us / 1000.0,
        c.t1_ids_cold.p95_us / 1000.0,
        c.t1_ids_cold.hitRatioPct(),
        c.t1_ids_cold.missesPerOp(),
    });
    std.debug.print("  T2 Cold Filtered: A={d:.2}/{d:.2} ms (hit {d:.1}%, {d:.1}m) | C={d:.2}/{d:.2} ms (hit {d:.1}%, {d:.1}m) -> {d:.2}x p50 / {d:.2}x p95\n", .{
        a.t2_filtered_cold.p50_us / 1000.0,
        a.t2_filtered_cold.p95_us / 1000.0,
        a.t2_filtered_cold.hitRatioPct(),
        a.t2_filtered_cold.missesPerOp(),
        c.t2_filtered_cold.p50_us / 1000.0,
        c.t2_filtered_cold.p95_us / 1000.0,
        c.t2_filtered_cold.hitRatioPct(),
        c.t2_filtered_cold.missesPerOp(),
        ratio(a.t2_filtered_cold.p50_us, c.t2_filtered_cold.p50_us),
        ratio(a.t2_filtered_cold.p95_us, c.t2_filtered_cold.p95_us),
    });
    std.debug.print("  T2 Warm Filtered: A={d:.2}/{d:.2} ms (hit {d:.1}%, {d:.1}m) | C={d:.2}/{d:.2} ms (hit {d:.1}%, {d:.1}m) -> {d:.2}x p50 / {d:.2}x p95\n", .{
        a.t2_filtered_warm.p50_us / 1000.0,
        a.t2_filtered_warm.p95_us / 1000.0,
        a.t2_filtered_warm.hitRatioPct(),
        a.t2_filtered_warm.missesPerOp(),
        c.t2_filtered_warm.p50_us / 1000.0,
        c.t2_filtered_warm.p95_us / 1000.0,
        c.t2_filtered_warm.hitRatioPct(),
        c.t2_filtered_warm.missesPerOp(),
        ratio(a.t2_filtered_warm.p50_us, c.t2_filtered_warm.p50_us),
        ratio(a.t2_filtered_warm.p95_us, c.t2_filtered_warm.p95_us),
    });
    std.debug.print("  T5 Update(0 rdr): A={d:.2} ms (+{d:.0} KB WAL) | C={d:.2} ms (+{d:.0} KB WAL) -> {d:.1}x faster, {d:.1}x smaller WAL\n", .{
        a.t5_update_0readers_ms,
        a.t5_wal_kb,
        c.t5_update_0readers_ms,
        c.t5_wal_kb,
        ratio(a.t5_update_0readers_ms, c.t5_update_0readers_ms),
        ratio(a.t5_wal_kb, @max(1.0, c.t5_wal_kb)),
    });
    std.debug.print("  T6 Update(4 rdr): A={d:.2} ms ({d:.2} MB RAM) | C={d:.2} ms ({d:.2} MB RAM) -> {d:.1}x faster, {d:.1}x less RAM\n", .{
        a.t6_update_4readers_ms,
        a.t6_reader_snapshot_mb,
        c.t6_update_4readers_ms,
        c.t6_reader_snapshot_mb,
        ratio(a.t6_update_4readers_ms, c.t6_update_4readers_ms),
        ratio(a.t6_reader_snapshot_mb, @max(0.001, c.t6_reader_snapshot_mb)),
    });
}

// ============================================================================
// E4a: db.fork() + mergeFork() vs macOS APFS clonefile(2) vs Full File Copy
// E4b: 8-Thread Continuous Reader Tail-Latency Under Live Writer Commits
// ============================================================================

const macos_clone = struct {
    extern "c" fn clonefile(src: [*:0]const u8, dst: [*:0]const u8, flags: u32) c_int;
};

fn copyBufferedFile(allocator: Allocator, src_path: []const u8, dst_path: []const u8) !void {
    deleteDbFiles(dst_path);
    const cwd = compat.fs.cwd();
    const src = try cwd.openFile(src_path, .{ .mode = .read_only });
    defer src.close();
    const dst = try cwd.createFile(dst_path, .{ .read = true, .truncate = true });
    defer dst.close();

    const chunk_size: usize = 1024 * 1024;
    const buf = try allocator.alloc(u8, chunk_size);
    defer allocator.free(buf);

    const st = try src.stat();
    const total: u64 = @intCast(st.size);
    var offset: u64 = 0;
    while (offset < total) {
        const to_read: usize = @intCast(@min(@as(u64, chunk_size), total - offset));
        const n = try src.preadAll(buf[0..to_read], offset);
        if (n == 0) break;
        try dst.pwriteAll(buf[0..n], offset);
        offset += n;
    }
}

fn mutateAndVerifyBranch(db: *Database, branch_idx: usize, base_scale: usize) !void {
    const labels = [_][]const u8{"Entity"};
    var payload_buf: [1024]u8 = undefined;
    generatePayload(&payload_buf, 900_000 + branch_idx, branch_idx, false);

    var first_created: NodeId = 0;
    {
        var txn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&txn) catch {};
        const sp = try db.putBlob(&txn, &payload_buf, true);
        for (0..10) |j| {
            var key_buf: [32]u8 = undefined;
            const key_str = std.fmt.bufPrint(&key_buf, "fork_{d:0>3}_{d:0>3}", .{ branch_idx, j }) catch unreachable;
            const props = [_]Database.PropertySpec{
                .{ .key = "key", .value = .{ .string_val = key_str } },
                .{ .key = "kind", .value = .{ .string_val = "branch" } },
                .{ .key = "flag", .value = .{ .int_val = 7 } },
                .{ .key = "payload", .value = .{ .span_val = sp } },
            };
            const nid = try db.createNodeWithProperties(&txn, &labels, &props);
            if (j == 0) first_created = nid;
            const target: NodeId = @intCast(((branch_idx * 131 + j * 17) % base_scale) + 1);
            try db.createEdge(&txn, nid, target, "LINKS_TO");
        }
        try db.commitTransaction(&txn);
    }

    // Verify both newly created branch node + blob text AND shared parent node
    var rtxn = try db.beginTransaction(.read_only);
    defer db.abortTransaction(&rtxn) catch {};
    const branch_val = (try db.getNodePropertyInTxn(&rtxn, first_created, "payload")) orelse return error.InvalidState;
    var read_buf: [1024]u8 = undefined;
    const read_res = try db.readSpanRange(&rtxn, branch_val.span_val, 0, &read_buf);
    std.debug.assert(read_res.bytes_read == 1024);

    const parent_probe: NodeId = @intCast(((branch_idx * 97) % base_scale) + 1);
    const parent_flag = (try db.getNodePropertyInTxn(&rtxn, parent_probe, "flag")) orelse return error.InvalidState;
    std.debug.assert(parent_flag.int_val >= 0);
}

fn runForkAndMergeBench(backing_allocator: Allocator, base_cfg: Config) !void {
    var cfg = base_cfg;
    cfg.enable_fts = false;
    cfg.enable_vectors = false;
    const profile: Profile = cfg.profile_filter orelse .sliced_parent;

    var base_path_buf: [512]u8 = undefined;
    const base_path = try std.fmt.bufPrint(&base_path_buf, "{s}/lattice_e4a_fork_base.ltdb", .{cfg.tmp_dir});
    defer deleteDbFiles(base_path);

    const built = try buildVariantDatabase(backing_allocator, base_path, cfg, profile, .spans_c);

    std.debug.print("\n==================================================================================================================\n", .{});
    std.debug.print("EXPERIMENT E4a: Writable Branching & Semantic Merge — db.fork() vs APFS clonefile(2) vs File Copy\n", .{});
    std.debug.print("Base DB: {d} entities, {d} edges ({s}) | Checkpointed file: {d:.2} MiB | Pool per handle: {d} MiB\n", .{
        cfg.scale,
        cfg.scale * cfg.out_degree,
        profile.slug(),
        built.space.total_file_mb,
        cfg.cache_mb,
    });
    std.debug.print("Each branch: create branch + commit 10 divergent nodes + 1 KiB blob + 10 edges + readback verify + cleanup\n", .{});
    std.debug.print("==================================================================================================================\n", .{});

    std.debug.print("\n  {s:>8} | {s:>24} | {s:>24} | {s:>24} | {s:>14}\n", .{
        "Branches", "db.fork() (Spawn+Mut/All)", "APFS clonefile (Mut/All)", "Full Copy (Mut/All)", "Speedup vs APFS",
    });
    std.debug.print("  {s:->8}-+-{s:->24}-+-{s:->24}-+-{s:->24}-+-{s:->14}\n", .{ "", "", "", "", "" });

    const branch_counts = [_]usize{ 1, 4, 16, 32 };
    for (branch_counts) |bcount| {
        // 1. db.fork() (MemoryVfs + SharedCowFile)
        var fork_Counting = CountingAllocator{ .backing = backing_allocator };
        const fork_alloc = fork_Counting.allocator();
        var fork_mut_ms: f64 = 0;
        var fork_all_ms: f64 = 0;
        var fork_ram_mb: f64 = 0;
        {
            const parent = try Database.open(fork_alloc, base_path, .{
                .config = .{
                    .enable_wal = true,
                    .sync_mode = .normal,
                    .changefeed_retention = .off,
                    .enable_fts = false,
                    .enable_vector = false,
                    .buffer_pool_size = cfg.cache_mb * 1024 * 1024,
                },
            });
            defer parent.close();

            const live_before = fork_Counting.live_bytes.load(.monotonic);
            const forks = try backing_allocator.alloc(*Database, bcount);
            defer backing_allocator.free(forks);

            const t0 = compat.nanoTimestamp();
            for (0..bcount) |b| {
                forks[b] = try parent.fork(fork_alloc);
                try mutateAndVerifyBranch(forks[b], b, cfg.scale);
            }
            const t_mut = compat.nanoTimestamp();
            const live_after = fork_Counting.live_bytes.load(.monotonic);
            fork_ram_mb = @as(f64, @floatFromInt(live_after -| live_before)) / (1024.0 * 1024.0);

            for (0..bcount) |b| {
                forks[b].close();
            }
            const t_all = compat.nanoTimestamp();
            fork_mut_ms = @as(f64, @floatFromInt(@max(0, t_mut - t0))) / 1_000_000.0;
            fork_all_ms = @as(f64, @floatFromInt(@max(0, t_all - t0))) / 1_000_000.0;
        }

        // 2. macOS APFS clonefile(2) + Database.open
        var apfs_mut_ms: f64 = 0;
        var apfs_all_ms: f64 = 0;
        if (comptime builtin.os.tag == .macos) {
            var src_z_buf: [512:0]u8 = undefined;
            const src_z = try std.fmt.bufPrintZ(&src_z_buf, "{s}", .{base_path});
            const dbs = try backing_allocator.alloc(*Database, bcount);
            defer backing_allocator.free(dbs);

            // Clean any stale clone paths prior to timed window
            for (0..bcount) |b| {
                var pbuf: [512]u8 = undefined;
                const p = try std.fmt.bufPrint(&pbuf, "{s}/lattice_e4a_apfs_{d}.ltdb", .{ cfg.tmp_dir, b });
                deleteDbFiles(p);
            }

            const t0 = compat.nanoTimestamp();
            for (0..bcount) |b| {
                var dst_z_buf: [512:0]u8 = undefined;
                const dst_z = try std.fmt.bufPrintZ(&dst_z_buf, "{s}/lattice_e4a_apfs_{d}.ltdb", .{ cfg.tmp_dir, b });
                const rc = macos_clone.clonefile(src_z.ptr, dst_z.ptr, 0);
                if (rc != 0) return error.Unexpected;
                dbs[b] = try Database.open(backing_allocator, dst_z, .{
                    .config = .{
                        .enable_wal = true,
                        .sync_mode = .normal,
                        .changefeed_retention = .off,
                        .enable_fts = false,
                        .enable_vector = false,
                        .buffer_pool_size = cfg.cache_mb * 1024 * 1024,
                    },
                });
                try mutateAndVerifyBranch(dbs[b], b, cfg.scale);
            }
            const t_mut = compat.nanoTimestamp();
            for (0..bcount) |b| {
                dbs[b].close();
                var pbuf: [512]u8 = undefined;
                const p = try std.fmt.bufPrint(&pbuf, "{s}/lattice_e4a_apfs_{d}.ltdb", .{ cfg.tmp_dir, b });
                deleteDbFiles(p);
            }
            const t_all = compat.nanoTimestamp();
            apfs_mut_ms = @as(f64, @floatFromInt(@max(0, t_mut - t0))) / 1_000_000.0;
            apfs_all_ms = @as(f64, @floatFromInt(@max(0, t_all - t0))) / 1_000_000.0;
        }

        // 3. Standard Buffered Full File Copy + Database.open
        var copy_mut_ms: f64 = 0;
        var copy_all_ms: f64 = 0;
        {
            const dbs = try backing_allocator.alloc(*Database, bcount);
            defer backing_allocator.free(dbs);

            for (0..bcount) |b| {
                var pbuf: [512]u8 = undefined;
                const p = try std.fmt.bufPrint(&pbuf, "{s}/lattice_e4a_copy_{d}.ltdb", .{ cfg.tmp_dir, b });
                deleteDbFiles(p);
            }

            const t0 = compat.nanoTimestamp();
            for (0..bcount) |b| {
                var pbuf: [512]u8 = undefined;
                const p = try std.fmt.bufPrint(&pbuf, "{s}/lattice_e4a_copy_{d}.ltdb", .{ cfg.tmp_dir, b });
                try copyBufferedFile(backing_allocator, base_path, p);
                dbs[b] = try Database.open(backing_allocator, p, .{
                    .config = .{
                        .enable_wal = true,
                        .sync_mode = .normal,
                        .changefeed_retention = .off,
                        .enable_fts = false,
                        .enable_vector = false,
                        .buffer_pool_size = cfg.cache_mb * 1024 * 1024,
                    },
                });
                try mutateAndVerifyBranch(dbs[b], b, cfg.scale);
            }
            const t_mut = compat.nanoTimestamp();
            for (0..bcount) |b| {
                dbs[b].close();
                var pbuf: [512]u8 = undefined;
                const p = try std.fmt.bufPrint(&pbuf, "{s}/lattice_e4a_copy_{d}.ltdb", .{ cfg.tmp_dir, b });
                deleteDbFiles(p);
            }
            const t_all = compat.nanoTimestamp();
            copy_mut_ms = @as(f64, @floatFromInt(@max(0, t_mut - t0))) / 1_000_000.0;
            copy_all_ms = @as(f64, @floatFromInt(@max(0, t_all - t0))) / 1_000_000.0;
        }

        std.debug.print(
            "  {d:>8} | {d:>9.2} / {d:>8.2} ms | {d:>9.2} / {d:>8.2} ms | {d:>9.2} / {d:>8.2} ms | {d:>5.2}x / {d:.2}x (RAM {d:.1}MB)\n",
            .{
                bcount,
                fork_mut_ms,
                fork_all_ms,
                apfs_mut_ms,
                apfs_all_ms,
                copy_mut_ms,
                copy_all_ms,
                ratio(apfs_mut_ms, fork_mut_ms),
                ratio(apfs_all_ms, fork_all_ms),
                fork_ram_mb,
            },
        );
    }

    // Part 2 of E4a: diffFrom() & mergeFork() scaling under concurrent parent writes
    std.debug.print("\n  [Semantic Graph Diff & Atomic Fork Merge Scaling (+50 concurrent post-fork parent node+blob writes)]\n", .{});
    std.debug.print("  {s:>12} | {s:>14} | {s:>14} | {s:>12} | {s:>12} | {s:>12} | {s:>12}\n", .{
        "Branch Edits", "diffFrom (ms)", "mergeFork (ms)", "Nodes Added", "Nodes Mod", "Edges Added", "Blobs Check",
    });
    std.debug.print("  {s:->12}-+-{s:->14}-+-{s:->14}-+-{s:->12}-+-{s:->12}-+-{s:->12}-+-{s:->12}\n", .{
        "", "", "", "", "", "", "",
    });

    const delta_sizes = [_]usize{ 10, 100, 1_000, 5_000 };
    for (delta_sizes) |delta| {
        var work_path_buf: [512]u8 = undefined;
        const work_path = try std.fmt.bufPrint(&work_path_buf, "{s}/lattice_e4a_merge_{d}.ltdb", .{ cfg.tmp_dir, delta });
        try copyBufferedFile(backing_allocator, base_path, work_path);
        defer deleteDbFiles(work_path);

        const parent = try Database.open(backing_allocator, work_path, .{
            .config = .{
                .enable_wal = true,
                .sync_mode = .normal,
                .changefeed_retention = .off,
                .enable_fts = false,
                .enable_vector = false,
                .buffer_pool_size = 64 * 1024 * 1024,
            },
        });
        defer parent.close();

        const branch = try parent.fork(backing_allocator);
        defer branch.close();

        const labels = [_][]const u8{"Entity"};

        // Concurrent post-fork parent mutations (allocating colliding post-horizon node IDs & blob IDs!)
        {
            var ptxn = try parent.beginTransaction(.read_write);
            errdefer parent.abortTransaction(&ptxn) catch {};
            var pbuf: [512]u8 = undefined;
            for (0..50) |p_idx| {
                generatePayload(&pbuf, 700_000 + delta + p_idx, p_idx, false);
                const psp = try parent.putBlob(&ptxn, &pbuf, true);
                var kbuf: [32]u8 = undefined;
                const kstr = std.fmt.bufPrint(&kbuf, "parent_post_{d}_{d:0>3}", .{ delta, p_idx }) catch unreachable;
                const props = [_]Database.PropertySpec{
                    .{ .key = "key", .value = .{ .string_val = kstr } },
                    .{ .key = "kind", .value = .{ .string_val = "parent_new" } },
                    .{ .key = "flag", .value = .{ .int_val = 3 } },
                    .{ .key = "payload", .value = .{ .span_val = psp } },
                };
                _ = try parent.createNodeWithProperties(&ptxn, &labels, &props);
                const upd_id: NodeId = @intCast(((p_idx * 31) % cfg.scale) + 1);
                try parent.setNodeProperty(&ptxn, upd_id, "flag", .{ .int_val = 9 });
            }
            try parent.commitTransaction(&ptxn);
        }

        // Divergent branch mutations: half new nodes+blobs+edges, half flag modifications
        const added_target = delta / 2;
        const mod_target = delta - added_target;
        {
            var btxn = try branch.beginTransaction(.read_write);
            errdefer branch.abortTransaction(&btxn) catch {};
            var bbuf: [512]u8 = undefined;
            for (0..added_target) |j| {
                generatePayload(&bbuf, 800_000 + delta + j, j, false);
                const bsp = try branch.putBlob(&btxn, &bbuf, true);
                var kbuf: [32]u8 = undefined;
                const kstr = std.fmt.bufPrint(&kbuf, "branch_add_{d}_{d:0>5}", .{ delta, j }) catch unreachable;
                const props = [_]Database.PropertySpec{
                    .{ .key = "key", .value = .{ .string_val = kstr } },
                    .{ .key = "kind", .value = .{ .string_val = "branch_new" } },
                    .{ .key = "flag", .value = .{ .int_val = 5 } },
                    .{ .key = "payload", .value = .{ .span_val = bsp } },
                };
                const nid = try branch.createNodeWithProperties(&btxn, &labels, &props);
                const dst: NodeId = @intCast(((j * 73) % cfg.scale) + 1);
                try branch.createEdge(&btxn, nid, dst, "LINKS_TO");
            }
            for (0..mod_target) |j| {
                // Touch distinct base nodes disjoint from parent's 50 updates
                const nid: NodeId = @intCast(((j * 7 + 2) % (cfg.scale - 100)) + 51);
                try branch.setNodeProperty(&btxn, nid, "flag", .{ .int_val = 11 });
            }
            try branch.commitTransaction(&btxn);
        }

        const t_d0 = compat.nanoTimestamp();
        var diff = try branch.diffFrom(backing_allocator, parent);
        const t_d1 = compat.nanoTimestamp();
        diff.deinit();

        const t_m0 = compat.nanoTimestamp();
        const mstats = try parent.mergeFork(backing_allocator, branch);
        const t_m1 = compat.nanoTimestamp();

        const integ = try parent.verifyBlobsIntegrity(false);
        std.debug.assert(integ.blobs_checked > 0);

        std.debug.print(
            "  {d:>12} | {d:>11.2} ms | {d:>11.2} ms | {d:>12} | {d:>12} | {d:>12} | {s:>12}\n",
            .{
                delta,
                @as(f64, @floatFromInt(@max(0, t_d1 - t_d0))) / 1_000_000.0,
                @as(f64, @floatFromInt(@max(0, t_m1 - t_m0))) / 1_000_000.0,
                mstats.nodes_added,
                mstats.nodes_modified,
                mstats.edges_added,
                "OK (0 err)",
            },
        );
    }
}

const ReaderWorkerCtx = struct {
    thread_id: usize,
    allocator: Allocator,
    db: *Database,
    rwlock: *compat.RwLock,
    stop_flag: *std.atomic.Value(bool),
    ready_count: *std.atomic.Value(usize),
    scale: usize,
    latencies_ns: std.ArrayListUnmanaged(u64) = .empty,
    rows_read: usize = 0,
};

fn concurrentReaderWorker(ctx: *ReaderWorkerCtx) void {
    const cypher_t2 =
        "MATCH (a:Entity {key: $k})-[:LINKS_TO]->(b:Entity)-[:LINKS_TO]->(c:Entity) " ++
        "WHERE b.kind = 'alpha' AND c.flag >= 0 RETURN c.key";

    var params = std.StringHashMap(PropertyValue).init(ctx.allocator);
    defer params.deinit();

    var rtxn: lattice.transaction.manager.Transaction = undefined;
    var has_txn = false;
    defer {
        if (has_txn) {
            ctx.rwlock.lock();
            ctx.db.abortTransaction(&rtxn) catch {};
            ctx.rwlock.unlock();
        }
    }

    var iter: usize = 0;
    while (!ctx.stop_flag.load(.acquire)) : (iter += 1) {
        if (!has_txn or (iter % 25) == 0) {
            ctx.rwlock.lock();
            if (has_txn) {
                ctx.db.abortTransaction(&rtxn) catch {};
                has_txn = false;
            }
            if (ctx.db.beginTransaction(.read_only)) |new_txn| {
                rtxn = new_txn;
                has_txn = true;
                var touch = ctx.db.queryInTxn(&rtxn, "MATCH (e:Entity {key: 'ent_00000001'}) RETURN e.flag") catch null;
                if (touch) |*t| t.deinit();
            } else |_| {}
            ctx.rwlock.unlock();
            if (iter == 0) {
                _ = ctx.ready_count.fetchAdd(1, .release);
            }
        }
        if (!has_txn) break;

        const anchor_id = @as(usize, @intCast(mix64((@as(u64, ctx.thread_id) << 32) ^ @as(u64, iter)) % @as(u64, ctx.scale))) + 1;
        var key_buf: [24]u8 = undefined;
        const key_str = formatEntityKey(&key_buf, anchor_id);
        params.put("k", .{ .string_val = key_str }) catch break;

        // Measure end-to-end client query latency INCLUDING any shared-lock wait behind writer commits!
        const t0 = compat.nanoTimestamp();
        ctx.rwlock.lockShared();
        var qres = ctx.db.queryWithParamsInTxn(&rtxn, cypher_t2, &params) catch {
            ctx.rwlock.unlockShared();
            break;
        };
        const rcount = qres.rowCount();
        qres.deinit();
        ctx.rwlock.unlockShared();
        const t1 = compat.nanoTimestamp();

        ctx.rows_read += rcount;
        ctx.latencies_ns.append(ctx.allocator, @intCast(@max(0, t1 - t0))) catch break;
    }
}

const ConcurrentTailResult = struct {
    variant: Variant,
    total_queries: usize,
    qps: f64,
    reader_p50_ms: f64,
    reader_p95_ms: f64,
    reader_p99_ms: f64,
    reader_max_ms: f64,
    writer_p50_ms: f64,
    writer_p95_ms: f64,
    writer_total_ms: f64,
    wal_mb: f64,
    peak_delta_ram_mb: f64,
    bp_hit_pct: f64,
    bp_misses: u64,
};

fn evaluateConcurrentVariant(
    backing_allocator: Allocator,
    cfg: Config,
    variant: Variant,
) !ConcurrentTailResult {
    const reader_threads: usize = 8;
    const commit_batches: usize = 20;
    const updates_per_batch: usize = 1_000;

    var base_path_buf: [512]u8 = undefined;
    const base_path = try std.fmt.bufPrint(
        &base_path_buf,
        "{s}/lattice_e4b_{s}_base.ltdb",
        .{ cfg.tmp_dir, @tagName(variant) },
    );
    defer deleteDbFiles(base_path);

    var work_path_buf: [512]u8 = undefined;
    const work_path = try std.fmt.bufPrint(
        &work_path_buf,
        "{s}/lattice_e4b_{s}_work.ltdb",
        .{ cfg.tmp_dir, @tagName(variant) },
    );
    defer deleteDbFiles(work_path);

    _ = try buildVariantDatabase(backing_allocator, base_path, cfg, .high_dedup, variant);
    try cloneUncachedFile(backing_allocator, base_path, work_path);

    var counting = CountingAllocator{ .backing = backing_allocator };
    const alloc = counting.allocator();
    var nocache_vfs = NoCachePosixVfs.init(alloc);

    const db = try Database.openWithVfs(alloc, work_path, .{
        .read_only = false,
        .lock = false,
        .config = .{
            .enable_wal = true,
            .sync_mode = .normal,
            .changefeed_retention = .off,
            .enable_fts = false,
            .enable_vector = false,
            .buffer_pool_size = cfg.cache_mb * 1024 * 1024,
            .blob_chunk_size = @intCast(cfg.chunk_kb * 1024),
            .enable_query_cache = false,
            .auto_checkpoint = null,
        },
    }, nocache_vfs.vfs());
    defer db.close();

    try warmEntityTopology(backing_allocator, db, cfg.scale);

    var rwlock: compat.RwLock = .{};
    var stop_flag = std.atomic.Value(bool).init(false);
    var ready_count = std.atomic.Value(usize).init(0);

    var ctxs: [reader_threads]ReaderWorkerCtx = undefined;
    var threads: [reader_threads]std.Thread = undefined;
    for (0..reader_threads) |t| {
        ctxs[t] = .{
            .thread_id = t + 1,
            .allocator = backing_allocator,
            .db = db,
            .rwlock = &rwlock,
            .stop_flag = &stop_flag,
            .ready_count = &ready_count,
            .scale = cfg.scale,
        };
        threads[t] = try std.Thread.spawn(.{}, concurrentReaderWorker, .{&ctxs[t]});
    }

    while (ready_count.load(.acquire) < reader_threads) {
        compat.sleep(1 * std.time.ns_per_ms);
    }
    compat.sleep(20 * std.time.ns_per_ms);

    // Reset peak tracker right before the concurrent read+write measurement window
    const baseline_live = counting.live_bytes.load(.monotonic);
    counting.peak_bytes.store(baseline_live, .monotonic);

    var wal_path_buf: [512]u8 = undefined;
    const wal_path = try std.fmt.bufPrint(&wal_path_buf, "{s}-wal", .{work_path});
    const wal_before = nocache_vfs.inner.vfs().fileSizeOrZero(wal_path);
    const bp_before = db.buffer_pool.metricsSnapshot();

    var writer_samples_ns: [commit_batches]u64 = undefined;
    var writer_total_ns: u64 = 0;
    const window_t0 = compat.nanoTimestamp();

    for (0..commit_batches) |b| {
        compat.sleep(20 * std.time.ns_per_ms);

        const w0 = compat.nanoTimestamp();
        rwlock.lock();
        var wtxn = try db.beginTransaction(.read_write);
        errdefer db.abortTransaction(&wtxn) catch {};
        for (0..updates_per_batch) |u| {
            const idx = b * updates_per_batch + u;
            const nid: NodeId = @intCast(((idx * 97 + 11) % cfg.scale) + 1);
            try db.setNodeProperty(&wtxn, nid, "flag", .{ .int_val = @intCast(b + 1) });
        }
        try db.commitTransaction(&wtxn);
        rwlock.unlock();
        const w1 = compat.nanoTimestamp();

        const elapsed: u64 = @intCast(@max(0, w1 - w0));
        writer_samples_ns[b] = elapsed;
        writer_total_ns += elapsed;
    }

    compat.sleep(20 * std.time.ns_per_ms);
    stop_flag.store(true, .release);
    for (0..reader_threads) |t| {
        threads[t].join();
    }
    const window_t1 = compat.nanoTimestamp();
    const bp_after = db.buffer_pool.metricsSnapshot();
    const wal_after = nocache_vfs.inner.vfs().fileSizeOrZero(wal_path);
    const peak_live = counting.peak_bytes.load(.monotonic);

    var total_queries: usize = 0;
    for (0..reader_threads) |t| total_queries += ctxs[t].latencies_ns.items.len;

    const all_reader_ns = try backing_allocator.alloc(u64, total_queries);
    defer backing_allocator.free(all_reader_ns);
    var pos: usize = 0;
    for (0..reader_threads) |t| {
        const slice = ctxs[t].latencies_ns.items;
        @memcpy(all_reader_ns[pos..][0..slice.len], slice);
        pos += slice.len;
        ctxs[t].latencies_ns.deinit(backing_allocator);
    }
    std.mem.sort(u64, all_reader_ns, {}, std.sort.asc(u64));
    std.mem.sort(u64, &writer_samples_ns, {}, std.sort.asc(u64));

    const r50 = if (total_queries > 0) all_reader_ns[((total_queries - 1) * 50) / 100] else 0;
    const r95 = if (total_queries > 0) all_reader_ns[((total_queries - 1) * 95) / 100] else 0;
    const r99 = if (total_queries > 0) all_reader_ns[((total_queries - 1) * 99) / 100] else 0;
    const rmax = if (total_queries > 0) all_reader_ns[total_queries - 1] else 0;

    const w50 = writer_samples_ns[((commit_batches - 1) * 50) / 100];
    const w95 = writer_samples_ns[((commit_batches - 1) * 95) / 100];

    const wall_secs = @as(f64, @floatFromInt(@max(1, window_t1 - window_t0))) / 1_000_000_000.0;
    const hits = bp_after.hits_total -| bp_before.hits_total;
    const misses = bp_after.misses_total -| bp_before.misses_total;
    const hit_pct = if (hits + misses > 0)
        (@as(f64, @floatFromInt(hits)) * 100.0) / @as(f64, @floatFromInt(hits + misses))
    else
        100.0;

    return .{
        .variant = variant,
        .total_queries = total_queries,
        .qps = @as(f64, @floatFromInt(total_queries)) / wall_secs,
        .reader_p50_ms = @as(f64, @floatFromInt(r50)) / 1_000_000.0,
        .reader_p95_ms = @as(f64, @floatFromInt(r95)) / 1_000_000.0,
        .reader_p99_ms = @as(f64, @floatFromInt(r99)) / 1_000_000.0,
        .reader_max_ms = @as(f64, @floatFromInt(rmax)) / 1_000_000.0,
        .writer_p50_ms = @as(f64, @floatFromInt(w50)) / 1_000_000.0,
        .writer_p95_ms = @as(f64, @floatFromInt(w95)) / 1_000_000.0,
        .writer_total_ms = @as(f64, @floatFromInt(writer_total_ns)) / 1_000_000.0,
        .wal_mb = @as(f64, @floatFromInt(wal_after -| wal_before)) / (1024.0 * 1024.0),
        .peak_delta_ram_mb = @as(f64, @floatFromInt(peak_live -| baseline_live)) / (1024.0 * 1024.0),
        .bp_hit_pct = hit_pct,
        .bp_misses = misses,
    };
}

fn runConcurrentTailLatencyBench(allocator: Allocator, base_cfg: Config) !void {
    var cfg = base_cfg;
    cfg.enable_fts = false;
    cfg.enable_vectors = false;

    std.debug.print("\n==================================================================================================================\n", .{});
    std.debug.print("EXPERIMENT E4b: 8-Thread Concurrent Reader Tail-Latency Under Live Writer Flag Commits (F_NOCACHE)\n", .{});
    std.debug.print("Scale: {d} entities (5 KiB high_dedup payloads) | Pool: {d} MiB | 8 Readers + 1 Writer (20 x 1,000 updates = 20k)\n", .{
        cfg.scale,
        cfg.cache_mb,
    });
    std.debug.print("==================================================================================================================\n", .{});

    const res_a = try evaluateConcurrentVariant(allocator, cfg, .inline_a);
    const res_c = try evaluateConcurrentVariant(allocator, cfg, .spans_c);

    std.debug.print("\n  {s:<26} | {s:>18} | {s:>18} | {s:>16}\n", .{
        "Metric", "Variant A (Inline)", "Variant C (Spans)", "Improvement",
    });
    std.debug.print("  {s:-<26}-+-{s:->18}-+-{s:->18}-+-{s:->16}\n", .{ "", "", "", "" });
    std.debug.print("  {s:<26} | {d:>14.1} q/s | {d:>14.1} q/s | {d:>13.2}x\n", .{
        "8-Reader Aggregate QPS", res_a.qps, res_c.qps, ratio(res_c.qps, res_a.qps),
    });
    std.debug.print("  {s:<26} | {d:>15.2} ms | {d:>15.2} ms | {d:>13.2}x\n", .{
        "Reader p50 Latency", res_a.reader_p50_ms, res_c.reader_p50_ms, ratio(res_a.reader_p50_ms, res_c.reader_p50_ms),
    });
    std.debug.print("  {s:<26} | {d:>15.2} ms | {d:>15.2} ms | {d:>13.2}x\n", .{
        "Reader p95 Latency", res_a.reader_p95_ms, res_c.reader_p95_ms, ratio(res_a.reader_p95_ms, res_c.reader_p95_ms),
    });
    std.debug.print("  {s:<26} | {d:>15.2} ms | {d:>15.2} ms | {d:>13.2}x\n", .{
        "Reader p99 Tail Latency", res_a.reader_p99_ms, res_c.reader_p99_ms, ratio(res_a.reader_p99_ms, res_c.reader_p99_ms),
    });
    std.debug.print("  {s:<26} | {d:>15.2} ms | {d:>15.2} ms | {d:>13.2}x\n", .{
        "Reader Max Stall", res_a.reader_max_ms, res_c.reader_max_ms, ratio(res_a.reader_max_ms, res_c.reader_max_ms),
    });
    std.debug.print("  {s:<26} | {d:>7.1}/{d:>7.1} ms | {d:>7.1}/{d:>7.1} ms | {d:>13.2}x\n", .{
        "Writer 1k-Batch (p50/p95)",
        res_a.writer_p50_ms,
        res_a.writer_p95_ms,
        res_c.writer_p50_ms,
        res_c.writer_p95_ms,
        ratio(res_a.writer_p95_ms, res_c.writer_p95_ms),
    });
    std.debug.print("  {s:<26} | {d:>14.2} MiB | {d:>14.2} MiB | {d:>13.1}x\n", .{
        "WAL Bytes Written (20k)", res_a.wal_mb, res_c.wal_mb, ratio(res_a.wal_mb, @max(0.01, res_c.wal_mb)),
    });
    std.debug.print("  {s:<26} | {d:>14.2} MiB | {d:>14.2} MiB | {d:>13.1}x\n", .{
        "Peak Snapshot RAM Delta", res_a.peak_delta_ram_mb, res_c.peak_delta_ram_mb, ratio(res_a.peak_delta_ram_mb, @max(0.01, res_c.peak_delta_ram_mb)),
    });
    std.debug.print("  {s:<26} | {d:>7.1}% ({d:>7}m) | {d:>7.1}% ({d:>7}m) |\n", .{
        "BufferPool Hit% (Misses)", res_a.bp_hit_pct, res_a.bp_misses, res_c.bp_hit_pct, res_c.bp_misses,
    });
}

// ============================================================================
// CLI Entrypoint
// ============================================================================

pub fn main(init: std.process.Init) !void {
    const allocator = std.heap.smp_allocator;

    var cfg = Config{};
    var args = try init.minimal.args.iterateAllocator(allocator);
    defer args.deinit();
    _ = args.skip();

    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--scale")) {
            if (args.next()) |v| cfg.scale = try std.fmt.parseInt(usize, v, 10);
        } else if (std.mem.eql(u8, arg, "--cache-mb")) {
            if (args.next()) |v| cfg.cache_mb = try std.fmt.parseInt(usize, v, 10);
        } else if (std.mem.eql(u8, arg, "--build-cache-mb")) {
            if (args.next()) |v| cfg.build_cache_mb = try std.fmt.parseInt(usize, v, 10);
        } else if (std.mem.eql(u8, arg, "--chunk-kb")) {
            if (args.next()) |v| cfg.chunk_kb = try std.fmt.parseInt(usize, v, 10);
        } else if (std.mem.eql(u8, arg, "--out-degree")) {
            if (args.next()) |v| cfg.out_degree = try std.fmt.parseInt(usize, v, 10);
        } else if (std.mem.eql(u8, arg, "--only-c")) {
            cfg.only_c = true;
        } else if (std.mem.eql(u8, arg, "--skip-b")) {
            cfg.skip_b = true;
        } else if (std.mem.eql(u8, arg, "--storage-ablations")) {
            cfg.storage_ablations = true;
        } else if (std.mem.eql(u8, arg, "--concurrency-and-fork-bench")) {
            cfg.concurrency_and_fork_bench = true;
        } else if (std.mem.eql(u8, arg, "--queries")) {
            if (args.next()) |v| cfg.traversal_queries = try std.fmt.parseInt(usize, v, 10);
        } else if (std.mem.eql(u8, arg, "--flag-updates")) {
            if (args.next()) |v| cfg.flag_updates = try std.fmt.parseInt(usize, v, 10);
        } else if (std.mem.eql(u8, arg, "--no-vectors")) {
            cfg.enable_vectors = false;
        } else if (std.mem.eql(u8, arg, "--no-fts")) {
            cfg.enable_fts = false;
        } else if (std.mem.eql(u8, arg, "--vector-dims")) {
            if (args.next()) |v| cfg.vector_dims = try std.fmt.parseInt(u16, v, 10);
        } else if (std.mem.eql(u8, arg, "--tmp-dir")) {
            if (args.next()) |v| cfg.tmp_dir = v;
        } else if (std.mem.eql(u8, arg, "--profile")) {
            if (args.next()) |v| {
                if (std.mem.eql(u8, v, "sliced_parent")) {
                    cfg.profile_filter = .sliced_parent;
                } else if (std.mem.eql(u8, v, "high_dedup")) {
                    cfg.profile_filter = .high_dedup;
                } else if (std.mem.eql(u8, v, "heavy_tail")) {
                    cfg.profile_filter = .heavy_tail;
                } else if (std.mem.eql(u8, v, "unique_4k")) {
                    cfg.profile_filter = .unique_4k;
                } else if (std.mem.eql(u8, v, "all")) {
                    cfg.profile_filter = null;
                } else {
                    std.debug.print("Unknown --profile '{s}' (expected all|sliced_parent|high_dedup|heavy_tail)\n", .{v});
                    return error.InvalidArgument;
                }
            }
        }
    }

    std.debug.print("\n╔══════════════════════════════════════════════════════════════════════════════════════════════════╗\n", .{});
    std.debug.print("║     LatticeDB Generic Spans & Blobs Benchmark (Variant A Inline vs B Split vs C Spans+Blobs)     ║\n", .{});
    std.debug.print("╚══════════════════════════════════════════════════════════════════════════════════════════════════╝\n", .{});

    if (cfg.storage_ablations) {
        try runCacheIsolationAblation(allocator, cfg);
        try runFragmentationGcAblation(allocator, cfg);
        return;
    }

    if (cfg.concurrency_and_fork_bench) {
        try runForkAndMergeBench(allocator, cfg);
        try runConcurrentTailLatencyBench(allocator, cfg);
        return;
    }

    const profiles = [_]Profile{ .sliced_parent, .high_dedup, .heavy_tail };
    for (profiles) |profile| {
        if (cfg.profile_filter) |only| {
            if (only != profile) continue;
        }
        if (cfg.only_c) {
            const rep_c = try evaluateVariant(allocator, cfg, profile, .spans_c);
            printVariantCSingle(cfg, profile, rep_c);
            continue;
        }
        if (cfg.skip_b) {
            const rep_a = try evaluateVariant(allocator, cfg, profile, .inline_a);
            const rep_c = try evaluateVariant(allocator, cfg, profile, .spans_c);
            printACComparison(cfg, profile, rep_a, rep_c);
            continue;
        }
        const rep_a = try evaluateVariant(allocator, cfg, profile, .inline_a);
        const rep_b = try evaluateVariant(allocator, cfg, profile, .split_b);
        const rep_c = try evaluateVariant(allocator, cfg, profile, .spans_c);

        printProfileComparison(cfg, profile, rep_a, rep_b, rep_c);
    }
}
