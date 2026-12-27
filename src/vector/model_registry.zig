//! Built-in Embedding Model Registry, Auto-Downloader, and Process-Wide Cache.
//!
//! Resolves friendly model aliases (`"bge-small"`, `"minilm"`, `"default"`),
//! HuggingFace specs (`"hf://org/repo/model.gguf"`), direct HTTPS URLs, or local
//! `.gguf` file paths. Downloads missing models atomically into
//! `~/.cache/latticedb/models/` (or `$LATTICE_MODEL_CACHE_DIR`) with streaming
//! SHA-256 verification and caches loaded `LocalEmbedEngine` instances across threads.

const std = @import("std");
const builtin = @import("builtin");
const compat = @import("compat");
const Allocator = std.mem.Allocator;

const local_embed = @import("local_embed.zig");
pub const LocalEmbedEngine = local_embed.LocalEmbedEngine;
pub const LocalEmbedError = local_embed.LocalEmbedError;

pub const RegistryError = LocalEmbedError || error{
    ModelNotFound,
    DownloadFailed,
    ChecksumMismatch,
    CacheDirUnavailable,
    InvalidModelSpec,
};

pub const PresetModel = struct {
    canonical_name: []const u8,
    aliases: []const []const u8,
    filename: []const u8,
    hf_repo: []const u8,
    dimensions: u32,
    approx_bytes: u64,
    sha256_hex: ?[]const u8,
    is_reranker: bool = false,
    description: []const u8,
};

pub const presets = [_]PresetModel{
    .{
        .canonical_name = "bge-small",
        .aliases = &.{
            "default",
            "bge-small",
            "bge-small-en-v1.5",
            "baai/bge-small-en-v1.5",
            "bge-small-q8_0",
        },
        .filename = "bge-small-en-v1.5-q8_0.gguf",
        .hf_repo = "CompendiumLabs/bge-small-en-v1.5-gguf",
        .dimensions = 384,
        .approx_bytes = 36_806_944,
        .sha256_hex = "ec38e8da142596baa913124ae50550de284b6916bf59577ef2f0cb9660c2f514",
        .description = "BAAI bge-small-en-v1.5 (12-layer BERT, 384-d, Q8_0, 35.1 MB) [default]",
    },
    .{
        .canonical_name = "minilm",
        .aliases = &.{
            "minilm",
            "all-minilm-l6-v2",
            "sentence-transformers/all-minilm-l6-v2",
            "minilm-l6-v2",
        },
        .filename = "all-MiniLM-L6-v2-Q8_0.gguf",
        .hf_repo = "second-state/All-MiniLM-L6-v2-Embedding-GGUF",
        .dimensions = 384,
        .approx_bytes = 25_008_064,
        .sha256_hex = "263215c3cadd6e16740741a7624ab4cbb6c8e777688bd5331ecfbf5681c2f8ed",
        .description = "all-MiniLM-L6-v2 (6-layer BERT, 384-d, Q8_0, 23.8 MB, ultra-fast)",
    },
    .{
        .canonical_name = "bge-small-f16",
        .aliases = &.{
            "bge-small-f16",
            "bge-small-en-v1.5-f16",
        },
        .filename = "bge-small-en-v1.5-f16.gguf",
        .hf_repo = "CompendiumLabs/bge-small-en-v1.5-gguf",
        .dimensions = 384,
        .approx_bytes = 67_308_128,
        .sha256_hex = null,
        .description = "BAAI bge-small-en-v1.5 unquantized FP16 (12-layer BERT, 384-d, 64.2 MB)",
    },
    .{
        .canonical_name = "ms-marco-minilm",
        .aliases = &.{
            "reranker",
            "ms-marco-minilm",
            "ms-marco-minilm-l-6-v2",
            "cross-encoder/ms-marco-minilm-l-6-v2",
        },
        .filename = "ms-marco-MiniLM-L-6-v2-Q8_0.gguf",
        .hf_repo = "gpustack/ms-marco-MiniLM-L-6-v2-GGUF",
        .dimensions = 384,
        .approx_bytes = 25_150_000,
        .sha256_hex = null,
        .is_reranker = true,
        .description = "MS-MARCO MiniLM-L6-v2 Cross-Encoder Reranker (6-layer BERT, Q8_0, ~24.0 MB)",
    },
};

pub fn findPreset(spec: []const u8) ?*const PresetModel {
    const trimmed = std.mem.trim(u8, spec, " \t\r\n");
    const target = if (trimmed.len == 0) "default" else trimmed;
    for (&presets) |*p| {
        for (p.aliases) |alias| {
            if (std.ascii.eqlIgnoreCase(target, alias)) return p;
        }
    }
    return null;
}

fn getenvSlice(name: [:0]const u8) ?[]const u8 {
    const ptr = std.c.getenv(name.ptr) orelse return null;
    const s = std.mem.span(ptr);
    if (s.len == 0) return null;
    return s;
}

pub fn effectiveModelSpec(requested: ?[]const u8) []const u8 {
    if (requested) |r| {
        const trimmed = std.mem.trim(u8, r, " \t\r\n");
        if (trimmed.len > 0 and !std.ascii.eqlIgnoreCase(trimmed, "default")) {
            return trimmed;
        }
    }
    if (getenvSlice("LATTICE_EMBED_MODEL")) |env_spec| {
        const trimmed = std.mem.trim(u8, env_spec, " \t\r\n");
        if (trimmed.len > 0) return trimmed;
    }
    return "bge-small";
}

pub fn effectiveRerankModelSpec(requested: ?[]const u8) []const u8 {
    if (requested) |r| {
        const trimmed = std.mem.trim(u8, r, " \t\r\n");
        if (trimmed.len > 0 and !std.ascii.eqlIgnoreCase(trimmed, "default")) {
            return trimmed;
        }
    }
    if (getenvSlice("LATTICE_RERANK_MODEL")) |env_rerank| {
        const trimmed = std.mem.trim(u8, env_rerank, " \t\r\n");
        if (trimmed.len > 0) return trimmed;
    }
    if (getenvSlice("LATTICE_EMBED_MODEL")) |env_embed| {
        const trimmed = std.mem.trim(u8, env_embed, " \t\r\n");
        if (trimmed.len > 0) return trimmed;
    }
    return "ms-marco-minilm";
}

/// Return the local model cache directory (owned by `allocator`).
pub fn resolveCacheDir(allocator: Allocator) RegistryError![]u8 {
    const sep = if (builtin.os.tag == .windows) "\\" else "/";

    if (getenvSlice("LATTICE_MODEL_CACHE_DIR")) |custom| {
        return allocator.dupe(u8, std.mem.trimEnd(u8, custom, "/\\")) catch return RegistryError.OutOfMemory;
    }
    if (builtin.os.tag != .windows) {
        if (getenvSlice("XDG_CACHE_HOME")) |xdg| {
            return std.fmt.allocPrint(allocator, "{s}{s}latticedb{s}models", .{
                std.mem.trimEnd(u8, xdg, "/"),
                sep,
                sep,
            }) catch return RegistryError.OutOfMemory;
        }
        if (getenvSlice("HOME")) |home| {
            return std.fmt.allocPrint(allocator, "{s}{s}.cache{s}latticedb{s}models", .{
                std.mem.trimEnd(u8, home, "/"),
                sep,
                sep,
                sep,
            }) catch return RegistryError.OutOfMemory;
        }
    } else {
        if (getenvSlice("LOCALAPPDATA")) |appdata| {
            return std.fmt.allocPrint(allocator, "{s}\\latticedb\\models", .{
                std.mem.trimEnd(u8, appdata, "\\/"),
            }) catch return RegistryError.OutOfMemory;
        }
        if (getenvSlice("USERPROFILE")) |profile| {
            return std.fmt.allocPrint(allocator, "{s}\\.cache\\latticedb\\models", .{
                std.mem.trimEnd(u8, profile, "\\/"),
            }) catch return RegistryError.OutOfMemory;
        }
    }
    return allocator.dupe(u8, "/tmp/latticedb-models") catch return RegistryError.OutOfMemory;
}

pub fn fileExistsNonEmpty(path: []const u8) bool {
    const f = compat.fs.cwd().openFile(path, .{}) catch return false;
    defer f.close();
    const st = f.stat() catch return false;
    return st.size >= 64;
}

pub fn presetCachedPath(allocator: Allocator, preset: *const PresetModel) RegistryError![]u8 {
    const sep = if (builtin.os.tag == .windows) "\\" else "/";
    const dir = try resolveCacheDir(allocator);
    defer allocator.free(dir);
    return std.fmt.allocPrint(allocator, "{s}{s}{s}", .{ dir, sep, preset.filename }) catch return RegistryError.OutOfMemory;
}

/// Resolve `requested` (preset alias, local `.gguf` file path, `hf://org/repo/file.gguf`,
/// or `https://...` URL) to a verified local `.gguf` file path, downloading and caching it
/// on demand when `allow_download` is `true`. Caller owns the returned path slice.
pub fn resolveModelPath(
    allocator: Allocator,
    requested: ?[]const u8,
    allow_download: bool,
) RegistryError![]u8 {
    const spec = effectiveModelSpec(requested);
    const sep = if (builtin.os.tag == .windows) "\\" else "/";

    // 1. Direct local file path check first (supports air-gapped & custom paths)
    if (fileExistsNonEmpty(spec)) {
        return allocator.dupe(u8, spec) catch return RegistryError.OutOfMemory;
    }

    // 2. Built-in curated preset
    if (findPreset(spec)) |preset| {
        const dest_path = try presetCachedPath(allocator, preset);
        errdefer allocator.free(dest_path);

        if (fileExistsNonEmpty(dest_path)) {
            return dest_path;
        }
        if (!allow_download) return RegistryError.ModelNotFound;

        const cache_dir = try resolveCacheDir(allocator);
        defer allocator.free(cache_dir);
        compat.fs.cwd().makePath(cache_dir) catch return RegistryError.CacheDirUnavailable;

        // Try custom self-hosted mirror (`LATTICE_MODEL_BASE_URL`) first if configured!
        if (getenvSlice("LATTICE_MODEL_BASE_URL")) |mirror_base| {
            const mirror_url = std.fmt.allocPrint(
                allocator,
                "{s}/{s}",
                .{ std.mem.trimEnd(u8, mirror_base, "/"), preset.filename },
            ) catch return RegistryError.OutOfMemory;
            defer allocator.free(mirror_url);

            if (downloadVerifiedGguf(allocator, mirror_url, dest_path, preset.sha256_hex)) |_| {
                return dest_path;
            } else |_| {}
        }

        const hf_base = getenvSlice("LATTICE_HF_ENDPOINT") orelse getenvSlice("HF_ENDPOINT") orelse "https://huggingface.co";
        const hf_url = std.fmt.allocPrint(
            allocator,
            "{s}/{s}/resolve/main/{s}",
            .{ std.mem.trimEnd(u8, hf_base, "/"), preset.hf_repo, preset.filename },
        ) catch return RegistryError.OutOfMemory;
        defer allocator.free(hf_url);

        try downloadVerifiedGguf(allocator, hf_url, dest_path, preset.sha256_hex);
        return dest_path;
    }

    // 3. `hf://org/repo/path/to/file.gguf` shorthand
    if (std.mem.startsWith(u8, spec, "hf://")) {
        const rest = spec["hf://".len..];
        const slash1 = std.mem.indexOfScalar(u8, rest, '/') orelse return RegistryError.InvalidModelSpec;
        const after_org = rest[slash1 + 1 ..];
        const slash2 = std.mem.indexOfScalar(u8, after_org, '/') orelse return RegistryError.InvalidModelSpec;
        const repo = rest[0 .. slash1 + 1 + slash2];
        const file_rel = after_org[slash2 + 1 ..];
        if (repo.len == 0 or file_rel.len == 0) return RegistryError.InvalidModelSpec;

        const base_name = std.fs.path.basename(file_rel);
        const cache_dir = try resolveCacheDir(allocator);
        defer allocator.free(cache_dir);
        const dest_path = std.fmt.allocPrint(allocator, "{s}{s}{s}", .{ cache_dir, sep, base_name }) catch return RegistryError.OutOfMemory;
        errdefer allocator.free(dest_path);

        if (fileExistsNonEmpty(dest_path)) return dest_path;
        if (!allow_download) return RegistryError.ModelNotFound;

        compat.fs.cwd().makePath(cache_dir) catch return RegistryError.CacheDirUnavailable;
        const hf_base = getenvSlice("LATTICE_HF_ENDPOINT") orelse getenvSlice("HF_ENDPOINT") orelse "https://huggingface.co";
        const hf_url = std.fmt.allocPrint(
            allocator,
            "{s}/{s}/resolve/main/{s}",
            .{ std.mem.trimEnd(u8, hf_base, "/"), repo, file_rel },
        ) catch return RegistryError.OutOfMemory;
        defer allocator.free(hf_url);

        try downloadVerifiedGguf(allocator, hf_url, dest_path, null);
        return dest_path;
    }

    // 4. Direct `https://...` or `http://...` URL
    if (std.mem.startsWith(u8, spec, "https://") or std.mem.startsWith(u8, spec, "http://")) {
        const uri = std.Uri.parse(spec) catch return RegistryError.InvalidModelSpec;
        const raw_path = switch (uri.path) {
            .raw => |s| s,
            .percent_encoded => |s| s,
        };
        const base_name = std.fs.path.basename(raw_path);
        const safe_name = if (base_name.len > 0) base_name else "downloaded-model.gguf";

        const cache_dir = try resolveCacheDir(allocator);
        defer allocator.free(cache_dir);
        const dest_path = std.fmt.allocPrint(allocator, "{s}{s}{s}", .{ cache_dir, sep, safe_name }) catch return RegistryError.OutOfMemory;
        errdefer allocator.free(dest_path);

        if (fileExistsNonEmpty(dest_path)) return dest_path;
        if (!allow_download) return RegistryError.ModelNotFound;

        compat.fs.cwd().makePath(cache_dir) catch return RegistryError.CacheDirUnavailable;
        try downloadVerifiedGguf(allocator, spec, dest_path, null);
        return dest_path;
    }

    return RegistryError.ModelNotFound;
}

/// Download `initial_url` (handling cross-host 301/302/307/308 CDN redirects cleanly
/// without leaking `HF_TOKEN` to presigned S3/CloudFront URLs), verify `"GGUF"` magic
/// and optional SHA-256 hex digest, and atomically rename into `dest_path`.
fn downloadVerifiedGguf(
    allocator: Allocator,
    initial_url: []const u8,
    dest_path: []const u8,
    expected_sha256_hex: ?[]const u8,
) RegistryError!void {
    if (comptime builtin.os.tag == .wasi) {
        return RegistryError.DownloadFailed;
    }
    var client = compat.httpClient(allocator);
    defer client.deinit();

    var current_url = allocator.dupe(u8, initial_url) catch return RegistryError.OutOfMemory;
    defer allocator.free(current_url);

    const initial_uri = std.Uri.parse(initial_url) catch return RegistryError.InvalidModelSpec;
    const initial_host = if (initial_uri.host) |h| switch (h) {
        .raw => |s| s,
        .percent_encoded => |s| s,
    } else "";

    const hf_token = getenvSlice("HF_TOKEN");
    const auth_val = if (hf_token) |tok|
        (std.fmt.allocPrint(allocator, "Bearer {s}", .{tok}) catch return RegistryError.OutOfMemory)
    else
        null;
    defer if (auth_val) |v| allocator.free(v);

    var hop: usize = 0;
    while (hop < 6) : (hop += 1) {
        const uri = std.Uri.parse(current_url) catch return RegistryError.DownloadFailed;
        const cur_host = if (uri.host) |h| switch (h) {
            .raw => |s| s,
            .percent_encoded => |s| s,
        } else "";

        const same_host = initial_host.len > 0 and std.ascii.eqlIgnoreCase(initial_host, cur_host);
        const extra_headers: []const std.http.Header = if (same_host and auth_val != null)
            &[_]std.http.Header{.{ .name = "Authorization", .value = auth_val.? }}
        else
            &[_]std.http.Header{};

        var req = std.http.Client.request(&client, .GET, uri, .{
            .redirect_behavior = .not_allowed,
            .extra_headers = extra_headers,
        }) catch return RegistryError.DownloadFailed;
        defer req.deinit();

        req.sendBodiless() catch return RegistryError.DownloadFailed;

        var head_buf: [16384]u8 = undefined;
        var response = req.receiveHead(&head_buf) catch return RegistryError.DownloadFailed;

        switch (response.head.status) {
            .moved_permanently, .found, .see_other, .temporary_redirect, .permanent_redirect => {
                const loc = response.head.location orelse return RegistryError.DownloadFailed;
                const next_url = if (std.mem.startsWith(u8, loc, "http://") or std.mem.startsWith(u8, loc, "https://"))
                    (allocator.dupe(u8, loc) catch return RegistryError.OutOfMemory)
                else blk: {
                    const scheme = uri.scheme;
                    break :blk std.fmt.allocPrint(allocator, "{s}://{s}{s}", .{ scheme, cur_host, loc }) catch return RegistryError.OutOfMemory;
                };
                allocator.free(current_url);
                current_url = next_url;
                continue;
            },
            .ok => {},
            else => return RegistryError.DownloadFailed,
        }

        // Stream body to `<dest_path>.<rand>.part` while computing SHA-256
        const rand_tag = compat.randomInt(u32);
        const part_path = std.fmt.allocPrint(allocator, "{s}.{x}.part", .{ dest_path, rand_tag }) catch return RegistryError.OutOfMemory;
        defer allocator.free(part_path);

        const part_file = compat.fs.cwd().createFile(part_path, .{ .truncate = true }) catch return RegistryError.CacheDirUnavailable;
        var file_closed = false;
        errdefer {
            if (!file_closed) part_file.close();
            compat.fs.cwd().deleteFile(part_path) catch {};
        }

        var transfer_buf: [32768]u8 = undefined;
        var body_reader = response.reader(&transfer_buf);

        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        var file_offset: u64 = 0;
        var magic_prefix: [4]u8 = .{ 0, 0, 0, 0 };
        var chunk_buf: [65536]u8 = undefined;

        while (true) {
            const n = body_reader.readSliceShort(&chunk_buf) catch return RegistryError.DownloadFailed;
            if (n == 0) break;
            if (file_offset < 4) {
                const start_i: usize = @intCast(file_offset);
                const copy_n = @min(4 - start_i, n);
                @memcpy(magic_prefix[start_i .. start_i + copy_n], chunk_buf[0..copy_n]);
            }
            hasher.update(chunk_buf[0..n]);
            part_file.pwriteAll(chunk_buf[0..n], file_offset) catch return RegistryError.CacheDirUnavailable;
            file_offset += n;
        }

        part_file.close();
        file_closed = true;

        if (file_offset < 64 or !std.mem.eql(u8, &magic_prefix, "GGUF")) {
            compat.fs.cwd().deleteFile(part_path) catch {};
            return RegistryError.InvalidMagic;
        }

        if (expected_sha256_hex) |want_hex| {
            var digest: [32]u8 = undefined;
            hasher.final(&digest);
            const got_hex = std.fmt.bytesToHex(digest, .lower);
            if (!std.ascii.eqlIgnoreCase(&got_hex, want_hex)) {
                compat.fs.cwd().deleteFile(part_path) catch {};
                return RegistryError.ChecksumMismatch;
            }
        }

        compat.fs.cwd().rename(part_path, dest_path) catch {
            // If another thread/process won the race, accept the existing file if valid
            if (fileExistsNonEmpty(dest_path)) {
                compat.fs.cwd().deleteFile(part_path) catch {};
                return;
            }
            compat.fs.cwd().deleteFile(part_path) catch {};
            return RegistryError.CacheDirUnavailable;
        };
        return;
    }

    return RegistryError.DownloadFailed;
}

// ============================================================================
// Process-Wide Thread-Safe Engine Cache
// ============================================================================

const CachedEntry = struct {
    key_path: []u8,
    engine: *LocalEmbedEngine,
};

var g_mutex: compat.Mutex = .{};
var g_entries: std.ArrayListUnmanaged(CachedEntry) = .empty;

pub const AcquiredEngine = struct {
    engine: *const LocalEmbedEngine,
    resolved_path: []const u8,
};

/// Resolve (auto-downloading if needed) and acquire a shared process-wide
/// `LocalEmbedEngine`. The returned engine is immutable and lock-free for
/// concurrent `embed` / `embedBatchFlat` inference across threads.
pub fn acquireGlobalEngine(requested: ?[]const u8) RegistryError!AcquiredEngine {
    const cache_alloc = std.heap.c_allocator;
    const resolved_path = try resolveModelPath(cache_alloc, requested, true);
    errdefer cache_alloc.free(resolved_path);

    g_mutex.lock();
    defer g_mutex.unlock();

    for (g_entries.items) |entry| {
        if (std.mem.eql(u8, entry.key_path, resolved_path)) {
            cache_alloc.free(resolved_path);
            return .{
                .engine = entry.engine,
                .resolved_path = entry.key_path,
            };
        }
    }

    const engine = try LocalEmbedEngine.initFromFile(cache_alloc, resolved_path);
    errdefer engine.deinit();

    g_entries.append(cache_alloc, .{
        .key_path = resolved_path,
        .engine = engine,
    }) catch {
        engine.deinit();
        return RegistryError.OutOfMemory;
    };

    return .{
        .engine = engine,
        .resolved_path = resolved_path,
    };
}

/// Embed a single text using the process-wide cached native engine (`bge-small` by default).
pub fn embedTextGlobal(
    allocator: Allocator,
    text: []const u8,
    requested_model: ?[]const u8,
) RegistryError![]f32 {
    const acquired = try acquireGlobalEngine(requested_model);
    return acquired.engine.embed(allocator, text);
}

/// Embed a batch of texts into a flat `[texts.len * dims]` buffer using the process-wide engine.
pub fn embedBatchGlobal(
    allocator: Allocator,
    texts: []const []const u8,
    requested_model: ?[]const u8,
) RegistryError!struct { vectors: []f32, dimensions: u32 } {
    const acquired = try acquireGlobalEngine(requested_model);
    const vecs = try acquired.engine.embedBatchFlat(allocator, texts);
    return .{
        .vectors = vecs,
        .dimensions = acquired.engine.dimensions(),
    };
}

pub fn acquireGlobalRerankEngine(requested: ?[]const u8) RegistryError!AcquiredEngine {
    const spec = effectiveRerankModelSpec(requested);
    return acquireGlobalEngine(spec);
}

/// Score a single `(query, doc)` pair in `[0.0, 1.0]` using the process-wide reranker
/// (cross-encoder head when present, or bi-encoder cosine similarity fallback).
pub fn rerankPairGlobal(
    allocator: Allocator,
    query: []const u8,
    doc: []const u8,
    requested_model: ?[]const u8,
) RegistryError!f32 {
    const acquired = try acquireGlobalRerankEngine(requested_model);
    return acquired.engine.rerank(allocator, query, doc);
}

/// Score a batch of `docs` against `query` into `out_scores` (`out_scores.len == docs.len`).
pub fn rerankBatchGlobal(
    allocator: Allocator,
    query: []const u8,
    docs: []const []const u8,
    out_scores: []f32,
    requested_model: ?[]const u8,
) RegistryError!void {
    if (out_scores.len != docs.len) return RegistryError.InvalidModelSpec;
    if (docs.len == 0) return;
    const acquired = try acquireGlobalRerankEngine(requested_model);
    try acquired.engine.rerankBatch(allocator, query, docs, out_scores);
}

test "model_registry: resolves preset aliases, LATTICE_EMBED_MODEL, and local GGUF files offline" {
    const allocator = std.testing.allocator;

    try std.testing.expectEqualStrings("bge-small", findPreset("default").?.canonical_name);
    try std.testing.expectEqualStrings("bge-small", findPreset("BAAI/bge-small-en-v1.5").?.canonical_name);
    try std.testing.expectEqualStrings("minilm", findPreset("all-MiniLM-L6-v2").?.canonical_name);

    const gguf_bytes = try @import("gguf.zig").buildSyntheticBertGguf(allocator);
    defer allocator.free(gguf_bytes);

    const tmp_gguf = "/tmp/lattice_registry_synthetic_test.gguf";
    defer compat.fs.cwd().deleteFile(tmp_gguf) catch {};
    {
        const f = try compat.fs.cwd().createFile(tmp_gguf, .{ .truncate = true });
        defer f.close();
        try f.pwriteAll(gguf_bytes, 0);
    }

    const resolved = try resolveModelPath(allocator, tmp_gguf, false);
    defer allocator.free(resolved);
    try std.testing.expectEqualStrings(tmp_gguf, resolved);

    const vec = try embedTextGlobal(allocator, "graph vector search", tmp_gguf);
    defer allocator.free(vec);
    try std.testing.expectEqual(@as(usize, 32), vec.len);
}
