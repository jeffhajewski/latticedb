//! Model Context Protocol (MCP) Server for LatticeDB (`lattice mcp <path>`).
//!
//! Zero-dependency JSON-RPC 2.0 server over stdio supporting both standard MCP
//! newline-delimited JSON framing (`2024-11-05` / `2025-03-26`) and LSP-style
//! `Content-Length` framing.
//!
//! Exposes both low-level property-graph / Cypher / hybrid-search tools and
//! high-level temporal agent memory tools (`lattice_remember`, `lattice_recall`,
//! `lattice_link`, `lattice_forget`).

const builtin = @import("builtin");
const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");
const agent_docs = @import("agent_docs.zig");

const Allocator = std.mem.Allocator;
const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;
const PropertyValue = lattice.core.types.PropertyValue;
const NodeId = lattice.core.types.NodeId;
const EdgeId = lattice.core.types.EdgeId;
const QueryResult = lattice.storage.database.QueryResult;
const ResultValue = lattice.storage.database.ResultValue;
const Transaction = lattice.Transaction;
const indexer_mod = lattice.graph.indexer;
const temporal_memory = lattice.graph.temporal_memory;
const diff_mod = lattice.graph.diff;
const context_mod = lattice.graph.context;

const is_wasi = builtin.os.tag == .wasi;
const has_io_fs = @hasDecl(std.Io, "Dir");

pub const ServeOptions = struct {
    read_only: bool = false,
    rwlock: ?*compat.RwLock = null,
    embed_model: ?[]const u8 = null,
    watch_dir: ?[]const u8 = null,
    watch_index_options: ?indexer_mod.IndexOptions = null,
    watcher: ?*LiveDirWatcher = null,
};

pub const ConfigEditor = enum {
    claude,
    cursor,
    codex,
    zed,

    pub fn fromString(raw: []const u8) ?ConfigEditor {
        const s = std.mem.trim(u8, raw, " \t\r\n");
        if (std.ascii.eqlIgnoreCase(s, "claude") or
            std.ascii.eqlIgnoreCase(s, "claude-code") or
            std.ascii.eqlIgnoreCase(s, "claude_code") or
            std.ascii.eqlIgnoreCase(s, "claude-desktop"))
        {
            return .claude;
        }
        if (std.ascii.eqlIgnoreCase(s, "cursor")) return .cursor;
        if (std.ascii.eqlIgnoreCase(s, "codex")) return .codex;
        if (std.ascii.eqlIgnoreCase(s, "zed")) return .zed;
        return null;
    }
};

pub const McpPathOptions = struct {
    explicit_path: ?[]const u8 = null,
    memory: bool = false,
    watch: bool = false,
    watch_dir: ?[]const u8 = null,
    allow_default: bool = false,
};

pub const ResolvedMcpPaths = struct {
    db_path: []u8,
    watch_dir: ?[]u8,

    pub fn deinit(self: *ResolvedMcpPaths, allocator: Allocator) void {
        allocator.free(self.db_path);
        if (self.watch_dir) |wd| allocator.free(wd);
    }
};

/// Resolve `<path>` and optional `<watch_dir>` for `lattice mcp`.
/// When `<path>` is omitted and `--memory` or `--watch` is active, defaults to
/// `<watch_dir>/.lattice/memory.ltdb` when watching a directory, else `.lattice/memory.ltdb`.
pub fn resolveMcpPaths(allocator: Allocator, opts: McpPathOptions) !?ResolvedMcpPaths {
    const trimmed_watch: ?[]const u8 = if (opts.watch_dir) |wd| blk: {
        const t = std.mem.trim(u8, wd, " \t\r\n");
        break :blk if (t.len > 0) t else if (opts.watch) "." else null;
    } else if (opts.watch)
        "."
    else
        null;

    if (opts.explicit_path == null and !opts.memory and trimmed_watch == null and !opts.allow_default) {
        return null;
    }

    const db_path = if (opts.explicit_path) |ep|
        try allocator.dupe(u8, ep)
    else if (trimmed_watch) |wd|
        (if (std.mem.eql(u8, wd, "."))
            try allocator.dupe(u8, ".lattice/memory.ltdb")
        else
            try std.fs.path.join(allocator, &.{ wd, ".lattice", "memory.ltdb" }))
    else
        try allocator.dupe(u8, ".lattice/memory.ltdb");
    errdefer allocator.free(db_path);

    const watch_copy: ?[]u8 = if (trimmed_watch) |wd|
        try allocator.dupe(u8, wd)
    else
        null;

    return .{
        .db_path = db_path,
        .watch_dir = watch_copy,
    };
}

pub const EditorConfigOptions = struct {
    exe_path: []const u8 = "lattice",
    db_path: []const u8,
    memory: bool = false,
    watch_dir: ?[]const u8 = null,
    watch_interval_ms: ?u64 = null,
    embed_model: ?[]const u8 = null,
    read_only: bool = false,
    studio_enabled: bool = false,
    studio_port: ?u16 = null,
};

/// Generate ready-to-paste JSON or TOML MCP server config for `claude`, `cursor`, `codex`, or `zed`.
pub fn formatEditorConfig(
    allocator: Allocator,
    editor: ConfigEditor,
    opts: EditorConfigOptions,
) ![]u8 {
    var cli_args: std.ArrayList([]const u8) = .empty;
    defer cli_args.deinit(allocator);

    var owned_flags: std.ArrayList([]u8) = .empty;
    defer {
        for (owned_flags.items) |s| allocator.free(s);
        owned_flags.deinit(allocator);
    }

    try cli_args.append(allocator, "mcp");
    try cli_args.append(allocator, opts.db_path);
    if (opts.memory) {
        try cli_args.append(allocator, "--memory");
    }
    if (opts.watch_dir) |wd| {
        if (wd.len > 0) {
            try cli_args.append(allocator, "--watch");
            try cli_args.append(allocator, wd);
        }
    }
    if (opts.watch_interval_ms) |ms| {
        const flag = try std.fmt.allocPrint(allocator, "--watch-interval-ms={d}", .{ms});
        try owned_flags.append(allocator, flag);
        try cli_args.append(allocator, flag);
    }
    if (opts.embed_model) |em| {
        if (em.len > 0) {
            const flag = try std.fmt.allocPrint(allocator, "--embed-model={s}", .{em});
            try owned_flags.append(allocator, flag);
            try cli_args.append(allocator, flag);
        }
    }
    if (opts.read_only) {
        try cli_args.append(allocator, "--read-only");
    }
    if (opts.studio_enabled) {
        if (opts.studio_port) |sp| {
            const flag = try std.fmt.allocPrint(allocator, "--studio-port={d}", .{sp});
            try owned_flags.append(allocator, flag);
            try cli_args.append(allocator, flag);
        } else {
            try cli_args.append(allocator, "--studio");
        }
    }

    var out = JsonBuf.init(allocator);
    errdefer out.deinit();
    const w = &out;

    switch (editor) {
        .claude, .cursor => {
            try w.writeAll("{\n  \"mcpServers\": {\n    \"latticedb\": {\n      \"command\": ");
            try writeJsonString(w, opts.exe_path);
            try w.writeAll(",\n      \"args\": [\n");
            for (cli_args.items, 0..) |arg, idx| {
                if (idx > 0) try w.writeAll(",\n");
                try w.writeAll("        ");
                try writeJsonString(w, arg);
            }
            try w.writeAll("\n      ]\n    }\n  }\n}\n");
        },
        .zed => {
            try w.writeAll("{\n  \"context_servers\": {\n    \"latticedb\": {\n      \"command\": {\n        \"path\": ");
            try writeJsonString(w, opts.exe_path);
            try w.writeAll(",\n        \"args\": [\n");
            for (cli_args.items, 0..) |arg, idx| {
                if (idx > 0) try w.writeAll(",\n");
                try w.writeAll("          ");
                try writeJsonString(w, arg);
            }
            try w.writeAll("\n        ]\n      }\n    }\n  }\n}\n");
        },
        .codex => {
            try w.writeAll("[mcp_servers.latticedb]\ncommand = ");
            try writeJsonString(w, opts.exe_path);
            try w.writeAll("\nargs = [");
            for (cli_args.items, 0..) |arg, idx| {
                if (idx > 0) try w.writeAll(", ");
                try writeJsonString(w, arg);
            }
            try w.writeAll("]\n");
        },
    }

    return try out.toOwnedSlice();
}

/// Ensure turnkey agent memory indexes exist:
/// `(Memory, key)` property index, `(Memory, text)` FTS index, `(Entity, name)` property + FTS index.
pub fn ensureMemorySchema(db: *Database) DatabaseError!void {
    if (db.isReadOnly()) return;

    const prop_specs = [_]struct { label: []const u8, prop: []const u8 }{
        .{ .label = "Memory", .prop = "key" },
        .{ .label = "Entity", .prop = "name" },
    };
    for (prop_specs) |sp| {
        if (!(db.hasNodePropertyIndex(sp.label, sp.prop) catch false)) {
            db.createNodePropertyIndex(sp.label, sp.prop) catch |err| switch (err) {
                DatabaseError.AlreadyExists => {},
                else => return err,
            };
        }
    }

    if (db.fts_index != null) {
        const fts_specs = [_]struct { label: []const u8, prop: []const u8 }{
            .{ .label = "Memory", .prop = "text" },
            .{ .label = "Entity", .prop = "name" },
        };
        for (fts_specs) |sp| {
            if (!(db.hasNodeFtsIndex(sp.label, sp.prop) catch false)) {
                db.createNodeFtsIndex(sp.label, sp.prop) catch |err| switch (err) {
                    DatabaseError.AlreadyExists => {},
                    else => return err,
                };
            }
        }
    }
}

/// Build `IndexOptions` for `--watch <dir>`: uses local GGUF embeddings when `--embed-model` or
/// `$LATTICE_EMBED_MODEL` is configured, else deterministic 128-d `hashEmbed`.
pub fn resolveWatchIndexOptions(
    db: *Database,
    embed_model_opt: ?[]const u8,
    force_local_embed: bool,
    force_hash_embed: bool,
    prune_deleted: bool,
) indexer_mod.IndexOptions {
    var configured_model: ?[]const u8 = null;
    if (embed_model_opt) |m| {
        const s = std.mem.trim(u8, m, " \t\r\n");
        if (s.len > 0 and !std.ascii.eqlIgnoreCase(s, "none") and !std.ascii.eqlIgnoreCase(s, "off")) {
            configured_model = s;
        }
    }
    if (configured_model == null and !is_wasi) {
        if (std.c.getenv("LATTICE_EMBED_MODEL")) |env_ptr| {
            const env_s = std.mem.trim(u8, std.mem.span(env_ptr), " \t\r\n");
            if (env_s.len > 0 and !std.ascii.eqlIgnoreCase(env_s, "none") and !std.ascii.eqlIgnoreCase(env_s, "off")) {
                configured_model = env_s;
            }
        }
    }

    const want_local = force_local_embed or (configured_model != null and !force_hash_embed);
    const existing_dims: u16 = if (db.findScopedVectorIndex("Section", "embedding")) |inst|
        inst.definition.dimensions
    else if (db.vectorConfig()) |vc|
        vc.dimensions
    else
        128;

    return .{
        .prune_deleted = prune_deleted,
        .use_local_embed = want_local,
        .embed_model = if (want_local) configured_model else null,
        .use_hash_embed = !want_local,
        .hash_embed_dims = existing_dims,
    };
}

/// Run an incremental directory index pass, falling back cleanly to FTS+graph indexing
/// if vector support is unavailable on the target database.
pub fn runWatchIndexPass(
    allocator: Allocator,
    db: *Database,
    dir_path: []const u8,
    options: indexer_mod.IndexOptions,
) DatabaseError!indexer_mod.IndexStats {
    return indexer_mod.indexDirectory(allocator, db, dir_path, options) catch |err| {
        if (options.use_hash_embed and !options.use_local_embed) {
            switch (err) {
                DatabaseError.NotFound,
                DatabaseError.PermissionDenied,
                DatabaseError.InvalidArgument,
                DatabaseError.OutOfMemory,
                => return err,
                else => {
                    var fallback = options;
                    fallback.use_hash_embed = false;
                    fallback.use_local_embed = false;
                    fallback.embed_model = null;
                    return indexer_mod.indexDirectory(allocator, db, dir_path, fallback);
                },
            }
        }
        return err;
    };
}

/// Lightweight lock-free directory tree fingerprint so `--watch` polling never blocks
/// concurrent MCP read tools when no indexable files on disk have changed.
pub const DirFingerprint = struct {
    file_count: u64 = 0,
    max_mtime_ns: i128 = 0,
    sum_size_bytes: u64 = 0,
    tree_hash: u64 = 0,

    pub fn eql(self: DirFingerprint, other: DirFingerprint) bool {
        return self.file_count == other.file_count and
            self.max_mtime_ns == other.max_mtime_ns and
            self.sum_size_bytes == other.sum_size_bytes and
            self.tree_hash == other.tree_hash;
    }
};

const WatchDirHandle = if (has_io_fs) std.Io.Dir else std.fs.Dir;

fn openWatchIterDir(path: []const u8) !WatchDirHandle {
    if (has_io_fs) {
        return std.Io.Dir.cwd().openDir(compat.io, path, .{ .iterate = true });
    }
    return std.fs.cwd().openDir(path, .{ .iterate = true });
}

fn closeWatchIterDir(dir: *WatchDirHandle) void {
    if (has_io_fs) {
        dir.close(compat.io);
    } else {
        dir.close();
    }
}

const WatchGitignoreRule = struct {
    pattern: []const u8,
    dir_only: bool,
    anchored: bool,
};

fn isWatchIgnoredDirName(name: []const u8) bool {
    if (name.len == 0) return true;
    if (std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..")) return true;
    if (name[0] == '.' and !std.mem.eql(u8, name, ".github")) return true;

    const ignored = [_][]const u8{
        "node_modules",
        "__pycache__",
        "zig-out",
        "target",
        "dist",
        "build",
        "out",
        "venv",
        "coverage",
        "vendor",
    };
    for (ignored) |ig| {
        if (std.mem.eql(u8, name, ig)) return true;
    }
    return false;
}

fn isWatchCandidateFileName(name: []const u8) bool {
    if (name.len == 0 or name[0] == '.') return false;
    const dot_idx = std.mem.lastIndexOfScalar(u8, name, '.');
    if (dot_idx == null) {
        return std.mem.eql(u8, name, "Makefile") or
            std.mem.eql(u8, name, "Dockerfile") or
            std.ascii.eqlIgnoreCase(name, "README") or
            std.ascii.eqlIgnoreCase(name, "LICENSE");
    }
    const ext = name[dot_idx.?..];
    const allowed_exts = [_][]const u8{
        ".md",   ".mdx", ".markdown", ".txt",  ".rst",  ".adoc",
        ".zig",  ".py",  ".ts",       ".mts",  ".cts",  ".tsx",
        ".js",   ".mjs", ".cjs",      ".jsx",  ".go",   ".rs",
        ".java", ".kt",  ".swift",    ".c",    ".h",    ".cc",
        ".cpp",  ".cxx", ".hpp",      ".rb",   ".sh",   ".bash",
        ".zsh",  ".sql", ".cypher",   ".toml", ".yaml", ".yml",
        ".json",
    };
    if (std.mem.eql(u8, name, "package-lock.json") or
        std.mem.eql(u8, name, "pnpm-lock.yaml") or
        std.mem.eql(u8, name, "Cargo.lock"))
    {
        return false;
    }
    for (allowed_exts) |allowed| {
        if (std.ascii.eqlIgnoreCase(ext, allowed)) return true;
    }
    return false;
}

fn matchesWatchWildcard(pattern: []const u8, text: []const u8) bool {
    if (std.mem.eql(u8, pattern, "*")) return true;
    if (std.mem.indexOfScalar(u8, pattern, '*')) |star| {
        const prefix = pattern[0..star];
        const suffix = pattern[star + 1 ..];
        if (std.mem.indexOfScalar(u8, suffix, '*') == null) {
            return text.len >= prefix.len + suffix.len and
                std.mem.startsWith(u8, text, prefix) and
                std.mem.endsWith(u8, text, suffix);
        }
    }
    return std.mem.eql(u8, pattern, text);
}

fn isWatchGitignored(rel_path: []const u8, basename: []const u8, is_dir: bool, rules: []const WatchGitignoreRule) bool {
    for (rules) |rule| {
        if (rule.dir_only and !is_dir) continue;
        if (rule.anchored or std.mem.indexOfScalar(u8, rule.pattern, '/') != null) {
            if (matchesWatchWildcard(rule.pattern, rel_path)) return true;
            if (std.mem.startsWith(u8, rel_path, rule.pattern) and
                rel_path.len > rule.pattern.len and
                rel_path[rule.pattern.len] == '/')
            {
                return true;
            }
        } else {
            if (matchesWatchWildcard(rule.pattern, basename)) return true;
        }
    }
    return false;
}

fn loadWatchGitignore(
    allocator: Allocator,
    root_dir: []const u8,
    rules: *std.ArrayList(WatchGitignoreRule),
) !void {
    const path = try std.fs.path.join(allocator, &.{ root_dir, ".gitignore" });
    const file = compat.fs.cwd().openFile(path, .{}) catch return;
    defer file.close();
    const raw = file.readToEndAlloc(allocator, 256 * 1024) catch return;

    var lines = std.mem.splitScalar(u8, raw, '\n');
    while (lines.next()) |raw_line| {
        var line = std.mem.trim(u8, raw_line, " \t\r");
        if (line.len == 0 or line[0] == '#' or line[0] == '!') continue;

        var anchored = false;
        if (line[0] == '/') {
            anchored = true;
            line = line[1..];
        }
        var dir_only = false;
        if (line.len > 0 and line[line.len - 1] == '/') {
            dir_only = true;
            line = line[0 .. line.len - 1];
        }
        if (line.len == 0) continue;
        try rules.append(allocator, .{
            .pattern = line,
            .dir_only = dir_only,
            .anchored = anchored,
        });
    }
}

fn walkFingerprintRecursive(
    allocator: Allocator,
    root_dir: []const u8,
    rel_prefix: []const u8,
    rules: []const WatchGitignoreRule,
    fp: *DirFingerprint,
) !void {
    const dir_fs_path = if (rel_prefix.len == 0)
        root_dir
    else
        try std.fs.path.join(allocator, &.{ root_dir, rel_prefix });

    var dir = openWatchIterDir(dir_fs_path) catch return;
    defer closeWatchIterDir(&dir);

    var subdirs: std.ArrayList([]const u8) = .empty;
    var iter = dir.iterate();
    while ((if (has_io_fs) iter.next(compat.io) else iter.next()) catch null) |entry| {
        const name = entry.name;
        if (name.len == 0) continue;

        switch (entry.kind) {
            .directory => {
                if (isWatchIgnoredDirName(name)) continue;
                const rel_path = if (rel_prefix.len == 0)
                    try allocator.dupe(u8, name)
                else
                    try std.fmt.allocPrint(allocator, "{s}/{s}", .{ rel_prefix, name });
                if (isWatchGitignored(rel_path, name, true, rules)) continue;
                try subdirs.append(allocator, rel_path);
            },
            .file => {
                if (!isWatchCandidateFileName(name)) continue;
                const rel_path = if (rel_prefix.len == 0)
                    try allocator.dupe(u8, name)
                else
                    try std.fmt.allocPrint(allocator, "{s}/{s}", .{ rel_prefix, name });
                if (isWatchGitignored(rel_path, name, false, rules)) continue;

                const full_path = try std.fs.path.join(allocator, &.{ root_dir, rel_path });
                const st = compat.fs.cwd().statFile(full_path) catch continue;
                const sz: u64 = @intCast(st.size);
                const mtime_ns: i128 = if (has_io_fs)
                    @intCast(st.mtime.toNanoseconds())
                else
                    st.mtime;

                fp.file_count += 1;
                fp.sum_size_bytes +%= sz;
                if (fp.file_count == 1 or mtime_ns > fp.max_mtime_ns) {
                    fp.max_mtime_ns = mtime_ns;
                }

                var hasher = std.hash.Wyhash.init(0x9e3779b97f4a7c15);
                hasher.update(rel_path);
                hasher.update(&[_]u8{0});
                hasher.update(std.mem.asBytes(&sz));
                hasher.update(std.mem.asBytes(&mtime_ns));
                fp.tree_hash ^= hasher.final();
            },
            else => {},
        }
    }

    for (subdirs.items) |sub_rel| {
        try walkFingerprintRecursive(allocator, root_dir, sub_rel, rules, fp);
    }
}

/// Compute `(file_count, max_mtime_ns, sum_size_bytes, tree_hash)` over indexable files
/// in `root_dir` without reading file contents or locking the database.
pub fn computeDirFingerprint(
    allocator: Allocator,
    root_dir: []const u8,
    respect_gitignore: bool,
) !DirFingerprint {
    if (is_wasi) return .{};
    const trimmed = std.mem.trim(u8, root_dir, " \t\r\n");
    if (trimmed.len == 0) return error.InvalidArgument;

    var root_handle = try openWatchIterDir(trimmed);
    closeWatchIterDir(&root_handle);

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var rules: std.ArrayList(WatchGitignoreRule) = .empty;
    if (respect_gitignore) {
        loadWatchGitignore(a, trimmed, &rules) catch {};
    }

    var fp = DirFingerprint{};
    try walkFingerprintRecursive(a, trimmed, "", rules.items, &fp);
    return fp;
}

/// Live background directory watcher thread with lock-free fingerprint polling.
/// Only acquires `rwlock.lock()` when the filesystem fingerprint actually changed.
pub const LiveDirWatcher = struct {
    allocator: Allocator,
    db: *Database,
    dir_path: []u8,
    options: indexer_mod.IndexOptions,
    interval_ms: u64,
    rwlock: *compat.RwLock,
    stop_flag: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    polls_completed: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    reindexed_passes: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    fp_mutex: compat.Mutex = .{},
    last_fingerprint: DirFingerprint,
    thread: ?std.Thread = null,

    pub fn initUnstarted(
        allocator: Allocator,
        db: *Database,
        dir_path: []const u8,
        options: indexer_mod.IndexOptions,
        interval_ms: u64,
        rwlock: *compat.RwLock,
    ) !*LiveDirWatcher {
        const self = try allocator.create(LiveDirWatcher);
        errdefer allocator.destroy(self);
        const dir_copy = try allocator.dupe(u8, dir_path);
        errdefer allocator.free(dir_copy);

        const initial_fp = computeDirFingerprint(allocator, dir_copy, options.respect_gitignore) catch DirFingerprint{};
        self.* = .{
            .allocator = allocator,
            .db = db,
            .dir_path = dir_copy,
            .options = options,
            .interval_ms = if (interval_ms > 0) interval_ms else 2000,
            .rwlock = rwlock,
            .last_fingerprint = initial_fp,
        };
        return self;
    }

    pub fn start(
        allocator: Allocator,
        db: *Database,
        dir_path: []const u8,
        options: indexer_mod.IndexOptions,
        interval_ms: u64,
        rwlock: *compat.RwLock,
    ) !*LiveDirWatcher {
        const self = try initUnstarted(allocator, db, dir_path, options, interval_ms, rwlock);
        errdefer {
            allocator.free(self.dir_path);
            allocator.destroy(self);
        }
        self.thread = try std.Thread.spawn(.{}, workerLoop, .{self});
        return self;
    }

    pub fn stop(self: *LiveDirWatcher) void {
        self.stop_flag.store(true, .release);
        if (self.thread) |t| t.join();
        self.allocator.free(self.dir_path);
        self.allocator.destroy(self);
    }

    pub fn refreshFingerprint(self: *LiveDirWatcher) void {
        const fp = computeDirFingerprint(self.allocator, self.dir_path, self.options.respect_gitignore) catch return;
        self.fp_mutex.lock();
        self.last_fingerprint = fp;
        self.fp_mutex.unlock();
    }

    /// Perform a single fingerprint check without locking `rwlock`, acquiring `rwlock.lock()`
    /// and running `runWatchIndexPass` ONLY if the directory fingerprint changed.
    pub fn pollOnce(self: *LiveDirWatcher) !bool {
        const current_fp = try computeDirFingerprint(self.allocator, self.dir_path, self.options.respect_gitignore);
        self.fp_mutex.lock();
        const unchanged = current_fp.eql(self.last_fingerprint);
        self.fp_mutex.unlock();

        if (unchanged) {
            _ = self.polls_completed.fetchAdd(1, .monotonic);
            return false;
        }

        self.rwlock.lock();
        defer self.rwlock.unlock();

        _ = try runWatchIndexPass(self.allocator, self.db, self.dir_path, self.options);
        const post_fp = computeDirFingerprint(self.allocator, self.dir_path, self.options.respect_gitignore) catch current_fp;
        self.fp_mutex.lock();
        self.last_fingerprint = post_fp;
        self.fp_mutex.unlock();

        _ = self.reindexed_passes.fetchAdd(1, .monotonic);
        _ = self.polls_completed.fetchAdd(1, .monotonic);
        return true;
    }

    fn workerLoop(self: *LiveDirWatcher) void {
        const chunk_ms: u64 = @min(self.interval_ms, 50);
        while (!self.stop_flag.load(.acquire)) {
            var slept_ms: u64 = 0;
            while (slept_ms < self.interval_ms and !self.stop_flag.load(.acquire)) {
                const step_ms = @min(chunk_ms, self.interval_ms - slept_ms);
                compat.sleep(step_ms * std.time.ns_per_ms);
                slept_ms += step_ms;
            }
            if (self.stop_flag.load(.acquire)) break;
            _ = self.pollOnce() catch {};
        }
    }
};

const SessionContext = struct {
    allocator: Allocator,
    sandboxes: std.StringHashMapUnmanaged(*Database) = .empty,

    fn init(allocator: Allocator) SessionContext {
        return .{ .allocator = allocator };
    }

    fn deinit(self: *SessionContext) void {
        var it = self.sandboxes.iterator();
        while (it.next()) |entry| {
            entry.value_ptr.*.close();
            self.allocator.free(entry.key_ptr.*);
        }
        self.sandboxes.deinit(self.allocator);
    }
};

fn effectiveEmbedModel(args_opt: ?std.json.ObjectMap, options: ServeOptions) ?[]const u8 {
    if (args_opt) |a| {
        if (a.get("embed_model")) |v| {
            if (v == .string) {
                const s = std.mem.trim(u8, v.string, " \t\r\n");
                if (s.len == 0 or std.ascii.eqlIgnoreCase(s, "none") or std.ascii.eqlIgnoreCase(s, "off")) {
                    return null;
                }
                return s;
            }
        }
        if (a.get("use_local_embed")) |v| {
            if (v == .bool and v.bool) {
                return options.embed_model orelse "bge-small";
            }
        }
    }
    if (options.embed_model) |m| {
        const s = std.mem.trim(u8, m, " \t\r\n");
        if (s.len > 0) return s;
    }
    if (std.c.getenv("LATTICE_EMBED_MODEL")) |env_ptr| {
        const env_s = std.mem.trim(u8, std.mem.span(env_ptr), " \t\r\n");
        if (env_s.len > 0) return env_s;
    }
    return null;
}

inline fn lockShared(rwlock: ?*compat.RwLock) void {
    if (rwlock) |lk| lk.lockShared();
}

inline fn unlockShared(rwlock: ?*compat.RwLock) void {
    if (rwlock) |lk| lk.unlockShared();
}

inline fn lockExclusive(rwlock: ?*compat.RwLock) void {
    if (rwlock) |lk| lk.lock();
}

inline fn unlockExclusive(rwlock: ?*compat.RwLock) void {
    if (rwlock) |lk| lk.unlock();
}

fn startsWithWordIgnoreCase(text: []const u8, word: []const u8) bool {
    const trimmed = std.mem.trimStart(u8, text, " \t\r\n");
    if (trimmed.len < word.len) return false;
    if (!std.ascii.eqlIgnoreCase(trimmed[0..word.len], word)) return false;
    if (trimmed.len == word.len) return true;
    return std.ascii.isWhitespace(trimmed[word.len]);
}

const Framing = enum {
    newline,
    content_length,
};

pub const InputStream = struct {
    ctx: *anyopaque,
    readFn: *const fn (ctx: *anyopaque, dest: []u8) anyerror!usize,
    buf: [8192]u8 = undefined,
    pos: usize = 0,
    end: usize = 0,
    eof: bool = false,

    pub fn fromIoFile(file_ctx: *IoFileCtx) InputStream {
        return .{
            .ctx = file_ctx,
            .readFn = IoFileCtx.read,
        };
    }

    pub fn fromSlice(slice_ctx: *SliceCtx) InputStream {
        return .{
            .ctx = slice_ctx,
            .readFn = SliceCtx.read,
        };
    }

    fn readByte(self: *InputStream) !?u8 {
        if (self.pos >= self.end) {
            if (self.eof) return null;
            const n = self.readFn(self.ctx, &self.buf) catch |err| switch (err) {
                error.EndOfStream => {
                    self.eof = true;
                    return null;
                },
                else => return err,
            };
            if (n == 0) {
                self.eof = true;
                return null;
            }
            self.pos = 0;
            self.end = n;
        }
        const b = self.buf[self.pos];
        self.pos += 1;
        return b;
    }

    fn readExact(self: *InputStream, dest: []u8) !bool {
        var filled: usize = 0;
        while (filled < dest.len) {
            const b = (try self.readByte()) orelse return false;
            dest[filled] = b;
            filled += 1;
        }
        return true;
    }

    fn readLineAlloc(self: *InputStream, allocator: Allocator, max_bytes: usize) !?[]u8 {
        var line: std.ArrayList(u8) = .empty;
        errdefer line.deinit(allocator);

        while (true) {
            const b = (try self.readByte()) orelse {
                if (line.items.len == 0) {
                    line.deinit(allocator);
                    return null;
                }
                return try line.toOwnedSlice(allocator);
            };
            if (b == '\n') {
                if (line.items.len > 0 and line.items[line.items.len - 1] == '\r') {
                    _ = line.pop();
                }
                return try line.toOwnedSlice(allocator);
            }
            if (line.items.len >= max_bytes) return error.MessageTooLarge;
            try line.append(allocator, b);
        }
    }
};

pub const IoFileCtx = struct {
    io: std.Io,
    file: std.Io.File,

    pub fn read(ctx: *anyopaque, dest: []u8) anyerror!usize {
        const self: *IoFileCtx = @ptrCast(@alignCast(ctx));
        return self.file.readStreaming(self.io, &.{dest});
    }
};

pub const SliceCtx = struct {
    data: []const u8,
    offset: usize = 0,

    pub fn read(ctx: *anyopaque, dest: []u8) anyerror!usize {
        const self: *SliceCtx = @ptrCast(@alignCast(ctx));
        if (self.offset >= self.data.len) return 0;
        const take = @min(dest.len, self.data.len - self.offset);
        @memcpy(dest[0..take], self.data[self.offset .. self.offset + take]);
        self.offset += take;
        return take;
    }
};

const IncomingMessage = struct {
    payload: []u8,
    framing: Framing,
};

const max_message_bytes: usize = 16 * 1024 * 1024;

pub const JsonBuf = struct {
    list: std.ArrayList(u8) = .empty,
    allocator: Allocator,

    pub fn init(allocator: Allocator) JsonBuf {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *JsonBuf) void {
        self.list.deinit(self.allocator);
    }

    pub fn writeByte(self: *JsonBuf, b: u8) !void {
        try self.list.append(self.allocator, b);
    }

    pub fn writeAll(self: *JsonBuf, bytes: []const u8) !void {
        try self.list.appendSlice(self.allocator, bytes);
    }

    pub fn print(self: *JsonBuf, comptime fmt: []const u8, args: anytype) !void {
        var stack_buf: [256]u8 = undefined;
        if (std.fmt.bufPrint(&stack_buf, fmt, args)) |s| {
            try self.list.appendSlice(self.allocator, s);
        } else |_| {
            const s = try std.fmt.allocPrint(self.allocator, fmt, args);
            defer self.allocator.free(s);
            try self.list.appendSlice(self.allocator, s);
        }
    }

    pub fn toOwnedSlice(self: *JsonBuf) ![]u8 {
        return self.list.toOwnedSlice(self.allocator);
    }

    pub fn flush(_: *JsonBuf) !void {}
};

fn readNextMessage(allocator: Allocator, input: *InputStream) !?IncomingMessage {
    while (true) {
        const line = (try input.readLineAlloc(allocator, max_message_bytes)) orelse return null;
        const trimmed = std.mem.trim(u8, line, " \t\r");
        if (trimmed.len == 0) {
            allocator.free(line);
            continue;
        }

        if (trimmed[0] == '{' or trimmed[0] == '[') {
            if (trimmed.ptr == line.ptr and trimmed.len == line.len) {
                return .{ .payload = line, .framing = .newline };
            }
            const copy = try allocator.dupe(u8, trimmed);
            allocator.free(line);
            return .{ .payload = copy, .framing = .newline };
        }

        const prefix = "content-length:";
        if (trimmed.len >= prefix.len and std.ascii.eqlIgnoreCase(trimmed[0..prefix.len], prefix)) {
            const len_str = std.mem.trim(u8, trimmed[prefix.len..], " \t");
            const content_len = std.fmt.parseInt(usize, len_str, 10) catch {
                allocator.free(line);
                return error.InvalidHeader;
            };
            allocator.free(line);
            if (content_len > max_message_bytes) return error.MessageTooLarge;

            // Consume remaining headers until empty line.
            while (true) {
                const hdr = (try input.readLineAlloc(allocator, 8192)) orelse return null;
                const hdr_trimmed = std.mem.trim(u8, hdr, " \t\r");
                const is_empty = hdr_trimmed.len == 0;
                allocator.free(hdr);
                if (is_empty) break;
            }

            const body = try allocator.alloc(u8, content_len);
            errdefer allocator.free(body);
            if (!(try input.readExact(body))) {
                allocator.free(body);
                return null;
            }
            return .{ .payload = body, .framing = .content_length };
        }

        // Ignore unknown header lines before Content-Length, or reject invalid input cleanly.
        allocator.free(line);
    }
}

fn writeFramedResponse(stdout: anytype, framing: Framing, payload: []const u8) !void {
    switch (framing) {
        .newline => {
            try stdout.writeAll(payload);
            try stdout.writeAll("\n");
        },
        .content_length => {
            try stdout.print("Content-Length: {d}\r\n\r\n", .{payload.len});
            try stdout.writeAll(payload);
        },
    }
    try stdout.flush();
}

pub fn writeJsonString(writer: anytype, s: []const u8) !void {
    try writer.writeByte('"');
    for (s) |c| {
        switch (c) {
            '"' => try writer.writeAll("\\\""),
            '\\' => try writer.writeAll("\\\\"),
            '\x08' => try writer.writeAll("\\b"),
            '\x0c' => try writer.writeAll("\\f"),
            '\n' => try writer.writeAll("\\n"),
            '\r' => try writer.writeAll("\\r"),
            '\t' => try writer.writeAll("\\t"),
            else => {
                if (c < 0x20) {
                    try writer.print("\\u00{x:0>2}", .{c});
                } else {
                    try writer.writeByte(c);
                }
            },
        }
    }
    try writer.writeByte('"');
}

fn writeJsonValue(writer: anytype, val: std.json.Value) !void {
    switch (val) {
        .null => try writer.writeAll("null"),
        .bool => |b| try writer.writeAll(if (b) "true" else "false"),
        .integer => |i| try writer.print("{d}", .{i}),
        .float => |f| {
            if (std.math.isFinite(f)) {
                try writer.print("{d}", .{f});
            } else {
                try writer.writeAll("null");
            }
        },
        .number_string => |s| try writer.writeAll(s),
        .string => |s| try writeJsonString(writer, s),
        .array => |arr| {
            try writer.writeByte('[');
            for (arr.items, 0..) |item, i| {
                if (i > 0) try writer.writeByte(',');
                try writeJsonValue(writer, item);
            }
            try writer.writeByte(']');
        },
        .object => |obj| {
            try writer.writeByte('{');
            var it = obj.iterator();
            var first = true;
            while (it.next()) |entry| {
                if (!first) try writer.writeByte(',');
                first = false;
                try writeJsonString(writer, entry.key_ptr.*);
                try writer.writeByte(':');
                try writeJsonValue(writer, entry.value_ptr.*);
            }
            try writer.writeByte('}');
        },
    }
}

pub fn writePropertyValueJson(writer: anytype, val: PropertyValue, include_vectors: bool) !void {
    switch (val) {
        .null_val => try writer.writeAll("null"),
        .bool_val => |b| try writer.writeAll(if (b) "true" else "false"),
        .int_val => |i| try writer.print("{d}", .{i}),
        .float_val => |f| {
            if (std.math.isFinite(f)) {
                try writer.print("{d}", .{f});
            } else {
                try writer.writeAll("null");
            }
        },
        .string_val => |s| try writeJsonString(writer, s),
        .bytes_val => |b| {
            try writer.print("{{\"_type\":\"bytes\",\"length\":{d}}}", .{b.len});
        },
        .vector_val => |v| {
            if (include_vectors) {
                try writer.writeByte('[');
                for (v, 0..) |elem, i| {
                    if (i > 0) try writer.writeByte(',');
                    if (std.math.isFinite(elem)) {
                        try writer.print("{d}", .{elem});
                    } else {
                        try writer.writeAll("0");
                    }
                }
                try writer.writeByte(']');
            } else {
                try writer.print("{{\"_type\":\"vector\",\"dimensions\":{d}}}", .{v.len});
            }
        },
        .list_val => |items| {
            try writer.writeByte('[');
            for (items, 0..) |item, i| {
                if (i > 0) try writer.writeByte(',');
                try writePropertyValueJson(writer, item, include_vectors);
            }
            try writer.writeByte(']');
        },
        .map_val => |entries| {
            try writer.writeByte('{');
            for (entries, 0..) |entry, i| {
                if (i > 0) try writer.writeByte(',');
                try writeJsonString(writer, entry.key);
                try writer.writeByte(':');
                try writePropertyValueJson(writer, entry.value, include_vectors);
            }
            try writer.writeByte('}');
        },
        .span_val => |sp| try writer.print(
            "{{\"_type\":\"span\",\"blob_id\":{d},\"offset\":{d},\"length\":{d}}}",
            .{ sp.blob_id, sp.offset, sp.length },
        ),
    }
}

pub fn writeHydratedNodeJson(
    writer: anytype,
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    include_vectors: bool,
) !void {
    const labels = try db.getNodeLabelsInTxn(txn, node_id);
    defer {
        for (labels) |lbl| db.allocator.free(lbl);
        db.allocator.free(labels);
    }
    const props = try db.getNodePropertiesInTxn(txn, node_id);
    defer db.freePropertyEntries(props);

    try writer.print("{{\"_type\":\"node\",\"id\":{d},\"labels\":[", .{node_id});
    for (labels, 0..) |lbl, i| {
        if (i > 0) try writer.writeByte(',');
        try writeJsonString(writer, lbl);
    }
    try writer.writeAll("],\"properties\":{");
    for (props, 0..) |prop, i| {
        if (i > 0) try writer.writeByte(',');
        try writeJsonString(writer, prop.key);
        try writer.writeByte(':');
        try writePropertyValueJson(writer, prop.value, include_vectors);
    }
    try writer.writeAll("}}");
}

pub fn writeHydratedEdgeJson(
    writer: anytype,
    db: *Database,
    txn: ?*Transaction,
    edge_id: EdgeId,
    include_vectors: bool,
) !void {
    var edge_opt = try db.getEdgeInTxn(txn, edge_id);
    if (edge_opt) |*edge| {
        defer edge.deinit(db.allocator);
        const type_name = db.symbol_table.resolve(edge.edge_type) catch try db.allocator.dupe(u8, "UNKNOWN");
        defer db.allocator.free(type_name);
        const props = try db.getEdgePropertiesInTxn(txn, edge_id);
        defer db.freePropertyEntries(props);

        try writer.print(
            "{{\"_type\":\"edge\",\"id\":{d},\"source\":{d},\"target\":{d},\"type\":",
            .{ edge_id, edge.source, edge.target },
        );
        try writeJsonString(writer, type_name);
        try writer.writeAll(",\"properties\":{");
        for (props, 0..) |prop, i| {
            if (i > 0) try writer.writeByte(',');
            try writeJsonString(writer, prop.key);
            try writer.writeByte(':');
            try writePropertyValueJson(writer, prop.value, include_vectors);
        }
        try writer.writeAll("}}");
    } else {
        try writer.print("{{\"_type\":\"edge\",\"id\":{d}}}", .{edge_id});
    }
}

pub fn writeResultValueJson(
    writer: anytype,
    db: *Database,
    txn: ?*Transaction,
    val: ResultValue,
    include_vectors: bool,
) !void {
    switch (val) {
        .null_val => try writer.writeAll("null"),
        .bool_val => |b| try writer.writeAll(if (b) "true" else "false"),
        .int_val => |i| try writer.print("{d}", .{i}),
        .float_val => |f| {
            if (std.math.isFinite(f)) {
                try writer.print("{d}", .{f});
            } else {
                try writer.writeAll("null");
            }
        },
        .string_val => |s| try writeJsonString(writer, s),
        .node_id => |nid| try writeHydratedNodeJson(writer, db, txn, nid, include_vectors),
        .edge_id => |eid| try writeHydratedEdgeJson(writer, db, txn, eid, include_vectors),
        .bytes_val => |b| try writer.print("{{\"_type\":\"bytes\",\"length\":{d}}}", .{b.len}),
        .vector_val => |v| {
            if (include_vectors) {
                try writer.writeByte('[');
                for (v, 0..) |elem, i| {
                    if (i > 0) try writer.writeByte(',');
                    if (std.math.isFinite(elem)) {
                        try writer.print("{d}", .{elem});
                    } else {
                        try writer.writeAll("0");
                    }
                }
                try writer.writeByte(']');
            } else {
                try writer.print("{{\"_type\":\"vector\",\"dimensions\":{d}}}", .{v.len});
            }
        },
        .list_val => |list| {
            try writer.writeByte('[');
            for (list, 0..) |item, i| {
                if (i > 0) try writer.writeByte(',');
                try writeResultValueJson(writer, db, txn, item, include_vectors);
            }
            try writer.writeByte(']');
        },
        .map_val => |entries| {
            try writer.writeByte('{');
            for (entries, 0..) |entry, i| {
                if (i > 0) try writer.writeByte(',');
                try writeJsonString(writer, entry.key);
                try writer.writeByte(':');
                try writeResultValueJson(writer, db, txn, entry.value, include_vectors);
            }
            try writer.writeByte('}');
        },
        .span_val => |sp| try writer.print(
            "{{\"_type\":\"span\",\"blob_id\":{d},\"offset\":{d},\"length\":{d}}}",
            .{ sp.blob_id, sp.offset, sp.length },
        ),
    }
}

pub fn jsonToPropertyValue(allocator: Allocator, val: std.json.Value) !PropertyValue {
    return switch (val) {
        .null => .{ .null_val = {} },
        .bool => |b| .{ .bool_val = b },
        .integer => |i| .{ .int_val = i },
        .float => |f| .{ .float_val = f },
        .number_string => |s| blk: {
            if (std.fmt.parseInt(i64, s, 10)) |i| break :blk .{ .int_val = i } else |_| {}
            const f = try std.fmt.parseFloat(f64, s);
            break :blk .{ .float_val = f };
        },
        .string => |s| .{ .string_val = try allocator.dupe(u8, s) },
        .array => |arr| blk: {
            var items = try allocator.alloc(PropertyValue, arr.items.len);
            var initialized: usize = 0;
            errdefer {
                for (items[0..initialized]) |*it| it.deinit(allocator);
                allocator.free(items);
            }
            for (arr.items, 0..) |elem, idx| {
                items[idx] = try jsonToPropertyValue(allocator, elem);
                initialized += 1;
            }
            break :blk .{ .list_val = items };
        },
        .object => |obj| blk: {
            var entries = try allocator.alloc(PropertyValue.MapEntry, obj.count());
            var initialized: usize = 0;
            errdefer {
                for (entries[0..initialized]) |*entry| {
                    allocator.free(entry.key);
                    entry.value.deinit(allocator);
                }
                allocator.free(entries);
            }
            var it = obj.iterator();
            while (it.next()) |kv| {
                const k = try allocator.dupe(u8, kv.key_ptr.*);
                errdefer allocator.free(k);
                const v = try jsonToPropertyValue(allocator, kv.value_ptr.*);
                entries[initialized] = .{ .key = k, .value = v };
                initialized += 1;
            }
            break :blk .{ .map_val = entries };
        },
    };
}

fn jsonNumberToF32(val: std.json.Value) ?f32 {
    return switch (val) {
        .integer => |i| @floatFromInt(i),
        .float => |f| @floatCast(f),
        .number_string => |s| std.fmt.parseFloat(f32, s) catch null,
        else => null,
    };
}

fn jsonNumberToI64(val: std.json.Value) ?i64 {
    return switch (val) {
        .integer => |i| i,
        .float => |f| @intFromFloat(f),
        .number_string => |s| std.fmt.parseInt(i64, s, 10) catch null,
        else => null,
    };
}

pub fn buildSchemaJson(allocator: Allocator, db: *Database, read_only: bool) ![]u8 {
    var out = JsonBuf.init(allocator);
    errdefer out.deinit();
    const w = &out;

    const labels = try db.getAllLabels();
    defer db.freeLabelInfos(labels);

    const edge_types = try db.getAllEdgeTypes();
    defer db.freeEdgeTypeInfos(edge_types);

    const prop_indexes = try db.propertyIndexes(allocator);
    defer Database.freePropertyIndexes(allocator, prop_indexes);

    const scoped_vecs = try db.listNodeVectorIndexes(allocator);
    defer Database.freeNodeVectorIndexInfos(allocator, scoped_vecs);

    const feed = try db.changefeedStatus();
    var policy_buf: [48]u8 = undefined;
    const policy = feed.retention.format(&policy_buf);

    try w.print(
        "{{\"read_only\":{},\"node_count\":{d},\"edge_count\":{d},\"labels\":[",
        .{ read_only, db.nodeCount(), db.edgeCount() },
    );
    for (labels, 0..) |lbl, i| {
        if (i > 0) try w.writeByte(',');
        try w.writeAll("{\"name\":");
        try writeJsonString(w, lbl.name);
        try w.print(",\"count\":{d}}}", .{lbl.count});
    }
    try w.writeAll("],\"relationship_types\":[");
    for (edge_types, 0..) |et, i| {
        if (i > 0) try w.writeByte(',');
        try w.writeAll("{\"name\":");
        try writeJsonString(w, et.name);
        try w.print(",\"count\":{d}}}", .{et.count});
    }
    try w.writeAll("],\"property_indexes\":[");
    for (prop_indexes, 0..) |idx, i| {
        if (i > 0) try w.writeByte(',');
        try w.print("{{\"entity\":\"{s}\",\"scope\":", .{if (idx.kind == .node) "node" else "relationship"});
        try writeJsonString(w, idx.scope);
        try w.writeAll(",\"property\":");
        try writeJsonString(w, idx.property);
        try w.print(",\"encoding\":\"{s}\"}}", .{idx.encoding.name()});
    }
    try w.writeAll("],\"fts_indexes\":[");
    {
        var idx_res = try db.query("CALL db.indexes()");
        defer idx_res.deinit();
        var fts_i: usize = 0;
        for (idx_res.rows) |row| {
            if (row.values.len >= 4 and row.values[0] == .string_val and
                std.mem.eql(u8, row.values[0].string_val, "fulltext"))
            {
                if (fts_i > 0) try w.writeByte(',');
                fts_i += 1;
                try w.writeAll("{\"entity\":");
                try writeJsonString(w, row.values[1].string_val);
                try w.writeAll(",\"scope\":");
                try writeJsonString(w, row.values[2].string_val);
                try w.writeAll(",\"property\":");
                try writeJsonString(w, row.values[3].string_val);
                try w.writeByte('}');
            }
        }
    }
    try w.writeAll("],\"vector_indexes\":[");
    var vec_written: usize = 0;
    if (db.vectorConfig()) |global_cfg| {
        if (db.hasPersistedVectorIndex()) {
            try w.print(
                "{{\"scope\":\"*\",\"property\":\"embedding\",\"dimensions\":{d},\"metric\":\"{s}\",\"m\":{d},\"ef_construction\":{d}}}",
                .{ global_cfg.dimensions, global_cfg.metric.name(), global_cfg.m, global_cfg.ef_construction },
            );
            vec_written += 1;
        }
    }
    for (scoped_vecs) |sv| {
        if (vec_written > 0) try w.writeByte(',');
        vec_written += 1;
        try w.writeAll("{\"scope\":");
        try writeJsonString(w, sv.label);
        try w.writeAll(",\"property\":");
        try writeJsonString(w, sv.property);
        try w.print(
            ",\"dimensions\":{d},\"metric\":\"{s}\",\"m\":{d},\"ef_construction\":{d}}}",
            .{ sv.dimensions, sv.metric.name(), sv.m, sv.ef_construction },
        );
    }
    try w.writeAll("],\"changefeed\":{\"retention\":");
    try writeJsonString(w, policy);
    try w.print(
        ",\"oldest_sequence\":{d},\"last_sequence\":{d}}}}}",
        .{ feed.oldest_sequence orelse 0, feed.last_sequence },
    );

    return try out.toOwnedSlice();
}

pub fn serve(
    allocator: Allocator,
    db: *Database,
    input: *InputStream,
    stdout: anytype,
    stderr: anytype,
    options: ServeOptions,
) !void {
    _ = stderr;
    var session = SessionContext.init(allocator);
    defer session.deinit();

    while (try readNextMessage(allocator, input)) |msg| {
        defer allocator.free(msg.payload);

        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const a = arena.allocator();

        const response_opt = handleRawMessage(a, db, &session, msg.payload, options) catch |err| blk: {
            var err_buf = JsonBuf.init(a);
            const ew = &err_buf;
            try ew.writeAll("{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32603,\"message\":");
            try writeJsonString(ew, @errorName(err));
            try ew.writeAll("}}");
            break :blk try err_buf.toOwnedSlice();
        };

        if (response_opt) |resp_bytes| {
            try writeFramedResponse(stdout, msg.framing, resp_bytes);
        }
    }
}

fn handleRawMessage(
    allocator: Allocator,
    db: *Database,
    session: *SessionContext,
    raw_json: []const u8,
    options: ServeOptions,
) !?[]u8 {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, raw_json, .{}) catch {
        return try buildJsonRpcError(allocator, null, -32700, "Parse error: invalid JSON");
    };
    const root = parsed.value;
    if (root != .object) {
        return try buildJsonRpcError(allocator, null, -32600, "Invalid Request: expected JSON object");
    }

    const id_opt = root.object.get("id");
    const method_val = root.object.get("method") orelse {
        if (id_opt == null) return null;
        return try buildJsonRpcError(allocator, id_opt, -32600, "Invalid Request: missing method");
    };
    if (method_val != .string) {
        return try buildJsonRpcError(allocator, id_opt, -32600, "Invalid Request: method must be string");
    }
    const method = method_val.string;

    // Notifications carry no id and expect no response.
    if (id_opt == null) {
        return null;
    }

    const params_opt = root.object.get("params");

    if (std.mem.eql(u8, method, "initialize")) {
        return try handleInitialize(allocator, id_opt.?, params_opt);
    } else if (std.mem.eql(u8, method, "ping")) {
        return try buildJsonRpcResultRaw(allocator, id_opt.?, "{}");
    } else if (std.mem.eql(u8, method, "tools/list")) {
        return try handleToolsList(allocator, id_opt.?, options);
    } else if (std.mem.eql(u8, method, "tools/call")) {
        return try handleToolsCall(allocator, db, session, id_opt.?, params_opt, options);
    } else if (std.mem.eql(u8, method, "resources/list")) {
        return try handleResourcesList(allocator, id_opt.?);
    } else if (std.mem.eql(u8, method, "resources/read")) {
        return try handleResourcesRead(allocator, db, id_opt.?, params_opt, options);
    } else if (std.mem.eql(u8, method, "prompts/list")) {
        return try handlePromptsList(allocator, id_opt.?);
    } else if (std.mem.eql(u8, method, "prompts/get")) {
        return try handlePromptsGet(allocator, id_opt.?, params_opt);
    } else {
        return try buildJsonRpcError(allocator, id_opt, -32601, "Method not found");
    }
}

fn buildJsonRpcError(
    allocator: Allocator,
    id_opt: ?std.json.Value,
    code: i32,
    message: []const u8,
) ![]u8 {
    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"jsonrpc\":\"2.0\",\"id\":");
    if (id_opt) |id_val| {
        try writeJsonValue(w, id_val);
    } else {
        try w.writeAll("null");
    }
    try w.print(",\"error\":{{\"code\":{d},\"message\":", .{code});
    try writeJsonString(w, message);
    try w.writeAll("}}");
    return try out.toOwnedSlice();
}

fn buildJsonRpcResultRaw(
    allocator: Allocator,
    id_val: std.json.Value,
    raw_result_json: []const u8,
) ![]u8 {
    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"jsonrpc\":\"2.0\",\"id\":");
    try writeJsonValue(w, id_val);
    try w.writeAll(",\"result\":");
    try w.writeAll(raw_result_json);
    try w.writeByte('}');
    return try out.toOwnedSlice();
}

fn buildToolTextResult(
    allocator: Allocator,
    id_val: std.json.Value,
    text: []const u8,
    is_error: bool,
) ![]u8 {
    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"jsonrpc\":\"2.0\",\"id\":");
    try writeJsonValue(w, id_val);
    try w.print(",\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":", .{});
    try writeJsonString(w, text);
    try w.print("}}],\"isError\":{}}}}}", .{is_error});
    return try out.toOwnedSlice();
}

fn handleInitialize(
    allocator: Allocator,
    id_val: std.json.Value,
    params_opt: ?std.json.Value,
) ![]u8 {
    var proto_version: []const u8 = "2024-11-05";
    if (params_opt) |p| {
        if (p == .object) {
            if (p.object.get("protocolVersion")) |pv| {
                if (pv == .string) {
                    if (std.mem.eql(u8, pv.string, "2025-06-18") or
                        std.mem.eql(u8, pv.string, "2025-03-26") or
                        std.mem.eql(u8, pv.string, "2024-11-05"))
                    {
                        proto_version = pv.string;
                    }
                }
            }
        }
    }

    var res = JsonBuf.init(allocator);
    const w = &res;
    try w.writeAll("{\"protocolVersion\":");
    try writeJsonString(w, proto_version);
    try w.writeAll(",\"capabilities\":{\"tools\":{},\"resources\":{},\"prompts\":{}},\"serverInfo\":{\"name\":\"latticedb\",\"version\":");
    try writeJsonString(w, lattice.VERSION);
    try w.writeAll("},\"instructions\":\"Single-file embedded LatticeDB property graph, BM25/fuzzy full-text search, scoped two-tier HNSW vector search, and temporal agent memory server. Use lattice_schema to inspect the graph, lattice_remember/lattice_recall for temporal facts and context, lattice_search for fast BM25/fuzzy/vector lookups, and lattice_query for full Cypher (<=> vector distance, @@ BM25 search, rrf() rank fusion).\"}");
    return try buildJsonRpcResultRaw(allocator, id_val, res.list.items);
}

fn handleToolsList(
    allocator: Allocator,
    id_val: std.json.Value,
    options: ServeOptions,
) ![]u8 {
    var res = JsonBuf.init(allocator);
    const w = &res;
    try w.writeAll("{\"tools\":[");

    // 1. lattice_schema
    try w.writeAll(
        \\{"name":"lattice_schema","description":"Inspect database labels, relationship types, node/edge counts, property indexes, full-text indexes, scoped/global HNSW vector indexes, and changefeed status.","inputSchema":{"type":"object","properties":{},"additionalProperties":false}}
    );

    // 2. lattice_query
    try w.writeAll(
        \\,{"name":"lattice_query","description":"Execute a Cypher query against LatticeDB (supports MATCH, variable-length paths, <=> vector distance, @@ BM25 full-text search, rrf() hybrid fusion, EXPLAIN, PROFILE, and mutations when writable). Returned nodes and edges are automatically hydrated with their labels and properties.","inputSchema":{"type":"object","properties":{"cypher":{"type":"string","description":"Cypher query string"},"params":{"type":"object","description":"Optional bound query parameters"},"include_vectors":{"type":"boolean","description":"Include raw float vector arrays in hydrated nodes (default false)"}},"required":["cypher"]}}
    );

    // 3. lattice_search
    try w.writeAll(
        \\,{"name":"lattice_search","description":"Fast direct search over a declared BM25 full-text index (fts), typo-tolerant fuzzy index (fuzzy), or HNSW vector index (vector). Hydrates matched nodes with labels and properties.","inputSchema":{"type":"object","properties":{"mode":{"type":"string","enum":["fts","fuzzy","vector"],"description":"Search mode"},"label":{"type":"string","description":"Node label (required for fts/fuzzy and scoped vector indexes)"},"property":{"type":"string","description":"Property name (required for fts/fuzzy and scoped vector indexes)"},"query":{"type":"string","description":"Search query string (for fts/fuzzy, or hashed via hashEmbed when vector array is omitted)"},"vector":{"type":"array","items":{"type":"number"},"description":"Query embedding vector for mode=vector"},"limit":{"type":"integer","description":"Maximum hits to return (default 10)"},"ef_search":{"type":"integer","description":"Optional HNSW ef_search beam width"},"max_distance":{"type":"integer","description":"Fuzzy max Levenshtein edit distance (default 2)"},"min_term_length":{"type":"integer","description":"Fuzzy minimum term length (default 4)"}},"required":["mode"]}}
    );

    // 4. lattice_recall
    try w.writeAll(
        \\,{"name":"lattice_recall","description":"Retrieve relevant agent memories and connected graph neighborhood within a token budget. Supports BM25 + fuzzy text search, exact topic key lookup, temporal filtering (active_only, point-in-time as_of_ms, or numeric window [window_start_ms, window_end_ms]), property pre-filtering (filter_property + filter_value), Ebbinghaus recency time-decay, importance property boosting, optional native GGUF cross-encoder reranking, and Forward-Push Local PPR neighborhood expansion.","inputSchema":{"type":"object","properties":{"query":{"type":"string","description":"Natural-language or keyword search query"},"key":{"type":"string","description":"Optional canonical memory topic key"},"label":{"type":"string","description":"Optional label filter (e.g. Memory)"},"active_only":{"type":"boolean","description":"Exclude memories superseded by newer facts (default true)"},"as_of_ms":{"type":"integer","description":"Optional Unix timestamp in ms for point-in-time temporal recall"},"window_start_ms":{"type":"integer","description":"Optional temporal interval start in Unix ms"},"window_end_ms":{"type":"integer","description":"Optional temporal interval end in Unix ms"},"window_strict":{"type":"boolean","description":"Strictly restrict candidate seeds and graph expansion to nodes overlapping [window_start_ms, window_end_ms] (default false)"},"filter_property":{"type":"string","description":"Optional node property name for pre-filtered multi-tenant or scoped recall"},"filter_value":{"description":"Required property value when filter_property is provided (string, integer, float, or boolean)"},"recency_half_life_ms":{"type":"integer","description":"Optional Ebbinghaus recency half-life in ms (e.g. 604800000 for 7 days)"},"reference_time_ms":{"type":"integer","description":"Optional reference timestamp in ms for recency decay (default now)"},"importance_property":{"type":"string","description":"Optional numeric node property for importance boosting (default 'importance' when importance_weight != 0)"},"importance_weight":{"type":"number","description":"Optional importance boost weight (multiplier 1 + weight * importance)"},"rerank":{"type":"boolean","description":"Apply second-stage native GGUF cross-encoder reranking over top candidates"},"rerank_model":{"type":"string","description":"Optional GGUF reranker model alias or path"},"hops":{"type":"integer","description":"Neighborhood expansion hops 0..4 (default 1)"},"limit":{"type":"integer","description":"Max seed/ranked nodes (default 10)"},"max_tokens":{"type":"integer","description":"Approximate token budget for returned context (default 2000)"}}}}
    );

    // 5. lattice_rerank
    try w.writeAll(
        \\,{"name":"lattice_rerank","description":"Score and rank candidate documents against a query in [0.0, 1.0] using LatticeDB's native GGUF cross-encoder sequence-classification engine (Apple Accelerate AMX, Metal GPU, or SIMD).","inputSchema":{"type":"object","properties":{"query":{"type":"string","description":"Search query"},"documents":{"type":"array","items":{"type":"string"},"description":"Candidate text passages to score and rank"},"model":{"type":"string","description":"Optional GGUF reranker model alias or file path"}},"required":["query","documents"]}}
    );

    // 6. lattice_resolve_entity
    try w.writeAll(
        \\,{"name":"lattice_resolve_entity","description":"Resolve an entity name against existing graph nodes using exact/case/punctuation-folded match, alias list match, typo-tolerant Levenshtein edit distance, and optional HNSW semantic vector similarity. When writable and create_if_missing is true, atomically creates the canonical entity or records new aliases to eliminate duplicate entities.","inputSchema":{"type":"object","properties":{"label":{"type":"string","description":"Target entity label (default Entity)"},"name":{"type":"string","description":"Candidate entity name or surface form"},"name_property":{"type":"string","description":"Canonical name property (default name)"},"aliases_property":{"type":"string","description":"Aliases list property (default aliases, empty string disables)"},"vector_property":{"type":"string","description":"Optional scoped vector property name"},"vector":{"type":"array","items":{"type":"number"},"description":"Optional query embedding vector"},"max_edit_distance":{"type":"integer","description":"Maximum Levenshtein edit distance (default 2, 0 disables fuzzy)"},"max_vector_distance":{"type":"number","description":"Maximum vector distance threshold (default 0.15)"},"use_hash_embed":{"type":"boolean","description":"Use built-in hashEmbed for semantic fallback when vector is omitted"},"create_if_missing":{"type":"boolean","description":"Create canonical node when no match passes threshold (default true when writable, false when read-only)"},"record_alias":{"type":"boolean","description":"Append new surface form to aliases_property when matched via folded/fuzzy/semantic (default true)"}},"required":["name"]}}
    );

    // 7. Speculative Copy-on-Write Agent Sandboxes (fork / query / diff / discard work even on read-only DBs!)
    try w.writeAll(
        \\,{"name":"lattice_sandbox_fork","description":"Create an O(1) Copy-on-Write in-memory speculative sandbox fork of the database under a session name (e.g. 'plan-a'). Mutations in the sandbox are completely isolated from the main database until merged.","inputSchema":{"type":"object","properties":{"name":{"type":"string","description":"Unique sandbox branch name (e.g. 'plan-a')"},"replace":{"type":"boolean","description":"Replace an existing sandbox with the same name if true (default false)"}},"required":["name"]}}
    );
    try w.writeAll(
        \\,{"name":"lattice_sandbox_query","description":"Execute a read or mutating Cypher query against an isolated Copy-on-Write sandbox without touching the main database.","inputSchema":{"type":"object","properties":{"name":{"type":"string","description":"Sandbox name created by lattice_sandbox_fork"},"query":{"type":"string","description":"Cypher query string to run inside the sandbox"},"params":{"type":"object","description":"Optional bound query parameters"},"include_vectors":{"type":"boolean","description":"Include raw float vector arrays in hydrated nodes (default false)"}},"required":["name","query"]}}
    );
    try w.writeAll(
        \\,{"name":"lattice_sandbox_diff","description":"Compute the structured graph delta (added/modified/deleted nodes and edges) of a speculative sandbox relative to the main database.","inputSchema":{"type":"object","properties":{"name":{"type":"string","description":"Sandbox name to compare against the main database"}},"required":["name"]}}
    );
    try w.writeAll(
        \\,{"name":"lattice_sandbox_discard","description":"Close and discard a speculative Copy-on-Write sandbox without modifying the main database.","inputSchema":{"type":"object","properties":{"name":{"type":"string","description":"Sandbox name to close and remove"}},"required":["name"]}}
    );

    if (!options.read_only) {
        // 11. lattice_sandbox_merge
        try w.writeAll(
            \\,{"name":"lattice_sandbox_merge","description":"Atomically merge all committed node/edge additions, updates, and deletions from a speculative sandbox into the main database in a single ACID transaction.","inputSchema":{"type":"object","properties":{"name":{"type":"string","description":"Sandbox name to merge into the main database"},"close_after":{"type":"boolean","description":"Close and remove the sandbox after merging (default true)"}},"required":["name"]}}
        );

        // 12. lattice_remember
        try w.writeAll(
            \\,{"name":"lattice_remember","description":"Store an agent memory, fact, decision, or observation with temporal validity (valid_from / valid_to). Automatically creates full-text and key indexes on first use, supersedes active prior memory with the same (label, key) via a [:SUPERSEDES] relationship, and optionally links related nodes.","inputSchema":{"type":"object","properties":{"text":{"type":"string","description":"Fact, note, or observation to remember"},"key":{"type":"string","description":"Optional canonical topic/entity key (e.g. user.timezone or auth.strategy) for automatic temporal supersession"},"label":{"type":"string","description":"Node label (default Memory)"},"kind":{"type":"string","description":"Optional memory kind (fact, preference, decision, episode)"},"tags":{"type":"array","items":{"type":"string"},"description":"Optional string tags"},"properties":{"type":"object","description":"Optional extra properties to attach"},"supersede":{"type":"boolean","description":"If true (default), mark prior active nodes sharing (label, key) with valid_to and link [:SUPERSEDES]"},"valid_from":{"type":"integer","description":"Optional Unix ms timestamp when fact became valid (default now)"},"links":{"type":"array","items":{"type":"object","properties":{"target_id":{"type":"integer"},"type":{"type":"string"}},"required":["target_id","type"]},"description":"Optional outgoing relationships to existing nodes"}},"required":["text"]}}
        );

        // 13. lattice_assert_temporal_fact
        try w.writeAll(
            \\,{"name":"lattice_assert_temporal_fact","description":"Assert a structured temporal relationship fact with SQL:2011 [valid_from, valid_to) supersession of prior active facts of the same predicate/edge_type. Accepts either keyed/resolved entities (subject_label + subject_name, object_label + object_name) or explicit node IDs (source_id, target_id). Query historical states with Cypher MATCH ... AS OF <timestamp_ms>.","inputSchema":{"type":"object","properties":{"subject_label":{"type":"string","description":"Subject entity label when subject_name is provided (default Entity)"},"subject_name":{"type":"string","description":"Subject canonical name or key value"},"subject_key_property":{"type":"string","description":"Subject key property name (default name)"},"subject_properties":{"type":"object","description":"Optional properties to upsert onto the subject node"},"object_label":{"type":"string","description":"Object entity label when object_name is provided (default Entity)"},"object_name":{"type":"string","description":"Object canonical name or key value"},"object_key_property":{"type":"string","description":"Object key property name (default name)"},"object_properties":{"type":"object","description":"Optional properties to upsert onto the object node"},"source_id":{"type":"integer","description":"Explicit source node ID (alternative to subject_name)"},"target_id":{"type":"integer","description":"Explicit target node ID (alternative to object_name)"},"predicate":{"type":"string","description":"Relationship type / predicate (e.g. WORKS_AT, DEPLOYED_TO)"},"edge_type":{"type":"string","description":"Alias for predicate"},"valid_from_ms":{"type":"integer","description":"Unix timestamp in ms when fact became valid (default now)"},"properties":{"type":"object","description":"Optional relationship properties"},"supersede_active":{"type":"boolean","description":"Close valid_to on active prior outgoing facts of the same predicate (default true)"},"coalesce_same_target":{"type":"boolean","description":"Update existing active edge in-place when target is unchanged (default true)"},"resolve_entities":{"type":"boolean","description":"Use fuzzy/alias entity resolution instead of exact keyed upsert (default false)"}}}}
        );

        // 14. lattice_link
        try w.writeAll(
            \\,{"name":"lattice_link","description":"Create a typed relationship between two nodes with optional properties and temporal valid_from metadata.","inputSchema":{"type":"object","properties":{"source_id":{"type":"integer","description":"Source node ID"},"target_id":{"type":"integer","description":"Target node ID"},"type":{"type":"string","description":"Relationship type (e.g. RELATES_TO, DEPENDS_ON)"},"properties":{"type":"object","description":"Optional edge properties"},"valid_from":{"type":"integer","description":"Optional Unix ms validity start timestamp"}},"required":["source_id","target_id","type"]}}
        );

        // 15. lattice_forget
        try w.writeAll(
            \\,{"name":"lattice_forget","description":"Invalidate a memory node temporally (sets valid_to so history remains auditable) or permanently detach-delete it when hard_delete is true.","inputSchema":{"type":"object","properties":{"node_id":{"type":"integer","description":"Target node ID"},"hard_delete":{"type":"boolean","description":"Permanently detach-delete node and its edges instead of setting valid_to (default false)"},"valid_to":{"type":"integer","description":"Optional Unix ms invalidation timestamp (default now)"}},"required":["node_id"]}}
        );

        // 16. lattice_forget_closure
        try w.writeAll(
            \\,{"name":"lattice_forget_closure","description":"Transitively invalidate or purge root nodes together with their owned child chunks (HAS_CHUNK) and dependent derived claims/summaries (incoming EVIDENCED_BY, DERIVED_FROM, COMPILED_FROM). In tombstone mode, purges text, vectors, and FTS postings while preserving topology and optional preserve_property.","inputSchema":{"type":"object","properties":{"root_node_ids":{"type":"array","items":{"type":"integer"},"description":"Root node IDs to invalidate transitively"},"mode":{"type":"string","enum":["tombstone","hard_delete"],"description":"Invalidation mode: 'tombstone' (default) or 'hard_delete'"},"preserve_property":{"type":"string","description":"Optional non-vector property key to keep on tombstoned nodes (e.g. 'key' or 'id')"},"timestamp_ms":{"type":"integer","description":"Optional Unix ms deletion timestamp recorded as deleted_at in tombstone mode"},"child_edge_types":{"type":"array","items":{"type":"string"},"description":"Optional owned child relationship types (default ['HAS_CHUNK'])"},"provenance_edge_types":{"type":"array","items":{"type":"string"},"description":"Optional incoming provenance relationship types (default ['EVIDENCED_BY','DERIVED_FROM','COMPILED_FROM'])"},"remove_labels":{"type":"array","items":{"type":"string"},"description":"Optional labels to strip from tombstoned nodes"}},"required":["root_node_ids"]}}
        );

        // 17. lattice_index_directory
        try w.writeAll(
            \\,{"name":"lattice_index_directory","description":"Incrementally index a local directory, codebase, or Markdown/Obsidian vault into LatticeDB (:Document, :Section, :Symbol with :HAS_SECTION, :NEXT_SECTION, :DEFINES, :DEFINED_IN, :LINKS_TO, :IMPORTS, and :MENTIONS edges, plus automatic BM25 and optional HNSW vector indexes). Defaults to the configured --watch directory when dir is omitted. Unchanged files are skipped in O(1) via SHA-256 digests.","inputSchema":{"type":"object","properties":{"dir":{"type":"string","description":"Directory path on disk to index (defaults to configured --watch directory if omitted)"},"use_local_embed":{"type":"boolean","description":"Compute native local GGUF embeddings on Section(embedding)"},"embed_model":{"type":"string","description":"Optional GGUF embedding model alias or file path"},"use_hash_embed":{"type":"boolean","description":"Compute zero-model deterministic hash embeddings on Section(embedding)"},"prune_deleted":{"type":"boolean","description":"Remove stale Document/Section/Symbol nodes deleted on disk (default true)"}}}}
        );
    }

    try w.writeAll("]}");
    return try buildJsonRpcResultRaw(allocator, id_val, res.list.items);
}

fn handleToolsCall(
    allocator: Allocator,
    db: *Database,
    session: *SessionContext,
    id_val: std.json.Value,
    params_opt: ?std.json.Value,
    options: ServeOptions,
) ![]u8 {
    const params = params_opt orelse return try buildJsonRpcError(allocator, id_val, -32602, "Missing params");
    if (params != .object) return try buildJsonRpcError(allocator, id_val, -32602, "params must be an object");

    const name_val = params.object.get("name") orelse return try buildJsonRpcError(allocator, id_val, -32602, "Missing tool name");
    if (name_val != .string) return try buildJsonRpcError(allocator, id_val, -32602, "Tool name must be string");
    const tool_name = name_val.string;

    const args_val: ?std.json.ObjectMap = if (params.object.get("arguments")) |av| blk: {
        if (av == .null) break :blk null;
        if (av != .object) return try buildJsonRpcError(allocator, id_val, -32602, "arguments must be an object");
        break :blk av.object;
    } else null;

    if (std.mem.eql(u8, tool_name, "lattice_schema")) {
        lockShared(options.rwlock);
        defer unlockShared(options.rwlock);
        const schema_json = buildSchemaJson(allocator, db, options.read_only) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
        return try buildToolTextResult(allocator, id_val, schema_json, false);
    } else if (std.mem.eql(u8, tool_name, "lattice_query")) {
        return try toolQuery(allocator, db, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_search")) {
        lockShared(options.rwlock);
        defer unlockShared(options.rwlock);
        return try toolSearch(allocator, db, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_recall")) {
        lockShared(options.rwlock);
        defer unlockShared(options.rwlock);
        return try toolRecall(allocator, db, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_rerank")) {
        return try toolRerank(allocator, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_resolve_entity")) {
        return try toolResolveEntity(allocator, db, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_sandbox_fork")) {
        return try toolSandboxFork(allocator, db, session, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_sandbox_query")) {
        return try toolSandboxQuery(allocator, session, id_val, args_val);
    } else if (std.mem.eql(u8, tool_name, "lattice_sandbox_diff")) {
        return try toolSandboxDiff(allocator, db, session, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_sandbox_merge")) {
        if (options.read_only) return try buildToolTextResult(allocator, id_val, "Database is opened read-only", true);
        return try toolSandboxMerge(allocator, db, session, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_sandbox_discard")) {
        return try toolSandboxDiscard(allocator, session, id_val, args_val);
    } else if (std.mem.eql(u8, tool_name, "lattice_remember")) {
        if (options.read_only) return try buildToolTextResult(allocator, id_val, "Database is opened read-only", true);
        lockExclusive(options.rwlock);
        defer unlockExclusive(options.rwlock);
        return try toolRemember(allocator, db, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_assert_temporal_fact")) {
        if (options.read_only) return try buildToolTextResult(allocator, id_val, "Database is opened read-only", true);
        lockExclusive(options.rwlock);
        defer unlockExclusive(options.rwlock);
        return try toolAssertTemporalFact(allocator, db, id_val, args_val, options);
    } else if (std.mem.eql(u8, tool_name, "lattice_link")) {
        if (options.read_only) return try buildToolTextResult(allocator, id_val, "Database is opened read-only", true);
        lockExclusive(options.rwlock);
        defer unlockExclusive(options.rwlock);
        return try toolLink(allocator, db, id_val, args_val);
    } else if (std.mem.eql(u8, tool_name, "lattice_forget")) {
        if (options.read_only) return try buildToolTextResult(allocator, id_val, "Database is opened read-only", true);
        lockExclusive(options.rwlock);
        defer unlockExclusive(options.rwlock);
        return try toolForget(allocator, db, id_val, args_val);
    } else if (std.mem.eql(u8, tool_name, "lattice_forget_closure")) {
        if (options.read_only) return try buildToolTextResult(allocator, id_val, "Database is opened read-only", true);
        lockExclusive(options.rwlock);
        defer unlockExclusive(options.rwlock);
        return try toolForgetClosure(allocator, db, id_val, args_val);
    } else if (std.mem.eql(u8, tool_name, "lattice_index_directory")) {
        if (options.read_only) return try buildToolTextResult(allocator, id_val, "Database is opened read-only", true);
        lockExclusive(options.rwlock);
        defer unlockExclusive(options.rwlock);
        return try toolIndexDirectory(allocator, db, id_val, args_val, options);
    } else {
        return try buildJsonRpcError(allocator, id_val, -32602, "Unknown tool name");
    }
}

fn toolQuery(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing arguments: cypher is required", true);
    const cypher_val = args.get("cypher") orelse return try buildToolTextResult(allocator, id_val, "Missing required argument: cypher", true);
    if (cypher_val != .string) return try buildToolTextResult(allocator, id_val, "cypher must be a string", true);
    const cypher = cypher_val.string;

    const include_vectors = if (args.get("include_vectors")) |iv| (iv == .bool and iv.bool) else false;
    const is_explain_only = startsWithWordIgnoreCase(cypher, "EXPLAIN");
    const will_write = !is_explain_only and db.queryWrites(cypher);

    if (options.read_only and will_write) {
        return try buildToolTextResult(allocator, id_val, "Refused mutating Cypher query: server is running in --read-only mode", true);
    }

    var param_map = std.StringHashMap(PropertyValue).init(allocator);
    defer {
        var it = param_map.iterator();
        while (it.next()) |kv| {
            var v = kv.value_ptr.*;
            v.deinit(allocator);
        }
        param_map.deinit();
    }

    if (args.get("params")) |p_val| {
        if (p_val == .object) {
            var pit = p_val.object.iterator();
            while (pit.next()) |entry| {
                const pv = jsonToPropertyValue(allocator, entry.value_ptr.*) catch |err| {
                    return try buildToolTextResult(allocator, id_val, @errorName(err), true);
                };
                try param_map.put(entry.key_ptr.*, pv);
            }
        }
    }

    if (will_write) lockExclusive(options.rwlock) else lockShared(options.rwlock);
    defer if (will_write) unlockExclusive(options.rwlock) else unlockShared(options.rwlock);

    var detailed = (if (param_map.count() > 0)
        db.queryWithParamsDetailed(cypher, &param_map)
    else
        db.queryDetailed(cypher)) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    defer detailed.deinit();

    switch (detailed) {
        .failure => |failure| {
            var err_out = JsonBuf.init(allocator);
            const ew = &err_out;
            try ew.print("{{\"error\":", .{});
            try writeJsonString(ew, failure.message);
            try ew.print(",\"stage\":\"{s}\"", .{@tagName(failure.stage)});
            if (failure.code) |code| {
                if (code.len > 0) {
                    try ew.writeAll(",\"code\":");
                    try writeJsonString(ew, code);
                }
            }
            if (failure.location) |loc| {
                try ew.print(",\"line\":{d},\"column\":{d}", .{ loc.line, loc.column });
            }
            try ew.writeByte('}');
            return try buildToolTextResult(allocator, id_val, err_out.list.items, true);
        },
        .success => |result| {
            var out = JsonBuf.init(allocator);
            const w = &out;
            try w.writeAll("{\"columns\":[");
            for (result.columns, 0..) |col, i| {
                if (i > 0) try w.writeByte(',');
                try writeJsonString(w, col);
            }
            try w.writeAll("],\"rows\":[");
            for (result.rows, 0..) |row, r_idx| {
                if (r_idx > 0) try w.writeByte(',');
                try w.writeByte('{');
                for (result.columns, 0..) |col, c_idx| {
                    if (c_idx > 0) try w.writeByte(',');
                    try writeJsonString(w, col);
                    try w.writeByte(':');
                    if (c_idx < row.values.len) {
                        try writeResultValueJson(w, db, null, row.values[c_idx], include_vectors);
                    } else {
                        try w.writeAll("null");
                    }
                }
                try w.writeByte('}');
            }
            try w.print("],\"row_count\":{d}}}", .{result.rows.len});
            return try buildToolTextResult(allocator, id_val, out.list.items, false);
        },
    }
}

fn toolSearch(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing search arguments", true);
    const mode_val = args.get("mode") orelse return try buildToolTextResult(allocator, id_val, "Missing mode (fts, fuzzy, or vector)", true);
    if (mode_val != .string) return try buildToolTextResult(allocator, id_val, "mode must be a string", true);
    const mode = mode_val.string;

    const label_opt: ?[]const u8 = if (args.get("label")) |v| (if (v == .string and v.string.len > 0) v.string else null) else null;
    const prop_opt: ?[]const u8 = if (args.get("property")) |v| (if (v == .string and v.string.len > 0) v.string else null) else null;
    const query_opt: ?[]const u8 = if (args.get("query")) |v| (if (v == .string) v.string else null) else null;
    const limit_i64 = if (args.get("limit")) |v| (jsonNumberToI64(v) orelse 10) else 10;
    const limit: u32 = @intCast(@max(@as(i64, 1), @min(limit_i64, 500)));

    var out = JsonBuf.init(allocator);
    const w = &out;

    if (std.mem.eql(u8, mode, "fts") or std.mem.eql(u8, mode, "fuzzy")) {
        const label = label_opt orelse return try buildToolTextResult(allocator, id_val, "label is required for fts/fuzzy search", true);
        const prop = prop_opt orelse return try buildToolTextResult(allocator, id_val, "property is required for fts/fuzzy search", true);
        const q = query_opt orelse return try buildToolTextResult(allocator, id_val, "query string is required for fts/fuzzy search", true);

        const hits = (if (std.mem.eql(u8, mode, "fuzzy")) blk: {
            const max_dist: u32 = @intCast(@max(@as(i64, 0), if (args.get("max_distance")) |v| (jsonNumberToI64(v) orelse 0) else 0));
            const min_len: u32 = @intCast(@max(@as(i64, 0), if (args.get("min_term_length")) |v| (jsonNumberToI64(v) orelse 0) else 0));
            break :blk db.ftsSearchIndexFuzzy(null, .node, label, prop, q, limit, max_dist, min_len);
        } else db.ftsSearchIndex(.node, label, prop, q, limit)) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
        defer db.freeFtsSearchResults(hits);

        try w.writeAll("{\"results\":[");
        for (hits, 0..) |hit, i| {
            if (i > 0) try w.writeByte(',');
            try w.print("{{\"score\":{d:.6},\"node\":", .{hit.score});
            try writeHydratedNodeJson(w, db, null, hit.doc_id, false);
            try w.writeByte('}');
        }
        try w.print("],\"count\":{d}}}", .{hits.len});
        return try buildToolTextResult(allocator, id_val, out.list.items, false);
    } else if (std.mem.eql(u8, mode, "vector")) {
        const ef_opt: ?u16 = if (args.get("ef_search")) |v| blk: {
            const n = jsonNumberToI64(v) orelse 0;
            break :blk if (n > 0 and n <= 65535) @intCast(n) else null;
        } else null;

        var vec_buf: []f32 = &.{};
        if (args.get("vector")) |v_arr| {
            if (v_arr != .array or v_arr.array.items.len == 0) {
                return try buildToolTextResult(allocator, id_val, "vector must be a non-empty float array", true);
            }
            vec_buf = try allocator.alloc(f32, v_arr.array.items.len);
            for (v_arr.array.items, 0..) |item, idx| {
                vec_buf[idx] = jsonNumberToF32(item) orelse return try buildToolTextResult(allocator, id_val, "vector elements must be numbers", true);
            }
        } else if (query_opt) |q_text| {
            // Determine target index dimensions so native GGUF embed or hashEmbed works seamlessly with text queries.
            const target_dims: u16 = if (label_opt != null and prop_opt != null) blk: {
                const inst = db.findScopedVectorIndex(label_opt.?, prop_opt.?) orelse
                    return try buildToolTextResult(allocator, id_val, "Scoped vector index not found for (label, property)", true);
                break :blk inst.definition.dimensions;
            } else blk: {
                const cfg = db.vectorConfig() orelse
                    return try buildToolTextResult(allocator, id_val, "Database has no global vector index; provide label and property for a scoped index", true);
                break :blk cfg.dimensions;
            };
            const explicit_embed_arg = args.get("embed_model") != null or args.get("use_local_embed") != null;
            if (effectiveEmbedModel(args, options)) |model_spec| {
                if (lattice.vector.model_registry.embedTextGlobal(allocator, q_text, model_spec)) |local_vec| {
                    if (local_vec.len == target_dims) {
                        vec_buf = local_vec;
                    } else if (explicit_embed_arg) {
                        return try buildToolTextResult(allocator, id_val, "Embedding model dimensions do not match target vector index dimensions", true);
                    }
                } else |err| {
                    if (explicit_embed_arg) return try buildToolTextResult(allocator, id_val, @errorName(err), true);
                }
            }

            if (vec_buf.len == 0) {
                vec_buf = lattice.vector.hash_embed.hashEmbed(allocator, q_text, .{ .dimensions = target_dims }) catch |err| {
                    return try buildToolTextResult(allocator, id_val, @errorName(err), true);
                };
            }
        } else {
            return try buildToolTextResult(allocator, id_val, "Provide either vector (float array) or query (text for hashEmbed)", true);
        }

        const hits = (if (label_opt != null and prop_opt != null)
            db.scopedVectorSearchInTxn(null, label_opt.?, prop_opt.?, vec_buf, limit, ef_opt)
        else
            db.vectorSearch(vec_buf, limit, ef_opt)) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
        defer db.freeVectorSearchResults(hits);

        try w.writeAll("{\"results\":[");
        for (hits, 0..) |hit, i| {
            if (i > 0) try w.writeByte(',');
            try w.print("{{\"distance\":{d:.6},\"node\":", .{hit.distance});
            try writeHydratedNodeJson(w, db, null, hit.node_id, false);
            try w.writeByte('}');
        }
        try w.print("],\"count\":{d}}}", .{hits.len});
        return try buildToolTextResult(allocator, id_val, out.list.items, false);
    } else {
        return try buildToolTextResult(allocator, id_val, "Unsupported search mode: expected fts, fuzzy, or vector", true);
    }
}

fn toolRemember(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing arguments: text is required", true);
    const text_val = args.get("text") orelse return try buildToolTextResult(allocator, id_val, "Missing required argument: text", true);
    if (text_val != .string or text_val.string.len == 0) {
        return try buildToolTextResult(allocator, id_val, "text must be a non-empty string", true);
    }
    const text = text_val.string;

    const label: []const u8 = if (args.get("label")) |v| (if (v == .string and v.string.len > 0) v.string else "Memory") else "Memory";
    const key_opt: ?[]const u8 = if (args.get("key")) |v| (if (v == .string and v.string.len > 0) v.string else null) else null;
    const kind_opt: ?[]const u8 = if (args.get("kind")) |v| (if (v == .string and v.string.len > 0) v.string else null) else null;
    const supersede: bool = if (args.get("supersede")) |v| (if (v == .bool) v.bool else true) else true;
    const now_ms: i64 = compat.milliTimestamp();
    const valid_from: i64 = if (args.get("valid_from")) |v| (jsonNumberToI64(v) orelse now_ms) else now_ms;

    // Ensure FTS index on (label, "text"), optional key index, and optional native embedding index exist outside write txn.
    if (!(db.hasNodeFtsIndex(label, "text") catch false)) {
        db.createNodeFtsIndex(label, "text") catch {};
    }
    if (key_opt != null) {
        if (!(db.hasNodePropertyIndex(label, "key") catch false)) {
            db.createNodePropertyIndex(label, "key") catch {};
        }
    }

    var local_vec_opt: ?[]f32 = null;
    if (effectiveEmbedModel(args, options)) |model_spec| {
        if (lattice.vector.model_registry.acquireGlobalEngine(model_spec)) |acquired| {
            const dims: u16 = @intCast(acquired.engine.dimensions());
            if (db.findScopedVectorIndex(label, "embedding") == null) {
                db.createNodeVectorIndex(label, "embedding", .{
                    .dimensions = dims,
                    .metric = .cosine,
                }) catch {};
            }
            if (db.findScopedVectorIndex(label, "embedding")) |inst| {
                if (inst.definition.dimensions == dims) {
                    local_vec_opt = acquired.engine.embed(allocator, text) catch null;
                }
            }
        } else |_| {}
    }

    var txn = db.beginTransaction(.read_write) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    var committed = false;
    defer if (!committed) {
        db.abortTransaction(&txn) catch {};
    };

    var superseded_ids: std.ArrayList(NodeId) = .empty;
    if (key_opt != null and supersede) {
        const key_pv = PropertyValue{ .string_val = key_opt.? };
        if (db.findNodesByLabelProperty(&txn, label, "key", key_pv, 64)) |existing_ids| {
            defer db.allocator.free(existing_ids);
            for (existing_ids) |old_id| {
                const vt_opt = db.getNodePropertyInTxn(&txn, old_id, "valid_to") catch null;
                defer if (vt_opt) |vt| {
                    var owned = vt;
                    owned.deinit(db.allocator);
                };
                const is_active = vt_opt == null or vt_opt.? == .null_val;
                if (is_active) {
                    try db.setNodeProperty(&txn, old_id, "valid_to", .{ .int_val = valid_from });
                    try superseded_ids.append(allocator, old_id);
                }
            }
        } else |_| {}
    }

    const new_id = db.createNode(&txn, &.{label}) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };

    try db.setNodeProperty(&txn, new_id, "text", .{ .string_val = text });
    try db.setNodeProperty(&txn, new_id, "created_at", .{ .int_val = now_ms });
    try db.setNodeProperty(&txn, new_id, "valid_from", .{ .int_val = valid_from });
    if (local_vec_opt) |vec| {
        db.setNodeVectorByKeyInTxn(&txn, new_id, "embedding", vec) catch {};
    }

    if (key_opt) |k| {
        try db.setNodeProperty(&txn, new_id, "key", .{ .string_val = k });
    }
    if (kind_opt) |k| {
        try db.setNodeProperty(&txn, new_id, "kind", .{ .string_val = k });
    }
    if (args.get("tags")) |tags_val| {
        if (tags_val == .array) {
            const pv = try jsonToPropertyValue(allocator, tags_val);
            try db.setNodeProperty(&txn, new_id, "tags", pv);
        }
    }
    if (args.get("properties")) |props_val| {
        if (props_val == .object) {
            var pit = props_val.object.iterator();
            while (pit.next()) |kv| {
                if (std.mem.eql(u8, kv.key_ptr.*, "text") or
                    std.mem.eql(u8, kv.key_ptr.*, "valid_from")) continue;
                const pv = try jsonToPropertyValue(allocator, kv.value_ptr.*);
                try db.setNodeProperty(&txn, new_id, kv.key_ptr.*, pv);
            }
        }
    }

    for (superseded_ids.items) |old_id| {
        const eid = try db.createEdgeAndGetId(&txn, new_id, old_id, "SUPERSEDES");
        try db.setEdgePropertyById(&txn, eid, "at_ms", .{ .int_val = valid_from });
    }

    if (args.get("links")) |links_val| {
        if (links_val == .array) {
            for (links_val.array.items) |link_item| {
                if (link_item != .object) continue;
                const tid_val = link_item.object.get("target_id") orelse continue;
                const type_val = link_item.object.get("type") orelse continue;
                const tid_i64 = jsonNumberToI64(tid_val) orelse continue;
                if (tid_i64 <= 0 or type_val != .string or type_val.string.len == 0) continue;
                _ = db.createEdgeAndGetId(&txn, new_id, @intCast(tid_i64), type_val.string) catch continue;
            }
        }
    }

    db.commitTransaction(&txn) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    committed = true;

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.print("{{\"node_id\":{d},\"valid_from\":{d},\"superseded_node_ids\":[", .{ new_id, valid_from });
    for (superseded_ids.items, 0..) |sid, i| {
        if (i > 0) try w.writeByte(',');
        try w.print("{d}", .{sid});
    }
    try w.writeAll("],\"node\":");
    try writeHydratedNodeJson(w, db, null, new_id, false);
    try w.writeByte('}');
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn nodePassesTemporalFilter(
    db: *Database,
    node_id: NodeId,
    active_only: bool,
    as_of_opt: ?i64,
) bool {
    if (as_of_opt) |as_of_ms| {
        const vf_opt = db.getNodeProperty(node_id, "valid_from") catch null;
        defer if (vf_opt) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        if (vf_opt) |vf| {
            if (vf == .int_val and vf.int_val > as_of_ms) return false;
        }
        const vt_opt = db.getNodeProperty(node_id, "valid_to") catch null;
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
        const vt_opt = db.getNodeProperty(node_id, "valid_to") catch null;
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

fn toolRecall(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const query_opt: ?[]const u8 = if (args_opt) |a| (if (a.get("query")) |v| (if (v == .string and v.string.len > 0) v.string else null) else null) else null;
    const key_opt: ?[]const u8 = if (args_opt) |a| (if (a.get("key")) |v| (if (v == .string and v.string.len > 0) v.string else null) else null) else null;
    const label_opt: ?[]const u8 = if (args_opt) |a| (if (a.get("label")) |v| (if (v == .string and v.string.len > 0) v.string else null) else null) else null;
    const as_of_opt: ?i64 = if (args_opt) |a| (if (a.get("as_of_ms")) |v| jsonNumberToI64(v) else null) else null;
    const window_start_opt: ?i64 = if (args_opt) |a| (if (a.get("window_start_ms")) |v| jsonNumberToI64(v) else null) else null;
    const window_end_opt: ?i64 = if (args_opt) |a| (if (a.get("window_end_ms")) |v| jsonNumberToI64(v) else null) else null;
    const window_strict: bool = if (args_opt) |a| (if (a.get("window_strict")) |v| (v == .bool and v.bool) else false) else false;

    if (window_start_opt != null and window_end_opt != null and window_start_opt.? > window_end_opt.?) {
        return try buildToolTextResult(allocator, id_val, "window_start_ms must be <= window_end_ms", true);
    }

    const filter_prop_opt: ?[]const u8 = if (args_opt) |a|
        (if (a.get("filter_property")) |v| (if (v == .string and v.string.len > 0) v.string else null) else null)
    else
        null;
    const filter_val_opt: ?PropertyValue = if (filter_prop_opt != null and args_opt != null) blk: {
        if (args_opt.?.get("filter_value")) |fv| {
            if (fv == .null) break :blk null;
            break :blk jsonToPropertyValue(allocator, fv) catch |err| {
                return try buildToolTextResult(allocator, id_val, @errorName(err), true);
            };
        }
        break :blk null;
    } else null;

    const active_only: bool = if (as_of_opt != null)
        false
    else if (args_opt) |a|
        (if (a.get("active_only")) |v| (if (v == .bool) v.bool else true) else true)
    else
        true;

    const hops_i64 = if (args_opt) |a| (if (a.get("hops")) |v| (jsonNumberToI64(v) orelse 1) else 1) else 1;
    const requested_hops: u16 = @intCast(@max(@as(i64, 0), @min(hops_i64, 4)));
    const limit_i64 = if (args_opt) |a| (if (a.get("limit")) |v| (jsonNumberToI64(v) orelse 10) else 10) else 10;
    const limit: u32 = @intCast(@max(@as(i64, 1), @min(limit_i64, 100)));
    const max_tokens_i64 = if (args_opt) |a| (if (a.get("max_tokens")) |v| (jsonNumberToI64(v) orelse 2000) else 2000) else 2000;
    const max_tokens: u32 = @intCast(@max(@as(i64, 64), @min(max_tokens_i64, 64000)));

    const recency_half_life_i64 = if (args_opt) |a| (if (a.get("recency_half_life_ms")) |v| (jsonNumberToI64(v) orelse 0) else 0) else 0;
    const recency_half_life_ms: u64 = if (recency_half_life_i64 > 0) @intCast(recency_half_life_i64) else 0;
    const ref_time_opt: ?i64 = if (args_opt) |a| (if (a.get("reference_time_ms")) |v| jsonNumberToI64(v) else null) else null;
    const imp_weight: f64 = if (args_opt) |a|
        (if (a.get("importance_weight")) |v| (if (jsonNumberToF32(v)) |f| @as(f64, f) else 0.0) else 0.0)
    else
        0.0;
    const imp_prop_opt: ?[]const u8 = if (args_opt) |a| blk: {
        if (a.get("importance_property")) |v| {
            if (v == .string and v.string.len > 0) break :blk v.string;
        }
        break :blk if (imp_weight != 0.0) "importance" else null;
    } else null;

    const want_rerank: bool = if (args_opt) |a| blk: {
        if (a.get("rerank")) |rv| if (rv == .bool) break :blk rv.bool;
        if (a.get("rerank_model")) |rm| if (rm == .string and rm.string.len > 0) break :blk true;
        break :blk false;
    } else false;
    const rerank_model: ?[]const u8 = if (args_opt) |a| blk: {
        if (a.get("rerank_model")) |rm| if (rm == .string and rm.string.len > 0) break :blk rm.string;
        break :blk if (want_rerank) options.embed_model else null;
    } else null;

    var seed_ids: std.ArrayList(NodeId) = .empty;
    var seed_seen = std.AutoHashMap(NodeId, void).init(allocator);

    // 1. Key lookup seeds
    if (key_opt) |target_key| {
        var labels_to_check: std.ArrayList([]const u8) = .empty;
        if (label_opt) |l| {
            try labels_to_check.append(allocator, l);
        } else {
            const all_labels = try db.getAllLabels();
            defer db.freeLabelInfos(all_labels);
            for (all_labels) |li| try labels_to_check.append(allocator, try allocator.dupe(u8, li.name));
        }

        for (labels_to_check.items) |lbl| {
            if (db.hasNodePropertyIndex(lbl, "key") catch false) {
                if (db.findNodesByLabelProperty(null, lbl, "key", .{ .string_val = target_key }, 64)) |ids| {
                    defer db.allocator.free(ids);
                    for (ids) |nid| {
                        if (!nodePassesTemporalFilter(db, nid, active_only, as_of_opt)) continue;
                        if (!seed_seen.contains(nid)) {
                            try seed_seen.put(nid, {});
                            try seed_ids.append(allocator, nid);
                        }
                    }
                } else |_| {}
            } else {
                const ids = db.getNodesByLabel(lbl) catch continue;
                defer db.allocator.free(ids);
                for (ids) |nid| {
                    const kv_opt = db.getNodeProperty(nid, "key") catch null;
                    defer if (kv_opt) |v| {
                        var owned = v;
                        owned.deinit(db.allocator);
                    };
                    if (kv_opt) |kv| {
                        if (kv == .string_val and std.mem.eql(u8, kv.string_val, target_key)) {
                            if (!nodePassesTemporalFilter(db, nid, active_only, as_of_opt)) continue;
                            if (!seed_seen.contains(nid)) {
                                try seed_seen.put(nid, {});
                                try seed_ids.append(allocator, nid);
                            }
                        }
                    }
                }
            }
        }
    }

    // 2. Fallback when no query, key, or window was provided: surface recent active nodes.
    if (query_opt == null and key_opt == null and window_start_opt == null and window_end_opt == null) {
        const target_label = label_opt orelse "Memory";
        if (db.getNodesByLabel(target_label)) |ids| {
            defer db.allocator.free(ids);
            var idx: usize = ids.len;
            var added: usize = 0;
            while (idx > 0 and added < @as(usize, limit) * 2) {
                idx -= 1;
                const nid = ids[idx];
                if (!nodePassesTemporalFilter(db, nid, active_only, as_of_opt)) continue;
                if (!seed_seen.contains(nid)) {
                    try seed_seen.put(nid, {});
                    try seed_ids.append(allocator, nid);
                    added += 1;
                }
            }
        } else |_| {}
    }

    const embed_spec_opt = effectiveEmbedModel(args_opt, options);
    const use_hash_vec = if (args_opt) |a|
        (if (a.get("use_hash_embed")) |v| (v == .bool and v.bool) else (embed_spec_opt == null and options.watch_index_options != null and options.watch_index_options.?.use_hash_embed))
    else
        (embed_spec_opt == null and options.watch_index_options != null and options.watch_index_options.?.use_hash_embed);

    const ctx_opts = context_mod.ContextOptions{
        .query_text = query_opt,
        .fts_label = label_opt,
        .vector_label = label_opt,
        .use_hash_embed = use_hash_vec,
        .use_local_embed = embed_spec_opt != null,
        .embed_model = embed_spec_opt,
        .use_local_rerank = want_rerank,
        .rerank_model = rerank_model,
        .seed_node_ids = seed_ids.items,
        .damping = if (requested_hops == 0) 0.01 else 0.85,
        .max_hops = if (requested_hops == 0) 1 else requested_hops,
        .max_nodes = limit,
        .max_tokens = max_tokens,
        .penalize_hubs = true,
        .active_only = active_only,
        .as_of_ms = as_of_opt,
        .recency_half_life_ms = recency_half_life_ms,
        .reference_time_ms = ref_time_opt,
        .importance_property = imp_prop_opt,
        .importance_weight = imp_weight,
        .window_start_ms = window_start_opt,
        .window_end_ms = window_end_opt,
        .window_strict = window_strict,
        .filter_property = filter_prop_opt,
        .filter_value = filter_val_opt,
    };

    var ctx_res = db.retrieveContext(allocator, ctx_opts) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    defer ctx_res.deinit();

    var selected_set = std.AutoHashMap(NodeId, void).init(allocator);
    var nodes_json = JsonBuf.init(allocator);
    const nw = &nodes_json;
    var included_count: usize = 0;

    for (ctx_res.nodes) |cand| {
        if (requested_hops == 0 and cand.hop > 0) continue;
        if (included_count > 0) try nw.writeByte(',');
        try nw.print("{{\"score\":{d:.4},\"hop\":{d},\"is_seed\":{},\"node\":", .{ cand.score, cand.hop, cand.is_seed });
        try writeHydratedNodeJson(nw, db, null, cand.node_id, false);
        try nw.writeByte('}');
        try selected_set.put(cand.node_id, {});
        included_count += 1;
    }

    var edges_json = JsonBuf.init(allocator);
    const ew = &edges_json;
    var edge_count: usize = 0;
    for (ctx_res.edges) |e| {
        if (!selected_set.contains(e.source) or !selected_set.contains(e.target)) continue;
        if (edge_count > 0) try ew.writeByte(',');
        try writeHydratedEdgeJson(ew, db, null, e.id, false);
        edge_count += 1;
    }

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"memories\":[");
    try w.writeAll(nodes_json.list.items);
    try w.writeAll("],\"relationships\":[");
    try w.writeAll(edges_json.list.items);
    try w.writeAll("],\"text\":");
    try writeJsonString(w, ctx_res.rendered_text);
    try w.print(
        ",\"node_count\":{d},\"relationship_count\":{d},\"estimated_tokens\":{d},\"truncated\":{}}}",
        .{ included_count, edge_count, ctx_res.estimated_tokens, ctx_res.truncated },
    );
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn toolRerank(
    allocator: Allocator,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing arguments", true);
    const q_val = args.get("query") orelse return try buildToolTextResult(allocator, id_val, "Missing required argument 'query'", true);
    if (q_val != .string) return try buildToolTextResult(allocator, id_val, "'query' must be a string", true);
    const docs_val = args.get("documents") orelse return try buildToolTextResult(allocator, id_val, "Missing required argument 'documents'", true);
    if (docs_val != .array) return try buildToolTextResult(allocator, id_val, "'documents' must be an array of strings", true);

    var docs: std.ArrayList([]const u8) = .empty;
    for (docs_val.array.items) |item| {
        if (item != .string) return try buildToolTextResult(allocator, id_val, "All elements of 'documents' must be strings", true);
        try docs.append(allocator, item.string);
    }

    const model_opt: ?[]const u8 = if (args.get("model")) |mv|
        (if (mv == .string and mv.string.len > 0) mv.string else options.embed_model)
    else
        options.embed_model;

    const registry = lattice.vector.model_registry;
    const effective = registry.effectiveRerankModelSpec(model_opt);
    const acquired = registry.acquireGlobalRerankEngine(model_opt) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };

    const scores = try allocator.alloc(f32, docs.items.len);
    if (docs.items.len > 0) {
        acquired.engine.rerankBatch(allocator, q_val.string, docs.items, scores) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
    }

    const Ranked = struct { index: usize, score: f32 };
    const order = try allocator.alloc(Ranked, docs.items.len);
    for (scores, 0..) |s, i| order[i] = .{ .index = i, .score = s };
    std.mem.sort(Ranked, order, {}, struct {
        fn desc(_: void, a: Ranked, b: Ranked) bool {
            if (a.score != b.score) return a.score > b.score;
            return a.index < b.index;
        }
    }.desc);

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"model\":");
    try writeJsonString(w, effective);
    try w.writeAll(",\"backend\":");
    try writeJsonString(w, acquired.engine.backendName());
    try w.print(",\"cross_encoder\":{},\"results\":[", .{acquired.engine.isCrossEncoder()});
    for (order, 0..) |item, rank| {
        if (rank > 0) try w.writeByte(',');
        try w.print("{{\"rank\":{d},\"index\":{d},\"score\":{d:.6},\"text\":", .{
            rank + 1,
            item.index,
            item.score,
        });
        try writeJsonString(w, docs.items[item.index]);
        try w.writeByte('}');
    }
    try w.writeAll("]}");
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn toolIndexDirectory(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const dir_str: []const u8 = blk: {
        if (args_opt) |args| {
            if (args.get("dir")) |dv| {
                if (dv == .string) {
                    const trimmed = std.mem.trim(u8, dv.string, " \t\r\n");
                    if (trimmed.len > 0) break :blk trimmed;
                } else if (dv != .null) {
                    return try buildToolTextResult(allocator, id_val, "'dir' must be a non-empty string", true);
                }
            }
        }
        if (options.watch_dir) |wd| {
            if (wd.len > 0) break :blk wd;
        }
        return try buildToolTextResult(allocator, id_val, "Missing 'dir' argument and no --watch directory is configured", true);
    };

    const explicit_local = if (args_opt) |a| a.get("use_local_embed") != null or a.get("embed_model") != null else false;
    const explicit_hash = if (args_opt) |a| a.get("use_hash_embed") != null else false;
    const use_local = if (args_opt) |a| (if (a.get("use_local_embed")) |v| (if (v == .bool) v.bool else false) else false) else false;
    const use_hash = if (args_opt) |a| (if (a.get("use_hash_embed")) |v| (if (v == .bool) v.bool else false) else false) else false;
    const prune = if (args_opt) |a| (if (a.get("prune_deleted")) |v| (if (v == .bool) v.bool else true) else true) else true;
    const model_opt: ?[]const u8 = if (args_opt) |a|
        (if (a.get("embed_model")) |mv| (if (mv == .string and mv.string.len > 0) mv.string else options.embed_model) else options.embed_model)
    else
        options.embed_model;

    const idx_opts: indexer_mod.IndexOptions = if (!explicit_local and !explicit_hash and options.watch_index_options != null) blk: {
        var base = options.watch_index_options.?;
        base.prune_deleted = prune;
        break :blk base;
    } else .{
        .prune_deleted = prune,
        .use_hash_embed = use_hash,
        .use_local_embed = use_local or (if (args_opt) |a| a.get("embed_model") != null else false),
        .embed_model = if (use_local or (if (args_opt) |a| a.get("embed_model") != null else false)) model_opt else null,
    };

    const stats = runWatchIndexPass(allocator, db, dir_str, idx_opts) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };

    if (options.watcher) |watcher| {
        if (std.mem.eql(u8, watcher.dir_path, dir_str)) {
            watcher.refreshFingerprint();
        }
    }

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"dir\":");
    try writeJsonString(w, dir_str);
    try w.print(
        ",\"files_scanned\":{d},\"files_added\":{d},\"files_updated\":{d},\"files_unchanged\":{d},\"files_deleted\":{d},\"files_skipped\":{d},\"sections_created\":{d},\"symbols_created\":{d},\"links_created\":{d},\"embeddings_computed\":{d},\"duration_ms\":{d:.2}}}",
        .{
            stats.files_scanned,
            stats.files_added,
            stats.files_updated,
            stats.files_unchanged,
            stats.files_deleted,
            stats.files_skipped,
            stats.sections_created,
            stats.symbols_created,
            stats.links_created,
            stats.embeddings_computed,
            @as(f64, @floatFromInt(stats.duration_ns)) / 1_000_000.0,
        },
    );
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn jsonObjectToKeyValues(
    allocator: Allocator,
    obj_opt: ?std.json.Value,
) ![]temporal_memory.KeyValue {
    const obj_val = obj_opt orelse return &.{};
    if (obj_val != .object or obj_val.object.count() == 0) return &.{};

    var list: std.ArrayList(temporal_memory.KeyValue) = .empty;
    var it = obj_val.object.iterator();
    while (it.next()) |kv| {
        if (kv.key_ptr.*.len == 0) continue;
        const pv = try jsonToPropertyValue(allocator, kv.value_ptr.*);
        try list.append(allocator, .{
            .key = kv.key_ptr.*,
            .value = pv,
        });
    }
    return try list.toOwnedSlice(allocator);
}

fn ensureEntityLookupIndexes(db: *Database, label: []const u8, key_prop: []const u8) void {
    if (!(db.hasNodePropertyIndex(label, key_prop) catch false)) {
        db.createNodePropertyIndex(label, key_prop) catch {};
    }
    if (db.fts_index != null) {
        if (!(db.hasNodeFtsIndex(label, key_prop) catch false)) {
            db.createNodeFtsIndex(label, key_prop) catch {};
        }
    }
}

fn toolAssertTemporalFact(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing arguments", true);

    const pred_opt: ?[]const u8 = if (args.get("predicate")) |v|
        (if (v == .string and std.mem.trim(u8, v.string, " \t\r\n").len > 0) std.mem.trim(u8, v.string, " \t\r\n") else null)
    else if (args.get("edge_type")) |v|
        (if (v == .string and std.mem.trim(u8, v.string, " \t\r\n").len > 0) std.mem.trim(u8, v.string, " \t\r\n") else null)
    else
        null;
    const edge_type = pred_opt orelse return try buildToolTextResult(
        allocator,
        id_val,
        "Missing required 'predicate' (or 'edge_type')",
        true,
    );

    const explicit_src: ?NodeId = if (args.get("source_id")) |sv| blk: {
        if (sv == .null) break :blk null;
        const n = jsonNumberToI64(sv) orelse return try buildToolTextResult(allocator, id_val, "source_id must be a positive integer", true);
        if (n <= 0) return try buildToolTextResult(allocator, id_val, "source_id must be a positive integer", true);
        break :blk @intCast(n);
    } else null;

    const explicit_dst: ?NodeId = if (args.get("target_id")) |tv| blk: {
        if (tv == .null) break :blk null;
        const n = jsonNumberToI64(tv) orelse return try buildToolTextResult(allocator, id_val, "target_id must be a positive integer", true);
        if (n <= 0) return try buildToolTextResult(allocator, id_val, "target_id must be a positive integer", true);
        break :blk @intCast(n);
    } else null;

    const subject_name: ?[]const u8 = if (args.get("subject_name")) |v|
        (if (v == .string and std.mem.trim(u8, v.string, " \t\r\n").len > 0) std.mem.trim(u8, v.string, " \t\r\n") else null)
    else
        null;
    const object_name: ?[]const u8 = if (args.get("object_name")) |v|
        (if (v == .string and std.mem.trim(u8, v.string, " \t\r\n").len > 0) std.mem.trim(u8, v.string, " \t\r\n") else null)
    else
        null;

    if (explicit_src == null and subject_name == null) {
        return try buildToolTextResult(allocator, id_val, "Provide either 'source_id' or 'subject_name'", true);
    }
    if (explicit_dst == null and object_name == null) {
        return try buildToolTextResult(allocator, id_val, "Provide either 'target_id' or 'object_name'", true);
    }

    const subject_label = if (args.get("subject_label")) |v| (if (v == .string and v.string.len > 0) v.string else "Entity") else "Entity";
    const subject_key_prop = if (args.get("subject_key_property")) |v| (if (v == .string and v.string.len > 0) v.string else "name") else "name";
    const object_label = if (args.get("object_label")) |v| (if (v == .string and v.string.len > 0) v.string else "Entity") else "Entity";
    const object_key_prop = if (args.get("object_key_property")) |v| (if (v == .string and v.string.len > 0) v.string else "name") else "name";

    const now_ms: i64 = compat.milliTimestamp();
    const valid_from_ms: i64 = if (args.get("valid_from_ms")) |v|
        (jsonNumberToI64(v) orelse now_ms)
    else if (args.get("valid_from")) |v|
        (jsonNumberToI64(v) orelse now_ms)
    else
        now_ms;

    const supersede_active = if (args.get("supersede_active")) |v| (if (v == .bool) v.bool else true) else true;
    const coalesce_same_target = if (args.get("coalesce_same_target")) |v| (if (v == .bool) v.bool else true) else true;
    const use_entity_resolution = if (args.get("resolve_entities")) |v| (v == .bool and v.bool) else false;

    const subj_props = jsonObjectToKeyValues(allocator, args.get("subject_properties")) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    const obj_props = jsonObjectToKeyValues(allocator, args.get("object_properties")) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    const edge_props = jsonObjectToKeyValues(allocator, args.get("properties")) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };

    // Declare required O(1) property/FTS indexes before opening the read_write transaction.
    if (explicit_src == null) ensureEntityLookupIndexes(db, subject_label, subject_key_prop);
    if (explicit_dst == null) ensureEntityLookupIndexes(db, object_label, object_key_prop);

    const model_spec_opt = effectiveEmbedModel(args, options);

    var txn = db.beginTransaction(.read_write) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    var committed = false;
    defer if (!committed) {
        db.abortTransaction(&txn) catch {};
    };

    var source_created = false;
    const src_id: NodeId = if (explicit_src) |sid|
        sid
    else if (use_entity_resolution) blk: {
        const res = db.resolveEntityInTxn(allocator, &txn, .{
            .label = subject_label,
            .name = subject_name.?,
            .name_property = subject_key_prop,
            .use_local_embed = model_spec_opt != null,
            .embed_model = model_spec_opt,
            .create_if_missing = true,
            .record_alias = true,
        }) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
        source_created = res.created;
        for (subj_props) |kv| {
            db.setNodeProperty(&txn, res.node_id, kv.key, kv.value) catch |err| {
                return try buildToolTextResult(allocator, id_val, @errorName(err), true);
            };
        }
        break :blk res.node_id;
    } else blk: {
        const up = temporal_memory.upsertNodeByKey(
            db,
            &txn,
            subject_label,
            subject_key_prop,
            .{ .string_val = subject_name.? },
            subj_props,
        ) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
        source_created = up.created;
        break :blk up.node_id;
    };

    var target_created = false;
    const dst_id: NodeId = if (explicit_dst) |tid|
        tid
    else if (use_entity_resolution) blk: {
        const res = db.resolveEntityInTxn(allocator, &txn, .{
            .label = object_label,
            .name = object_name.?,
            .name_property = object_key_prop,
            .use_local_embed = model_spec_opt != null,
            .embed_model = model_spec_opt,
            .create_if_missing = true,
            .record_alias = true,
        }) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
        target_created = res.created;
        for (obj_props) |kv| {
            db.setNodeProperty(&txn, res.node_id, kv.key, kv.value) catch |err| {
                return try buildToolTextResult(allocator, id_val, @errorName(err), true);
            };
        }
        break :blk res.node_id;
    } else blk: {
        const up = temporal_memory.upsertNodeByKey(
            db,
            &txn,
            object_label,
            object_key_prop,
            .{ .string_val = object_name.? },
            obj_props,
        ) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
        target_created = up.created;
        break :blk up.node_id;
    };

    const assert_res = temporal_memory.assertTemporalEdge(db, &txn, .{
        .source_id = src_id,
        .target_id = dst_id,
        .edge_type = edge_type,
        .valid_from_ms = valid_from_ms,
        .properties = edge_props,
        .supersede_active = supersede_active,
        .coalesce_same_target = coalesce_same_target,
    }) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };

    db.commitTransaction(&txn) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    committed = true;

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.print(
        "{{\"edge_id\":{d},\"source_id\":{d},\"target_id\":{d},\"edge_type\":",
        .{ assert_res.edge_id, src_id, dst_id },
    );
    try writeJsonString(w, edge_type);
    try w.print(
        ",\"valid_from_ms\":{d},\"superseded_count\":{d},\"source_created\":{},\"target_created\":{},\"edge\":",
        .{ valid_from_ms, assert_res.superseded_count, source_created, target_created },
    );
    try writeHydratedEdgeJson(w, db, null, assert_res.edge_id, false);
    try w.writeByte('}');
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn parseJsonStringArray(allocator: Allocator, val_opt: ?std.json.Value) !?[]const []const u8 {
    const val = val_opt orelse return null;
    if (val == .null) return null;
    if (val != .array) return error.InvalidArgument;
    var list: std.ArrayList([]const u8) = .empty;
    for (val.array.items) |elem| {
        if (elem != .string) return error.InvalidArgument;
        try list.append(allocator, elem.string);
    }
    return try list.toOwnedSlice(allocator);
}

fn toolForgetClosure(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing arguments: root_node_ids is required", true);
    const roots_val = args.get("root_node_ids") orelse return try buildToolTextResult(allocator, id_val, "Missing required argument: root_node_ids", true);
    if (roots_val != .array) return try buildToolTextResult(allocator, id_val, "root_node_ids must be an array of node IDs", true);

    var root_ids: std.ArrayList(NodeId) = .empty;
    for (roots_val.array.items) |elem| {
        const n = jsonNumberToI64(elem) orelse return try buildToolTextResult(allocator, id_val, "root_node_ids elements must be positive integers", true);
        if (n <= 0) return try buildToolTextResult(allocator, id_val, "root_node_ids elements must be positive integers", true);
        try root_ids.append(allocator, @intCast(n));
    }

    const mode: temporal_memory.ForgetMode = if (args.get("mode")) |mv| blk: {
        if (mv == .null) break :blk .tombstone;
        if (mv != .string) return try buildToolTextResult(allocator, id_val, "mode must be 'tombstone' or 'hard_delete'", true);
        if (std.mem.eql(u8, mv.string, "tombstone")) break :blk .tombstone;
        if (std.mem.eql(u8, mv.string, "hard_delete")) break :blk .hard_delete;
        return try buildToolTextResult(allocator, id_val, "Unsupported mode: expected 'tombstone' or 'hard_delete'", true);
    } else .tombstone;

    const preserve_prop: ?[]const u8 = if (args.get("preserve_property")) |pv|
        (if (pv == .string and pv.string.len > 0) pv.string else null)
    else
        null;
    const timestamp_ms: ?i64 = if (args.get("timestamp_ms")) |tv|
        (if (tv == .null) null else jsonNumberToI64(tv))
    else
        null;

    const child_types = (parseJsonStringArray(allocator, args.get("child_edge_types")) catch {
        return try buildToolTextResult(allocator, id_val, "child_edge_types must be an array of strings", true);
    }) orelse &temporal_memory.default_child_edge_types;

    const prov_types = (parseJsonStringArray(allocator, args.get("provenance_edge_types")) catch {
        return try buildToolTextResult(allocator, id_val, "provenance_edge_types must be an array of strings", true);
    }) orelse &temporal_memory.default_provenance_edge_types;

    const remove_labels = (parseJsonStringArray(allocator, args.get("remove_labels")) catch {
        return try buildToolTextResult(allocator, id_val, "remove_labels must be an array of strings", true);
    }) orelse &[_][]const u8{};

    var txn = db.beginTransaction(.read_write) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    var committed = false;
    defer if (!committed) {
        db.abortTransaction(&txn) catch {};
    };

    const stats = temporal_memory.forgetClosure(db, &txn, root_ids.items, .{
        .mode = mode,
        .child_edge_types = child_types,
        .provenance_edge_types = prov_types,
        .preserve_property = preserve_prop,
        .remove_labels = remove_labels,
        .timestamp_ms = timestamp_ms,
    }) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };

    db.commitTransaction(&txn) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    committed = true;

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.print(
        "{{\"mode\":\"{s}\",\"roots_processed\":{d},\"derived_affected\":{d},\"total_affected\":{d}}}",
        .{
            @tagName(mode),
            stats.roots_processed,
            stats.derived_affected,
            stats.roots_processed + stats.derived_affected,
        },
    );
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn parseSandboxName(args_opt: ?std.json.ObjectMap) ?[]const u8 {
    const args = args_opt orelse return null;
    const nv = args.get("name") orelse return null;
    if (nv != .string) return null;
    const trimmed = std.mem.trim(u8, nv.string, " \t\r\n");
    return if (trimmed.len > 0) trimmed else null;
}

fn toolSandboxFork(
    allocator: Allocator,
    db: *Database,
    session: *SessionContext,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const name = parseSandboxName(args_opt) orelse {
        return try buildToolTextResult(allocator, id_val, "Missing required non-empty 'name'", true);
    };
    const replace = if (args_opt) |a| (if (a.get("replace")) |rv| (rv == .bool and rv.bool) else false) else false;

    if (!replace and session.sandboxes.contains(name)) {
        return try buildToolTextResult(allocator, id_val, "Sandbox already exists; discard it first or pass replace=true", true);
    }

    const forked = blk: {
        lockShared(options.rwlock);
        defer unlockShared(options.rwlock);
        break :blk db.fork(session.allocator) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
    };
    var handed_over = false;
    errdefer if (!handed_over) forked.close();

    if (session.sandboxes.fetchRemove(name)) |old_kv| {
        old_kv.value.close();
        session.allocator.free(old_kv.key);
    }

    const owned_name = try session.allocator.dupe(u8, name);
    errdefer session.allocator.free(owned_name);
    try session.sandboxes.put(session.allocator, owned_name, forked);
    handed_over = true;

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"sandbox\":");
    try writeJsonString(w, name);
    try w.print(
        ",\"status\":\"forked\",\"node_count\":{d},\"edge_count\":{d}}}",
        .{ forked.nodeCount(), forked.edgeCount() },
    );
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn toolSandboxQuery(
    allocator: Allocator,
    session: *SessionContext,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing arguments", true);
    const name = parseSandboxName(args_opt) orelse {
        return try buildToolTextResult(allocator, id_val, "Missing required non-empty 'name'", true);
    };
    const sandbox_db = session.sandboxes.get(name) orelse {
        return try buildToolTextResult(allocator, id_val, "SandboxNotFound", true);
    };

    const query_val = args.get("query") orelse args.get("cypher") orelse {
        return try buildToolTextResult(allocator, id_val, "Missing required argument: 'query'", true);
    };
    if (query_val != .string) return try buildToolTextResult(allocator, id_val, "'query' must be a string", true);
    const cypher = query_val.string;
    const include_vectors = if (args.get("include_vectors")) |iv| (iv == .bool and iv.bool) else false;

    var param_map = std.StringHashMap(PropertyValue).init(allocator);
    defer {
        var it = param_map.iterator();
        while (it.next()) |kv| {
            var v = kv.value_ptr.*;
            v.deinit(allocator);
        }
        param_map.deinit();
    }

    if (args.get("params")) |p_val| {
        if (p_val == .object) {
            var pit = p_val.object.iterator();
            while (pit.next()) |entry| {
                const pv = jsonToPropertyValue(allocator, entry.value_ptr.*) catch |err| {
                    return try buildToolTextResult(allocator, id_val, @errorName(err), true);
                };
                try param_map.put(entry.key_ptr.*, pv);
            }
        }
    }

    var detailed = (if (param_map.count() > 0)
        sandbox_db.queryWithParamsDetailed(cypher, &param_map)
    else
        sandbox_db.queryDetailed(cypher)) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    defer detailed.deinit();

    switch (detailed) {
        .failure => |failure| {
            var err_out = JsonBuf.init(allocator);
            const ew = &err_out;
            try ew.writeAll("{\"sandbox\":");
            try writeJsonString(ew, name);
            try ew.writeAll(",\"error\":");
            try writeJsonString(ew, failure.message);
            try ew.print(",\"stage\":\"{s}\"}}", .{@tagName(failure.stage)});
            return try buildToolTextResult(allocator, id_val, err_out.list.items, true);
        },
        .success => |result| {
            var out = JsonBuf.init(allocator);
            const w = &out;
            try w.writeAll("{\"sandbox\":");
            try writeJsonString(w, name);
            try w.writeAll(",\"columns\":[");
            for (result.columns, 0..) |col, i| {
                if (i > 0) try w.writeByte(',');
                try writeJsonString(w, col);
            }
            try w.writeAll("],\"rows\":[");
            for (result.rows, 0..) |row, r_idx| {
                if (r_idx > 0) try w.writeByte(',');
                try w.writeByte('{');
                for (result.columns, 0..) |col, c_idx| {
                    if (c_idx > 0) try w.writeByte(',');
                    try writeJsonString(w, col);
                    try w.writeByte(':');
                    if (c_idx < row.values.len) {
                        try writeResultValueJson(w, sandbox_db, null, row.values[c_idx], include_vectors);
                    } else {
                        try w.writeAll("null");
                    }
                }
                try w.writeByte('}');
            }
            try w.print("],\"row_count\":{d}}}", .{result.rows.len});
            return try buildToolTextResult(allocator, id_val, out.list.items, false);
        },
    }
}

fn toolSandboxDiff(
    allocator: Allocator,
    db: *Database,
    session: *SessionContext,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const name = parseSandboxName(args_opt) orelse {
        return try buildToolTextResult(allocator, id_val, "Missing required non-empty 'name'", true);
    };
    const sandbox_db = session.sandboxes.get(name) orelse {
        return try buildToolTextResult(allocator, id_val, "SandboxNotFound", true);
    };

    lockShared(options.rwlock);
    defer unlockShared(options.rwlock);

    var diff = diff_mod.diffFrom(allocator, sandbox_db, db) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    defer diff.deinit();

    const diff_json = diff_mod.formatDiffJson(allocator, &diff) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    return try buildToolTextResult(allocator, id_val, diff_json, false);
}

fn toolSandboxMerge(
    allocator: Allocator,
    db: *Database,
    session: *SessionContext,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const name = parseSandboxName(args_opt) orelse {
        return try buildToolTextResult(allocator, id_val, "Missing required non-empty 'name'", true);
    };
    const close_after = if (args_opt) |a|
        (if (a.get("close_after")) |cv| (if (cv == .bool) cv.bool else true) else true)
    else
        true;

    const sandbox_db = session.sandboxes.get(name) orelse {
        return try buildToolTextResult(allocator, id_val, "SandboxNotFound", true);
    };

    const stats = blk: {
        lockExclusive(options.rwlock);
        defer unlockExclusive(options.rwlock);
        break :blk diff_mod.mergeFork(allocator, db, sandbox_db) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
    };

    if (close_after) {
        if (session.sandboxes.fetchRemove(name)) |kv| {
            kv.value.close();
            session.allocator.free(kv.key);
        }
    }

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"sandbox\":");
    try writeJsonString(w, name);
    try w.print(
        ",\"merged\":true,\"closed\":{},\"nodes_added\":{d},\"nodes_modified\":{d},\"nodes_deleted\":{d},\"edges_added\":{d},\"edges_modified\":{d},\"edges_deleted\":{d}}}",
        .{
            close_after,
            stats.nodes_added,
            stats.nodes_modified,
            stats.nodes_deleted,
            stats.edges_added,
            stats.edges_modified,
            stats.edges_deleted,
        },
    );
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn toolSandboxDiscard(
    allocator: Allocator,
    session: *SessionContext,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
) ![]u8 {
    const name = parseSandboxName(args_opt) orelse {
        return try buildToolTextResult(allocator, id_val, "Missing required non-empty 'name'", true);
    };
    const kv = session.sandboxes.fetchRemove(name) orelse {
        return try buildToolTextResult(allocator, id_val, "SandboxNotFound", true);
    };
    kv.value.close();
    session.allocator.free(kv.key);

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"sandbox\":");
    try writeJsonString(w, name);
    try w.writeAll(",\"discarded\":true}");
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn toolLink(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing arguments", true);
    const src_val = args.get("source_id") orelse return try buildToolTextResult(allocator, id_val, "Missing source_id", true);
    const dst_val = args.get("target_id") orelse return try buildToolTextResult(allocator, id_val, "Missing target_id", true);
    const type_val = args.get("type") orelse return try buildToolTextResult(allocator, id_val, "Missing relationship type", true);

    const src_i64 = jsonNumberToI64(src_val) orelse return try buildToolTextResult(allocator, id_val, "source_id must be integer", true);
    const dst_i64 = jsonNumberToI64(dst_val) orelse return try buildToolTextResult(allocator, id_val, "target_id must be integer", true);
    if (src_i64 <= 0 or dst_i64 <= 0) return try buildToolTextResult(allocator, id_val, "node IDs must be positive integers", true);
    if (type_val != .string or type_val.string.len == 0) return try buildToolTextResult(allocator, id_val, "type must be a non-empty string", true);

    var txn = db.beginTransaction(.read_write) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    var committed = false;
    defer if (!committed) {
        db.abortTransaction(&txn) catch {};
    };

    const edge_id = db.createEdgeAndGetId(&txn, @intCast(src_i64), @intCast(dst_i64), type_val.string) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };

    if (args.get("valid_from")) |vf_val| {
        if (jsonNumberToI64(vf_val)) |vf| {
            try db.setEdgePropertyById(&txn, edge_id, "valid_from", .{ .int_val = vf });
        }
    }
    if (args.get("properties")) |props_val| {
        if (props_val == .object) {
            var pit = props_val.object.iterator();
            while (pit.next()) |kv| {
                const pv = try jsonToPropertyValue(allocator, kv.value_ptr.*);
                try db.setEdgePropertyById(&txn, edge_id, kv.key_ptr.*, pv);
            }
        }
    }

    db.commitTransaction(&txn) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    committed = true;

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.print("{{\"edge_id\":{d},\"edge\":", .{edge_id});
    try writeHydratedEdgeJson(w, db, null, edge_id, false);
    try w.writeByte('}');
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn toolForget(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing arguments", true);
    const nid_val = args.get("node_id") orelse return try buildToolTextResult(allocator, id_val, "Missing node_id", true);
    const nid_i64 = jsonNumberToI64(nid_val) orelse return try buildToolTextResult(allocator, id_val, "node_id must be integer", true);
    if (nid_i64 <= 0) return try buildToolTextResult(allocator, id_val, "node_id must be positive", true);
    const node_id: NodeId = @intCast(nid_i64);

    const hard_delete = if (args.get("hard_delete")) |v| (v == .bool and v.bool) else false;
    const valid_to: i64 = if (args.get("valid_to")) |v| (jsonNumberToI64(v) orelse compat.milliTimestamp()) else compat.milliTimestamp();

    var txn = db.beginTransaction(.read_write) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    var committed = false;
    defer if (!committed) {
        db.abortTransaction(&txn) catch {};
    };

    if (!(db.nodeExistsInTxn(&txn, node_id) catch false)) {
        return try buildToolTextResult(allocator, id_val, "NodeNotFound", true);
    }

    if (hard_delete) {
        db.detachDeleteNode(&txn, node_id) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
    } else {
        db.setNodeProperty(&txn, node_id, "valid_to", .{ .int_val = valid_to }) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
    }

    db.commitTransaction(&txn) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };
    committed = true;

    var out = JsonBuf.init(allocator);
    const w = &out;
    if (hard_delete) {
        try w.print("{{\"node_id\":{d},\"action\":\"hard_deleted\"}}", .{node_id});
    } else {
        try w.print("{{\"node_id\":{d},\"action\":\"invalidated\",\"valid_to\":{d}}}", .{ node_id, valid_to });
    }
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn toolResolveEntity(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    args_opt: ?std.json.ObjectMap,
    options: ServeOptions,
) ![]u8 {
    const args = args_opt orelse return try buildToolTextResult(allocator, id_val, "Missing arguments: name is required", true);
    const name_val = args.get("name") orelse return try buildToolTextResult(allocator, id_val, "Missing required argument: name", true);
    if (name_val != .string or std.mem.trim(u8, name_val.string, " \t\r\n").len == 0) {
        return try buildToolTextResult(allocator, id_val, "name must be a non-empty string", true);
    }
    const name = name_val.string;
    const label = if (args.get("label")) |v| (if (v == .string and v.string.len > 0) v.string else "Entity") else "Entity";
    const name_prop = if (args.get("name_property")) |v| (if (v == .string and v.string.len > 0) v.string else "name") else "name";
    const aliases_prop: ?[]const u8 = if (args.get("aliases_property")) |v|
        (if (v == .string) (if (v.string.len > 0) v.string else null) else "aliases")
    else
        "aliases";
    const vec_prop: ?[]const u8 = if (args.get("vector_property")) |v| (if (v == .string and v.string.len > 0) v.string else null) else null;

    var qvec: []f32 = &.{};
    if (args.get("vector")) |v_arr| {
        if (v_arr != .array or v_arr.array.items.len == 0) {
            return try buildToolTextResult(allocator, id_val, "vector must be a non-empty float array", true);
        }
        qvec = try allocator.alloc(f32, v_arr.array.items.len);
        for (v_arr.array.items, 0..) |elem, idx| {
            qvec[idx] = jsonNumberToF32(elem) orelse return try buildToolTextResult(allocator, id_val, "vector elements must be numbers", true);
        }
    }

    const max_edit_i64 = if (args.get("max_edit_distance")) |v| (jsonNumberToI64(v) orelse 2) else 2;
    const max_edits: u32 = if (max_edit_i64 <= 0) 0 else @intCast(@min(max_edit_i64, 8));
    const max_vec_dist: f32 = if (args.get("max_vector_distance")) |v| (jsonNumberToF32(v) orelse 0.15) else 0.15;
    const use_hash_embed = if (args.get("use_hash_embed")) |v| (v == .bool and v.bool) else false;
    const default_create = !options.read_only;
    const create_if_missing = if (args.get("create_if_missing")) |v| (if (v == .bool) v.bool else default_create) else default_create;
    const record_alias = if (args.get("record_alias")) |v| (if (v == .bool) v.bool else !options.read_only) else !options.read_only;

    if (options.read_only and create_if_missing) {
        return try buildToolTextResult(allocator, id_val, "create_if_missing=true is not allowed in --read-only mode", true);
    }

    const needs_write = !options.read_only and (create_if_missing or record_alias);
    if (needs_write) lockExclusive(options.rwlock) else lockShared(options.rwlock);
    defer if (needs_write) unlockExclusive(options.rwlock) else unlockShared(options.rwlock);

    const model_spec_opt = effectiveEmbedModel(args, options);
    var effective_vec_prop = vec_prop;
    if (needs_write) {
        if (!(db.hasNodePropertyIndex(label, name_prop) catch false)) {
            db.createNodePropertyIndex(label, name_prop) catch {};
        }
        if (!(db.hasNodeFtsIndex(label, name_prop) catch false)) {
            db.createNodeFtsIndex(label, name_prop) catch {};
        }
        if (model_spec_opt) |ms| {
            const target_vprop = effective_vec_prop orelse "embedding";
            if (db.findScopedVectorIndex(label, target_vprop) == null and db.hnsw_index == null) {
                if (lattice.vector.model_registry.acquireGlobalEngine(ms)) |acquired| {
                    db.createNodeVectorIndex(label, target_vprop, .{
                        .dimensions = @intCast(acquired.engine.dimensions()),
                        .metric = .cosine,
                    }) catch {};
                } else |_| {}
            }
            if (effective_vec_prop == null and db.findScopedVectorIndex(label, target_vprop) != null) {
                effective_vec_prop = target_vprop;
            }
        }
    } else if (model_spec_opt != null and effective_vec_prop == null) {
        if (db.findScopedVectorIndex(label, "embedding") != null) {
            effective_vec_prop = "embedding";
        }
    }

    var txn_opt: ?Transaction = null;
    var committed = false;
    if (needs_write) {
        txn_opt = db.beginTransaction(.read_write) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
    }
    defer if (txn_opt) |*t| {
        if (!committed) db.abortTransaction(t) catch {};
    };

    const res = db.resolveEntityInTxn(allocator, if (txn_opt) |*t| t else null, .{
        .label = label,
        .name = name,
        .name_property = name_prop,
        .aliases_property = aliases_prop,
        .vector_property = effective_vec_prop,
        .query_vector = if (qvec.len > 0) qvec else null,
        .max_edit_distance = max_edits,
        .max_vector_distance = max_vec_dist,
        .use_hash_embed = use_hash_embed,
        .use_local_embed = model_spec_opt != null,
        .embed_model = model_spec_opt,
        .create_if_missing = create_if_missing,
        .record_alias = record_alias and needs_write,
    }) catch |err| {
        return try buildToolTextResult(allocator, id_val, @errorName(err), true);
    };

    if (txn_opt) |*t| {
        db.commitTransaction(t) catch |err| {
            return try buildToolTextResult(allocator, id_val, @errorName(err), true);
        };
        committed = true;
    }

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.print(
        "{{\"found\":{},\"created\":{},\"node_id\":{d},\"match_kind\":\"{s}\",\"confidence\":{d:.4},\"node\":",
        .{ res.found, res.created, res.node_id, res.match_kind.name(), res.confidence },
    );
    if (res.found and res.node_id != 0) {
        try writeHydratedNodeJson(w, db, null, res.node_id, false);
    } else {
        try w.writeAll("null");
    }
    try w.writeByte('}');
    return try buildToolTextResult(allocator, id_val, out.list.items, false);
}

fn handleResourcesList(allocator: Allocator, id_val: std.json.Value) ![]u8 {
    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll(
        \\{"resources":[{"uri":"lattice://schema","name":"Database Schema & Indexes","description":"Node labels, relationship types, property/FTS/vector indexes, counts, and changefeed status.","mimeType":"application/json"}
    );
    for (agent_docs.Topic.all) |topic| {
        try w.writeAll(",{\"uri\":");
        try writeJsonString(w, topic.mcpUri());
        try w.writeAll(",\"name\":");
        try writeJsonString(w, topic.title());
        try w.writeAll(",\"description\":");
        try writeJsonString(w, topic.summary());
        try w.writeAll(",\"mimeType\":\"text/markdown\"}");
    }
    try w.writeAll("]}");
    return try buildJsonRpcResultRaw(allocator, id_val, out.list.items);
}

fn handleResourcesRead(
    allocator: Allocator,
    db: *Database,
    id_val: std.json.Value,
    params_opt: ?std.json.Value,
    options: ServeOptions,
) ![]u8 {
    const params = params_opt orelse return try buildJsonRpcError(allocator, id_val, -32602, "Missing params");
    if (params != .object) return try buildJsonRpcError(allocator, id_val, -32602, "params must be object");
    const uri_val = params.object.get("uri") orelse return try buildJsonRpcError(allocator, id_val, -32602, "Missing uri");
    if (uri_val != .string) return try buildJsonRpcError(allocator, id_val, -32602, "uri must be string");

    if (std.mem.eql(u8, uri_val.string, "lattice://schema")) {
        lockShared(options.rwlock);
        defer unlockShared(options.rwlock);
        const schema_json = try buildSchemaJson(allocator, db, options.read_only);
        var out = JsonBuf.init(allocator);
        const w = &out;
        try w.writeAll("{\"contents\":[{\"uri\":\"lattice://schema\",\"mimeType\":\"application/json\",\"text\":");
        try writeJsonString(w, schema_json);
        try w.writeAll("}]}");
        return try buildJsonRpcResultRaw(allocator, id_val, out.list.items);
    }
    if (agent_docs.Topic.fromMcpUri(uri_val.string)) |topic| {
        var out = JsonBuf.init(allocator);
        const w = &out;
        try w.writeAll("{\"contents\":[{\"uri\":");
        try writeJsonString(w, topic.mcpUri());
        try w.writeAll(",\"mimeType\":\"text/markdown\",\"text\":");
        try writeJsonString(w, topic.markdown());
        try w.writeAll("}]}");
        return try buildJsonRpcResultRaw(allocator, id_val, out.list.items);
    }
    return try buildJsonRpcError(allocator, id_val, -32602, "Unknown resource URI");
}

fn handlePromptsList(allocator: Allocator, id_val: std.json.Value) ![]u8 {
    return try buildJsonRpcResultRaw(
        allocator,
        id_val,
        \\{"prompts":[{"name":"cypher-guide","description":"LatticeDB Cypher syntax reference including <=> vector distance, @@ BM25 search, embed()/rerank(), MATCH ... AS OF, and CALL procedures."},{"name":"memory-workflow","description":"Recommended workflow for maintaining temporal agent memory in LatticeDB."},{"name":"client-sdk-guide","description":"Exact SDK signatures, Neo4j anti-hallucination guardrails, and canonical recipes for writing LatticeDB client code.","arguments":[{"name":"language","description":"Target SDK: python, typescript, java, go, swift, cypher, or overview (default: overview)","required":false}]}]}
        ,
    );
}

fn handlePromptsGet(
    allocator: Allocator,
    id_val: std.json.Value,
    params_opt: ?std.json.Value,
) ![]u8 {
    const params = params_opt orelse return try buildJsonRpcError(allocator, id_val, -32602, "Missing params");
    if (params != .object) return try buildJsonRpcError(allocator, id_val, -32602, "params must be object");
    const name_val = params.object.get("name") orelse return try buildJsonRpcError(allocator, id_val, -32602, "Missing prompt name");
    if (name_val != .string) return try buildJsonRpcError(allocator, id_val, -32602, "name must be string");

    var dynamic_text: ?[]u8 = null;
    defer if (dynamic_text) |buf| allocator.free(buf);

    const prompt_text: []const u8 = if (std.mem.eql(u8, name_val.string, "cypher-guide"))
        agent_docs.Topic.cypher.markdown()
    else if (std.mem.eql(u8, name_val.string, "memory-workflow"))
        "Temporal Agent Memory Workflow:\n1. Before answering user/project questions, call lattice_recall(query=..., hops=1) to retrieve active facts and connected graph context.\n2. When learning a stable fact, decision, or preference, call lattice_remember(key='domain.topic', text='...', kind='fact'|'decision'|'preference'). Re-using key automatically marks outdated facts with valid_to and links [:SUPERSEDES] so history stays auditable.\n3. Connect related memories and entities with lattice_link.\n4. Use lattice_recall(active_only=false) or lattice_recall(as_of_ms=...) to inspect how facts evolved over time."
    else if (std.mem.eql(u8, name_val.string, "client-sdk-guide")) blk: {
        var lang_raw: []const u8 = "overview";
        if (params.object.get("arguments")) |args_v| {
            if (args_v == .object) {
                if (args_v.object.get("language")) |lv| {
                    if (lv == .string and lv.string.len > 0) lang_raw = lv.string;
                }
            }
        }
        const topic = agent_docs.Topic.fromString(lang_raw) orelse return try buildJsonRpcError(
            allocator,
            id_val,
            -32602,
            "Unknown language; expected python, typescript, java, go, swift, dotnet, cypher, or overview",
        );
        if (topic == .overview) break :blk topic.markdown();
        dynamic_text = try std.fmt.allocPrint(
            allocator,
            "{s}\n---\n\n{s}",
            .{ agent_docs.Topic.overview.markdown(), topic.markdown() },
        );
        break :blk dynamic_text.?;
    } else return try buildJsonRpcError(allocator, id_val, -32602, "Unknown prompt name");

    var out = JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"messages\":[{\"role\":\"user\",\"content\":{\"type\":\"text\",\"text\":");
    try writeJsonString(w, prompt_text);
    try w.writeAll("}}]}");
    return try buildJsonRpcResultRaw(allocator, id_val, out.list.items);
}

test "mcp: in-memory JSON-RPC initialize, remember, temporal supersede, and recall" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    const input_script =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2024-11-05\"}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"key\":\"deploy.platform\",\"text\":\"Primary deployment runs on Fly.io\",\"kind\":\"decision\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"key\":\"deploy.platform\",\"text\":\"Migrated primary deployment to Cloudflare Workers\",\"kind\":\"decision\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_recall\",\"arguments\":{\"query\":\"deployment\",\"active_only\":true}}}\n";

    var slice_ctx = SliceCtx{ .data = input_script };
    var input = InputStream.fromSlice(&slice_ctx);

    var stdout_buf = JsonBuf.init(allocator);
    defer stdout_buf.deinit();
    var stderr_buf = JsonBuf.init(allocator);
    defer stderr_buf.deinit();

    try serve(
        allocator,
        db,
        &input,
        &stdout_buf,
        &stderr_buf,
        .{ .read_only = false },
    );

    const output_text = stdout_buf.list.items;
    try std.testing.expect(std.mem.indexOf(u8, output_text, "\"protocolVersion\":\"2024-11-05\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, output_text, "Cloudflare Workers") != null);
    // Response #4 (active_only recall) should surface Cloudflare Workers and filter out superseded Fly.io.
    var lines = std.mem.splitScalar(u8, std.mem.trim(u8, output_text, "\n"), '\n');
    var line_count: usize = 0;
    var last_line: []const u8 = "";
    while (lines.next()) |line| {
        line_count += 1;
        last_line = line;
    }
    try std.testing.expectEqual(@as(usize, 4), line_count);
    try std.testing.expect(std.mem.indexOf(u8, last_line, "Cloudflare Workers") != null);
    try std.testing.expect(std.mem.indexOf(u8, last_line, "Fly.io") == null);
}

test "mcp: exposes lattice://docs/* resources and client-sdk-guide prompt" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    const input_script =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"resources/list\"}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"resources/read\",\"params\":{\"uri\":\"lattice://docs/java\"}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"prompts/get\",\"params\":{\"name\":\"client-sdk-guide\",\"arguments\":{\"language\":\"swift\"}}}\n";

    var slice_ctx = SliceCtx{ .data = input_script };
    var input = InputStream.fromSlice(&slice_ctx);

    var stdout_buf = JsonBuf.init(allocator);
    defer stdout_buf.deinit();
    var stderr_buf = JsonBuf.init(allocator);
    defer stderr_buf.deinit();

    try serve(allocator, db, &input, &stdout_buf, &stderr_buf, .{ .read_only = true });

    const out = stdout_buf.list.items;
    try std.testing.expect(std.mem.indexOf(u8, out, "lattice://docs/cypher") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "org.latticedb:latticedb") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "latticedb-swift") != null);
}

fn extractMcpToolPayloadAlloc(allocator: Allocator, rpc_line: []const u8) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, rpc_line, .{});
    defer parsed.deinit();
    const res = parsed.value.object.get("result") orelse return error.MissingResult;
    const is_err = res.object.get("isError") orelse return error.MissingIsError;
    if (is_err == .bool and is_err.bool) return error.ToolReturnedError;
    const content = res.object.get("content") orelse return error.MissingContent;
    const first = content.array.items[0];
    const text = first.object.get("text").?.string;
    return try allocator.dupe(u8, text);
}

fn runMcpScriptLinesAlloc(
    allocator: Allocator,
    db: *Database,
    script: []const u8,
    options: ServeOptions,
) !struct { raw: []u8, lines: [][]const u8 } {
    var slice_ctx = SliceCtx{ .data = script };
    var input = InputStream.fromSlice(&slice_ctx);
    var stdout_buf = JsonBuf.init(allocator);
    errdefer stdout_buf.deinit();
    var stderr_buf = JsonBuf.init(allocator);
    defer stderr_buf.deinit();

    try serve(allocator, db, &input, &stdout_buf, &stderr_buf, options);

    const raw = try stdout_buf.toOwnedSlice();
    errdefer allocator.free(raw);

    var lines_list: std.ArrayList([]const u8) = .empty;
    errdefer lines_list.deinit(allocator);
    var it = std.mem.splitScalar(u8, std.mem.trim(u8, raw, "\r\n"), '\n');
    while (it.next()) |ln| {
        if (ln.len > 0) try lines_list.append(allocator, ln);
    }
    return .{
        .raw = raw,
        .lines = try lines_list.toOwnedSlice(allocator),
    };
}

test "mcp: lattice_assert_temporal_fact SQL:2011 supersession and Cypher AS OF verification" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    const script =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_assert_temporal_fact\",\"arguments\":{\"subject_label\":\"Person\",\"subject_name\":\"Alice\",\"predicate\":\"WORKS_AT\",\"object_label\":\"Company\",\"object_name\":\"Acme\",\"valid_from_ms\":1000,\"properties\":{\"role\":\"Engineer\"}}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_assert_temporal_fact\",\"arguments\":{\"subject_label\":\"Person\",\"subject_name\":\"Alice\",\"predicate\":\"WORKS_AT\",\"object_label\":\"Company\",\"object_name\":\"Globex\",\"valid_from_ms\":2000,\"properties\":{\"role\":\"Principal\"}}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_query\",\"arguments\":{\"cypher\":\"MATCH (p:Person {name: 'Alice'})-[r:WORKS_AT]->(c:Company) AS OF 1500 RETURN c.name AS company, r.role AS role\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_query\",\"arguments\":{\"cypher\":\"MATCH (p:Person {name: 'Alice'})-[r:WORKS_AT]->(c:Company) AS OF 2500 RETURN c.name AS company, r.role AS role\"}}}\n";

    const run = try runMcpScriptLinesAlloc(allocator, db, script, .{ .read_only = false });
    defer allocator.free(run.raw);
    defer allocator.free(run.lines);

    try std.testing.expectEqual(@as(usize, 4), run.lines.len);

    const p1 = try extractMcpToolPayloadAlloc(allocator, run.lines[0]);
    defer allocator.free(p1);
    try std.testing.expect(std.mem.indexOf(u8, p1, "\"superseded_count\":0") != null);
    try std.testing.expect(std.mem.indexOf(u8, p1, "\"source_created\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, p1, "\"target_created\":true") != null);

    const p2 = try extractMcpToolPayloadAlloc(allocator, run.lines[1]);
    defer allocator.free(p2);
    try std.testing.expect(std.mem.indexOf(u8, p2, "\"superseded_count\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, p2, "\"source_created\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, p2, "\"target_created\":true") != null);

    // Also test explicit (source_id, target_id, edge_type) form by extracting IDs from p2
    var p2_parsed = try std.json.parseFromSlice(std.json.Value, allocator, p2, .{});
    defer p2_parsed.deinit();
    const alice_id = p2_parsed.value.object.get("source_id").?.integer;
    const globex_id = p2_parsed.value.object.get("target_id").?.integer;

    // AS OF 1500 sees Acme ("Engineer"), NOT Globex
    const as_of_1500 = try extractMcpToolPayloadAlloc(allocator, run.lines[2]);
    defer allocator.free(as_of_1500);
    try std.testing.expect(std.mem.indexOf(u8, as_of_1500, "\"Acme\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, as_of_1500, "\"Engineer\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, as_of_1500, "\"Globex\"") == null);

    // AS OF 2500 sees Globex ("Principal"), NOT Acme
    const as_of_2500 = try extractMcpToolPayloadAlloc(allocator, run.lines[3]);
    defer allocator.free(as_of_2500);
    try std.testing.expect(std.mem.indexOf(u8, as_of_2500, "\"Globex\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, as_of_2500, "\"Principal\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, as_of_2500, "\"Acme\"") == null);

    // Coalesce same target via explicit node IDs
    const id_script = try std.fmt.allocPrint(
        allocator,
        "{{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{{\"name\":\"lattice_assert_temporal_fact\",\"arguments\":{{\"source_id\":{d},\"target_id\":{d},\"edge_type\":\"WORKS_AT\",\"valid_from_ms\":3000,\"properties\":{{\"role\":\"Fellow\"}}}}}}}}\n",
        .{ alice_id, globex_id },
    );
    defer allocator.free(id_script);

    const run2 = try runMcpScriptLinesAlloc(allocator, db, id_script, .{ .read_only = false });
    defer allocator.free(run2.raw);
    defer allocator.free(run2.lines);
    const p5 = try extractMcpToolPayloadAlloc(allocator, run2.lines[0]);
    defer allocator.free(p5);
    try std.testing.expect(std.mem.indexOf(u8, p5, "\"superseded_count\":0") != null);
    try std.testing.expect(std.mem.indexOf(u8, p5, "\"Fellow\"") != null);
}

test "mcp: lattice_forget_closure transitive provenance tombstone and hard_delete invalidation" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    try db.createNodeFtsIndex("Memory", "text");

    var doc_id: NodeId = 0;
    var chunk_id: NodeId = 0;
    var claim_id: NodeId = 0;
    var summary_id: NodeId = 0;
    var control_id: NodeId = 0;
    var hard_root_id: NodeId = 0;
    var hard_child_id: NodeId = 0;

    {
        var txn = try db.beginTransaction(.read_write);
        doc_id = try db.createNode(&txn, &.{"Memory"});
        try db.setNodeProperty(&txn, doc_id, "key", .{ .string_val = "doc.secret" });
        try db.setNodeProperty(&txn, doc_id, "text", .{ .string_val = "classified project nightfall root document" });

        chunk_id = try db.createNode(&txn, &.{"Memory"});
        try db.setNodeProperty(&txn, chunk_id, "key", .{ .string_val = "chunk.secret" });
        try db.setNodeProperty(&txn, chunk_id, "text", .{ .string_val = "nightfall chunk payload" });
        _ = try db.createEdgeAndGetId(&txn, doc_id, chunk_id, "HAS_CHUNK");

        claim_id = try db.createNode(&txn, &.{"Memory"});
        try db.setNodeProperty(&txn, claim_id, "key", .{ .string_val = "claim.secret" });
        try db.setNodeProperty(&txn, claim_id, "text", .{ .string_val = "nightfall derived claim" });
        _ = try db.createEdgeAndGetId(&txn, claim_id, chunk_id, "EVIDENCED_BY");

        summary_id = try db.createNode(&txn, &.{"Memory"});
        try db.setNodeProperty(&txn, summary_id, "key", .{ .string_val = "summary.secret" });
        try db.setNodeProperty(&txn, summary_id, "text", .{ .string_val = "nightfall executive summary" });
        _ = try db.createEdgeAndGetId(&txn, summary_id, claim_id, "DERIVED_FROM");

        control_id = try db.createNode(&txn, &.{"Memory"});
        try db.setNodeProperty(&txn, control_id, "key", .{ .string_val = "control.public" });
        try db.setNodeProperty(&txn, control_id, "text", .{ .string_val = "nightfall public press release" });

        hard_root_id = try db.createNode(&txn, &.{"TempDoc"});
        hard_child_id = try db.createNode(&txn, &.{"TempClaim"});
        _ = try db.createEdgeAndGetId(&txn, hard_child_id, hard_root_id, "COMPILED_FROM");

        try db.commitTransaction(&txn);
    }

    const script = try std.fmt.allocPrint(
        allocator,
        "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{{\"name\":\"lattice_forget_closure\",\"arguments\":{{\"root_node_ids\":[{d}],\"mode\":\"tombstone\",\"preserve_property\":\"key\",\"timestamp_ms\":9999}}}}}}\n" ++
            "{{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{{\"name\":\"lattice_recall\",\"arguments\":{{\"query\":\"nightfall\"}}}}}}\n" ++
            "{{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{{\"name\":\"lattice_forget_closure\",\"arguments\":{{\"root_node_ids\":[{d}],\"mode\":\"hard_delete\"}}}}}}\n",
        .{ doc_id, hard_root_id },
    );
    defer allocator.free(script);

    const run = try runMcpScriptLinesAlloc(allocator, db, script, .{ .read_only = false });
    defer allocator.free(run.raw);
    defer allocator.free(run.lines);
    try std.testing.expectEqual(@as(usize, 3), run.lines.len);

    const forget_json = try extractMcpToolPayloadAlloc(allocator, run.lines[0]);
    defer allocator.free(forget_json);
    try std.testing.expect(std.mem.indexOf(u8, forget_json, "\"roots_processed\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, forget_json, "\"derived_affected\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, forget_json, "\"total_affected\":4") != null);

    // Tombstoned nodes keep preserved 'key', have deleted=true & deleted_at=9999, and text is purged.
    for ([_]NodeId{ doc_id, chunk_id, claim_id, summary_id }) |nid| {
        const del_val = (try db.getNodeProperty(nid, "deleted")).?;
        try std.testing.expectEqual(true, del_val.bool_val);
        const ts_val = (try db.getNodeProperty(nid, "deleted_at")).?;
        try std.testing.expectEqual(@as(i64, 9999), ts_val.int_val);
        try std.testing.expect((try db.getNodeProperty(nid, "text")) == null);
        var key_val = (try db.getNodeProperty(nid, "key")).?;
        defer key_val.deinit(db.allocator);
        try std.testing.expect(key_val == .string_val and key_val.string_val.len > 0);
    }

    // Recall for "nightfall" ONLY surfaces the untouched control node.
    const recall_json = try extractMcpToolPayloadAlloc(allocator, run.lines[1]);
    defer allocator.free(recall_json);
    try std.testing.expect(std.mem.indexOf(u8, recall_json, "control.public") != null);
    try std.testing.expect(std.mem.indexOf(u8, recall_json, "doc.secret") == null);
    try std.testing.expect(std.mem.indexOf(u8, recall_json, "summary.secret") == null);

    // Hard-deleted provenance closure nodes no longer exist at all.
    const hard_json = try extractMcpToolPayloadAlloc(allocator, run.lines[2]);
    defer allocator.free(hard_json);
    try std.testing.expect(std.mem.indexOf(u8, hard_json, "\"roots_processed\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, hard_json, "\"derived_affected\":1") != null);
    try std.testing.expect(!(try db.nodeExists(hard_root_id)));
    try std.testing.expect(!(try db.nodeExists(hard_child_id)));
}

test "mcp: speculative CoW sandboxes fork, query, diff, discard, merge, and session cleanup" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    {
        var init_res = try db.query("CREATE (:Service {name: 'api', version: 1})");
        init_res.deinit();
    }

    const script =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_sandbox_fork\",\"arguments\":{\"name\":\"plan-a\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_sandbox_fork\",\"arguments\":{\"name\":\"plan-b\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_sandbox_fork\",\"arguments\":{\"name\":\"unclosed-on-exit\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_sandbox_query\",\"arguments\":{\"name\":\"plan-a\",\"query\":\"MATCH (s:Service {name: 'api'}) SET s.version = $ver CREATE (s)-[:USES]->(:Cache {engine: 'redis'}) RETURN s.version AS ver\",\"params\":{\"ver\":2}}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_sandbox_query\",\"arguments\":{\"name\":\"plan-b\",\"query\":\"MATCH (s:Service) DETACH DELETE s\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_query\",\"arguments\":{\"cypher\":\"MATCH (s:Service {name: 'api'}) RETURN s.version AS ver\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_sandbox_diff\",\"arguments\":{\"name\":\"plan-a\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":8,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_sandbox_discard\",\"arguments\":{\"name\":\"plan-b\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_sandbox_merge\",\"arguments\":{\"name\":\"plan-a\",\"close_after\":true}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_query\",\"arguments\":{\"cypher\":\"MATCH (s:Service {name: 'api'})-[:USES]->(c:Cache) RETURN s.version AS ver, c.engine AS cache\"}}}\n";

    const run = try runMcpScriptLinesAlloc(allocator, db, script, .{ .read_only = false });
    defer allocator.free(run.raw);
    defer allocator.free(run.lines);
    try std.testing.expectEqual(@as(usize, 10), run.lines.len);

    // Step 6: before merge, main db is completely untouched (version == 1, nodeCount == 1)
    const before_merge = try extractMcpToolPayloadAlloc(allocator, run.lines[5]);
    defer allocator.free(before_merge);
    try std.testing.expect(std.mem.indexOf(u8, before_merge, "\"ver\":1") != null);

    // Step 7: diff of plan-a reports 1 added node, 1 modified node, 1 added edge
    const diff_payload = try extractMcpToolPayloadAlloc(allocator, run.lines[6]);
    defer allocator.free(diff_payload);
    try std.testing.expect(std.mem.indexOf(u8, diff_payload, "\"is_empty\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, diff_payload, "\"nodes_added\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, diff_payload, "\"nodes_modified\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, diff_payload, "\"edges_added\":1") != null);

    // Step 8: plan-b discarded cleanly
    const discard_payload = try extractMcpToolPayloadAlloc(allocator, run.lines[7]);
    defer allocator.free(discard_payload);
    try std.testing.expect(std.mem.indexOf(u8, discard_payload, "\"discarded\":true") != null);

    // Step 9: plan-a merged atomically with expected MergeStats
    const merge_payload = try extractMcpToolPayloadAlloc(allocator, run.lines[8]);
    defer allocator.free(merge_payload);
    try std.testing.expect(std.mem.indexOf(u8, merge_payload, "\"merged\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, merge_payload, "\"nodes_added\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, merge_payload, "\"nodes_modified\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, merge_payload, "\"edges_added\":1") != null);

    // Step 10: main db now sees version 2 + connected Redis cache, and plan-b's deletion never touched main db!
    const after_merge = try extractMcpToolPayloadAlloc(allocator, run.lines[9]);
    defer allocator.free(after_merge);
    try std.testing.expect(std.mem.indexOf(u8, after_merge, "\"ver\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, after_merge, "\"redis\"") != null);
    try std.testing.expectEqual(@as(u64, 2), db.nodeCount());
    try std.testing.expectEqual(@as(u64, 1), db.edgeCount());
}

test "mcp: lattice_recall supports temporal window_start_ms/window_end_ms/window_strict and filter_property/filter_value" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    try ensureMemorySchema(db);
    try db.createNodePropertyIndex("Memory", "tenant");

    const setup_and_close =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"key\":\"alpha.arch\",\"text\":\"Alpha early architecture note\",\"valid_from\":1000,\"properties\":{\"tenant\":\"alpha\"}}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"key\":\"alpha.arch\",\"text\":\"Alpha Q3 architecture migration\",\"valid_from\":5000,\"properties\":{\"tenant\":\"alpha\"}}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"key\":\"beta.arch\",\"text\":\"Beta Q3 architecture migration\",\"valid_from\":5200,\"properties\":{\"tenant\":\"beta\"}}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_recall\",\"arguments\":{\"query\":\"architecture\",\"active_only\":false,\"window_start_ms\":5000,\"window_end_ms\":6000,\"window_strict\":true,\"filter_property\":\"tenant\",\"filter_value\":\"alpha\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_recall\",\"arguments\":{\"query\":\"architecture\",\"active_only\":false,\"window_start_ms\":900,\"window_end_ms\":2000,\"window_strict\":true,\"filter_property\":\"tenant\",\"filter_value\":\"alpha\"}}}\n";

    const run = try runMcpScriptLinesAlloc(allocator, db, setup_and_close, .{ .read_only = false });
    defer allocator.free(run.raw);
    defer allocator.free(run.lines);
    try std.testing.expectEqual(@as(usize, 5), run.lines.len);

    // Window [5000, 6000] + tenant=alpha returns ONLY "Alpha Q3 architecture migration" ([1000, 5000) ended at 5000)
    const q3_alpha = try extractMcpToolPayloadAlloc(allocator, run.lines[3]);
    defer allocator.free(q3_alpha);
    try std.testing.expect(std.mem.indexOf(u8, q3_alpha, "Alpha Q3 architecture migration") != null);
    try std.testing.expect(std.mem.indexOf(u8, q3_alpha, "Alpha early architecture note") == null);
    try std.testing.expect(std.mem.indexOf(u8, q3_alpha, "Beta Q3 architecture migration") == null);

    // Window [900, 2000] + tenant=alpha returns ONLY "Alpha early architecture note"
    const q1_alpha = try extractMcpToolPayloadAlloc(allocator, run.lines[4]);
    defer allocator.free(q1_alpha);
    try std.testing.expect(std.mem.indexOf(u8, q1_alpha, "Alpha early architecture note") != null);
    try std.testing.expect(std.mem.indexOf(u8, q1_alpha, "Alpha Q3 architecture migration") == null);
}

test "mcp: lattice_index_directory default watch_dir and LiveDirWatcher lock-free fingerprint detection" {
    if (is_wasi) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const tmp_root = "/tmp/lattice_mcp_watch_fingerprint_unit";
    compat.fs.cwd().deleteTree(tmp_root) catch {};
    try compat.fs.cwd().makePath(tmp_root ++ "/.lattice");
    defer compat.fs.cwd().deleteTree(tmp_root) catch {};

    {
        const f1 = try compat.fs.cwd().createFile(tmp_root ++ "/README.md", .{ .truncate = true });
        defer f1.close();
        try f1.pwriteAll("# Repo Overview\n\nInitial repository guide.\n", 0);

        const f2 = try compat.fs.cwd().createFile(tmp_root ++ "/lib.zig", .{ .truncate = true });
        defer f2.close();
        try f2.pwriteAll("pub fn initialSymbol() u32 { return 7; }\n", 0);

        // Hidden .lattice/memory.ltdb file inside watched directory must be ignored by fingerprint!
        const ignored_db = try compat.fs.cwd().createFile(tmp_root ++ "/.lattice/memory.ltdb", .{ .truncate = true });
        defer ignored_db.close();
        try ignored_db.pwriteAll("dummy", 0);
    }

    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();
    try ensureMemorySchema(db);
    try std.testing.expect(try db.hasNodePropertyIndex("Memory", "key"));
    try std.testing.expect(try db.hasNodePropertyIndex("Entity", "name"));
    try std.testing.expect(try db.hasNodeFtsIndex("Memory", "text"));
    try std.testing.expect(try db.hasNodeFtsIndex("Entity", "name"));

    const watch_opts = resolveWatchIndexOptions(db, "none", false, true, true);
    var rwlock: compat.RwLock = .{};

    // 1. Trigger lattice_index_directory with omitted `dir` (defaults to watch_dir)
    const idx_script =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_index_directory\",\"arguments\":{}}}\n";
    const run = try runMcpScriptLinesAlloc(allocator, db, idx_script, .{
        .read_only = false,
        .rwlock = &rwlock,
        .watch_dir = tmp_root,
        .watch_index_options = watch_opts,
    });
    defer allocator.free(run.raw);
    defer allocator.free(run.lines);

    const idx_payload = try extractMcpToolPayloadAlloc(allocator, run.lines[0]);
    defer allocator.free(idx_payload);
    try std.testing.expect(std.mem.indexOf(u8, idx_payload, "\"files_added\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, idx_payload, "\"symbols_created\":1") != null);

    // 2. Verify unchanged pollOnce() NEVER acquires exclusive rwlock.lock():
    //    Hold rwlock.lockShared() on this thread while calling pollOnce() — if pollOnce()
    //    attempted rwlock.lock(), this single-thread call would immediately deadlock!
    const unstarted = try LiveDirWatcher.initUnstarted(allocator, db, tmp_root, watch_opts, 50, &rwlock);
    defer unstarted.stop();
    {
        // Mutating .lattice/memory.ltdb inside watched dir must NOT change fingerprint!
        const ignored_db = try compat.fs.cwd().createFile(tmp_root ++ "/.lattice/memory.ltdb", .{ .truncate = true });
        defer ignored_db.close();
        try ignored_db.pwriteAll("dummy-wal-growth-simulation-bytes", 0);

        rwlock.lockShared();
        defer rwlock.unlockShared();
        const changed = try unstarted.pollOnce();
        try std.testing.expect(!changed);
        try std.testing.expectEqual(@as(u64, 0), unstarted.reindexed_passes.load(.acquire));
    }

    // 3. Start background thread watcher, add a new file on disk, verify live re-indexing, and stop cleanly.
    const live_watcher = try LiveDirWatcher.start(allocator, db, tmp_root, watch_opts, 25, &rwlock);
    var watcher_stopped = false;
    defer if (!watcher_stopped) live_watcher.stop();

    {
        const f3 = try compat.fs.cwd().createFile(tmp_root ++ "/live_added.zig", .{ .truncate = true });
        defer f3.close();
        try f3.pwriteAll("pub fn liveWatchedFunction() void {}\n", 0);
    }

    var attempts: usize = 0;
    while (attempts < 80 and live_watcher.reindexed_passes.load(.acquire) == 0) : (attempts += 1) {
        compat.sleep(20 * std.time.ns_per_ms);
    }
    live_watcher.stop();
    watcher_stopped = true;

    try std.testing.expect(live_watcher.reindexed_passes.load(.acquire) >= 1);

    var sym_res = try db.query("MATCH (s:Symbol {name: 'liveWatchedFunction'}) RETURN s.doc_path AS p");
    defer sym_res.deinit();
    try std.testing.expectEqual(@as(usize, 1), sym_res.rows.len);
    try std.testing.expectEqualStrings("live_added.zig", sym_res.rows[0].values[0].string_val);
}

test "mcp: resolveMcpPaths and --print-config output for claude, cursor, codex, and zed" {
    const allocator = std.testing.allocator;

    // 1. Missing path without --memory or --watch returns null
    try std.testing.expect((try resolveMcpPaths(allocator, .{})) == null);

    // 2. --memory alone defaults to .lattice/memory.ltdb
    var mem_only = (try resolveMcpPaths(allocator, .{ .memory = true })).?;
    defer mem_only.deinit(allocator);
    try std.testing.expectEqualStrings(".lattice/memory.ltdb", mem_only.db_path);
    try std.testing.expect(mem_only.watch_dir == null);

    // 3. --watch /workspace/app defaults to /workspace/app/.lattice/memory.ltdb
    var watch_repo = (try resolveMcpPaths(allocator, .{
        .memory = true,
        .watch = true,
        .watch_dir = "/workspace/app",
    })).?;
    defer watch_repo.deinit(allocator);
    const expected_watch_db = try std.fs.path.join(allocator, &.{ "/workspace/app", ".lattice", "memory.ltdb" });
    defer allocator.free(expected_watch_db);
    try std.testing.expectEqualStrings(expected_watch_db, watch_repo.db_path);
    try std.testing.expectEqualStrings("/workspace/app", watch_repo.watch_dir.?);

    // 4. Explicit path is preserved alongside --watch
    var explicit = (try resolveMcpPaths(allocator, .{
        .explicit_path = "/custom/agent.ltdb",
        .memory = true,
        .watch = true,
        .watch_dir = "/workspace/app",
    })).?;
    defer explicit.deinit(allocator);
    try std.testing.expectEqualStrings("/custom/agent.ltdb", explicit.db_path);

    const cfg_opts = EditorConfigOptions{
        .exe_path = "/usr/local/bin/lattice",
        .db_path = "/workspace/app/.lattice/memory.ltdb",
        .memory = true,
        .watch_dir = "/workspace/app",
    };

    // Claude & Cursor emit valid JSON with mcpServers.latticedb
    for ([_]ConfigEditor{ .claude, .cursor }) |ed| {
        const txt = try formatEditorConfig(allocator, ed, cfg_opts);
        defer allocator.free(txt);
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, txt, .{});
        defer parsed.deinit();
        const srv = parsed.value.object.get("mcpServers").?.object.get("latticedb").?.object;
        try std.testing.expectEqualStrings("/usr/local/bin/lattice", srv.get("command").?.string);
        const arr = srv.get("args").?.array.items;
        try std.testing.expectEqual(@as(usize, 5), arr.len);
        try std.testing.expectEqualStrings("mcp", arr[0].string);
        try std.testing.expectEqualStrings("/workspace/app/.lattice/memory.ltdb", arr[1].string);
        try std.testing.expectEqualStrings("--memory", arr[2].string);
        try std.testing.expectEqualStrings("--watch", arr[3].string);
        try std.testing.expectEqualStrings("/workspace/app", arr[4].string);
    }

    // Zed emits valid JSON with context_servers.latticedb.command.{path, args}
    {
        const zed_txt = try formatEditorConfig(allocator, .zed, cfg_opts);
        defer allocator.free(zed_txt);
        var parsed = try std.json.parseFromSlice(std.json.Value, allocator, zed_txt, .{});
        defer parsed.deinit();
        const cmd = parsed.value.object.get("context_servers").?.object.get("latticedb").?.object.get("command").?.object;
        try std.testing.expectEqualStrings("/usr/local/bin/lattice", cmd.get("path").?.string);
        try std.testing.expectEqual(@as(usize, 5), cmd.get("args").?.array.items.len);
    }

    // Codex emits TOML [mcp_servers.latticedb]
    {
        const codex_txt = try formatEditorConfig(allocator, .codex, cfg_opts);
        defer allocator.free(codex_txt);
        try std.testing.expect(std.mem.indexOf(u8, codex_txt, "[mcp_servers.latticedb]") != null);
        try std.testing.expect(std.mem.indexOf(u8, codex_txt, "command = \"/usr/local/bin/lattice\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, codex_txt, "\"--memory\", \"--watch\", \"/workspace/app\"") != null);
    }
}
