//! Incremental Directory, Codebase & Markdown Knowledge-Graph Indexer.
//!
//! Turns any local directory — an Obsidian/Markdown vault, documentation tree,
//! or multi-language source repository — into an indexed LatticeDB property
//! graph ready for hybrid BM25 + HNSW vector + Personalized PageRank retrieval:
//!
//!   (:Document {path, title, kind, language, sha256, mtime_ms, size_bytes})
//!     -[:HAS_SECTION {ordinal}]-> (:Section {doc_path, heading, text, ordinal, start_line})
//!     -[:NEXT_SECTION]-> (:Section)
//!   (:Document)-[:DEFINES]-> (:Symbol {name, kind, language, doc_path, signature, start_line})
//!   (:Symbol)-[:DEFINED_IN]-> (:Section)
//!   (:Document)-[:LINKS_TO {target}]-> (:Document)
//!   (:Document)-[:IMPORTS {specifier}]-> (:Document)
//!   (:Section)-[:MENTIONS]-> (:Symbol)
//!
//! Re-indexing is incremental via SHA-256 content digests on `Document(path)`:
//!   - Unchanged files perform zero writes, zero re-chunking, and zero re-embedding.
//!   - Modified files update their `Document` node in-place (preserving incoming
//!     `:LINKS_TO` and `:IMPORTS` edges from unchanged files) while replacing
//!     owned child `Section` and `Symbol` nodes.
//!   - Deleted files are pruned automatically when `prune_deleted` is true.

const std = @import("std");
const builtin = @import("builtin");
const compat = @import("compat");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const types = lattice.core.types;
const NodeId = types.NodeId;
const EdgeId = types.EdgeId;
const PropertyValue = types.PropertyValue;
const database_mod = lattice.storage.database;
const Database = database_mod.Database;
const DatabaseError = database_mod.DatabaseError;
const Transaction = lattice.transaction.manager.Transaction;
const hash_embed_mod = lattice.vector.hash_embed;
const model_registry_mod = lattice.vector.model_registry;

const is_wasi = builtin.os.tag == .wasi;
const has_io_fs = @hasDecl(std.Io, "Dir");

pub const IndexOptions = struct {
    /// Skip files larger than this byte limit (default: 2 MiB).
    max_file_bytes: usize = 2 * 1024 * 1024,
    /// Target maximum character length per `(:Section)` chunk.
    chunk_max_chars: usize = 1600,
    /// Detach-delete `(:Document)` nodes whose backing file no longer exists on disk.
    prune_deleted: bool = true,
    /// Respect simple patterns from a root `.gitignore` file if present.
    respect_gitignore: bool = true,
    /// Populate `Section(embedding)` using zero-model deterministic feature-hashed vectors.
    use_hash_embed: bool = false,
    /// Populate `Section(embedding)` using LatticeDB's native local GGUF embedding engine.
    use_local_embed: bool = false,
    /// Model alias (`bge-small`, `minilm`), `hf://...`, or `.gguf` file path.
    /// Providing a non-empty `embed_model` automatically enables `use_local_embed`.
    embed_model: ?[]const u8 = null,
    /// Vector dimensions when `use_hash_embed = true` and no global vector index exists.
    hash_embed_dims: u16 = 128,
};

pub const IndexStats = struct {
    files_scanned: u64 = 0,
    files_added: u64 = 0,
    files_updated: u64 = 0,
    files_unchanged: u64 = 0,
    files_deleted: u64 = 0,
    files_skipped: u64 = 0,
    sections_created: u64 = 0,
    symbols_created: u64 = 0,
    links_created: u64 = 0,
    embeddings_computed: u64 = 0,
    duration_ns: u64 = 0,
};

const FileClassification = struct {
    kind: []const u8, // "markdown", "text", "code", "config"
    language: []const u8,
};

const ExtractedSection = struct {
    heading: []const u8,
    body: []const u8,
    full_text: []const u8,
    start_line: i64,
    end_line: i64,
};

const ExtractedSymbol = struct {
    name: []const u8,
    kind: []const u8,
    signature: []const u8,
    start_line: i64,
};

const PendingLinkKind = enum {
    links_to,
    imports,
};

const PendingLink = struct {
    source_doc_id: NodeId,
    source_rel_path: []const u8,
    source_language: []const u8,
    kind: PendingLinkKind,
    target_raw: []const u8,
};

const PendingMention = struct {
    section_id: NodeId,
    doc_path: []const u8,
    token: []const u8,
};

const PendingEmbedItem = struct {
    section_id: NodeId,
    text: []const u8,
};

const ExistingDoc = struct {
    node_id: NodeId,
    sha256: []const u8,
};

const DiscoveredFile = struct {
    rel_path: []const u8,
    full_path: []const u8,
    classification: FileClassification,
};

const GitignoreRule = struct {
    pattern: []const u8,
    dir_only: bool,
    anchored: bool,
};

/// Index `root_dir` incrementally into `db`.
pub fn indexDirectory(
    allocator: Allocator,
    db: *Database,
    root_dir: []const u8,
    options: IndexOptions,
) DatabaseError!IndexStats {
    if (is_wasi) return DatabaseError.IoError;
    if (db.isReadOnly()) return DatabaseError.PermissionDenied;
    const trimmed_root = std.mem.trim(u8, root_dir, " \t\r\n");
    if (trimmed_root.len == 0) return DatabaseError.InvalidArgument;

    const start_ns = compat.nanoTimestamp();
    var stats = IndexStats{};

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Verify root directory exists and can be opened for iteration before mutating schema.
    var root_handle = openIterDir(trimmed_root) catch return DatabaseError.NotFound;
    closeIterDir(&root_handle);

    const model_spec_opt: ?[]const u8 = if (options.embed_model) |m|
        (if (m.len > 0) m else null)
    else
        null;
    const want_local_embed = options.use_local_embed or model_spec_opt != null;
    const want_hash_embed = !want_local_embed and options.use_hash_embed;

    // 1. Resolve embedding dimensions & ensure schema indexes BEFORE opening writer transaction.
    var embed_dims: u16 = 0;
    var local_acquired: ?model_registry_mod.AcquiredEngine = null;
    if (want_local_embed) {
        const acq = model_registry_mod.acquireGlobalEngine(model_spec_opt) catch {
            return DatabaseError.IoError;
        };
        local_acquired = acq;
        embed_dims = @intCast(acq.engine.dimensions());
    } else if (want_hash_embed) {
        if (db.hnsw_index) |h| {
            embed_dims = @intCast(h.config.dimensions);
        } else {
            embed_dims = if (options.hash_embed_dims > 0) options.hash_embed_dims else 128;
        }
    }

    try ensureIndexerSchema(db, embed_dims);

    // 2. Load optional root `.gitignore` rules and walk directory tree deterministically.
    var gitignore_rules: std.ArrayList(GitignoreRule) = .empty;
    if (options.respect_gitignore) {
        loadRootGitignore(a, trimmed_root, &gitignore_rules) catch {};
    }

    var discovered: std.ArrayList(DiscoveredFile) = .empty;
    try walkDirectoryRecursive(
        a,
        trimmed_root,
        "",
        gitignore_rules.items,
        &discovered,
        &stats,
    );

    // Sort discovered files by relative path for deterministic NodeId assignment.
    std.mem.sort(DiscoveredFile, discovered.items, {}, struct {
        fn lessThan(_: void, lhs: DiscoveredFile, rhs: DiscoveredFile) bool {
            return std.mem.lessThan(u8, lhs.rel_path, rhs.rel_path);
        }
    }.lessThan);

    // 3. Begin atomic write transaction & snapshot existing `(:Document)` inventory.
    var txn = try db.beginTransaction(.read_write);
    var committed = false;
    errdefer if (!committed) db.abortTransaction(&txn) catch {};

    var existing_docs = std.StringHashMap(ExistingDoc).init(a);
    try loadExistingDocuments(a, db, &txn, &existing_docs);

    var seen_paths = std.StringHashMap(void).init(a);
    var doc_id_by_path = std.StringHashMap(NodeId).init(a);
    var doc_id_by_lower_path = std.StringHashMap(NodeId).init(a);
    var doc_id_by_stem = std.StringHashMap(NodeId).init(a);

    // Seed lookup maps with existing documents that still exist on disk; deleted ones get removed below.
    var pending_links: std.ArrayList(PendingLink) = .empty;
    var pending_mentions: std.ArrayList(PendingMention) = .empty;
    var pending_embeds: std.ArrayList(PendingEmbedItem) = .empty;

    const max_bytes = if (options.max_file_bytes > 0) options.max_file_bytes else 2 * 1024 * 1024;
    const chunk_max = if (options.chunk_max_chars >= 128) options.chunk_max_chars else 1600;

    for (discovered.items) |item| {
        stats.files_scanned += 1;

        const file_data = readCandidateFile(a, item.full_path, max_bytes) catch {
            stats.files_skipped += 1;
            continue;
        };
        const content = file_data.bytes orelse {
            stats.files_skipped += 1;
            continue;
        };

        // Skip binary files (NUL byte in sample or invalid UTF-8).
        if (looksBinary(content) or !std.unicode.utf8ValidateSlice(content)) {
            stats.files_skipped += 1;
            continue;
        }

        seen_paths.put(item.rel_path, {}) catch return DatabaseError.OutOfMemory;

        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(content, &digest, .{});
        const hex_buf = std.fmt.bytesToHex(digest, .lower);
        const sha_hex = a.dupe(u8, &hex_buf) catch return DatabaseError.OutOfMemory;

        if (existing_docs.get(item.rel_path)) |prev| {
            if (std.mem.eql(u8, prev.sha256, sha_hex)) {
                stats.files_unchanged += 1;
                try registerDocLookupMaps(a, item.rel_path, prev.node_id, &doc_id_by_path, &doc_id_by_lower_path, &doc_id_by_stem);
                continue;
            }

            // Modified file: clear old owned children & outgoing links, keep Document NodeId intact!
            try clearDocumentOwnedGraph(a, db, &txn, prev.node_id);
            try populateDocumentGraph(
                a,
                db,
                &txn,
                prev.node_id,
                item.rel_path,
                item.classification,
                content,
                sha_hex,
                file_data.mtime_ms,
                @intCast(content.len),
                chunk_max,
                &pending_links,
                &pending_mentions,
                &pending_embeds,
                &stats,
            );
            try registerDocLookupMaps(a, item.rel_path, prev.node_id, &doc_id_by_path, &doc_id_by_lower_path, &doc_id_by_stem);
            stats.files_updated += 1;
        } else {
            // New file: create `(:Document)` node and populate sections, symbols, and links.
            const doc_labels = [_][]const u8{"Document"};
            const doc_id = try db.createNode(&txn, &doc_labels);
            try populateDocumentGraph(
                a,
                db,
                &txn,
                doc_id,
                item.rel_path,
                item.classification,
                content,
                sha_hex,
                file_data.mtime_ms,
                @intCast(content.len),
                chunk_max,
                &pending_links,
                &pending_mentions,
                &pending_embeds,
                &stats,
            );
            try registerDocLookupMaps(a, item.rel_path, doc_id, &doc_id_by_path, &doc_id_by_lower_path, &doc_id_by_stem);
            stats.files_added += 1;
        }
    }

    // 4. Prune deleted documents (and their owned Section/Symbol children).
    if (options.prune_deleted) {
        var existing_it = existing_docs.iterator();
        while (existing_it.next()) |entry| {
            const path_key = entry.key_ptr.*;
            if (!seen_paths.contains(path_key)) {
                const stale_id = entry.value_ptr.node_id;
                try clearDocumentOwnedGraph(a, db, &txn, stale_id);
                try detachDeleteNode(db, &txn, stale_id);
                stats.files_deleted += 1;
            }
        }
    }

    // 5. Second pass: resolve cross-file `:LINKS_TO` and `:IMPORTS` edges.
    const EdgePair = struct {
        src: NodeId,
        dst: NodeId,
        kind: PendingLinkKind,
    };
    var emitted_edges = std.AutoHashMap(EdgePair, void).init(a);

    for (pending_links.items) |plink| {
        const target_opt: ?NodeId = switch (plink.kind) {
            .links_to => resolveMarkdownLinkTarget(
                a,
                plink.source_rel_path,
                plink.target_raw,
                &doc_id_by_path,
                &doc_id_by_lower_path,
                &doc_id_by_stem,
            ),
            .imports => resolveCodeImportTarget(
                a,
                plink.source_rel_path,
                plink.source_language,
                plink.target_raw,
                &doc_id_by_path,
            ),
        };
        const target_id = target_opt orelse continue;
        if (target_id == plink.source_doc_id) continue;

        const key = EdgePair{ .src = plink.source_doc_id, .dst = target_id, .kind = plink.kind };
        const gop = emitted_edges.getOrPut(key) catch return DatabaseError.OutOfMemory;
        if (gop.found_existing) continue;

        switch (plink.kind) {
            .links_to => {
                const eid = try db.createEdgeAndGetId(&txn, plink.source_doc_id, target_id, "LINKS_TO");
                try db.setEdgePropertyById(&txn, eid, "target", .{ .string_val = plink.target_raw });
                stats.links_created += 1;
            },
            .imports => {
                const eid = try db.createEdgeAndGetId(&txn, plink.source_doc_id, target_id, "IMPORTS");
                try db.setEdgePropertyById(&txn, eid, "specifier", .{ .string_val = plink.target_raw });
                stats.links_created += 1;
            },
        }
    }

    // 6. Resolve unique backtick `Symbol` mentions from Markdown sections (`(:Section)-[:MENTIONS]->(:Symbol)`).
    if (pending_mentions.items.len > 0) {
        var unique_symbols = std.StringHashMap(?NodeId).init(a);
        try buildUniqueSymbolMap(a, db, &txn, &unique_symbols);

        const MentionPair = struct { sec: NodeId, sym: NodeId };
        var emitted_mentions = std.AutoHashMap(MentionPair, void).init(a);

        for (pending_mentions.items) |pm| {
            const maybe_sym = unique_symbols.get(pm.token) orelse continue;
            const sym_id = maybe_sym orelse continue;
            const pair = MentionPair{ .sec = pm.section_id, .sym = sym_id };
            const gop = emitted_mentions.getOrPut(pair) catch return DatabaseError.OutOfMemory;
            if (gop.found_existing) continue;

            _ = try db.createEdgeAndGetId(&txn, pm.section_id, sym_id, "MENTIONS");
            stats.links_created += 1;
        }
    }

    // 7. Compute batched embeddings for new/updated sections when enabled.
    if (pending_embeds.items.len > 0 and embed_dims > 0) {
        if (local_acquired) |acq| {
            const batch_size: usize = 32;
            var text_batch: [batch_size][]const u8 = undefined;
            var offset: usize = 0;
            while (offset < pending_embeds.items.len) {
                const count = @min(batch_size, pending_embeds.items.len - offset);
                for (0..count) |i| {
                    text_batch[i] = pending_embeds.items[offset + i].text;
                }
                const flat = acq.engine.embedBatchFlat(allocator, text_batch[0..count]) catch {
                    return DatabaseError.IoError;
                };
                defer allocator.free(flat);

                const dim_usize: usize = embed_dims;
                for (0..count) |i| {
                    const vec = flat[i * dim_usize ..][0..dim_usize];
                    try db.setNodeVectorByKeyInTxn(&txn, pending_embeds.items[offset + i].section_id, "embedding", vec);
                    stats.embeddings_computed += 1;
                }
                offset += count;
            }
        } else if (want_hash_embed) {
            for (pending_embeds.items) |item| {
                const vec = hash_embed_mod.hashEmbed(allocator, item.text, .{ .dimensions = embed_dims }) catch {
                    return DatabaseError.OutOfMemory;
                };
                defer allocator.free(vec);
                try db.setNodeVectorByKeyInTxn(&txn, item.section_id, "embedding", vec);
                stats.embeddings_computed += 1;
            }
        }
    }

    try db.commitTransaction(&txn);
    committed = true;

    const end_ns = compat.nanoTimestamp();
    stats.duration_ns = if (end_ns > start_ns) @intCast(end_ns - start_ns) else 0;
    return stats;
}

fn ensureIndexerSchema(db: *Database, embed_dims: u16) DatabaseError!void {
    if (!(db.hasNodePropertyIndex("Document", "path") catch false)) {
        db.createNodePropertyIndex("Document", "path") catch |err| switch (err) {
            DatabaseError.AlreadyExists => {},
            else => return err,
        };
    }
    if (!(db.hasNodePropertyIndex("Symbol", "name") catch false)) {
        db.createNodePropertyIndex("Symbol", "name") catch |err| switch (err) {
            DatabaseError.AlreadyExists => {},
            else => return err,
        };
    }

    if (db.fts_index != null) {
        const fts_specs = [_]struct { label: []const u8, prop: []const u8 }{
            .{ .label = "Document", .prop = "title" },
            .{ .label = "Section", .prop = "text" },
            .{ .label = "Symbol", .prop = "signature" },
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

    if (embed_dims > 0 and db.hnsw_index == null) {
        if (!(db.hasNodeVectorIndex("Section", "embedding") catch false)) {
            db.createNodeVectorIndex("Section", "embedding", .{
                .dimensions = embed_dims,
                .metric = .cosine,
            }) catch |err| switch (err) {
                DatabaseError.AlreadyExists => {},
                else => return err,
            };
        }
    }
}

const DirHandle = if (has_io_fs) std.Io.Dir else std.fs.Dir;

fn openIterDir(path: []const u8) !DirHandle {
    if (has_io_fs) {
        return std.Io.Dir.cwd().openDir(compat.io, path, .{ .iterate = true });
    }
    return std.fs.cwd().openDir(path, .{ .iterate = true });
}

fn closeIterDir(dir: *DirHandle) void {
    if (has_io_fs) {
        dir.close(compat.io);
    } else {
        dir.close();
    }
}

const CandidateFileData = struct {
    bytes: ?[]u8,
    mtime_ms: i64,
};

fn readCandidateFile(allocator: Allocator, path: []const u8, max_bytes: usize) !CandidateFileData {
    const file = try compat.fs.cwd().openFile(path, .{});
    defer file.close();

    const st = try file.stat();
    if (st.size > max_bytes) {
        return .{ .bytes = null, .mtime_ms = 0 };
    }
    const mtime_ms: i64 = if (has_io_fs)
        st.mtime.toMilliseconds()
    else
        @intCast(@divTrunc(st.mtime, std.time.ns_per_ms));

    const bytes = try file.readToEndAlloc(allocator, max_bytes);
    return .{ .bytes = bytes, .mtime_ms = mtime_ms };
}

fn looksBinary(bytes: []const u8) bool {
    const check_len = @min(bytes.len, 8192);
    return std.mem.indexOfScalar(u8, bytes[0..check_len], 0) != null;
}

fn isIgnoredDirName(name: []const u8) bool {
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

fn isIgnoredFileName(name: []const u8) bool {
    if (name.len == 0 or name[0] == '.') return true;
    const lower_exts = [_][]const u8{
        ".ltdb", ".lattice", "-wal", ".gguf", ".wasm",  ".dylib", ".so",
        ".dll",  ".a",       ".o",   ".obj",  ".exe",   ".pyc",   ".class",
        ".jar",  ".png",     ".jpg", ".jpeg", ".gif",   ".webp",  ".svg",
        ".ico",  ".pdf",     ".zip", ".tar",  ".gz",    ".xz",    ".zst",
        ".mp3",  ".mp4",     ".mov", ".woff", ".woff2", ".ttf",   ".lock",
    };
    for (lower_exts) |ext| {
        if (name.len >= ext.len and std.ascii.eqlIgnoreCase(name[name.len - ext.len ..], ext)) {
            return true;
        }
    }
    if (std.mem.eql(u8, name, "package-lock.json") or
        std.mem.eql(u8, name, "pnpm-lock.yaml") or
        std.mem.eql(u8, name, "Cargo.lock"))
    {
        return true;
    }
    return false;
}

fn classifyFile(name: []const u8) ?FileClassification {
    if (isIgnoredFileName(name)) return null;

    const dot_idx = std.mem.lastIndexOfScalar(u8, name, '.');
    if (dot_idx == null) {
        if (std.mem.eql(u8, name, "Makefile") or
            std.mem.eql(u8, name, "Dockerfile") or
            std.mem.eql(u8, name, " Justfile"))
        {
            return .{ .kind = "config", .language = "text" };
        }
        if (std.ascii.eqlIgnoreCase(name, "README") or std.ascii.eqlIgnoreCase(name, "LICENSE")) {
            return .{ .kind = "text", .language = "text" };
        }
        return null;
    }

    const ext = name[dot_idx.?..];
    if (std.ascii.eqlIgnoreCase(ext, ".md") or
        std.ascii.eqlIgnoreCase(ext, ".mdx") or
        std.ascii.eqlIgnoreCase(ext, ".markdown"))
    {
        return .{ .kind = "markdown", .language = "markdown" };
    }
    if (std.ascii.eqlIgnoreCase(ext, ".txt") or
        std.ascii.eqlIgnoreCase(ext, ".rst") or
        std.ascii.eqlIgnoreCase(ext, ".adoc"))
    {
        return .{ .kind = "text", .language = "text" };
    }

    const CodeExt = struct { ext: []const u8, kind: []const u8, lang: []const u8 };
    const table = [_]CodeExt{
        .{ .ext = ".zig", .kind = "code", .lang = "zig" },
        .{ .ext = ".py", .kind = "code", .lang = "python" },
        .{ .ext = ".ts", .kind = "code", .lang = "typescript" },
        .{ .ext = ".mts", .kind = "code", .lang = "typescript" },
        .{ .ext = ".cts", .kind = "code", .lang = "typescript" },
        .{ .ext = ".tsx", .kind = "code", .lang = "tsx" },
        .{ .ext = ".js", .kind = "code", .lang = "javascript" },
        .{ .ext = ".mjs", .kind = "code", .lang = "javascript" },
        .{ .ext = ".cjs", .kind = "code", .lang = "javascript" },
        .{ .ext = ".jsx", .kind = "code", .lang = "jsx" },
        .{ .ext = ".go", .kind = "code", .lang = "go" },
        .{ .ext = ".rs", .kind = "code", .lang = "rust" },
        .{ .ext = ".java", .kind = "code", .lang = "java" },
        .{ .ext = ".kt", .kind = "code", .lang = "kotlin" },
        .{ .ext = ".swift", .kind = "code", .lang = "swift" },
        .{ .ext = ".c", .kind = "code", .lang = "c" },
        .{ .ext = ".h", .kind = "code", .lang = "c" },
        .{ .ext = ".cc", .kind = "code", .lang = "cpp" },
        .{ .ext = ".cpp", .kind = "code", .lang = "cpp" },
        .{ .ext = ".cxx", .kind = "code", .lang = "cpp" },
        .{ .ext = ".hpp", .kind = "code", .lang = "cpp" },
        .{ .ext = ".rb", .kind = "code", .lang = "ruby" },
        .{ .ext = ".sh", .kind = "code", .lang = "shell" },
        .{ .ext = ".bash", .kind = "code", .lang = "shell" },
        .{ .ext = ".zsh", .kind = "code", .lang = "shell" },
        .{ .ext = ".sql", .kind = "code", .lang = "sql" },
        .{ .ext = ".cypher", .kind = "code", .lang = "cypher" },
        .{ .ext = ".toml", .kind = "config", .lang = "toml" },
        .{ .ext = ".yaml", .kind = "config", .lang = "yaml" },
        .{ .ext = ".yml", .kind = "config", .lang = "yaml" },
        .{ .ext = ".json", .kind = "config", .lang = "json" },
    };

    for (table) |row| {
        if (std.ascii.eqlIgnoreCase(ext, row.ext)) {
            return .{ .kind = row.kind, .language = row.lang };
        }
    }
    return null;
}

fn loadRootGitignore(
    allocator: Allocator,
    root_dir: []const u8,
    rules: *std.ArrayList(GitignoreRule),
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

fn matchesSimpleWildcard(pattern: []const u8, text: []const u8) bool {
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

fn isGitignored(rel_path: []const u8, basename: []const u8, is_dir: bool, rules: []const GitignoreRule) bool {
    for (rules) |rule| {
        if (rule.dir_only and !is_dir) continue;
        if (rule.anchored or std.mem.indexOfScalar(u8, rule.pattern, '/') != null) {
            if (matchesSimpleWildcard(rule.pattern, rel_path)) return true;
            if (std.mem.startsWith(u8, rel_path, rule.pattern) and
                rel_path.len > rule.pattern.len and
                rel_path[rule.pattern.len] == '/')
            {
                return true;
            }
        } else {
            if (matchesSimpleWildcard(rule.pattern, basename)) return true;
        }
    }
    return false;
}

fn walkDirectoryRecursive(
    allocator: Allocator,
    root_dir: []const u8,
    rel_prefix: []const u8,
    gitignore_rules: []const GitignoreRule,
    out_files: *std.ArrayList(DiscoveredFile),
    stats: *IndexStats,
) DatabaseError!void {
    const dir_fs_path = if (rel_prefix.len == 0)
        root_dir
    else
        std.fs.path.join(allocator, &.{ root_dir, rel_prefix }) catch return DatabaseError.OutOfMemory;

    var dir = openIterDir(dir_fs_path) catch return;
    defer closeIterDir(&dir);

    var subdirs: std.ArrayList([]const u8) = .empty;
    var iter = dir.iterate();
    while ((if (has_io_fs) iter.next(compat.io) else iter.next()) catch null) |entry| {
        const name = entry.name;
        if (name.len == 0) continue;

        const rel_path = if (rel_prefix.len == 0)
            (allocator.dupe(u8, name) catch return DatabaseError.OutOfMemory)
        else
            (std.fmt.allocPrint(allocator, "{s}/{s}", .{ rel_prefix, name }) catch return DatabaseError.OutOfMemory);

        switch (entry.kind) {
            .directory => {
                if (isIgnoredDirName(name)) continue;
                if (isGitignored(rel_path, name, true, gitignore_rules)) continue;
                subdirs.append(allocator, rel_path) catch return DatabaseError.OutOfMemory;
            },
            .file => {
                if (isGitignored(rel_path, name, false, gitignore_rules)) {
                    stats.files_skipped += 1;
                    continue;
                }
                const cls = classifyFile(name) orelse {
                    stats.files_skipped += 1;
                    continue;
                };
                const full_path = std.fs.path.join(allocator, &.{ root_dir, rel_path }) catch return DatabaseError.OutOfMemory;
                out_files.append(allocator, .{
                    .rel_path = rel_path,
                    .full_path = full_path,
                    .classification = cls,
                }) catch return DatabaseError.OutOfMemory;
            },
            else => {},
        }
    }

    for (subdirs.items) |sub_rel| {
        try walkDirectoryRecursive(allocator, root_dir, sub_rel, gitignore_rules, out_files, stats);
    }
}

fn loadExistingDocuments(
    allocator: Allocator,
    db: *Database,
    txn: *Transaction,
    out_map: *std.StringHashMap(ExistingDoc),
) DatabaseError!void {
    const doc_ids = try db.getNodesByLabelInTxn(txn, "Document");
    defer db.allocator.free(doc_ids);

    for (doc_ids) |nid| {
        const path_val_opt = try db.getNodePropertyInTxn(txn, nid, "path");
        defer if (path_val_opt) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        const path_val = path_val_opt orelse continue;
        if (path_val != .string_val or path_val.string_val.len == 0) continue;

        const sha_val_opt = try db.getNodePropertyInTxn(txn, nid, "sha256");
        defer if (sha_val_opt) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        const sha_str = if (sha_val_opt) |sv|
            (if (sv == .string_val) sv.string_val else "")
        else
            "";

        const path_copy = allocator.dupe(u8, path_val.string_val) catch return DatabaseError.OutOfMemory;
        const sha_copy = allocator.dupe(u8, sha_str) catch return DatabaseError.OutOfMemory;
        out_map.put(path_copy, .{
            .node_id = nid,
            .sha256 = sha_copy,
        }) catch return DatabaseError.OutOfMemory;
    }
}

fn detachDeleteNode(db: *Database, txn: *Transaction, node_id: NodeId) DatabaseError!void {
    const outgoing = try db.getOutgoingEdgesInTxn(txn, node_id, std.math.maxInt(usize));
    defer db.freeEdgeInfos(outgoing);
    for (outgoing) |e| {
        db.deleteEdgeById(txn, e.id) catch {};
    }

    const incoming = try db.getIncomingEdgesInTxn(txn, node_id, std.math.maxInt(usize));
    defer db.freeEdgeInfos(incoming);
    for (incoming) |e| {
        db.deleteEdgeById(txn, e.id) catch {};
    }

    db.deleteNode(txn, node_id) catch |err| return switch (err) {
        error.OutOfMemory => DatabaseError.OutOfMemory,
        error.PermissionDenied => DatabaseError.PermissionDenied,
        else => DatabaseError.IoError,
    };
}

fn clearDocumentOwnedGraph(
    allocator: Allocator,
    db: *Database,
    txn: *Transaction,
    doc_id: NodeId,
) DatabaseError!void {
    const outgoing = try db.getOutgoingEdgesInTxn(txn, doc_id, std.math.maxInt(usize));
    defer db.freeEdgeInfos(outgoing);

    var owned_children: std.ArrayList(NodeId) = .empty;
    for (outgoing) |edge| {
        if (std.mem.eql(u8, edge.edge_type, "HAS_SECTION") or
            std.mem.eql(u8, edge.edge_type, "DEFINES"))
        {
            owned_children.append(allocator, edge.target) catch return DatabaseError.OutOfMemory;
        } else if (std.mem.eql(u8, edge.edge_type, "LINKS_TO") or
            std.mem.eql(u8, edge.edge_type, "IMPORTS"))
        {
            db.deleteEdgeById(txn, edge.id) catch {};
        }
    }

    for (owned_children.items) |child_id| {
        try detachDeleteNode(db, txn, child_id);
    }
}

fn registerDocLookupMaps(
    allocator: Allocator,
    rel_path: []const u8,
    doc_id: NodeId,
    by_path: *std.StringHashMap(NodeId),
    by_lower_path: *std.StringHashMap(NodeId),
    by_stem: *std.StringHashMap(NodeId),
) DatabaseError!void {
    by_path.put(rel_path, doc_id) catch return DatabaseError.OutOfMemory;

    const lower_path = allocAsciiLower(allocator, rel_path) catch return DatabaseError.OutOfMemory;
    if (!by_lower_path.contains(lower_path)) {
        by_lower_path.put(lower_path, doc_id) catch return DatabaseError.OutOfMemory;
    }

    // Also register path without `.md` / `.mdx` extension and lowercase basename stem for `[[WikiLink]]`.
    const no_ext = stripExtension(rel_path);
    const lower_no_ext = allocAsciiLower(allocator, no_ext) catch return DatabaseError.OutOfMemory;
    if (!by_lower_path.contains(lower_no_ext)) {
        by_lower_path.put(lower_no_ext, doc_id) catch return DatabaseError.OutOfMemory;
    }

    const base_name = if (std.mem.lastIndexOfScalar(u8, no_ext, '/')) |idx| no_ext[idx + 1 ..] else no_ext;
    const lower_stem = allocAsciiLower(allocator, base_name) catch return DatabaseError.OutOfMemory;
    if (!by_stem.contains(lower_stem)) {
        by_stem.put(lower_stem, doc_id) catch return DatabaseError.OutOfMemory;
    }
}

fn allocAsciiLower(allocator: Allocator, s: []const u8) ![]u8 {
    const out = try allocator.alloc(u8, s.len);
    for (s, 0..) |c, i| out[i] = std.ascii.toLower(c);
    return out;
}

fn stripExtension(path: []const u8) []const u8 {
    const slash = std.mem.lastIndexOfScalar(u8, path, '/') orelse 0;
    const dot = std.mem.lastIndexOfScalar(u8, path, '.') orelse return path;
    if (dot <= slash) return path;
    return path[0..dot];
}

fn defaultTitleFromPath(rel_path: []const u8) []const u8 {
    const base = if (std.mem.lastIndexOfScalar(u8, rel_path, '/')) |idx| rel_path[idx + 1 ..] else rel_path;
    if (std.mem.endsWith(u8, base, ".md") or std.mem.endsWith(u8, base, ".mdx")) {
        return stripExtension(base);
    }
    return base;
}

const FrontmatterMeta = struct {
    title: ?[]const u8 = null,
    tags: []const []const u8 = &.{},
    body_start_offset: usize = 0,
    body_start_line: i64 = 1,
};

fn parseYamlFrontmatter(allocator: Allocator, content: []const u8) !FrontmatterMeta {
    var trimmed_start: usize = 0;
    // Skip UTF-8 BOM if present
    if (std.mem.startsWith(u8, content, "\xEF\xBB\xBF")) trimmed_start = 3;

    const rest = content[trimmed_start..];
    const open_len: usize = if (std.mem.startsWith(u8, rest, "---\n"))
        4
    else if (std.mem.startsWith(u8, rest, "---\r\n"))
        5
    else
        return .{};

    var pos: usize = open_len;
    var line_no: i64 = 2;
    var end_header: ?usize = null;
    var after_close: usize = 0;

    while (pos < rest.len) {
        const nl_rel = std.mem.indexOfScalar(u8, rest[pos..], '\n');
        const line_end = if (nl_rel) |r| pos + r else rest.len;
        const raw_line = std.mem.trimEnd(u8, rest[pos..line_end], "\r \t");
        if (std.mem.eql(u8, raw_line, "---") or std.mem.eql(u8, raw_line, "...")) {
            end_header = pos;
            after_close = if (nl_rel != null) line_end + 1 else rest.len;
            line_no += 1;
            break;
        }
        pos = if (nl_rel != null) line_end + 1 else rest.len;
        line_no += 1;
        if (line_no > 80) return .{};
    }

    const hdr_end = end_header orelse return .{};
    const header = rest[open_len..hdr_end];

    var title: ?[]const u8 = null;
    var tags: std.ArrayList([]const u8) = .empty;

    var hdr_lines = std.mem.splitScalar(u8, header, '\n');
    while (hdr_lines.next()) |raw_l| {
        const l = std.mem.trim(u8, raw_l, " \t\r");
        if (l.len == 0 or l[0] == '#') continue;
        const colon = std.mem.indexOfScalar(u8, l, ':') orelse continue;
        const key = std.mem.trim(u8, l[0..colon], " \t");
        var val = std.mem.trim(u8, l[colon + 1 ..], " \t");

        if (std.ascii.eqlIgnoreCase(key, "title") and val.len > 0) {
            val = unquoteSimple(val);
            if (val.len > 0) title = val;
        } else if (std.ascii.eqlIgnoreCase(key, "tags") and val.len > 0) {
            if (val[0] == '[' and val[val.len - 1] == ']') {
                val = val[1 .. val.len - 1];
            }
            var parts = std.mem.splitScalar(u8, val, ',');
            while (parts.next()) |p| {
                const t = unquoteSimple(std.mem.trim(u8, p, " \t"));
                if (t.len > 0) try tags.append(allocator, t);
            }
        }
    }

    return .{
        .title = title,
        .tags = tags.items,
        .body_start_offset = trimmed_start + after_close,
        .body_start_line = line_no,
    };
}

fn unquoteSimple(s: []const u8) []const u8 {
    if (s.len >= 2 and ((s[0] == '"' and s[s.len - 1] == '"') or (s[0] == '\'' and s[s.len - 1] == '\''))) {
        return s[1 .. s.len - 1];
    }
    return s;
}

fn populateDocumentGraph(
    allocator: Allocator,
    db: *Database,
    txn: *Transaction,
    doc_id: NodeId,
    rel_path: []const u8,
    cls: FileClassification,
    content: []const u8,
    sha_hex: []const u8,
    mtime_ms: i64,
    size_bytes: i64,
    chunk_max_chars: usize,
    pending_links: *std.ArrayList(PendingLink),
    pending_mentions: *std.ArrayList(PendingMention),
    pending_embeds: *std.ArrayList(PendingEmbedItem),
    stats: *IndexStats,
) DatabaseError!void {
    const is_markdown = std.mem.eql(u8, cls.kind, "markdown");
    const is_code = std.mem.eql(u8, cls.kind, "code");

    const fm = if (is_markdown)
        (parseYamlFrontmatter(allocator, content) catch FrontmatterMeta{})
    else
        FrontmatterMeta{};

    var sections: std.ArrayList(ExtractedSection) = .empty;
    var symbols: std.ArrayList(ExtractedSymbol) = .empty;
    var detected_h1: ?[]const u8 = null;

    if (is_markdown or std.mem.eql(u8, cls.kind, "text")) {
        extractMarkdownSections(
            allocator,
            rel_path,
            content[fm.body_start_offset..],
            fm.body_start_line,
            fm.title,
            chunk_max_chars,
            &detected_h1,
            &sections,
        ) catch return DatabaseError.OutOfMemory;

        extractMarkdownLinks(
            allocator,
            doc_id,
            rel_path,
            content[fm.body_start_offset..],
            pending_links,
        ) catch return DatabaseError.OutOfMemory;
    } else {
        if (is_code) {
            extractCodeSymbolsAndImports(
                allocator,
                doc_id,
                rel_path,
                cls.language,
                content,
                &symbols,
                pending_links,
            ) catch return DatabaseError.OutOfMemory;
        }
        extractCodeSections(
            allocator,
            rel_path,
            content,
            symbols.items,
            chunk_max_chars,
            &sections,
        ) catch return DatabaseError.OutOfMemory;
    }

    const title = fm.title orelse detected_h1 orelse defaultTitleFromPath(rel_path);

    const doc_is_text = std.unicode.utf8ValidateSlice(content);
    const doc_span_opt: ?types.Span = if (content.len <= std.math.maxInt(u32))
        try db.putBlob(txn, content, doc_is_text)
    else
        null;

    // Build 1-based line -> byte offset table once per file so Section and Symbol
    // spans slice directly into `doc_span` with zero duplicate copies in `BLOBS`.
    var line_starts: std.ArrayList(usize) = .empty;
    line_starts.append(allocator, 0) catch return DatabaseError.OutOfMemory;
    for (content, 0..) |ch, byte_idx| {
        if (ch == '\n') {
            line_starts.append(allocator, byte_idx + 1) catch return DatabaseError.OutOfMemory;
        }
    }
    const total_lines: i64 = @intCast(line_starts.items.len);
    const sliceLinesInContent = struct {
        fn slice(
            buf: []const u8,
            starts: []const usize,
            start_line_1: i64,
            end_line_1: i64,
        ) ?struct { off: u32, len: u32 } {
            if (starts.len == 0 or buf.len > std.math.maxInt(u32)) return null;
            const s_idx: usize = @intCast(@min(@as(usize, @intCast(@max(@as(i64, 1), start_line_1) - 1)), starts.len - 1));
            const e_idx: usize = @intCast(@min(@as(usize, @intCast(@max(@as(i64, 1), end_line_1) - 1)), starts.len - 1));
            const b_start = starts[s_idx];
            const b_end = if (e_idx + 1 < starts.len) starts[e_idx + 1] else buf.len;
            if (b_end < b_start) return null;
            const trimmed = std.mem.trim(u8, buf[b_start..b_end], " \t\r\n");
            const off: usize = @intFromPtr(trimmed.ptr) - @intFromPtr(buf.ptr);
            return .{ .off = @intCast(off), .len = @intCast(trimmed.len) };
        }
    }.slice;

    try db.setNodeProperty(txn, doc_id, "path", .{ .string_val = rel_path });
    try db.setNodeProperty(txn, doc_id, "title", .{ .string_val = title });
    try db.setNodeProperty(txn, doc_id, "kind", .{ .string_val = cls.kind });
    try db.setNodeProperty(txn, doc_id, "language", .{ .string_val = cls.language });
    try db.setNodeProperty(txn, doc_id, "sha256", .{ .string_val = sha_hex });
    try db.setNodeProperty(txn, doc_id, "mtime_ms", .{ .int_val = mtime_ms });
    try db.setNodeProperty(txn, doc_id, "size_bytes", .{ .int_val = size_bytes });
    if (doc_span_opt) |doc_span| {
        try db.setNodeProperty(txn, doc_id, "content", .{ .span_val = doc_span });
    }

    if (fm.tags.len > 0) {
        const tag_vals = allocator.alloc(PropertyValue, fm.tags.len) catch return DatabaseError.OutOfMemory;
        for (fm.tags, 0..) |t, idx| {
            tag_vals[idx] = .{ .string_val = t };
        }
        try db.setNodeProperty(txn, doc_id, "tags", .{ .list_val = tag_vals });
    }

    // Materialize `(:Section)` nodes with `:HAS_SECTION` and `:NEXT_SECTION`.
    const sec_labels = [_][]const u8{"Section"};
    const section_ids = allocator.alloc(NodeId, sections.items.len) catch return DatabaseError.OutOfMemory;
    var prev_sec_id: ?NodeId = null;

    for (sections.items, 0..) |sec, ordinal| {
        const sec_id = try db.createNode(txn, &sec_labels);
        section_ids[ordinal] = sec_id;
        try db.setNodeProperty(txn, sec_id, "doc_path", .{ .string_val = rel_path });
        try db.setNodeProperty(txn, sec_id, "heading", .{ .string_val = sec.heading });

        var stored_sec_span = false;
        if (doc_span_opt) |doc_span| {
            if (sliceLinesInContent(content, line_starts.items, sec.start_line, sec.end_line)) |rng| {
                if (rng.len > 0) {
                    if (db.subspan(txn, doc_span, rng.off, rng.len)) |sec_span| {
                        try db.setNodeProperty(txn, sec_id, "text", .{ .span_val = sec_span });
                        stored_sec_span = true;
                    } else |_| {}
                }
            }
        }
        if (!stored_sec_span) {
            try db.setNodeProperty(txn, sec_id, "text", .{ .string_val = sec.full_text });
        }

        try db.setNodeProperty(txn, sec_id, "ordinal", .{ .int_val = @intCast(ordinal) });
        try db.setNodeProperty(txn, sec_id, "start_line", .{ .int_val = sec.start_line });

        const has_eid = try db.createEdgeAndGetId(txn, doc_id, sec_id, "HAS_SECTION");
        try db.setEdgePropertyById(txn, has_eid, "ordinal", .{ .int_val = @intCast(ordinal) });

        if (prev_sec_id) |prev_id| {
            _ = try db.createEdgeAndGetId(txn, prev_id, sec_id, "NEXT_SECTION");
        }
        prev_sec_id = sec_id;
        stats.sections_created += 1;

        pending_embeds.append(allocator, .{
            .section_id = sec_id,
            .text = sec.full_text,
        }) catch return DatabaseError.OutOfMemory;

        if (is_markdown) {
            extractBacktickMentions(allocator, sec_id, rel_path, sec.body, pending_mentions) catch {
                return DatabaseError.OutOfMemory;
            };
        }
    }

    // Materialize `(:Symbol)` nodes with `(:Document)-[:DEFINES]->(:Symbol)` and `(:Symbol)-[:DEFINED_IN]->(:Section)`.
    const sym_labels = [_][]const u8{"Symbol"};
    for (symbols.items, 0..) |sym, sym_i| {
        const sym_id = try db.createNode(txn, &sym_labels);
        try db.setNodeProperty(txn, sym_id, "name", .{ .string_val = sym.name });
        try db.setNodeProperty(txn, sym_id, "kind", .{ .string_val = sym.kind });
        try db.setNodeProperty(txn, sym_id, "language", .{ .string_val = cls.language });
        try db.setNodeProperty(txn, sym_id, "doc_path", .{ .string_val = rel_path });
        try db.setNodeProperty(txn, sym_id, "signature", .{ .string_val = sym.signature });
        try db.setNodeProperty(txn, sym_id, "start_line", .{ .int_val = sym.start_line });
        if (doc_span_opt) |doc_span| {
            const sym_end_line: i64 = if (sym_i + 1 < symbols.items.len)
                @max(sym.start_line, symbols.items[sym_i + 1].start_line - 1)
            else
                @max(sym.start_line, total_lines);
            if (sliceLinesInContent(content, line_starts.items, sym.start_line, sym_end_line)) |rng| {
                if (rng.len > 0) {
                    if (db.subspan(txn, doc_span, rng.off, rng.len)) |sym_span| {
                        try db.setNodeProperty(txn, sym_id, "body", .{ .span_val = sym_span });
                    } else |_| {}
                }
            }
        }

        _ = try db.createEdgeAndGetId(txn, doc_id, sym_id, "DEFINES");
        stats.symbols_created += 1;

        // Attach `:DEFINED_IN` to the containing `Section`.
        for (sections.items, 0..) |sec, idx| {
            if (sym.start_line >= sec.start_line and sym.start_line <= sec.end_line) {
                _ = try db.createEdgeAndGetId(txn, sym_id, section_ids[idx], "DEFINED_IN");
                break;
            }
        }
    }
}

fn extractMarkdownSections(
    allocator: Allocator,
    rel_path: []const u8,
    body: []const u8,
    base_line: i64,
    frontmatter_title: ?[]const u8,
    chunk_max_chars: usize,
    detected_h1: *?[]const u8,
    out_sections: *std.ArrayList(ExtractedSection),
) !void {
    const RawBlock = struct {
        heading: []const u8,
        text: []const u8,
        start_line: i64,
        end_line: i64,
    };
    var raw_blocks: std.ArrayList(RawBlock) = .empty;

    var current_heading: []const u8 = frontmatter_title orelse defaultTitleFromPath(rel_path);
    var block_buf: std.ArrayList(u8) = .empty;
    var block_start_line: i64 = base_line;
    var line_no: i64 = base_line;
    var in_fence = false;
    var fence_char: u8 = 0;

    var lines = std.mem.splitScalar(u8, body, '\n');
    while (lines.next()) |raw_line| : (line_no += 1) {
        const line = std.mem.trimEnd(u8, raw_line, "\r");
        const trimmed_left = std.mem.trimStart(u8, line, " \t");

        if (trimmed_left.len >= 3 and
            ((trimmed_left[0] == '`' and trimmed_left[1] == '`' and trimmed_left[2] == '`') or
                (trimmed_left[0] == '~' and trimmed_left[1] == '~' and trimmed_left[2] == '~')))
        {
            if (!in_fence) {
                in_fence = true;
                fence_char = trimmed_left[0];
            } else if (trimmed_left[0] == fence_char) {
                in_fence = false;
            }
        } else if (!in_fence and trimmed_left.len >= 2 and trimmed_left[0] == '#') {
            var hashes: usize = 0;
            while (hashes < trimmed_left.len and trimmed_left[hashes] == '#') : (hashes += 1) {}
            if (hashes <= 6 and hashes < trimmed_left.len and trimmed_left[hashes] == ' ') {
                const heading_text = std.mem.trim(u8, trimmed_left[hashes + 1 ..], " \t#");
                if (heading_text.len > 0) {
                    const prev_trimmed = std.mem.trim(u8, block_buf.items, " \t\r\n");
                    if (prev_trimmed.len > 0) {
                        try raw_blocks.append(allocator, .{
                            .heading = current_heading,
                            .text = try allocator.dupe(u8, prev_trimmed),
                            .start_line = block_start_line,
                            .end_line = @max(block_start_line, line_no - 1),
                        });
                    }
                    block_buf.clearRetainingCapacity();
                    if (hashes == 1 and detected_h1.* == null) {
                        detected_h1.* = heading_text;
                    }
                    current_heading = heading_text;
                    block_start_line = line_no;
                    continue;
                }
            }
        }

        if (block_buf.items.len > 0) try block_buf.append(allocator, '\n');
        try block_buf.appendSlice(allocator, line);
    }

    const tail_trimmed = std.mem.trim(u8, block_buf.items, " \t\r\n");
    if (tail_trimmed.len > 0 or raw_blocks.items.len == 0) {
        if (tail_trimmed.len > 0 or body.len > 0) {
            try raw_blocks.append(allocator, .{
                .heading = current_heading,
                .text = try allocator.dupe(u8, if (tail_trimmed.len > 0) tail_trimmed else current_heading),
                .start_line = block_start_line,
                .end_line = @max(block_start_line, line_no - 1),
            });
        }
    }

    const doc_title = frontmatter_title orelse detected_h1.* orelse defaultTitleFromPath(rel_path);
    for (raw_blocks.items) |blk| {
        try appendChunkedSection(
            allocator,
            rel_path,
            doc_title,
            blk.heading,
            blk.text,
            blk.start_line,
            blk.end_line,
            chunk_max_chars,
            out_sections,
        );
    }
}

fn appendChunkedSection(
    allocator: Allocator,
    rel_path: []const u8,
    doc_title: []const u8,
    heading: []const u8,
    text: []const u8,
    start_line: i64,
    end_line: i64,
    chunk_max_chars: usize,
    out_sections: *std.ArrayList(ExtractedSection),
) !void {
    if (text.len <= chunk_max_chars) {
        const full = if (std.mem.eql(u8, doc_title, heading))
            try std.fmt.allocPrint(allocator, "[{s}] {s}\n{s}", .{ rel_path, heading, text })
        else
            try std.fmt.allocPrint(allocator, "[{s}] {s} > {s}\n{s}", .{ rel_path, doc_title, heading, text });
        try out_sections.append(allocator, .{
            .heading = heading,
            .body = text,
            .full_text = full,
            .start_line = start_line,
            .end_line = end_line,
        });
        return;
    }

    var chunk_buf: std.ArrayList(u8) = .empty;
    var chunk_start = start_line;
    var cur_line = start_line;

    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| : (cur_line += 1) {
        if (chunk_buf.items.len > 0 and chunk_buf.items.len + 1 + line.len > chunk_max_chars) {
            const body_slice = try allocator.dupe(u8, std.mem.trim(u8, chunk_buf.items, " \t\r\n"));
            if (body_slice.len > 0) {
                const full = try std.fmt.allocPrint(allocator, "[{s}] {s}\n{s}", .{ rel_path, heading, body_slice });
                try out_sections.append(allocator, .{
                    .heading = heading,
                    .body = body_slice,
                    .full_text = full,
                    .start_line = chunk_start,
                    .end_line = @max(chunk_start, cur_line - 1),
                });
            }
            chunk_buf.clearRetainingCapacity();
            chunk_start = cur_line;
        }
        if (chunk_buf.items.len > 0) try chunk_buf.append(allocator, '\n');
        try chunk_buf.appendSlice(allocator, line);
    }

    const rem = std.mem.trim(u8, chunk_buf.items, " \t\r\n");
    if (rem.len > 0) {
        const body_slice = try allocator.dupe(u8, rem);
        const full = try std.fmt.allocPrint(allocator, "[{s}] {s}\n{s}", .{ rel_path, heading, body_slice });
        try out_sections.append(allocator, .{
            .heading = heading,
            .body = body_slice,
            .full_text = full,
            .start_line = chunk_start,
            .end_line = @max(chunk_start, end_line),
        });
    }
}

fn extractMarkdownLinks(
    allocator: Allocator,
    doc_id: NodeId,
    rel_path: []const u8,
    body: []const u8,
    out_links: *std.ArrayList(PendingLink),
) !void {
    // 1. Obsidian/Roam WikiLinks: `[[Target]]`, `[[Target|Alias]]`, `[[Target#Heading]]`
    var i: usize = 0;
    while (i + 3 < body.len) {
        if (body[i] == '[' and body[i + 1] == '[') {
            const start = i + 2;
            if (std.mem.indexOfPos(u8, body, start, "]]")) |close_idx| {
                const inside = body[start..close_idx];
                if (std.mem.indexOfScalar(u8, inside, '\n') == null) {
                    var target = inside;
                    if (std.mem.indexOfScalar(u8, target, '|')) |pipe| target = target[0..pipe];
                    if (std.mem.indexOfScalar(u8, target, '#')) |hash| target = target[0..hash];
                    target = std.mem.trim(u8, target, " \t");
                    if (target.len > 0) {
                        try out_links.append(allocator, .{
                            .source_doc_id = doc_id,
                            .source_rel_path = rel_path,
                            .source_language = "markdown",
                            .kind = .links_to,
                            .target_raw = target,
                        });
                    }
                    i = close_idx + 2;
                    continue;
                }
            }
        }

        // 2. Standard Markdown links: `[Label](path/to/doc.md#anchor)`
        if (body[i] == ']' and body[i + 1] == '(') {
            const start = i + 2;
            if (std.mem.indexOfScalarPos(u8, body, start, ')')) |close_idx| {
                const inside = body[start..close_idx];
                if (std.mem.indexOfAny(u8, inside, "\n\r") == null) {
                    var url = std.mem.trim(u8, inside, " \t<>");
                    if (std.mem.indexOfScalar(u8, url, ' ')) |sp| url = url[0..sp];
                    if (std.mem.indexOfScalar(u8, url, '#')) |hash| url = url[0..hash];
                    if (url.len > 0 and
                        !std.mem.startsWith(u8, url, "http://") and
                        !std.mem.startsWith(u8, url, "https://") and
                        !std.mem.startsWith(u8, url, "mailto:") and
                        !std.mem.startsWith(u8, url, "data:"))
                    {
                        try out_links.append(allocator, .{
                            .source_doc_id = doc_id,
                            .source_rel_path = rel_path,
                            .source_language = "markdown",
                            .kind = .links_to,
                            .target_raw = url,
                        });
                    }
                    i = close_idx + 1;
                    continue;
                }
            }
        }
        i += 1;
    }
}

fn extractBacktickMentions(
    allocator: Allocator,
    section_id: NodeId,
    doc_path: []const u8,
    body: []const u8,
    out_mentions: *std.ArrayList(PendingMention),
) !void {
    var i: usize = 0;
    while (i < body.len) {
        if (body[i] == '`') {
            // Skip fenced triple backticks
            if (i + 2 < body.len and body[i + 1] == '`' and body[i + 2] == '`') {
                if (std.mem.indexOfPos(u8, body, i + 3, "```")) |end_fence| {
                    i = end_fence + 3;
                    continue;
                }
                break;
            }
            if (std.mem.indexOfScalarPos(u8, body, i + 1, '`')) |close| {
                const raw = std.mem.trim(u8, body[i + 1 .. close], " \t()");
                // Accept clean identifier or `Type.method` tail identifier of length >= 3
                const ident = if (std.mem.lastIndexOfScalar(u8, raw, '.')) |dot| raw[dot + 1 ..] else raw;
                if (ident.len >= 3 and ident.len <= 64 and isIdentifier(ident)) {
                    try out_mentions.append(allocator, .{
                        .section_id = section_id,
                        .doc_path = doc_path,
                        .token = ident,
                    });
                }
                i = close + 1;
                continue;
            }
        }
        i += 1;
    }
}

fn isIdentifier(s: []const u8) bool {
    if (s.len == 0) return false;
    if (!(std.ascii.isAlphabetic(s[0]) or s[0] == '_')) return false;
    for (s[1..]) |c| {
        if (!(std.ascii.isAlphanumeric(c) or c == '_')) return false;
    }
    return true;
}

fn parseLeadingIdentifier(s: []const u8) ?[]const u8 {
    if (s.len == 0) return null;
    if (!(std.ascii.isAlphabetic(s[0]) or s[0] == '_')) return null;
    var end: usize = 1;
    while (end < s.len and (std.ascii.isAlphanumeric(s[end]) or s[end] == '_')) : (end += 1) {}
    return s[0..end];
}

fn extractCodeSymbolsAndImports(
    allocator: Allocator,
    doc_id: NodeId,
    rel_path: []const u8,
    language: []const u8,
    content: []const u8,
    out_symbols: *std.ArrayList(ExtractedSymbol),
    out_links: *std.ArrayList(PendingLink),
) !void {
    var line_no: i64 = 1;
    var lines = std.mem.splitScalar(u8, content, '\n');

    while (lines.next()) |raw_line| : (line_no += 1) {
        const line_no_cr = std.mem.trimEnd(u8, raw_line, "\r");
        const trimmed = std.mem.trimStart(u8, line_no_cr, " \t");
        if (trimmed.len == 0) continue;
        if (std.mem.startsWith(u8, trimmed, "//") or
            std.mem.startsWith(u8, trimmed, "/*") or
            std.mem.startsWith(u8, trimmed, "*"))
        {
            continue;
        }
        if (std.mem.eql(u8, language, "python") and trimmed[0] == '#') continue;

        const indent = line_no_cr.len - trimmed.len;
        const sig = cleanSignatureLine(trimmed);

        if (std.mem.eql(u8, language, "zig")) {
            // Zig `@import("...")`
            var search_pos: usize = 0;
            while (std.mem.indexOfPos(u8, trimmed, search_pos, "@import(\"")) |imp_idx| {
                const start = imp_idx + "@import(\"".len;
                if (std.mem.indexOfScalarPos(u8, trimmed, start, '"')) |end_q| {
                    const spec = trimmed[start..end_q];
                    if (std.mem.endsWith(u8, spec, ".zig")) {
                        try out_links.append(allocator, .{
                            .source_doc_id = doc_id,
                            .source_rel_path = rel_path,
                            .source_language = language,
                            .kind = .imports,
                            .target_raw = spec,
                        });
                    }
                    search_pos = end_q + 1;
                } else break;
            }

            if (indent <= 4) {
                var rest = trimmed;
                if (std.mem.startsWith(u8, rest, "pub ")) rest = std.mem.trimStart(u8, rest[4..], " \t");
                if (std.mem.startsWith(u8, rest, "export ")) rest = std.mem.trimStart(u8, rest[7..], " \t");
                if (std.mem.startsWith(u8, rest, "inline ")) rest = std.mem.trimStart(u8, rest[7..], " \t");

                if (std.mem.startsWith(u8, rest, "fn ")) {
                    if (parseLeadingIdentifier(std.mem.trimStart(u8, rest[3..], " \t"))) |name| {
                        try out_symbols.append(allocator, .{
                            .name = name,
                            .kind = "function",
                            .signature = sig,
                            .start_line = line_no,
                        });
                    }
                } else if (std.mem.startsWith(u8, rest, "const ")) {
                    const after_const = std.mem.trimStart(u8, rest[6..], " \t");
                    if (parseLeadingIdentifier(after_const)) |name| {
                        if (std.mem.indexOf(u8, after_const, "= struct") != null or
                            std.mem.indexOf(u8, after_const, "= packed struct") != null or
                            std.mem.indexOf(u8, after_const, "= extern struct") != null)
                        {
                            try out_symbols.append(allocator, .{ .name = name, .kind = "struct", .signature = sig, .start_line = line_no });
                        } else if (std.mem.indexOf(u8, after_const, "= enum") != null) {
                            try out_symbols.append(allocator, .{ .name = name, .kind = "enum", .signature = sig, .start_line = line_no });
                        } else if (std.mem.indexOf(u8, after_const, "= union") != null) {
                            try out_symbols.append(allocator, .{ .name = name, .kind = "union", .signature = sig, .start_line = line_no });
                        }
                    }
                }
            }
        } else if (std.mem.eql(u8, language, "python")) {
            if (std.mem.startsWith(u8, trimmed, "from ")) {
                const after_from = std.mem.trimStart(u8, trimmed[5..], " \t");
                if (std.mem.indexOf(u8, after_from, " import ")) |imp_pos| {
                    const mod_spec = std.mem.trim(u8, after_from[0..imp_pos], " \t");
                    if (mod_spec.len > 0) {
                        try out_links.append(allocator, .{
                            .source_doc_id = doc_id,
                            .source_rel_path = rel_path,
                            .source_language = language,
                            .kind = .imports,
                            .target_raw = mod_spec,
                        });
                    }
                }
            } else if (std.mem.startsWith(u8, trimmed, "import ")) {
                var after_imp = std.mem.trimStart(u8, trimmed[7..], " \t");
                if (std.mem.indexOf(u8, after_imp, " as ")) |as_pos| after_imp = after_imp[0..as_pos];
                if (std.mem.indexOfScalar(u8, after_imp, ',')) |c_pos| after_imp = after_imp[0..c_pos];
                const mod_spec = std.mem.trim(u8, after_imp, " \t");
                if (mod_spec.len > 0) {
                    try out_links.append(allocator, .{
                        .source_doc_id = doc_id,
                        .source_rel_path = rel_path,
                        .source_language = language,
                        .kind = .imports,
                        .target_raw = mod_spec,
                    });
                }
            }

            if (indent <= 4) {
                var rest = trimmed;
                if (std.mem.startsWith(u8, rest, "async ")) rest = std.mem.trimStart(u8, rest[6..], " \t");
                if (std.mem.startsWith(u8, rest, "def ")) {
                    if (parseLeadingIdentifier(std.mem.trimStart(u8, rest[4..], " \t"))) |name| {
                        try out_symbols.append(allocator, .{
                            .name = name,
                            .kind = if (indent == 0) "function" else "method",
                            .signature = sig,
                            .start_line = line_no,
                        });
                    }
                } else if (std.mem.startsWith(u8, rest, "class ")) {
                    if (parseLeadingIdentifier(std.mem.trimStart(u8, rest[6..], " \t"))) |name| {
                        try out_symbols.append(allocator, .{
                            .name = name,
                            .kind = "class",
                            .signature = sig,
                            .start_line = line_no,
                        });
                    }
                }
            }
        } else if (std.mem.eql(u8, language, "typescript") or
            std.mem.eql(u8, language, "tsx") or
            std.mem.eql(u8, language, "javascript") or
            std.mem.eql(u8, language, "jsx"))
        {
            if (std.mem.startsWith(u8, trimmed, "import ") or std.mem.startsWith(u8, trimmed, "export ")) {
                if (std.mem.indexOf(u8, trimmed, " from ")) |from_pos| {
                    const after_from = std.mem.trimStart(u8, trimmed[from_pos + 6 ..], " \t");
                    if (extractQuotedLiteral(after_from)) |spec| {
                        try out_links.append(allocator, .{
                            .source_doc_id = doc_id,
                            .source_rel_path = rel_path,
                            .source_language = language,
                            .kind = .imports,
                            .target_raw = spec,
                        });
                    }
                }
            }
            if (std.mem.indexOf(u8, trimmed, "require(")) |req_pos| {
                const after_req = std.mem.trimStart(u8, trimmed[req_pos + 8 ..], " \t");
                if (extractQuotedLiteral(after_req)) |spec| {
                    try out_links.append(allocator, .{
                        .source_doc_id = doc_id,
                        .source_rel_path = rel_path,
                        .source_language = language,
                        .kind = .imports,
                        .target_raw = spec,
                    });
                }
            }

            if (indent <= 2) {
                var rest = trimmed;
                if (std.mem.startsWith(u8, rest, "export ")) rest = std.mem.trimStart(u8, rest[7..], " \t");
                if (std.mem.startsWith(u8, rest, "default ")) rest = std.mem.trimStart(u8, rest[8..], " \t");
                if (std.mem.startsWith(u8, rest, "declare ")) rest = std.mem.trimStart(u8, rest[8..], " \t");
                if (std.mem.startsWith(u8, rest, "abstract ")) rest = std.mem.trimStart(u8, rest[9..], " \t");
                if (std.mem.startsWith(u8, rest, "async ")) rest = std.mem.trimStart(u8, rest[6..], " \t");

                const KwKind = struct { kw: []const u8, kind: []const u8 };
                const kws = [_]KwKind{
                    .{ .kw = "function ", .kind = "function" },
                    .{ .kw = "class ", .kind = "class" },
                    .{ .kw = "interface ", .kind = "interface" },
                    .{ .kw = "type ", .kind = "type" },
                    .{ .kw = "enum ", .kind = "enum" },
                };
                for (kws) |item| {
                    if (std.mem.startsWith(u8, rest, item.kw)) {
                        if (parseLeadingIdentifier(std.mem.trimStart(u8, rest[item.kw.len..], " \t"))) |name| {
                            try out_symbols.append(allocator, .{
                                .name = name,
                                .kind = item.kind,
                                .signature = sig,
                                .start_line = line_no,
                            });
                        }
                        break;
                    }
                }
            }
        } else if (std.mem.eql(u8, language, "go")) {
            if (indent == 0) {
                if (std.mem.startsWith(u8, trimmed, "func ")) {
                    var rest = std.mem.trimStart(u8, trimmed[5..], " \t");
                    if (rest.len > 0 and rest[0] == '(') {
                        if (std.mem.indexOfScalar(u8, rest, ')')) |rp| {
                            rest = std.mem.trimStart(u8, rest[rp + 1 ..], " \t");
                        }
                    }
                    if (parseLeadingIdentifier(rest)) |name| {
                        try out_symbols.append(allocator, .{
                            .name = name,
                            .kind = "function",
                            .signature = sig,
                            .start_line = line_no,
                        });
                    }
                } else if (std.mem.startsWith(u8, trimmed, "type ")) {
                    const rest = std.mem.trimStart(u8, trimmed[5..], " \t");
                    if (parseLeadingIdentifier(rest)) |name| {
                        const kind = if (std.mem.indexOf(u8, rest, " interface") != null) "interface" else "struct";
                        try out_symbols.append(allocator, .{
                            .name = name,
                            .kind = kind,
                            .signature = sig,
                            .start_line = line_no,
                        });
                    }
                }
            }
        } else if (std.mem.eql(u8, language, "rust")) {
            if (indent <= 4) {
                var rest = trimmed;
                if (std.mem.startsWith(u8, rest, "pub(crate) ")) {
                    rest = std.mem.trimStart(u8, rest[11..], " \t");
                } else if (std.mem.startsWith(u8, rest, "pub ")) {
                    rest = std.mem.trimStart(u8, rest[4..], " \t");
                }
                if (std.mem.startsWith(u8, rest, "async ")) rest = std.mem.trimStart(u8, rest[6..], " \t");
                if (std.mem.startsWith(u8, rest, "unsafe ")) rest = std.mem.trimStart(u8, rest[7..], " \t");

                const kws = [_]struct { kw: []const u8, kind: []const u8 }{
                    .{ .kw = "fn ", .kind = "function" },
                    .{ .kw = "struct ", .kind = "struct" },
                    .{ .kw = "enum ", .kind = "enum" },
                    .{ .kw = "trait ", .kind = "trait" },
                    .{ .kw = "mod ", .kind = "module" },
                };
                for (kws) |item| {
                    if (std.mem.startsWith(u8, rest, item.kw)) {
                        if (parseLeadingIdentifier(std.mem.trimStart(u8, rest[item.kw.len..], " \t"))) |name| {
                            try out_symbols.append(allocator, .{
                                .name = name,
                                .kind = item.kind,
                                .signature = sig,
                                .start_line = line_no,
                            });
                            if (std.mem.eql(u8, item.kind, "module") and std.mem.endsWith(u8, trimmed, ";")) {
                                try out_links.append(allocator, .{
                                    .source_doc_id = doc_id,
                                    .source_rel_path = rel_path,
                                    .source_language = language,
                                    .kind = .imports,
                                    .target_raw = name,
                                });
                            }
                        }
                        break;
                    }
                }
            }
        } else if (std.mem.eql(u8, language, "c") or std.mem.eql(u8, language, "cpp")) {
            if (std.mem.startsWith(u8, trimmed, "#include \"")) {
                const start = "#include \"".len;
                if (std.mem.indexOfScalarPos(u8, trimmed, start, '"')) |end_q| {
                    try out_links.append(allocator, .{
                        .source_doc_id = doc_id,
                        .source_rel_path = rel_path,
                        .source_language = language,
                        .kind = .imports,
                        .target_raw = trimmed[start..end_q],
                    });
                }
            }
        } else if (std.mem.eql(u8, language, "java") or
            std.mem.eql(u8, language, "kotlin") or
            std.mem.eql(u8, language, "swift"))
        {
            var rest = trimmed;
            const prefixes = [_][]const u8{ "public ", "private ", "protected ", "internal ", "open ", "final ", "static ", "abstract " };
            var stripped = true;
            while (stripped) {
                stripped = false;
                for (prefixes) |p| {
                    if (std.mem.startsWith(u8, rest, p)) {
                        rest = std.mem.trimStart(u8, rest[p.len..], " \t");
                        stripped = true;
                    }
                }
            }
            const kws = [_]struct { kw: []const u8, kind: []const u8 }{
                .{ .kw = "class ", .kind = "class" },
                .{ .kw = "interface ", .kind = "interface" },
                .{ .kw = "struct ", .kind = "struct" },
                .{ .kw = "enum ", .kind = "enum" },
                .{ .kw = "protocol ", .kind = "interface" },
                .{ .kw = "func ", .kind = "function" },
                .{ .kw = "fun ", .kind = "function" },
            };
            for (kws) |item| {
                if (std.mem.startsWith(u8, rest, item.kw)) {
                    if (parseLeadingIdentifier(std.mem.trimStart(u8, rest[item.kw.len..], " \t"))) |name| {
                        try out_symbols.append(allocator, .{
                            .name = name,
                            .kind = item.kind,
                            .signature = sig,
                            .start_line = line_no,
                        });
                    }
                    break;
                }
            }
        }
    }
}

fn extractQuotedLiteral(s: []const u8) ?[]const u8 {
    if (s.len < 3) return null;
    const quote = s[0];
    if (quote != '\'' and quote != '"') return null;
    const end = std.mem.indexOfScalarPos(u8, s, 1, quote) orelse return null;
    return s[1..end];
}

fn cleanSignatureLine(line: []const u8) []const u8 {
    var s = std.mem.trimEnd(u8, line, " \t\r{");
    s = std.mem.trimEnd(u8, s, " \t");
    if (s.len > 160) return s[0..160];
    return s;
}

fn extractCodeSections(
    allocator: Allocator,
    rel_path: []const u8,
    content: []const u8,
    symbols: []const ExtractedSymbol,
    chunk_max_chars: usize,
    out_sections: *std.ArrayList(ExtractedSection),
) !void {
    const title = defaultTitleFromPath(rel_path);
    var sym_idx: usize = 0;
    var current_heading: []const u8 = title;
    var chunk_buf: std.ArrayList(u8) = .empty;
    var chunk_start_line: i64 = 1;
    var line_no: i64 = 1;

    var lines = std.mem.splitScalar(u8, content, '\n');
    while (lines.next()) |raw_line| : (line_no += 1) {
        const line = std.mem.trimEnd(u8, raw_line, "\r");

        var hit_symbol: ?ExtractedSymbol = null;
        while (sym_idx < symbols.len and symbols[sym_idx].start_line < line_no) : (sym_idx += 1) {}
        if (sym_idx < symbols.len and symbols[sym_idx].start_line == line_no) {
            hit_symbol = symbols[sym_idx];
        }

        const should_split_on_sym = hit_symbol != null and chunk_buf.items.len >= 240;
        const should_split_on_len = chunk_buf.items.len > 0 and chunk_buf.items.len + 1 + line.len > chunk_max_chars;

        if (should_split_on_sym or should_split_on_len) {
            const body_trimmed = std.mem.trim(u8, chunk_buf.items, " \t\r\n");
            if (body_trimmed.len > 0) {
                const body_copy = try allocator.dupe(u8, body_trimmed);
                const full = try std.fmt.allocPrint(allocator, "[{s}] {s}\n{s}", .{ rel_path, current_heading, body_copy });
                try out_sections.append(allocator, .{
                    .heading = current_heading,
                    .body = body_copy,
                    .full_text = full,
                    .start_line = chunk_start_line,
                    .end_line = @max(chunk_start_line, line_no - 1),
                });
            }
            chunk_buf.clearRetainingCapacity();
            chunk_start_line = line_no;
            if (hit_symbol) |hs| current_heading = hs.name;
        } else if (hit_symbol) |hs| {
            if (std.mem.eql(u8, current_heading, title)) {
                current_heading = hs.name;
            }
        }

        if (chunk_buf.items.len > 0) try chunk_buf.append(allocator, '\n');
        try chunk_buf.appendSlice(allocator, line);
    }

    const rem = std.mem.trim(u8, chunk_buf.items, " \t\r\n");
    if (rem.len > 0) {
        const body_copy = try allocator.dupe(u8, rem);
        const full = try std.fmt.allocPrint(allocator, "[{s}] {s}\n{s}", .{ rel_path, current_heading, body_copy });
        try out_sections.append(allocator, .{
            .heading = current_heading,
            .body = body_copy,
            .full_text = full,
            .start_line = chunk_start_line,
            .end_line = @max(chunk_start_line, line_no - 1),
        });
    }
}

fn normalizeRelativePosixPath(allocator: Allocator, base_file_path: []const u8, rel_target: []const u8) ![]u8 {
    var stack: std.ArrayList([]const u8) = .empty;

    if (!std.mem.startsWith(u8, rel_target, "/")) {
        if (std.mem.lastIndexOfScalar(u8, base_file_path, '/')) |slash| {
            var base_parts = std.mem.splitScalar(u8, base_file_path[0..slash], '/');
            while (base_parts.next()) |seg| {
                if (seg.len > 0) try stack.append(allocator, seg);
            }
        }
    }

    var parts = std.mem.tokenizeAny(u8, rel_target, "/\\");
    while (parts.next()) |seg| {
        if (std.mem.eql(u8, seg, ".")) continue;
        if (std.mem.eql(u8, seg, "..")) {
            if (stack.items.len > 0) _ = stack.pop();
            continue;
        }
        try stack.append(allocator, seg);
    }

    var out: std.ArrayList(u8) = .empty;
    for (stack.items, 0..) |seg, idx| {
        if (idx > 0) try out.append(allocator, '/');
        try out.appendSlice(allocator, seg);
    }
    return out.toOwnedSlice(allocator);
}

fn resolveMarkdownLinkTarget(
    allocator: Allocator,
    source_rel_path: []const u8,
    target_raw: []const u8,
    by_path: *const std.StringHashMap(NodeId),
    by_lower_path: *const std.StringHashMap(NodeId),
    by_stem: *const std.StringHashMap(NodeId),
) ?NodeId {
    if (by_path.get(target_raw)) |nid| return nid;

    // Relative to source file directory
    if (normalizeRelativePosixPath(allocator, source_rel_path, target_raw)) |norm| {
        if (by_path.get(norm)) |nid| return nid;
        if (allocAsciiLower(allocator, norm)) |ln| {
            if (by_lower_path.get(ln)) |nid| return nid;
        } else |_| {}
        if (std.fmt.allocPrint(allocator, "{s}.md", .{norm})) |with_md| {
            if (by_path.get(with_md)) |nid| return nid;
            if (allocAsciiLower(allocator, with_md)) |lmd| {
                if (by_lower_path.get(lmd)) |nid| return nid;
            } else |_| {}
        } else |_| {}
    } else |_| {}

    // Direct root-relative or WikiLink stem match
    const clean = std.mem.trimStart(u8, target_raw, "/");
    if (allocAsciiLower(allocator, clean)) |lc| {
        if (by_lower_path.get(lc)) |nid| return nid;
        if (by_stem.get(lc)) |nid| return nid;
    } else |_| {}

    return null;
}

fn resolveCodeImportTarget(
    allocator: Allocator,
    source_rel_path: []const u8,
    language: []const u8,
    specifier: []const u8,
    by_path: *const std.StringHashMap(NodeId),
) ?NodeId {
    if (std.mem.eql(u8, language, "zig")) {
        const norm = normalizeRelativePosixPath(allocator, source_rel_path, specifier) catch return null;
        return by_path.get(norm);
    }

    if (std.mem.eql(u8, language, "typescript") or
        std.mem.eql(u8, language, "tsx") or
        std.mem.eql(u8, language, "javascript") or
        std.mem.eql(u8, language, "jsx"))
    {
        if (!std.mem.startsWith(u8, specifier, ".")) return null;
        const norm = normalizeRelativePosixPath(allocator, source_rel_path, specifier) catch return null;
        if (by_path.get(norm)) |nid| return nid;

        // Handle TypeScript ESM `.js` imports referring to `.ts` / `.tsx` source files!
        const base = if (std.mem.endsWith(u8, norm, ".js")) norm[0 .. norm.len - 3] else norm;
        const suffixes = [_][]const u8{ ".ts", ".tsx", ".js", ".jsx", "/index.ts", "/index.tsx", "/index.js" };
        for (suffixes) |suf| {
            const cand = std.fmt.allocPrint(allocator, "{s}{s}", .{ base, suf }) catch continue;
            if (by_path.get(cand)) |nid| return nid;
        }
        return null;
    }

    if (std.mem.eql(u8, language, "python")) {
        if (std.mem.startsWith(u8, specifier, ".")) {
            var dots: usize = 0;
            while (dots < specifier.len and specifier[dots] == '.') : (dots += 1) {}
            const mod_tail = specifier[dots..];

            var base_dir: []const u8 = if (std.mem.lastIndexOfScalar(u8, source_rel_path, '/')) |s|
                source_rel_path[0..s]
            else
                "";
            var up: usize = 1;
            while (up < dots) : (up += 1) {
                base_dir = if (std.mem.lastIndexOfScalar(u8, base_dir, '/')) |s| base_dir[0..s] else "";
            }

            const mod_slash = allocator.dupe(u8, mod_tail) catch return null;
            for (mod_slash) |*ch| {
                if (ch.* == '.') ch.* = '/';
            }
            const prefix = if (base_dir.len > 0 and mod_slash.len > 0)
                (std.fmt.allocPrint(allocator, "{s}/{s}", .{ base_dir, mod_slash }) catch return null)
            else if (base_dir.len > 0)
                base_dir
            else
                mod_slash;

            const c1 = std.fmt.allocPrint(allocator, "{s}.py", .{prefix}) catch return null;
            if (by_path.get(c1)) |nid| return nid;
            const c2 = std.fmt.allocPrint(allocator, "{s}/__init__.py", .{prefix}) catch return null;
            if (by_path.get(c2)) |nid| return nid;
            return null;
        }

        const mod_slash = allocator.dupe(u8, specifier) catch return null;
        for (mod_slash) |*ch| {
            if (ch.* == '.') ch.* = '/';
        }
        const c1 = std.fmt.allocPrint(allocator, "{s}.py", .{mod_slash}) catch return null;
        if (by_path.get(c1)) |nid| return nid;
        const c2 = std.fmt.allocPrint(allocator, "src/{s}.py", .{mod_slash}) catch return null;
        if (by_path.get(c2)) |nid| return nid;
        const c3 = std.fmt.allocPrint(allocator, "{s}/__init__.py", .{mod_slash}) catch return null;
        if (by_path.get(c3)) |nid| return nid;
        return null;
    }

    if (std.mem.eql(u8, language, "c") or std.mem.eql(u8, language, "cpp")) {
        if (normalizeRelativePosixPath(allocator, source_rel_path, specifier)) |norm| {
            if (by_path.get(norm)) |nid| return nid;
        } else |_| {}
        if (by_path.get(specifier)) |nid| return nid;
        if (std.fmt.allocPrint(allocator, "include/{s}", .{specifier})) |inc| {
            if (by_path.get(inc)) |nid| return nid;
        } else |_| {}
        return null;
    }

    if (std.mem.eql(u8, language, "rust")) {
        if (normalizeRelativePosixPath(allocator, source_rel_path, specifier)) |norm| {
            if (std.fmt.allocPrint(allocator, "{s}.rs", .{norm})) |c1| {
                if (by_path.get(c1)) |nid| return nid;
            } else |_| {}
            if (std.fmt.allocPrint(allocator, "{s}/mod.rs", .{norm})) |c2| {
                if (by_path.get(c2)) |nid| return nid;
            } else |_| {}
        } else |_| {}
    }

    return null;
}

fn buildUniqueSymbolMap(
    allocator: Allocator,
    db: *Database,
    txn: *Transaction,
    out_map: *std.StringHashMap(?NodeId),
) DatabaseError!void {
    const sym_ids = try db.getNodesByLabelInTxn(txn, "Symbol");
    defer db.allocator.free(sym_ids);

    for (sym_ids) |sid| {
        const name_opt = try db.getNodePropertyInTxn(txn, sid, "name");
        defer if (name_opt) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        const nv = name_opt orelse continue;
        if (nv != .string_val or nv.string_val.len < 3) continue;

        if (out_map.getPtr(nv.string_val)) |slot| {
            // Ambiguous symbol name across multiple definitions -> mark null so we don't guess.
            slot.* = null;
        } else {
            const key_copy = allocator.dupe(u8, nv.string_val) catch return DatabaseError.OutOfMemory;
            out_map.put(key_copy, sid) catch return DatabaseError.OutOfMemory;
        }
    }
}
