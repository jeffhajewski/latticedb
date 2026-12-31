//! Command-line argument parsing for Lattice CLI.

const std = @import("std");
const lattice = @import("lattice");

const types = lattice.core.types;
const rdf_options = @import("rdf/options.zig");
const page_manager = lattice.storage.page_manager;
const VectorMetric = lattice.storage.database.VectorMetric;
const VectorQuantization = lattice.storage.database.VectorQuantization;
const Retention = lattice.stream.changefeed.Retention;

/// Managed array list for allocator tracking
fn ManagedArrayList(comptime T: type) type {
    return std.array_list.Managed(T);
}

pub const OutputFormat = enum {
    table,
    json,
    csv,

    pub fn fromString(s: []const u8) ?OutputFormat {
        if (std.mem.eql(u8, s, "table")) return .table;
        if (std.mem.eql(u8, s, "json")) return .json;
        if (std.mem.eql(u8, s, "csv")) return .csv;
        return null;
    }
};

pub const Command = enum {
    // Database
    create,
    info,
    compact,
    checkpoint,
    changefeed,
    backup,
    snapshot,
    replicate,
    restore,
    check,
    blobs,

    // Query
    query,
    exec,

    // Import/Export
    import,
    @"export",
    dump,

    // Introspection
    labels,
    types,
    schema,
    count,
    metrics,

    // Agent & Studio Servers
    index,
    mcp,
    studio,
    docs,

    // Local Neural Embeddings & Cross-Encoder Reranking
    models,
    embed,
    rerank,

    // Utility
    update,
    version,
    help,

    pub fn fromString(s: []const u8) ?Command {
        if (std.mem.eql(u8, s, "create")) return .create;
        if (std.mem.eql(u8, s, "info")) return .info;
        if (std.mem.eql(u8, s, "compact")) return .compact;
        if (std.mem.eql(u8, s, "checkpoint")) return .checkpoint;
        if (std.mem.eql(u8, s, "changefeed")) return .changefeed;
        if (std.mem.eql(u8, s, "backup")) return .backup;
        if (std.mem.eql(u8, s, "snapshot")) return .snapshot;
        if (std.mem.eql(u8, s, "replicate")) return .replicate;
        if (std.mem.eql(u8, s, "restore")) return .restore;
        if (std.mem.eql(u8, s, "check")) return .check;
        if (std.mem.eql(u8, s, "blobs")) return .blobs;
        if (std.mem.eql(u8, s, "query")) return .query;
        if (std.mem.eql(u8, s, "exec")) return .exec;
        if (std.mem.eql(u8, s, "import")) return .import;
        if (std.mem.eql(u8, s, "export")) return .@"export";
        if (std.mem.eql(u8, s, "dump")) return .dump;
        if (std.mem.eql(u8, s, "labels")) return .labels;
        if (std.mem.eql(u8, s, "types")) return .types;
        if (std.mem.eql(u8, s, "schema")) return .schema;
        if (std.mem.eql(u8, s, "count")) return .count;
        if (std.mem.eql(u8, s, "metrics")) return .metrics;
        if (std.mem.eql(u8, s, "index")) return .index;
        if (std.mem.eql(u8, s, "mcp")) return .mcp;
        if (std.mem.eql(u8, s, "studio")) return .studio;
        if (std.mem.eql(u8, s, "docs")) return .docs;
        if (std.mem.eql(u8, s, "models")) return .models;
        if (std.mem.eql(u8, s, "embed")) return .embed;
        if (std.mem.eql(u8, s, "rerank")) return .rerank;
        if (std.mem.eql(u8, s, "update")) return .update;
        if (std.mem.eql(u8, s, "version") or std.mem.eql(u8, s, "-v") or std.mem.eql(u8, s, "--version")) return .version;
        if (std.mem.eql(u8, s, "help") or std.mem.eql(u8, s, "-h") or std.mem.eql(u8, s, "--help")) return .help;
        return null;
    }

    pub fn requiresPath(self: Command) bool {
        return switch (self) {
            .blobs, .snapshot, .index, .mcp, .docs, .models, .embed, .rerank, .update, .version, .help => false,
            else => true,
        };
    }

    pub fn acceptsPath(self: Command) bool {
        return self.requiresPath() or self == .mcp;
    }

    pub fn description(self: Command) []const u8 {
        return switch (self) {
            .create => "Create a new database",
            .info => "Show database information",
            .compact => "Reclaim free pages from the end of a database file",
            .checkpoint => "Flush pending writes and reset the write-ahead log",
            .changefeed => "Show or trim the changefeed and set how much of it to keep",
            .backup => "Copy a database to another file without closing it",
            .snapshot => "Create or apply zero-knowledge incremental snapshot manifests and binary deltas",
            .replicate => "Ship changes to a directory, once or continuously",
            .restore => "Rebuild a database from what replication shipped",
            .check => "Verify main database file checksums and blob integrity",
            .blobs => "Manage content-addressed blobs (e.g. lattice blobs gc <path>)",
            .query => "Interactive Cypher REPL",
            .exec => "Execute a single query",
            .import => "Import data from JSON/CSV",
            .@"export" => "Export data to JSON/JSONL/CSV/DOT",
            .dump => "Dump full database as canonical JSON",
            .labels => "List all node labels",
            .types => "List all edge types",
            .schema => "Show inferred schema",
            .count => "Show node/edge counts",
            .metrics => "Export engine observability metrics and consumer lag",
            .index => "Incrementally index a directory, repo, or Markdown vault into a knowledge graph",
            .mcp => "Run Model Context Protocol (MCP) server over stdio",
            .studio => "Launch local visual graph and query inspector in a browser",
            .docs => "Print LLM/agent Cypher & SDK references or install the LatticeDB agent skill",
            .models => "List or pull local GGUF embedding and reranker models",
            .embed => "Generate an embedding vector with the native local engine",
            .rerank => "Score candidate documents against a query with the native cross-encoder",
            .update => "Update the local LatticeDB installation",
            .version => "Show version information",
            .help => "Show help message",
        };
    }
};

/// How many days there are from 1970-01-01 to the given date.
///
/// This is Howard Hinnant's `days_from_civil`, which works by shifting the year
/// so that it starts in March. February then falls at the end, which is what
/// makes the leap day a special case only at the boundary rather than in the
/// middle of the arithmetic.
fn daysFromCivil(year: i64, month: u32, day: u32) i64 {
    const y = year - @as(i64, if (month <= 2) 1 else 0);
    const era = @divFloor(if (y >= 0) y else y - 399, 400);
    const yoe = y - era * 400;
    const mp: i64 = @intCast((month + 9) % 12);
    const doy = @divTrunc(153 * mp + 2, 5) + @as(i64, @intCast(day)) - 1;
    const doe = yoe * 365 + @divTrunc(yoe, 4) - @divTrunc(yoe, 100) + doy;
    return era * 146097 + doe - 719468;
}

fn parseField(text: []const u8, comptime T: type) ?T {
    return std.fmt.parseInt(T, text, 10) catch null;
}

/// Read a moment in time, given as UTC.
///
/// Accepts `2026-08-25T14:30:00Z`, the same with a space instead of the `T`, and
/// a bare date meaning midnight. Everything is treated as UTC, because a backup
/// that restores to a different moment depending on the machine's time zone
/// would be a trap.
pub fn parseTimestamp(text: []const u8) ?i64 {
    if (text.len < 10) return null;
    if (text[4] != '-' or text[7] != '-') return null;

    const year = parseField(text[0..4], i64) orelse return null;
    const month = parseField(text[5..7], u32) orelse return null;
    const day = parseField(text[8..10], u32) orelse return null;
    if (month < 1 or month > 12 or day < 1 or day > 31) return null;

    var seconds = daysFromCivil(year, month, day) * 86400;

    if (text.len > 10) {
        if (text[10] != 'T' and text[10] != ' ') return null;
        if (text.len < 16) return null;
        if (text[13] != ':') return null;

        const hour = parseField(text[11..13], i64) orelse return null;
        const minute = parseField(text[14..16], i64) orelse return null;
        if (hour > 23 or minute > 59) return null;
        seconds += hour * 3600 + minute * 60;

        if (text.len > 16) {
            if (text[16] != ':') return null;
            if (text.len < 19) return null;
            const second = parseField(text[17..19], i64) orelse return null;
            if (second > 59) return null;
            seconds += second;

            // A trailing Z is allowed and means what is already assumed.
            if (text.len > 19 and !(text.len == 20 and text[19] == 'Z')) return null;
        } else if (text.len != 16) {
            return null;
        }
    }

    return seconds * 1000;
}

/// The date that many days after 1970-01-01.
///
/// The inverse of `daysFromCivil`, and it inverts the same trick: the year is
/// treated as starting in March so that February, leap day and all, lands at the
/// end where it does not disturb the arithmetic.
fn civilFromDays(days: i64) struct { year: i64, month: u32, day: u32 } {
    const z = days + 719468;
    const era = @divFloor(if (z >= 0) z else z - 146096, 146097);
    const doe = z - era * 146097;
    const yoe = @divTrunc(doe - @divTrunc(doe, 1460) + @divTrunc(doe, 36524) - @divTrunc(doe, 146096), 365);
    const y = yoe + era * 400;
    const doy = doe - (365 * yoe + @divTrunc(yoe, 4) - @divTrunc(yoe, 100));
    const mp = @divTrunc(5 * doy + 2, 153);
    const d = doy - @divTrunc(153 * mp + 2, 5) + 1;
    const m = mp + @as(i64, if (mp < 10) 3 else -9);
    return .{
        .year = y + @as(i64, if (m <= 2) 1 else 0),
        .month = @intCast(m),
        .day = @intCast(d),
    };
}

/// Write a moment in time the way a person reads one.
///
/// A raw count of milliseconds tells nobody anything, and this number is the one
/// that says which version of their data they just got back.
pub fn formatTimestamp(buf: []u8, at_ms: i64) []const u8 {
    const seconds = @divFloor(at_ms, 1000);
    const days = @divFloor(seconds, 86400);
    const rest = seconds - days * 86400;

    const date = civilFromDays(days);
    // The year is formatted unsigned, because a signed value prints its sign and
    // "+2026" is not a date anybody writes.
    return std.fmt.bufPrint(buf, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}Z", .{
        @as(u32, @intCast(@max(date.year, 0))),
        date.month,
        date.day,
        @as(u32, @intCast(@divTrunc(rest, 3600))),
        @as(u32, @intCast(@divTrunc(@rem(rest, 3600), 60))),
        @as(u32, @intCast(@rem(rest, 60))),
    }) catch "unknown";
}

pub const Args = struct {
    command: ?Command = null,
    path: ?[]const u8 = null,
    query_string: ?[]const u8 = null,
    file: ?[]const u8 = null,
    format: OutputFormat = .table,
    prometheus_format: bool = false,
    help_requested: bool = false,

    // Database options
    enable_vector: bool = false,
    vector_dims: u16 = 128,
    /// Whether --vector-dims was given. Opening an existing database without
    /// it takes the dimensions from the file.
    vector_dims_set: bool = false,
    /// --vector-metric, --vector-quantization, --vector-m and --vector-ef-construction, for `create`.
    vector_metric: ?VectorMetric = null,
    vector_quantization: ?VectorQuantization = null,
    vector_m: ?u16 = null,
    vector_ef_construction: ?u16 = null,
    enable_fts: bool = true,
    /// --changefeed=<policy>: replaces the file's changefeed retention
    /// policy when the database is opened for writing.
    changefeed_retention: ?Retention = null,
    /// --trim, for `changefeed`.
    trim: bool = false,
    /// --cache-size; null when not given: LATTICE_BUFFER_POOL_MB if set, else 64.
    cache_size_mb: ?u32 = null,
    /// --auto-checkpoint: log frames between the checkpoints commits run, 0
    /// for none; null when not given (LATTICE_AUTO_CHECKPOINT_FRAMES, else
    /// the engine's default, scaled to the cache).
    auto_checkpoint_frames: ?u64 = null,
    page_size: u32 = 4096,

    // Import options
    batch_size: u32 = 1000,
    on_error_skip: bool = false,

    // RDF import and export options
    rdf: rdf_options.Options = .{},

    // Filter options
    label_filter: ?[]const u8 = null,

    // Replication options
    to: ?[]const u8 = null,
    follow: bool = false,
    interval_secs: u32 = 10,
    /// Whether --interval was given; it means something only with --follow.
    interval_set: bool = false,

    /// Skip the file lock. For filesystems where locking does not work, not
    /// for arranging concurrent access.
    no_lock: bool = false,

    /// --encryption-key=<key>: secret or passphrase for XChaCha20-Poly1305
    /// encrypted-at-rest database vaults (falls back to LATTICE_ENCRYPTION_KEY).
    encryption_key: ?[]const u8 = null,

    // Restore options
    output: ?[]const u8 = null,
    at_ms: ?i64 = null,
    force: bool = false,

    /// --upgrade-indexes, for `compact`.
    upgrade_indexes: bool = false,
    /// --upgrade-id-keys, for `compact`.
    upgrade_id_keys: bool = false,
    /// --apply, for `compact --upgrade-id-keys`: without it the command says
    /// what the upgrade costs and changes nothing.
    apply: bool = false,

    /// Server / MCP / Studio options
    read_only: bool = false,
    create: bool = false,
    port: u16 = 7474,
    studio_enabled: bool = false,
    studio_port: ?u16 = null,
    host: []const u8 = "127.0.0.1",
    open_browser: bool = false,
    embed_model: ?[]const u8 = null,
    dir_path: ?[]const u8 = null,
    memory: bool = false,
    watch: bool = false,
    watch_dir: ?[]const u8 = null,
    watch_interval_ms: u64 = 2000,
    watch_interval_ms_set: bool = false,
    print_config: ?[]const u8 = null,
    use_hash_embed: bool = false,
    use_local_embed: bool = false,
    no_prune: bool = false,

    // Remaining positional args
    positional: []const []const u8 = &.{},

    pub fn parse(allocator: std.mem.Allocator, argv: []const []const u8) !Args {
        var args = Args{};
        var positional = ManagedArrayList([]const u8).init(allocator);
        errdefer positional.deinit();

        var i: usize = 1; // Skip program name
        while (i < argv.len) : (i += 1) {
            const arg = argv[i];

            if (std.mem.startsWith(u8, arg, "--")) {
                // Long option
                if (std.mem.eql(u8, arg, "--help")) {
                    args.help_requested = true;
                } else if (std.mem.eql(u8, arg, "--version")) {
                    args.command = .version;
                } else if (std.mem.startsWith(u8, arg, "--format=")) {
                    const value = arg["--format=".len..];
                    if (std.mem.eql(u8, value, "prometheus") or std.mem.eql(u8, value, "openmetrics")) {
                        args.prometheus_format = true;
                    } else if (rdf_options.syntaxFromName(value)) |syntax| {
                        args.rdf.syntax = syntax;
                    } else {
                        args.format = OutputFormat.fromString(value) orelse {
                            return error.InvalidFormat;
                        };
                    }
                } else if (std.mem.eql(u8, arg, "--enable-vector")) {
                    args.enable_vector = true;
                } else if (std.mem.startsWith(u8, arg, "--vector-dims=")) {
                    const value = arg["--vector-dims=".len..];
                    const parsed_dims = std.fmt.parseInt(u32, value, 10) catch {
                        return error.InvalidVectorDims;
                    };
                    types.validateVectorDimensions(parsed_dims) catch return error.InvalidVectorDims;
                    args.vector_dims = @intCast(parsed_dims);
                    args.vector_dims_set = true;
                } else if (std.mem.startsWith(u8, arg, "--vector-metric=")) {
                    const value = arg["--vector-metric=".len..];
                    args.vector_metric = VectorMetric.fromName(value) orelse return error.InvalidVectorMetric;
                } else if (std.mem.startsWith(u8, arg, "--vector-quantization=")) {
                    const value = arg["--vector-quantization=".len..];
                    args.vector_quantization = VectorQuantization.fromName(value) orelse return error.InvalidVectorQuantization;
                } else if (std.mem.startsWith(u8, arg, "--vector-m=")) {
                    const value = arg["--vector-m=".len..];
                    const m = std.fmt.parseInt(u16, value, 10) catch return error.InvalidVectorM;
                    if (m < 2 or m > 32) return error.InvalidVectorM;
                    args.vector_m = m;
                } else if (std.mem.startsWith(u8, arg, "--vector-ef-construction=")) {
                    const value = arg["--vector-ef-construction=".len..];
                    const ef = std.fmt.parseInt(u16, value, 10) catch return error.InvalidVectorEfConstruction;
                    if (ef < 1 or ef > 4096) return error.InvalidVectorEfConstruction;
                    args.vector_ef_construction = ef;
                } else if (std.mem.startsWith(u8, arg, "--changefeed=")) {
                    args.changefeed_retention = Retention.parse(arg["--changefeed=".len..]) orelse
                        return error.InvalidChangefeedRetention;
                } else if (std.mem.eql(u8, arg, "--trim")) {
                    args.trim = true;
                } else if (std.mem.eql(u8, arg, "--enable-fts")) {
                    args.enable_fts = true;
                } else if (std.mem.eql(u8, arg, "--no-fts")) {
                    args.enable_fts = false;
                } else if (std.mem.startsWith(u8, arg, "--cache-size=")) {
                    const value = arg["--cache-size=".len..];
                    args.cache_size_mb = std.fmt.parseInt(u32, value, 10) catch {
                        return error.InvalidCacheSize;
                    };
                } else if (std.mem.startsWith(u8, arg, "--auto-checkpoint=")) {
                    const value = arg["--auto-checkpoint=".len..];
                    args.auto_checkpoint_frames = std.fmt.parseInt(u64, value, 10) catch {
                        return error.InvalidAutoCheckpoint;
                    };
                } else if (std.mem.startsWith(u8, arg, "--page-size=")) {
                    const value = arg["--page-size=".len..];
                    args.page_size = std.fmt.parseInt(u32, value, 10) catch {
                        return error.InvalidPageSize;
                    };
                    if (!page_manager.isValidPageSize(args.page_size)) {
                        return error.InvalidPageSize;
                    }
                } else if (std.mem.startsWith(u8, arg, "--batch-size=")) {
                    const value = arg["--batch-size=".len..];
                    args.batch_size = std.fmt.parseInt(u32, value, 10) catch {
                        return error.InvalidBatchSize;
                    };
                } else if (std.mem.eql(u8, arg, "--on-error=skip")) {
                    args.on_error_skip = true;
                } else if (std.mem.startsWith(u8, arg, "--labels=")) {
                    args.label_filter = arg["--labels=".len..];
                } else if (std.mem.startsWith(u8, arg, "--to=")) {
                    args.to = arg["--to=".len..];
                } else if (std.mem.eql(u8, arg, "--follow")) {
                    args.follow = true;
                } else if (std.mem.startsWith(u8, arg, "--interval=")) {
                    const value = arg["--interval=".len..];
                    args.interval_secs = std.fmt.parseInt(u32, value, 10) catch {
                        return error.InvalidInterval;
                    };
                    if (args.interval_secs == 0) return error.InvalidInterval;
                    args.interval_set = true;
                } else if (std.mem.eql(u8, arg, "--no-lock")) {
                    args.no_lock = true;
                } else if (std.mem.startsWith(u8, arg, "--encryption-key=")) {
                    const value = arg["--encryption-key=".len..];
                    if (value.len == 0) return error.InvalidEncryptionKey;
                    args.encryption_key = value;
                } else if (std.mem.eql(u8, arg, "--encryption-key")) {
                    if (i + 1 >= argv.len) return error.InvalidEncryptionKey;
                    i += 1;
                    if (argv[i].len == 0) return error.InvalidEncryptionKey;
                    args.encryption_key = argv[i];
                } else if (std.mem.startsWith(u8, arg, "--output=")) {
                    args.output = arg["--output=".len..];
                } else if (std.mem.eql(u8, arg, "--force")) {
                    args.force = true;
                } else if (std.mem.eql(u8, arg, "--upgrade-indexes")) {
                    args.upgrade_indexes = true;
                } else if (std.mem.eql(u8, arg, "--upgrade-id-keys")) {
                    args.upgrade_id_keys = true;
                } else if (std.mem.eql(u8, arg, "--apply")) {
                    args.apply = true;
                } else if (std.mem.eql(u8, arg, "--read-only")) {
                    args.read_only = true;
                } else if (std.mem.eql(u8, arg, "--create")) {
                    args.create = true;
                } else if (std.mem.eql(u8, arg, "--open")) {
                    args.open_browser = true;
                } else if (std.mem.eql(u8, arg, "--studio")) {
                    args.studio_enabled = true;
                } else if (std.mem.startsWith(u8, arg, "--studio-port=")) {
                    const value = arg["--studio-port=".len..];
                    const parsed_port = std.fmt.parseInt(u16, value, 10) catch {
                        return error.InvalidPort;
                    };
                    args.studio_enabled = true;
                    args.studio_port = parsed_port;
                } else if (std.mem.eql(u8, arg, "--studio-port") and i + 1 < argv.len) {
                    i += 1;
                    const parsed_port = std.fmt.parseInt(u16, argv[i], 10) catch {
                        return error.InvalidPort;
                    };
                    args.studio_enabled = true;
                    args.studio_port = parsed_port;
                } else if (std.mem.startsWith(u8, arg, "--port=")) {
                    const value = arg["--port=".len..];
                    args.port = std.fmt.parseInt(u16, value, 10) catch {
                        return error.InvalidPort;
                    };
                } else if (std.mem.startsWith(u8, arg, "--host=")) {
                    const value = arg["--host=".len..];
                    if (value.len == 0) return error.InvalidHost;
                    args.host = value;
                } else if (std.mem.startsWith(u8, arg, "--model=")) {
                    const value = arg["--model=".len..];
                    if (value.len > 0) args.embed_model = value;
                } else if (std.mem.eql(u8, arg, "--model") and i + 1 < argv.len) {
                    i += 1;
                    if (argv[i].len > 0) args.embed_model = argv[i];
                } else if (std.mem.startsWith(u8, arg, "--embed-model=")) {
                    const value = arg["--embed-model=".len..];
                    if (value.len > 0) args.embed_model = value;
                } else if (std.mem.eql(u8, arg, "--embed-model") and i + 1 < argv.len) {
                    i += 1;
                    if (argv[i].len > 0) args.embed_model = argv[i];
                } else if (std.mem.startsWith(u8, arg, "--dir=")) {
                    const value = arg["--dir=".len..];
                    if (value.len > 0) args.dir_path = value;
                } else if (std.mem.eql(u8, arg, "--dir") and i + 1 < argv.len) {
                    i += 1;
                    if (argv[i].len > 0) args.dir_path = argv[i];
                } else if (std.mem.eql(u8, arg, "--memory")) {
                    args.memory = true;
                } else if (std.mem.eql(u8, arg, "--watch")) {
                    args.watch = true;
                    if (i + 1 < argv.len and argv[i + 1].len > 0 and !std.mem.startsWith(u8, argv[i + 1], "-")) {
                        i += 1;
                        args.watch_dir = argv[i];
                    }
                } else if (std.mem.startsWith(u8, arg, "--watch=")) {
                    const value = arg["--watch=".len..];
                    if (value.len == 0) return error.InvalidWatchDir;
                    args.watch = true;
                    args.watch_dir = value;
                } else if (std.mem.startsWith(u8, arg, "--watch-interval-ms=")) {
                    const value = arg["--watch-interval-ms=".len..];
                    const ms = std.fmt.parseInt(u64, value, 10) catch return error.InvalidWatchInterval;
                    if (ms == 0) return error.InvalidWatchInterval;
                    args.watch_interval_ms = ms;
                    args.watch_interval_ms_set = true;
                } else if (std.mem.eql(u8, arg, "--watch-interval-ms")) {
                    if (i + 1 >= argv.len) return error.InvalidWatchInterval;
                    i += 1;
                    const ms = std.fmt.parseInt(u64, argv[i], 10) catch return error.InvalidWatchInterval;
                    if (ms == 0) return error.InvalidWatchInterval;
                    args.watch_interval_ms = ms;
                    args.watch_interval_ms_set = true;
                } else if (std.mem.startsWith(u8, arg, "--print-config=")) {
                    const value = arg["--print-config=".len..];
                    if (value.len == 0) return error.InvalidPrintConfig;
                    args.print_config = value;
                } else if (std.mem.eql(u8, arg, "--print-config")) {
                    if (i + 1 >= argv.len or argv[i + 1].len == 0 or std.mem.startsWith(u8, argv[i + 1], "-")) {
                        return error.InvalidPrintConfig;
                    }
                    i += 1;
                    args.print_config = argv[i];
                } else if (std.mem.eql(u8, arg, "--hash-embed")) {
                    args.use_hash_embed = true;
                } else if (std.mem.eql(u8, arg, "--local-embed")) {
                    args.use_local_embed = true;
                } else if (std.mem.eql(u8, arg, "--no-prune")) {
                    args.no_prune = true;
                } else if (std.mem.startsWith(u8, arg, "--at=")) {
                    args.at_ms = parseTimestamp(arg["--at=".len..]) orelse {
                        return error.InvalidTimestamp;
                    };
                } else if (std.mem.startsWith(u8, arg, "--file=")) {
                    args.file = arg["--file=".len..];
                } else if (std.mem.startsWith(u8, arg, "--query=")) {
                    args.query_string = arg["--query=".len..];
                } else if (try rdf_options.parseArg(&args.rdf, arg)) {
                    // An RDF import or export option.
                } else {
                    return error.UnknownOption;
                }
            } else if (std.mem.startsWith(u8, arg, "-")) {
                // Short option
                if (std.mem.eql(u8, arg, "-h")) {
                    args.help_requested = true;
                } else if (std.mem.eql(u8, arg, "-v")) {
                    args.command = .version;
                } else if (std.mem.eql(u8, arg, "-f") and i + 1 < argv.len) {
                    i += 1;
                    if (std.mem.eql(u8, argv[i], "prometheus") or std.mem.eql(u8, argv[i], "openmetrics")) {
                        args.prometheus_format = true;
                    } else {
                        args.format = OutputFormat.fromString(argv[i]) orelse {
                            return error.InvalidFormat;
                        };
                    }
                } else {
                    return error.UnknownOption;
                }
            } else {
                // Positional argument
                if (args.command == null) {
                    args.command = Command.fromString(arg);
                    if (args.command == null) {
                        // Not a known command - treat as path and default to query (REPL)
                        args.command = .query;
                        args.path = arg;
                    } else if (args.command.? == .snapshot) {
                        for (argv[i + 1 ..]) |rem| {
                            try positional.append(rem);
                        }
                        break;
                    }
                } else if (args.path == null and args.command.?.acceptsPath()) {
                    args.path = arg;
                } else {
                    try positional.append(arg);
                }
            }
        }

        // An option that only means something with another one would
        // otherwise be ignored without a word: a database created with
        // --vector-dims and no --enable-vector has no vector index.
        if (!args.enable_vector and (args.vector_dims_set or args.vector_metric != null or
            args.vector_quantization != null or args.vector_m != null or args.vector_ef_construction != null))
        {
            return error.VectorOptionWithoutEnableVector;
        }
        if (args.interval_set and !args.follow and !args.watch and args.watch_dir == null) return error.IntervalWithoutFollow;
        if (args.apply and !args.upgrade_id_keys) return error.ApplyWithoutUpgradeIdKeys;
        if (args.prometheus_format and args.command != null and args.command.? != .metrics) {
            return error.InvalidFormat;
        }

        args.positional = try positional.toOwnedSlice();
        return args;
    }

    pub fn deinit(self: *Args, allocator: std.mem.Allocator) void {
        allocator.free(self.positional);
    }
};

pub const Error = error{
    InvalidFormat,
    InvalidInterval,
    InvalidTimestamp,
    InvalidVectorDims,
    InvalidVectorMetric,
    InvalidVectorQuantization,
    InvalidVectorM,
    InvalidVectorEfConstruction,
    InvalidChangefeedRetention,
    VectorOptionWithoutEnableVector,
    IntervalWithoutFollow,
    ApplyWithoutUpgradeIdKeys,
    InvalidCacheSize,
    InvalidAutoCheckpoint,
    InvalidPageSize,
    InvalidBatchSize,
    InvalidPort,
    InvalidHost,
    InvalidEncryptionKey,
    InvalidWatchDir,
    InvalidWatchInterval,
    InvalidPrintConfig,
    UnknownOption,
    MissingPath,
    OutOfMemory,
};

test "parse basic command" {
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "version" });
    defer args.deinit(allocator);

    try std.testing.expectEqual(Command.version, args.command.?);
}

test "parse update command" {
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "update" });
    defer args.deinit(allocator);

    try std.testing.expectEqual(Command.update, args.command.?);
    try std.testing.expect(!args.command.?.requiresPath());
}

test "parse command with path" {
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "info", "test.db" });
    defer args.deinit(allocator);

    try std.testing.expectEqual(Command.info, args.command.?);
    try std.testing.expectEqualStrings("test.db", args.path.?);
}

test "parse format option" {
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "count", "test.db", "--format=json" });
    defer args.deinit(allocator);

    try std.testing.expectEqual(OutputFormat.json, args.format);
}

test "parse the index upgrade option for compact" {
    const allocator = std.testing.allocator;
    var plain = try Args.parse(allocator, &.{ "lattice", "compact", "test.db" });
    defer plain.deinit(allocator);
    try std.testing.expect(!plain.upgrade_indexes);

    var args = try Args.parse(allocator, &.{ "lattice", "compact", "test.db", "--upgrade-indexes" });
    defer args.deinit(allocator);
    try std.testing.expectEqual(Command.compact, args.command.?);
    try std.testing.expectEqualStrings("test.db", args.path.?);
    try std.testing.expect(args.upgrade_indexes);
}

test "parse the id key upgrade option for compact, alone and with the index upgrade" {
    const allocator = std.testing.allocator;
    var plain = try Args.parse(allocator, &.{ "lattice", "compact", "test.db" });
    defer plain.deinit(allocator);
    try std.testing.expect(!plain.upgrade_id_keys);

    var both = try Args.parse(allocator, &.{ "lattice", "compact", "test.db", "--upgrade-id-keys", "--upgrade-indexes" });
    defer both.deinit(allocator);
    try std.testing.expect(both.upgrade_id_keys);
    try std.testing.expect(both.upgrade_indexes);
    try std.testing.expect(!both.apply);
}

test "parse --apply, which only goes with the id key upgrade" {
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "compact", "test.db", "--upgrade-id-keys", "--apply" });
    defer args.deinit(allocator);
    try std.testing.expect(args.upgrade_id_keys);
    try std.testing.expect(args.apply);

    try std.testing.expectError(error.ApplyWithoutUpgradeIdKeys, Args.parse(allocator, &.{ "lattice", "compact", "test.db", "--apply" }));
    try std.testing.expectError(error.ApplyWithoutUpgradeIdKeys, Args.parse(allocator, &.{ "lattice", "compact", "test.db", "--upgrade-indexes", "--apply" }));
}

test "parse vector dimensions range" {
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "create", "test.db", "--enable-vector", "--vector-dims=4096" });
    defer args.deinit(allocator);

    try std.testing.expect(args.enable_vector);
    try std.testing.expectEqual(@as(u16, 4096), args.vector_dims);

    try std.testing.expectError(error.InvalidVectorDims, Args.parse(allocator, &.{ "lattice", "create", "test.db", "--vector-dims=0" }));
    try std.testing.expectError(error.InvalidVectorDims, Args.parse(allocator, &.{ "lattice", "create", "test.db", "--vector-dims=4097" }));
}

test "parse vector index options for create" {
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "create", "test.db", "--enable-vector", "--vector-dims=8", "--vector-metric=dot_product", "--vector-m=24", "--vector-ef-construction=64" });
    defer args.deinit(allocator);
    try std.testing.expect(args.vector_dims_set);
    try std.testing.expectEqual(@as(?VectorMetric, .dot_product), args.vector_metric);
    try std.testing.expectEqual(@as(?u16, 24), args.vector_m);
    try std.testing.expectEqual(@as(?u16, 64), args.vector_ef_construction);

    var plain = try Args.parse(allocator, &.{ "lattice", "info", "test.db", "--enable-vector" });
    defer plain.deinit(allocator);
    try std.testing.expect(!plain.vector_dims_set);
    try std.testing.expect(plain.vector_metric == null);

    try std.testing.expectError(error.InvalidVectorMetric, Args.parse(allocator, &.{ "lattice", "create", "t.db", "--vector-metric=manhattan" }));
    try std.testing.expectError(error.InvalidChangefeedRetention, Args.parse(allocator, &.{ "lattice", "create", "t.db", "--changefeed=sometimes" }));
    var feed = try Args.parse(allocator, &.{ "lattice", "changefeed", "t.db", "--changefeed=last:1000", "--trim" });
    defer feed.deinit(allocator);
    try std.testing.expectEqual(@as(?Command, .changefeed), feed.command);
    try std.testing.expectEqual(@as(u64, 1000), feed.changefeed_retention.?.keep_last);
    try std.testing.expect(feed.trim);
    // One spelling: the one the bindings and `lattice info` use.
    try std.testing.expectError(error.InvalidVectorMetric, Args.parse(allocator, &.{ "lattice", "create", "t.db", "--enable-vector", "--vector-metric=dot" }));
    try std.testing.expectError(error.InvalidVectorMetric, Args.parse(allocator, &.{ "lattice", "create", "t.db", "--enable-vector", "--vector-metric=inner_product" }));
    try std.testing.expectError(error.InvalidVectorM, Args.parse(allocator, &.{ "lattice", "create", "t.db", "--vector-m=1" }));
    try std.testing.expectError(error.InvalidVectorM, Args.parse(allocator, &.{ "lattice", "create", "t.db", "--vector-m=33" }));
    try std.testing.expectError(error.InvalidVectorEfConstruction, Args.parse(allocator, &.{ "lattice", "create", "t.db", "--vector-ef-construction=0" }));
}

test "lfmt vector options without --enable-vector are refused, not ignored" {
    const allocator = std.testing.allocator;
    for ([_][]const u8{ "--vector-dims=8", "--vector-metric=cosine", "--vector-m=16", "--vector-ef-construction=64" }) |option| {
        try std.testing.expectError(error.VectorOptionWithoutEnableVector, Args.parse(allocator, &.{ "lattice", "create", "t.db", option }));
        try std.testing.expectError(error.VectorOptionWithoutEnableVector, Args.parse(allocator, &.{ "lattice", "info", "t.db", option }));
        var with = try Args.parse(allocator, &.{ "lattice", "create", "t.db", option, "--enable-vector" });
        with.deinit(allocator);
    }
}

test "lfmt --auto-checkpoint takes a frame count, 0 for none" {
    const allocator = std.testing.allocator;
    var off = try Args.parse(allocator, &.{ "lattice", "exec", "t.db", "--auto-checkpoint=0" });
    defer off.deinit(allocator);
    try std.testing.expectEqual(@as(?u64, 0), off.auto_checkpoint_frames);
    var plain = try Args.parse(allocator, &.{ "lattice", "exec", "t.db" });
    defer plain.deinit(allocator);
    try std.testing.expect(plain.auto_checkpoint_frames == null);
    try std.testing.expectError(error.InvalidAutoCheckpoint, Args.parse(allocator, &.{ "lattice", "exec", "t.db", "--auto-checkpoint=-1" }));
}

test "lfmt --interval without --follow is refused, not ignored" {
    const allocator = std.testing.allocator;
    try std.testing.expectError(error.IntervalWithoutFollow, Args.parse(allocator, &.{ "lattice", "replicate", "t.db", "--to=r", "--interval=5" }));
    var with = try Args.parse(allocator, &.{ "lattice", "replicate", "t.db", "--to=r", "--follow", "--interval=5" });
    defer with.deinit(allocator);
    try std.testing.expectEqual(@as(u32, 5), with.interval_secs);
}

test "parse page size option" {
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "create", "test.db", "--page-size=32768" });
    defer args.deinit(allocator);

    try std.testing.expectEqual(@as(u32, 32768), args.page_size);

    try std.testing.expectError(error.InvalidPageSize, Args.parse(allocator, &.{ "lattice", "create", "test.db", "--page-size=4095" }));
    try std.testing.expectError(error.InvalidPageSize, Args.parse(allocator, &.{ "lattice", "create", "test.db", "--page-size=65536" }));
}

test "parse encryption key option" {
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "create", "vault.ltdb", "--encryption-key=my-secret-key" });
    defer args.deinit(allocator);
    try std.testing.expectEqualStrings("my-secret-key", args.encryption_key.?);

    try std.testing.expectError(
        error.InvalidEncryptionKey,
        Args.parse(allocator, &.{ "lattice", "create", "vault.ltdb", "--encryption-key=" }),
    );
}

test "timestamps read and print as the same moment" {
    const cases = [_][]const u8{
        "2026-08-25T14:30:00Z",
        "1970-01-01T00:00:00Z",
        "2000-02-29T12:00:00Z",
        "2100-03-01T23:59:59Z",
        "1999-12-31T23:59:59Z",
    };

    var buf: [32]u8 = undefined;
    for (cases) |text| {
        const at_ms = parseTimestamp(text) orelse return error.ParseFailed;
        try std.testing.expectEqualStrings(text, formatTimestamp(&buf, at_ms));
    }
}

test "timestamps accept the shapes people actually type" {
    // A bare date means midnight, and the epoch is a value everyone can check.
    try std.testing.expectEqual(@as(?i64, 0), parseTimestamp("1970-01-01"));
    try std.testing.expectEqual(@as(?i64, 0), parseTimestamp("1970-01-01T00:00"));
    try std.testing.expectEqual(@as(?i64, 0), parseTimestamp("1970-01-01T00:00:00"));
    try std.testing.expectEqual(@as(?i64, 0), parseTimestamp("1970-01-01T00:00:00Z"));

    // A space instead of the T, because that is how a shell prompt tends to
    // produce them.
    try std.testing.expectEqual(@as(?i64, 0), parseTimestamp("1970-01-01 00:00:00"));

    // One hour in.
    try std.testing.expectEqual(@as(?i64, 3_600_000), parseTimestamp("1970-01-01T01:00:00Z"));
}

test "a time that is not a time is refused" {
    const bad = [_][]const u8{
        "",
        "not-a-time",
        "2026-13-01",
        "2026-00-01",
        "2026-08-32",
        "2026-08-25T25:00:00",
        "2026-08-25T12:60:00",
        "2026-08-25T12:00:61",
        "2026/08/25",
        "2026-08-25X12:00:00",
        "2026-08-25T12:00:00X",
        "2026-08-25T12",
    };

    for (bad) |text| {
        try std.testing.expectEqual(@as(?i64, null), parseTimestamp(text));
    }
}

test "parse co-hosted studio flags for mcp" {
    const allocator = std.testing.allocator;

    var plain = try Args.parse(allocator, &.{ "lattice", "mcp", "mem.ltdb", "--studio" });
    defer plain.deinit(allocator);
    try std.testing.expectEqual(Command.mcp, plain.command.?);
    try std.testing.expect(plain.studio_enabled);
    try std.testing.expectEqual(@as(?u16, null), plain.studio_port);

    var with_eq = try Args.parse(allocator, &.{ "lattice", "mcp", "mem.ltdb", "--studio-port=0" });
    defer with_eq.deinit(allocator);
    try std.testing.expect(with_eq.studio_enabled);
    try std.testing.expectEqual(@as(?u16, 0), with_eq.studio_port);

    var with_space = try Args.parse(allocator, &.{ "lattice", "mcp", "mem.ltdb", "--studio-port", "8080" });
    defer with_space.deinit(allocator);
    try std.testing.expect(with_space.studio_enabled);
    try std.testing.expectEqual(@as(?u16, 8080), with_space.studio_port);
}

test "parse turnkey mcp --memory, --watch, --watch-interval-ms, and --print-config flags" {
    const allocator = std.testing.allocator;

    var zero_cfg = try Args.parse(allocator, &.{ "lattice", "mcp", "--memory", "--watch", "." });
    defer zero_cfg.deinit(allocator);
    try std.testing.expectEqual(Command.mcp, zero_cfg.command.?);
    try std.testing.expect(!zero_cfg.command.?.requiresPath());
    try std.testing.expect(zero_cfg.command.?.acceptsPath());
    try std.testing.expect(zero_cfg.path == null);
    try std.testing.expect(zero_cfg.memory);
    try std.testing.expect(zero_cfg.watch);
    try std.testing.expectEqualStrings(".", zero_cfg.watch_dir.?);
    try std.testing.expectEqual(@as(u64, 2000), zero_cfg.watch_interval_ms);
    try std.testing.expect(!zero_cfg.watch_interval_ms_set);

    var explicit_path = try Args.parse(allocator, &.{
        "lattice",
        "mcp",
        "custom.ltdb",
        "--memory",
        "--watch",
        "./src",
        "--watch-interval-ms",
        "750",
        "--print-config",
        "claude",
    });
    defer explicit_path.deinit(allocator);
    try std.testing.expectEqualStrings("custom.ltdb", explicit_path.path.?);
    try std.testing.expect(explicit_path.memory);
    try std.testing.expect(explicit_path.watch);
    try std.testing.expectEqualStrings("./src", explicit_path.watch_dir.?);
    try std.testing.expectEqual(@as(u64, 750), explicit_path.watch_interval_ms);
    try std.testing.expect(explicit_path.watch_interval_ms_set);
    try std.testing.expectEqualStrings("claude", explicit_path.print_config.?);

    var eq_forms = try Args.parse(allocator, &.{
        "lattice",
        "mcp",
        "--watch=/repo",
        "--watch-interval-ms=1500",
        "--print-config=codex",
    });
    defer eq_forms.deinit(allocator);
    try std.testing.expect(eq_forms.path == null);
    try std.testing.expectEqualStrings("/repo", eq_forms.watch_dir.?);
    try std.testing.expectEqual(@as(u64, 1500), eq_forms.watch_interval_ms);
    try std.testing.expectEqualStrings("codex", eq_forms.print_config.?);

    try std.testing.expectError(error.InvalidWatchInterval, Args.parse(allocator, &.{ "lattice", "mcp", "--watch-interval-ms=0" }));
    try std.testing.expectError(error.InvalidPrintConfig, Args.parse(allocator, &.{ "lattice", "mcp", "--print-config=" }));
}

test "parse snapshot command forwards subcommand flags verbatim" {
    const allocator = std.testing.allocator;
    var snap = try Args.parse(allocator, &.{
        "lattice",
        "snapshot",
        "diff",
        "vault.ltdb",
        "--base",
        "v1.lsm",
        "-o",
        "patch.lsd",
        "--json",
    });
    defer snap.deinit(allocator);
    try std.testing.expectEqual(Command.snapshot, snap.command.?);
    try std.testing.expect(!snap.command.?.requiresPath());
    try std.testing.expectEqual(@as(usize, 7), snap.positional.len);
    try std.testing.expectEqualStrings("diff", snap.positional[0]);
    try std.testing.expectEqualStrings("--json", snap.positional[6]);
}
