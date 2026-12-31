//! Lattice CLI - Command-line interface for Lattice database.
//!
//! Provides interactive and batch operations for database management.

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");
const args_mod = @import("args.zig");
const output = @import("output.zig");
const repl_mod = @import("repl.zig");
pub const import_export = @import("import_export.zig");
const rdf = import_export.rdf;
pub const mcp_mod = @import("mcp.zig");
pub const studio_mod = @import("studio.zig");
pub const agent_docs = @import("agent_docs.zig");
pub const snapshot_cmd = @import("snapshot_cmd.zig");

// A file's tests reach the test binary only once something analyzes the file,
// and much of the CLI is generic code no test instantiates, so the files are
// named here.
test {
    _ = args_mod;
    _ = @import("key.zig");
    _ = output;
    _ = repl_mod;
    _ = import_export;
    _ = mcp_mod;
    _ = studio_mod;
    _ = agent_docs;
    _ = snapshot_cmd;
    _ = @import("history.zig");
    _ = @import("rdf/rdf.zig");
}

const Args = args_mod.Args;
const Command = args_mod.Command;
const OutputFormat = args_mod.OutputFormat;
const Repl = repl_mod.Repl;

// Database types
const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;
const DatabaseConfig = lattice.storage.database.DatabaseConfig;
const OpenOptions = lattice.storage.database.OpenOptions;
const QueryResult = lattice.storage.database.QueryResult;
const PageHeader = lattice.storage.page.PageHeader;
const FileHeader = lattice.storage.page.FileHeader;
const PageManager = lattice.storage.page_manager.PageManager;
const PageManagerError = lattice.storage.page_manager.PageManagerError;
const PosixVfs = lattice.storage.vfs.PosixVfs;
const OverlayVfs = lattice.storage.overlay_vfs.OverlayVfs;
const EncryptedVfs = lattice.storage.encrypted_vfs.EncryptedVfs;
const journal_mod = lattice.storage.journal;

pub const VERSION = lattice.VERSION;
const INSTALL_SCRIPT_URL = "https://raw.githubusercontent.com/jeffhajewski/latticedb/main/dist/install.sh";
const UPDATE_SHELL_COMMAND = "set -o pipefail; curl -fsSL " ++ INSTALL_SCRIPT_URL ++ " | LATTICE_INSTALL_MODE=update bash";

const CliError = error{
    CommandFailed,
};

const CheckError = error{
    FileNotFound,
    PermissionDenied,
    InvalidDatabase,
    ChecksumMismatch,
    IoError,
    OutOfMemory,
    DatabaseLocked,
    VersionTooNew,
};

const CheckStats = struct {
    pages_checked: u32,
    /// The header's `min_reader_version` and the reasons it records.
    min_reader_version: u16 = 0,
    min_reader_reasons: u16 = 0,
    /// Pages never written (all zeros), counted in pages_checked.
    blank_pages: u32 = 0,
    /// A flush a crash cut short was finished from the journal, in memory.
    journal_applied: bool = false,
    wal_present: bool,
    blobs_checked: u64 = 0,
    blob_chunks_checked: u64 = 0,
};

/// The names of the `FileHeader.ReaderReason` bits in `reasons`, joined by
/// `separator`, each in quotes when `quoted`.
fn writeReaderReasons(writer: anytype, reasons: u16, separator: []const u8, quoted: bool) !void {
    var first = true;
    for (FileHeader.ReaderReason.all) |reason| {
        if (reasons & reason.bit == 0) continue;
        if (!first) try writer.writeAll(separator);
        first = false;
        if (quoted) try writer.writeAll("\"");
        try writer.writeAll(reason.name);
        if (quoted) try writer.writeAll("\"");
    }
}

/// The table line for the reader version: which older releases are refused,
/// and why, when any are.
fn writeReaderVersionLine(writer: anytype, label: []const u8, version: u16, reasons: u16) !void {
    try writer.print("{s}v{d}", .{ label, version });
    if (version > lattice.core.types.MIN_READER_VERSION) {
        try writer.print(", so {s} cannot open it (", .{refusedReleases(version)});
        if (reasons == 0) {
            try writer.writeAll("reason not recorded");
        } else {
            try writeReaderReasons(writer, reasons, ", ", false);
        }
        try writer.writeAll(")");
    }
    try writer.writeAll("\n");
}

/// The releases a file with `min_reader_version` `version` (above 3) shuts
/// out. Format 4 began with 0.17.0, format 5 after 0.18.
fn refusedReleases(version: u16) []const u8 {
    if (version >= lattice.core.types.BLOBS_READER_VERSION) return "0.23 and earlier";
    return if (version >= lattice.core.types.ORDERED_ID_KEYS_READER_VERSION) "0.18 and earlier" else "0.16.0";
}

/// What `lattice info` says about the file's id keys.
fn idKeysDescription(order: lattice.core.id_key.IdKeyOrder) []const u8 {
    return switch (order) {
        .big => "big-endian (format 5: scans return ascending ids)",
        .little => "little-endian (created before format 5)",
    };
}

fn failCommand(stderr: anytype, comptime fmt: []const u8, args: anytype) CliError {
    output.printError(stderr, fmt, args);
    return error.CommandFailed;
}

pub fn runWithInit(init: std.process.Init) !u8 {
    const allocator = init.gpa;
    const argv = try collectProcessArgs(allocator, init.minimal.args);
    defer freeProcessArgs(allocator, argv);
    return runArgv(init.io, allocator, argv);
}

pub fn runArgv(io: std.Io, allocator: std.mem.Allocator, argv: []const []const u8) !u8 {
    // Streaming, not positional: output redirected with >> must append, and
    // output to a file opened at an offset must not start back at zero.
    var stdout_buffer: [4096]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writerStreaming(io, &stdout_buffer);
    const stdout = &stdout_writer.interface;
    defer stdout.flush() catch {};

    var stderr_buffer: [4096]u8 = undefined;
    var stderr_writer = std.Io.File.stderr().writerStreaming(io, &stderr_buffer);
    const stderr = &stderr_writer.interface;
    defer stderr.flush() catch {};

    var parsed_args = Args.parse(allocator, argv) catch |err| {
        switch (err) {
            error.UnknownOption => output.printError(stderr, "Unknown option. Use 'lattice help' for available options.", .{}),
            error.InvalidFormat => output.printError(stderr, "Invalid format. Use: table, json, or csv", .{}),
            error.InvalidVectorDims => output.printError(stderr, "Invalid vector dimensions. Must be in the range 1..4096.", .{}),
            error.InvalidVectorMetric => output.printError(stderr, "Invalid vector metric. Use: cosine, euclidean or dot_product", .{}),
            error.InvalidVectorQuantization => output.printError(stderr, "Invalid vector quantization. Use: sq8, sq4, bq1 (dims >= 1024) or f32", .{}),
            error.InvalidVectorM => output.printError(stderr, "Invalid --vector-m. Must be in the range 2..32.", .{}),
            error.InvalidVectorEfConstruction => output.printError(stderr, "Invalid --vector-ef-construction. Must be in the range 1..4096.", .{}),
            error.InvalidChangefeedRetention => output.printError(stderr, "Invalid --changefeed. Use: all, off, last:<events> or age:<duration> (such as age:7d, age:12h, age:30m).", .{}),
            error.VectorOptionWithoutEnableVector => output.printError(stderr, "--vector-dims, --vector-metric, --vector-m and --vector-ef-construction need --enable-vector.", .{}),
            error.IntervalWithoutFollow => output.printError(stderr, "--interval needs --follow.", .{}),
            error.ApplyWithoutUpgradeIdKeys => output.printError(stderr, "--apply goes with 'compact --upgrade-id-keys'.", .{}),
            error.InvalidCacheSize => output.printError(stderr, "Invalid cache size. Must be a positive integer.", .{}),
            error.InvalidAutoCheckpoint => output.printError(stderr, "Invalid --auto-checkpoint. Must be a whole number of log frames, 0 for none.", .{}),
            error.InvalidPageSize => output.printError(stderr, "Invalid page size. Must be in the range 4096..65535 bytes.", .{}),
            error.InvalidBatchSize => output.printError(stderr, "Invalid batch size. Must be a positive integer.", .{}),
            error.InvalidPort => output.printError(stderr, "Invalid --port. Must be in the range 0..65535.", .{}),
            error.InvalidHost => output.printError(stderr, "Invalid --host. Must be a non-empty bind address.", .{}),
            error.InvalidEncryptionKey => output.printError(stderr, "Invalid --encryption-key. Must be a non-empty secret or passphrase.", .{}),
            error.InvalidInterval => output.printError(stderr, "Invalid interval. Must be a whole number of seconds, at least 1.", .{}),
            error.InvalidWatchDir => output.printError(stderr, "Invalid --watch directory. Must be a non-empty path.", .{}),
            error.InvalidWatchInterval => output.printError(stderr, "Invalid --watch-interval-ms. Must be a positive integer in milliseconds.", .{}),
            error.InvalidPrintConfig => output.printError(stderr, "Invalid --print-config. Expected editor name: claude, cursor, codex, or zed.", .{}),
            error.InvalidTimestamp => output.printError(stderr, "Invalid time. Use a UTC time such as 2026-08-25T14:30:00Z or a date such as 2026-08-25.", .{}),
            error.InvalidRdfOption => output.printError(stderr, "Invalid RDF option. See 'lattice import --help' for the values each --rdf-* option takes; --base takes an absolute IRI.", .{}),
            else => output.printError(stderr, "Failed to parse arguments", .{}),
        }
        stderr.flush() catch {};
        return 1;
    };
    defer parsed_args.deinit(allocator);

    // Handle help flag
    if (parsed_args.help_requested) {
        if (parsed_args.command) |cmd| {
            printCommandHelp(stdout, cmd);
        } else {
            printUsage(stdout);
        }
        return 0;
    }

    // No command provided
    if (parsed_args.command == null) {
        printUsage(stdout);
        return 0;
    }

    const command = parsed_args.command.?;

    // Check for required path
    if (command.requiresPath() and parsed_args.path == null) {
        output.printError(stderr, "Missing database path", .{});
        try stderr.print("Usage: lattice {s} <path>\n", .{@tagName(command)});
        stderr.flush() catch {};
        return 1;
    }

    // Dispatch to command handler
    runCommand(io, allocator, stdout, stderr, command, &parsed_args) catch |err| {
        if (err != error.CommandFailed) {
            output.printError(stderr, "Command failed: {s}", .{@errorName(err)});
        }
        stderr.flush() catch {};
        return 1;
    };

    return 0;
}

fn collectProcessArgs(allocator: std.mem.Allocator, process_args: std.process.Args) ![]const []const u8 {
    var iter = try std.process.Args.Iterator.initAllocator(process_args, allocator);
    defer iter.deinit();

    var argv: std.ArrayList([]const u8) = .empty;
    errdefer {
        for (argv.items) |arg| {
            allocator.free(@constCast(arg));
        }
        argv.deinit(allocator);
    }

    while (iter.next()) |arg| {
        const owned = try allocator.dupe(u8, arg);
        errdefer allocator.free(owned);
        try argv.append(allocator, owned);
    }

    return argv.toOwnedSlice(allocator);
}

fn freeProcessArgs(allocator: std.mem.Allocator, argv: []const []const u8) void {
    for (argv) |arg| {
        allocator.free(@constCast(arg));
    }
    allocator.free(argv);
}

fn runCommand(
    io: std.Io,
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    command: Command,
    parsed_args: *const Args,
) !void {
    switch (command) {
        .update => try cmdUpdate(io, stderr),
        .version => printVersion(stdout),
        .help => printUsage(stdout),
        .create => try cmdCreate(allocator, stdout, stderr, parsed_args),
        .info => try cmdInfo(allocator, stdout, stderr, parsed_args),
        .compact => try cmdCompact(allocator, stdout, stderr, parsed_args),
        .checkpoint => try cmdCheckpoint(allocator, stdout, stderr, parsed_args),
        .changefeed => try cmdChangefeed(allocator, stdout, stderr, parsed_args),
        .backup => try cmdBackup(allocator, stdout, stderr, parsed_args),
        .snapshot => {
            const rc = try snapshot_cmd.run(allocator, parsed_args.positional, stdout, stderr);
            if (rc != 0) return error.CommandFailed;
        },
        .replicate => try cmdReplicate(allocator, stdout, stderr, parsed_args),
        .restore => try cmdRestore(allocator, stdout, stderr, parsed_args),
        .count => try cmdCount(allocator, stdout, stderr, parsed_args),
        .query => try cmdQuery(allocator, stdout, stderr, parsed_args),
        .exec => try cmdExec(allocator, stdout, stderr, parsed_args),
        .labels => try cmdLabels(allocator, stdout, stderr, parsed_args),
        .types => try cmdTypes(allocator, stdout, stderr, parsed_args),
        .schema => try cmdSchema(allocator, stdout, stderr, parsed_args),
        .metrics => try cmdMetrics(allocator, stdout, stderr, parsed_args),
        .check => try cmdCheck(allocator, stdout, stderr, parsed_args),
        .blobs => try cmdBlobs(allocator, stdout, stderr, parsed_args),
        .import => try cmdImport(allocator, stdout, stderr, parsed_args),
        .@"export" => try cmdExport(allocator, stdout, stderr, parsed_args),
        .dump => try cmdDump(allocator, stdout, stderr, parsed_args),
        .index => try cmdIndex(io, allocator, stdout, stderr, parsed_args),
        .mcp => try cmdMcp(io, allocator, stdout, stderr, parsed_args),
        .studio => try cmdStudio(io, allocator, stdout, stderr, parsed_args),
        .docs => try cmdDocs(allocator, stdout, stderr, parsed_args),
        .models => try cmdModels(allocator, stdout, stderr, parsed_args),
        .embed => try cmdEmbed(allocator, stdout, stderr, parsed_args),
        .rerank => try cmdRerank(allocator, stdout, stderr, parsed_args),
    }
}

// ============================================
// Command Implementations (stubs for now)
// ============================================

fn cmdUpdate(io: std.Io, stderr: anytype) !void {
    try runUpdateShellCommand(io, stderr, UPDATE_SHELL_COMMAND);
}

fn runUpdateShellCommand(io: std.Io, stderr: anytype, shell_command: []const u8) !void {
    var child = std.process.spawn(io, .{
        .argv = &[_][]const u8{ "bash", "-c", shell_command },
    }) catch |err| {
        return failCommand(stderr, "Failed to start updater: {s}", .{@errorName(err)});
    };
    defer child.kill(io);

    const term = child.wait(io) catch |err| {
        return failCommand(stderr, "Failed to wait for updater: {s}", .{@errorName(err)});
    };

    switch (term) {
        .exited => |code| {
            if (code == 0) {
                return;
            }
            return failCommand(stderr, "Updater exited with status {d}", .{code});
        },
        .signal => |sig| return failCommand(stderr, "Updater terminated by signal {d}", .{@intFromEnum(sig)}),
        .stopped => |sig| return failCommand(stderr, "Updater stopped by signal {d}", .{@intFromEnum(sig)}),
        .unknown => |code| return failCommand(stderr, "Updater ended with unknown status {d}", .{code}),
    }
}

test "update runner uses supplied io for process spawning" {
    if (!std.process.can_spawn) return error.SkipZigTest;
    // The updater is a bash pipeline, which a Windows machine has only if
    // something else installed it. Updating there needs a path of its own.
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;

    var stderr_buf: [256]u8 = undefined;
    var stderr_stream = @import("compat").fixedBufferStream(&stderr_buf);
    try runUpdateShellCommand(std.testing.io, stderr_stream.writer(), "exit 0");
}

fn cmdCreate(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;

    // Check if file already exists
    if (@import("compat").fs.cwd().access(path, .{})) |_| {
        return failCommand(stderr, "Database already exists: {s}", .{path});
    } else |_| {
        // File doesn't exist, which is what we want for create
    }

    // Configure the database
    const config = DatabaseConfig{
        .enable_vector = parsed_args.enable_vector,
        .vector_dimensions = parsed_args.vector_dims,
        .vector_metric = parsed_args.vector_metric,
        .vector_quantization = parsed_args.vector_quantization,
        .vector_m = parsed_args.vector_m,
        .vector_ef_construction = parsed_args.vector_ef_construction,
        .enable_fts = parsed_args.enable_fts,
        // --cache-size wins over LATTICE_BUFFER_POOL_MB, which wins over 64 MB.
        .buffer_pool_size = if (parsed_args.cache_size_mb) |mb|
            @as(usize, mb) * 1024 * 1024
        else if (DatabaseConfig.environmentBufferPoolSize() != null)
            0
        else
            64 * 1024 * 1024,
        .changefeed_retention = parsed_args.changefeed_retention,
    };

    // Create the database
    const db = Database.open(allocator, path, .{
        .create = true,
        .page_size = parsed_args.page_size,
        .config = config,
        .encryption_key = parsed_args.encryption_key,
    }) catch |err| {
        return failCommand(stderr, "Failed to create database: {s}", .{@errorName(err)});
    };
    db.close();

    output.printSuccess(stdout, "Created database: {s}", .{path});

    if (parsed_args.enable_vector) {
        const metric_name = if (parsed_args.vector_metric) |metric| metric.name() else "cosine";
        const quant_name = if (parsed_args.vector_quantization) |quant| quant.name() else "sq8";
        try stdout.print("  Vector index enabled (dimensions: {d}, metric: {s}, quantization: {s})\n", .{ parsed_args.vector_dims, metric_name, quant_name });
    }
    if (parsed_args.enable_fts) {
        try stdout.writeAll("  Full-text search enabled\n");
    }
}

fn cmdInfo(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;

    // Open database
    const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
    defer db.close();

    const node_count = db.nodeCount();
    const edge_count = db.edgeCount();

    // Get file size without opening/closing a duplicate descriptor on `path`
    // (closing any fd to an inode on POSIX releases process `fcntl` locks).
    const stat = @import("compat").fs.cwd().statFile(path) catch {
        return failCommand(stderr, "Cannot read file info", .{});
    };
    const size_kb = stat.size / 1024;
    // A database with a vector index opens with it, so its configuration is
    // the file's.
    const vector_config = db.vectorConfig();

    const feed = db.changefeedStatus() catch |err| {
        return failCommand(stderr, "Failed to read the changefeed: {s}", .{@errorName(err)});
    };
    var policy_buf: [48]u8 = undefined;
    const policy = feed.retention.format(&policy_buf);
    const indexes = db.propertyIndexes(allocator) catch |err| {
        return failCommand(stderr, "Failed to list the property indexes: {s}", .{@errorName(err)});
    };
    defer lattice.storage.database.Database.freePropertyIndexes(allocator, indexes);
    const file_header = db.page_manager.getHeader();
    const reader_version = file_header.min_reader_version;
    const reader_reasons = file_header.readerReasons();
    // The file's own format, as the header records it: info opens read-only
    // and so does not upgrade it. Id keys are fixed when a file is created.
    const file_format = file_header.format_version;
    const id_keys = file_header.idKeyOrder();

    switch (parsed_args.format) {
        .table => {
            try stdout.print("Database: {s}\n", .{path});
            try stdout.writeAll("─────────────────────────────\n");
            try stdout.print("Size:         {d} KB\n", .{size_kb});
            try stdout.print("Nodes:        {d}\n", .{node_count});
            try stdout.print("Edges:        {d}\n", .{edge_count});
            try stdout.print("Format:       v{d}\n", .{file_format});
            try stdout.print("Id keys:      {s}\n", .{idKeysDescription(id_keys)});
            if (id_keys == .little) {
                try stdout.writeAll("              'lattice compact --upgrade-id-keys' converts them (one-way: only format-5 readers open the result)\n");
            }
            try writeReaderVersionLine(stdout, "Min reader:   ", reader_version, reader_reasons);
            try stdout.print("Vector:       {s}\n", .{if (db.hasPersistedVectorIndex()) "enabled" else "disabled"});
            if (vector_config) |config| {
                try stdout.print("  Dimensions: {d}\n", .{config.dimensions});
                try stdout.print("  Metric:     {s}\n", .{config.metric.name()});
                try stdout.print("  Quantization: {s}\n", .{config.quantization.name()});
                try stdout.print("  M:          {d}\n", .{config.m});
                try stdout.print("  ef_construction: {d}\n", .{config.ef_construction});
            }
            try stdout.print("FTS:          {s}\n", .{if (db.hasPersistedFtsIndex()) "enabled" else "disabled"});
            if (feed.retention == .off) {
                try stdout.writeAll("Changefeed:   off, ");
            } else {
                try stdout.print("Changefeed:   keep {s}, ", .{policy});
            }
            if (feed.oldest_sequence) |oldest| {
                try stdout.print("events {d}..{d}\n", .{ oldest, feed.last_sequence });
            } else {
                try stdout.print("no events held (last sequence {d})\n", .{feed.last_sequence});
            }
            for (indexes) |index| {
                const open_mark, const close_mark = if (index.kind == .node) .{ ":", "" } else .{ "[:", "]" };
                try stdout.print("Index:        {s}{s}{s}({s})  {s}\n", .{ open_mark, index.scope, close_mark, index.property, index.encoding.name() });
            }
        },
        .json => {
            try stdout.print("{{\"path\":{f},\"size_kb\":{d},\"nodes\":{d},\"edges\":{d},\"format_version\":{d},\"id_keys\":\"{s}\",\"vector_enabled\":{},", .{
                std.json.fmt(path, .{}),
                size_kb,
                node_count,
                edge_count,
                file_format,
                id_keys.name(),
                db.hasPersistedVectorIndex(),
            });
            try stdout.print("\"min_reader_version\":{d},\"min_reader_reasons\":[", .{reader_version});
            try writeReaderReasons(stdout, reader_reasons, ",", true);
            try stdout.writeAll("],");
            if (vector_config) |config| {
                try stdout.print("\"vector_dimensions\":{d},\"vector_metric\":\"{s}\",\"vector_m\":{d},\"vector_ef_construction\":{d},\"vector_quantization\":\"{s}\",", .{
                    config.dimensions,
                    config.metric.name(),
                    config.m,
                    config.ef_construction,
                    config.quantization.name(),
                });
            }
            try stdout.print("\"fts_enabled\":{},\"changefeed_retention\":\"{s}\",\"changefeed_oldest_sequence\":{d},\"changefeed_last_sequence\":{d},\"property_indexes\":[", .{
                db.hasPersistedFtsIndex(),
                policy,
                feed.oldest_sequence orelse 0,
                feed.last_sequence,
            });
            for (indexes, 0..) |index, i| {
                if (i > 0) try stdout.writeAll(",");
                try stdout.print("{{\"entity\":\"{s}\",\"scope\":{f},\"property\":{f},\"encoding\":\"{s}\"}}", .{
                    if (index.kind == .node) "node" else "relationship",
                    std.json.fmt(index.scope, .{}),
                    std.json.fmt(index.property, .{}),
                    index.encoding.name(),
                });
            }
            try stdout.writeAll("]}\n");
        },
        .csv => {
            try stdout.writeAll("property,value\n");
            try stdout.print("path,{s}\n", .{path});
            try stdout.print("size_kb,{d}\n", .{size_kb});
            try stdout.print("nodes,{d}\n", .{node_count});
            try stdout.print("edges,{d}\n", .{edge_count});
            try stdout.print("format_version,{d}\n", .{file_format});
            try stdout.print("id_keys,{s}\n", .{id_keys.name()});
            try stdout.print("min_reader_version,{d}\nmin_reader_reasons,", .{reader_version});
            try writeReaderReasons(stdout, reader_reasons, ";", false);
            try stdout.writeAll("\n");
            try stdout.print("vector_enabled,{}\n", .{db.hasPersistedVectorIndex()});
            if (vector_config) |config| {
                try stdout.print("vector_dimensions,{d}\n", .{config.dimensions});
                try stdout.print("vector_metric,{s}\n", .{config.metric.name()});
                try stdout.print("vector_m,{d}\n", .{config.m});
                try stdout.print("vector_ef_construction,{d}\n", .{config.ef_construction});
                try stdout.print("vector_quantization,{s}\n", .{config.quantization.name()});
            }
            try stdout.print("fts_enabled,{}\n", .{db.hasPersistedFtsIndex()});
            try stdout.print("changefeed_retention,{s}\n", .{policy});
            try stdout.print("changefeed_oldest_sequence,{d}\n", .{feed.oldest_sequence orelse 0});
            try stdout.print("changefeed_last_sequence,{d}\n", .{feed.last_sequence});
            for (indexes) |index| {
                const open_mark, const close_mark = if (index.kind == .node) .{ ":", "" } else .{ "[:", "]" };
                try stdout.print("property_index,{s}{s}{s}({s}) {s}\n", .{ open_mark, index.scope, close_mark, index.property, index.encoding.name() });
            }
        },
    }
}

fn cmdCount(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {

    // Open database
    const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
    defer db.close();

    const node_count = db.nodeCount();
    const edge_count = db.edgeCount();

    // Get label and edge type counts
    const labels = db.getAllLabels() catch &[_]Database.LabelInfo{};
    defer if (labels.len > 0) db.freeLabelInfos(@constCast(labels));

    const edge_types = db.getAllEdgeTypes() catch &[_]Database.EdgeTypeInfo{};
    defer if (edge_types.len > 0) db.freeEdgeTypeInfos(@constCast(edge_types));

    const label_count: u64 = labels.len;
    const edge_type_count: u64 = edge_types.len;

    switch (parsed_args.format) {
        .table => {
            try stdout.writeAll("┌───────────┬────────────┐\n");
            try stdout.writeAll("│ Type      │ Count      │\n");
            try stdout.writeAll("├───────────┼────────────┤\n");
            try stdout.print("│ Nodes     │ {d: >10} │\n", .{node_count});
            try stdout.print("│ Edges     │ {d: >10} │\n", .{edge_count});
            try stdout.print("│ Labels    │ {d: >10} │\n", .{label_count});
            try stdout.print("│ EdgeTypes │ {d: >10} │\n", .{edge_type_count});
            try stdout.writeAll("└───────────┴────────────┘\n");
        },
        .json => {
            try stdout.print("{{\"nodes\":{d},\"edges\":{d},\"labels\":{d},\"edge_types\":{d}}}\n", .{
                node_count,
                edge_count,
                label_count,
                edge_type_count,
            });
        },
        .csv => {
            try stdout.writeAll("type,count\n");
            try stdout.print("nodes,{d}\n", .{node_count});
            try stdout.print("edges,{d}\n", .{edge_count});
            try stdout.print("labels,{d}\n", .{label_count});
            try stdout.print("edge_types,{d}\n", .{edge_type_count});
        },
    }
}

fn cmdQuery(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {

    // A database this version may read but not write still opens, for
    // reading, with a word about why writes will be refused.
    const path = parsed_args.path.?;
    const requested_mode: OpenMode = if (parsed_args.read_only) .read_only else .read_write;
    const db = Database.open(allocator, path, openOptions(parsed_args, requested_mode)) catch |err| blk: {
        if (requested_mode == .read_write and err == DatabaseError.NeedsNewerWriter) {
            const reader = try openDatabase(allocator, stderr, parsed_args, .read_only);
            output.printInfo(stderr, "{s} was written by a newer LatticeDB that does not let this version write to it; opened read-only.", .{path});
            break :blk reader;
        }
        return failOpen(stderr, path, err, parsed_args.enable_vector);
    };
    defer db.close();
    applyAutoCheckpoint(db, parsed_args);

    // Start REPL
    var repl = Repl.init(allocator, db, parsed_args.format);
    try repl.run(stdout, stderr);
}

fn cmdExec(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {

    // Get query string from --query or --file
    var query_string: []const u8 = undefined;
    var query_owned = false;

    if (parsed_args.query_string) |qs| {
        query_string = qs;
    } else if (parsed_args.file) |file_path| {
        // Read query from file
        const file = @import("compat").fs.cwd().openFile(file_path, .{}) catch |err| {
            return failCommand(stderr, "Cannot open query file: {s}", .{@errorName(err)});
        };
        defer file.close();

        query_string = file.readToEndAlloc(allocator, 1024 * 1024) catch |err| {
            return failCommand(stderr, "Cannot read query file: {s}", .{@errorName(err)});
        };
        query_owned = true;
    } else {
        return failCommand(stderr, "No query provided. Use --query=\"...\" or --file=<path>", .{});
    }
    defer if (query_owned) allocator.free(query_string);

    // A statement that only reads (or explicit --read-only) opens the database
    // read-only: it takes the shared snapshot lock, changes nothing on disk,
    // and runs concurrently alongside an active writer process.
    // An in-memory database exists only once opened for writing.
    const reads_only = (parsed_args.read_only or !statementWrites(allocator, query_string)) and
        !lattice.storage.database.isMemoryPath(parsed_args.path.?);
    const mode: OpenMode = if (reads_only) .read_only else .read_write;
    const db = try openDatabase(allocator, stderr, parsed_args, mode);
    defer db.close();

    var detailed = db.queryDetailed(query_string) catch |err| {
        const err_msg = switch (err) {
            error.OutOfMemory => "Out of memory",
            error.ParseError => "Parse error: invalid Cypher syntax",
            error.SemanticError => "Semantic error: invalid query structure",
            error.PlanError => "Plan error: could not create execution plan",
            error.ExecutionError => "Execution error: query failed",
        };
        return failCommand(stderr, "{s}", .{err_msg});
    };

    if (detailed == .failure) {
        output.printQueryFailure(stderr, query_string, detailed.failure);
        detailed.failure.deinit();
        return error.CommandFailed;
    }

    // Display result using REPL's display logic
    var repl = Repl.init(allocator, db, parsed_args.format);
    defer repl.deinit();
    repl.show_timing = false; // No timing for exec command
    defer detailed.success.deinit();
    repl.displayResult(&detailed.success, stdout, 0) catch |err| {
        return failCommand(stderr, "Failed to display results: {s}", .{@errorName(err)});
    };
}

/// Whether a statement can change the database, as the engine decides it
/// for choosing a transaction. One that does not parse counts as reading:
/// running it reports the parse error either way.
fn statementWrites(allocator: std.mem.Allocator, statement: []const u8) bool {
    var parser = lattice.query.parser.Parser.init(allocator, statement);
    defer parser.deinit();
    const parsed = parser.parse().query orelse return false;
    return parsed.writesData();
}

fn cmdLabels(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {

    // Open database
    const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
    defer db.close();

    // Get all labels
    const labels = db.getAllLabels() catch |err| {
        return failCommand(stderr, "Failed to get labels: {s}", .{@errorName(err)});
    };
    defer db.freeLabelInfos(labels);

    switch (parsed_args.format) {
        .table => {
            if (labels.len == 0) {
                try stdout.writeAll("No labels found\n");
                return;
            }

            // Calculate max label width for formatting
            var max_width: usize = 5; // "Label"
            for (labels) |info| {
                if (info.name.len > max_width) max_width = info.name.len;
            }

            // Print table header
            try stdout.writeAll("┌─");
            for (0..max_width) |_| try stdout.writeAll("─");
            try stdout.writeAll("─┬────────────┐\n");

            try stdout.writeAll("│ ");
            try stdout.print("{s}", .{"Label"});
            for (0..max_width - 5) |_| try stdout.writeAll(" ");
            try stdout.writeAll(" │ Count      │\n");

            try stdout.writeAll("├─");
            for (0..max_width) |_| try stdout.writeAll("─");
            try stdout.writeAll("─┼────────────┤\n");

            // Print rows
            for (labels) |info| {
                try stdout.writeAll("│ ");
                try stdout.print("{s}", .{info.name});
                for (0..max_width - info.name.len) |_| try stdout.writeAll(" ");
                try stdout.print(" │ {d: >10} │\n", .{info.count});
            }

            try stdout.writeAll("└─");
            for (0..max_width) |_| try stdout.writeAll("─");
            try stdout.writeAll("─┴────────────┘\n");

            try stdout.print("{d} label(s)\n", .{labels.len});
        },
        .json => {
            try stdout.writeAll("{\"labels\":[");
            for (labels, 0..) |info, i| {
                if (i > 0) try stdout.writeAll(",");
                try stdout.print("{{\"name\":\"{s}\",\"count\":{d}}}", .{ info.name, info.count });
            }
            try stdout.writeAll("]}\n");
        },
        .csv => {
            try stdout.writeAll("label,count\n");
            for (labels) |info| {
                try stdout.print("{s},{d}\n", .{ info.name, info.count });
            }
        },
    }
}

fn cmdTypes(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {

    // Open database
    const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
    defer db.close();

    // Get all edge types
    const types = db.getAllEdgeTypes() catch |err| {
        return failCommand(stderr, "Failed to get edge types: {s}", .{@errorName(err)});
    };
    defer db.freeEdgeTypeInfos(types);

    switch (parsed_args.format) {
        .table => {
            if (types.len == 0) {
                try stdout.writeAll("No edge types found\n");
                return;
            }

            // Calculate max type width for formatting
            var max_width: usize = 4; // "Type"
            for (types) |info| {
                if (info.name.len > max_width) max_width = info.name.len;
            }

            // Print table header
            try stdout.writeAll("┌─");
            for (0..max_width) |_| try stdout.writeAll("─");
            try stdout.writeAll("─┬────────────┐\n");

            try stdout.writeAll("│ ");
            try stdout.print("{s}", .{"Type"});
            for (0..max_width - 4) |_| try stdout.writeAll(" ");
            try stdout.writeAll(" │ Count      │\n");

            try stdout.writeAll("├─");
            for (0..max_width) |_| try stdout.writeAll("─");
            try stdout.writeAll("─┼────────────┤\n");

            // Print rows
            for (types) |info| {
                try stdout.writeAll("│ ");
                try stdout.print("{s}", .{info.name});
                for (0..max_width - info.name.len) |_| try stdout.writeAll(" ");
                try stdout.print(" │ {d: >10} │\n", .{info.count});
            }

            try stdout.writeAll("└─");
            for (0..max_width) |_| try stdout.writeAll("─");
            try stdout.writeAll("─┴────────────┘\n");

            try stdout.print("{d} edge type(s)\n", .{types.len});
        },
        .json => {
            try stdout.writeAll("{\"types\":[");
            for (types, 0..) |info, i| {
                if (i > 0) try stdout.writeAll(",");
                try stdout.print("{{\"name\":\"{s}\",\"count\":{d}}}", .{ info.name, info.count });
            }
            try stdout.writeAll("]}\n");
        },
        .csv => {
            try stdout.writeAll("type,count\n");
            for (types) |info| {
                try stdout.print("{s},{d}\n", .{ info.name, info.count });
            }
        },
    }
}

fn cmdSchema(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {

    // Open database
    const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
    defer db.close();

    // Get all labels
    const labels = db.getAllLabels() catch |err| {
        return failCommand(stderr, "Failed to get labels: {s}", .{@errorName(err)});
    };
    defer db.freeLabelInfos(labels);

    // Get all edge types
    const edge_types = db.getAllEdgeTypes() catch |err| {
        return failCommand(stderr, "Failed to get edge types: {s}", .{@errorName(err)});
    };
    defer db.freeEdgeTypeInfos(edge_types);

    switch (parsed_args.format) {
        .table => {
            try stdout.writeAll("Schema\n");
            try stdout.writeAll("══════\n\n");

            // Print node labels
            if (labels.len == 0) {
                try stdout.writeAll("No node labels defined\n\n");
            } else {
                try stdout.writeAll("Node Labels:\n");
                for (labels) |info| {
                    try stdout.print("  (:{s}) - {d} node(s)\n", .{ info.name, info.count });
                }
                try stdout.writeAll("\n");
            }

            // Print edge types
            if (edge_types.len == 0) {
                try stdout.writeAll("No edge types defined\n");
            } else {
                try stdout.writeAll("Edge Types:\n");
                for (edge_types) |info| {
                    try stdout.print("  [:{s}] - {d} edge(s)\n", .{ info.name, info.count });
                }
            }

            try stdout.writeAll("\n");
            try stdout.print("Total: {d} label(s), {d} edge type(s)\n", .{ labels.len, edge_types.len });
        },
        .json => {
            try stdout.writeAll("{\"schema\":{\"labels\":[");
            for (labels, 0..) |info, i| {
                if (i > 0) try stdout.writeAll(",");
                try stdout.print("{{\"name\":\"{s}\",\"count\":{d}}}", .{ info.name, info.count });
            }
            try stdout.writeAll("],\"edge_types\":[");
            for (edge_types, 0..) |info, i| {
                if (i > 0) try stdout.writeAll(",");
                try stdout.print("{{\"name\":\"{s}\",\"count\":{d}}}", .{ info.name, info.count });
            }
            try stdout.writeAll("]}}\n");
        },
        .csv => {
            try stdout.writeAll("type,name,count\n");
            for (labels) |info| {
                try stdout.print("label,{s},{d}\n", .{ info.name, info.count });
            }
            for (edge_types) |info| {
                try stdout.print("edge_type,{s},{d}\n", .{ info.name, info.count });
            }
        },
    }
}

fn cmdCompact(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;

    // First, before anything else opens the file: the upgraded copy takes
    // the original's place, and the rest of compact runs on it.
    const key_upgrade: ?IdKeyUpgradeStats = if (parsed_args.upgrade_id_keys) upgrade: {
        if (!parsed_args.apply) try confirmIdKeyUpgrade(allocator, stderr, parsed_args);
        break :upgrade try upgradeIdKeys(allocator, stderr, parsed_args);
    } else null;

    const db = try openDatabase(allocator, stderr, parsed_args, .read_write);
    defer db.close();

    // Rebuilt first, so that the pages the old entries free can go too.
    const upgraded: ?usize = if (parsed_args.upgrade_indexes)
        db.upgradePropertyIndexes() catch |err| {
            return failCommand(stderr, "Failed to rebuild the property indexes: {s}", .{@errorName(err)});
        }
    else
        null;

    const stats = db.compact() catch |err| {
        return failCommand(stderr, "Failed to compact database: {s}", .{@errorName(err)});
    };

    switch (parsed_args.format) {
        .table => {
            if (key_upgrade) |k| {
                if (k.already_ordered) {
                    try stdout.writeAll("Id keys are already big-endian (format 5); nothing to upgrade.\n");
                } else {
                    output.printSuccess(stdout, "Upgraded the id keys of {s} to big-endian (format 5)", .{path});
                    try stdout.writeAll("  This is one-way: 0.18 and earlier can no longer open this file.\n");
                    for (IdKeyUpgrade.IdTree.all) |tree| {
                        const t = k.tree(tree);
                        if (!t.present) continue;
                        try stdout.print("  {s}: {d} entries, {d} pages before, {d} after\n", .{ tree.name(), t.entries, t.pages_before, t.pages_after });
                    }
                    try stdout.print("  Entries checked: {d}\n", .{k.entries_verified});
                    try stdout.print("  Pages checked unchanged: {d}\n", .{k.pages_compared});
                    try stdout.print("  Size before:     {d} bytes\n", .{k.bytes_before});
                    try stdout.print("  Size upgraded:   {d} bytes\n", .{k.bytes_after});
                    try stdout.print("  {d} pages freed for reuse; the file shrinks only if they are at its end.\n", .{k.pages_freed});
                    try stdout.writeAll("  The file has a new id: replicate it to a new directory, not an old one.\n");
                }
            }
            output.printSuccess(stdout, "Compacted database: {s}", .{path});
            if (upgraded) |n| try stdout.print("  Indexes rebuilt: {d}\n", .{n});
            try stdout.print("  Pages before:    {d}\n", .{stats.pages_before});
            try stdout.print("  Pages after:     {d}\n", .{stats.pages_after});
            try stdout.print("  Pages removed:   {d}\n", .{stats.pages_removed});
            try stdout.print("  Bytes reclaimed: {d}\n", .{stats.bytes_reclaimed});
        },
        .json => {
            try stdout.print(
                "{{\"path\":{f},\"pages_before\":{d},\"pages_after\":{d},\"pages_removed\":{d},\"bytes_reclaimed\":{d}",
                .{ std.json.fmt(path, .{}), stats.pages_before, stats.pages_after, stats.pages_removed, stats.bytes_reclaimed },
            );
            if (upgraded) |n| try stdout.print(",\"indexes_rebuilt\":{d}", .{n});
            if (key_upgrade) |k| {
                try stdout.print(
                    ",\"id_keys_upgraded\":{},\"id_keys\":\"big-endian\",\"id_key_entries_checked\":{d},\"id_key_pages_freed\":{d},\"upgrade_bytes_before\":{d},\"upgrade_bytes_after\":{d}",
                    .{ !k.already_ordered, k.entries_verified, k.pages_freed, k.bytes_before, k.bytes_after },
                );
            }
            try stdout.writeAll("}\n");
        },
        .csv => {
            try stdout.writeAll("path,pages_before,pages_after,pages_removed,bytes_reclaimed");
            if (upgraded != null) try stdout.writeAll(",indexes_rebuilt");
            if (key_upgrade != null) try stdout.writeAll(",id_keys_upgraded,id_keys,id_key_entries_checked,id_key_pages_freed,upgrade_bytes_before,upgrade_bytes_after");
            try stdout.print(
                "\n{s},{d},{d},{d},{d}",
                .{ path, stats.pages_before, stats.pages_after, stats.pages_removed, stats.bytes_reclaimed },
            );
            if (upgraded) |n| try stdout.print(",{d}", .{n});
            if (key_upgrade) |k| {
                try stdout.print(",{},big-endian,{d},{d},{d},{d}", .{ !k.already_ordered, k.entries_verified, k.pages_freed, k.bytes_before, k.bytes_after });
            }
            try stdout.writeAll("\n");
        },
    }
}

const IdKeyUpgrade = lattice.storage.id_key_upgrade;
const IdKeyUpgradeStats = IdKeyUpgrade.UpgradeStats;

/// Where `compact --upgrade-id-keys` writes the upgraded copy: beside the
/// database, so the rename that replaces it stays on one filesystem.
fn upgradeCopyPath(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    return std.fmt.allocPrint(allocator, "{s}.upgrade-id-keys", .{path});
}

/// `compact --upgrade-id-keys` without `--apply`: say what the upgrade costs
/// and stop, with the database untouched. The upgrade cannot be undone and
/// ends replication to the directories the database has, so it takes a
/// second, explicit word. A file that is already format 5 has nothing to
/// agree to, and returns for the rest of compact to run.
fn confirmIdKeyUpgrade(allocator: std.mem.Allocator, stderr: anytype, parsed_args: *const Args) !void {
    const path = parsed_args.path.?;
    const megabytes = megabytes: {
        // Read-only: finding out what the file is must not change it.
        const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
        defer db.close();
        if (db.id_key_order == .big) return;
        const bytes = @as(u64, db.page_manager.pageCount()) * db.page_manager.getPageSize();
        break :megabytes (bytes + 999_999) / 1_000_000;
    };

    try stderr.print(
        \\{s} has not been changed. Upgrading it to format 5 needs --apply.
        \\
        \\Before you go ahead:
        \\  - It cannot be undone. LatticeDB 0.18 and earlier cannot open the
        \\    upgraded file.
        \\  - Replication starts over. The upgraded file gets a new id, so a
        \\    directory 'lattice replicate' already writes to will refuse it.
        \\    Replicate to a new, empty directory afterwards. The old directory
        \\    still restores the database as it was before the upgrade.
        \\  - It needs room on disk for a second copy of the database (about
        \\    {d} MB), and no other program may have the database open.
        \\
        \\Are you sure? To continue, run the command again with --apply:
        \\  lattice compact {s} --upgrade-id-keys --apply
        \\
    , .{ path, megabytes, path });
    return error.CommandFailed;
}

/// Upgrade the database's id keys to big-endian and put the upgraded file in
/// its place (`Database.upgradeIdKeysTo`, then
/// `id_key_upgrade.replaceWithUpgraded`). The original is left as it was
/// unless every check passed and the rename happened.
fn upgradeIdKeys(allocator: std.mem.Allocator, stderr: anytype, parsed_args: *const Args) !IdKeyUpgradeStats {
    const path = parsed_args.path.?;
    const copy_path = try upgradeCopyPath(allocator, path);
    defer allocator.free(copy_path);

    // Taking the database's lock first means a second run against the same
    // database fails here, before it can touch the first run's copy.
    const db = try openDatabase(allocator, stderr, parsed_args, .read_write);
    var open = true;
    defer if (open) db.close();

    // A copy an earlier run left behind was never put in place: whether it
    // is whole is not known, so it is started again. Only the run holding
    // the database's lock gets here.
    IdKeyUpgrade.removeCopy(allocator, copy_path);

    var diagnostic = IdKeyUpgrade.Diagnostic{};
    const stats = db.upgradeIdKeysTo(copy_path, &diagnostic) catch |err| {
        return failCommand(
            stderr,
            "Failed to upgrade the id keys of {s}; the database is as it was. {s}: {s}",
            .{ path, @errorName(err), diagnostic.message() },
        );
    };
    if (stats.already_ordered) return stats;

    // Everything into the file, so that the log is empty once it closes:
    // the original has to be complete on its own while it is replaced.
    _ = db.checkpoint(.truncate) catch |err| {
        IdKeyUpgrade.removeCopy(allocator, copy_path);
        return failCommand(stderr, "Failed to upgrade the id keys of {s}; the database is as it was. Checkpoint: {s}", .{ path, @errorName(err) });
    };
    // Closed, but its file stays locked until the copy has replaced it, so
    // no other process can open the database in between (on Windows, until
    // just before the rename).
    const held = db.closeKeepingLock() catch |err| {
        IdKeyUpgrade.removeCopy(allocator, copy_path);
        return failCommand(stderr, "Failed to upgrade the id keys of {s}; the database is as it was. Close: {s}", .{ path, @errorName(err) });
    };
    open = false;

    IdKeyUpgrade.replaceWithUpgraded(allocator, path, copy_path, held, null) catch |err| {
        IdKeyUpgrade.removeCopy(allocator, copy_path);
        const why: []const u8 = switch (err) {
            error.LogNotEmpty => "its log still held work after it closed",
            else => @errorName(err),
        };
        return failCommand(stderr, "Did not replace {s} with its upgraded copy: {s}. The database is as it was.", .{ path, why });
    };
    return stats;
}

fn cmdBackup(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;
    const dest = parsed_args.file orelse {
        return failCommand(stderr, "No destination provided. Use --file=<path>", .{});
    };

    // A backup only reads. A read-only handle has already recovered whatever
    // the log held, in memory, so the copy has every committed transaction.
    const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
    defer db.close();

    const stats = db.backup(dest) catch |err| {
        return failCommand(stderr, "Failed to back up database: {s}", .{@errorName(err)});
    };

    switch (parsed_args.format) {
        .table => {
            output.printSuccess(stdout, "Backed up {s} to {s}", .{ path, dest });
            try stdout.print("  Bytes copied:    {d}\n", .{stats.bytes_copied});
            try stdout.print("  Pages:           {d}\n", .{stats.pages_copied});
            try stdout.print("  Pages flushed:   {d}\n", .{stats.pages_flushed});
            try stdout.print("  Duration:        {d} ms\n", .{stats.duration_ns / std.time.ns_per_ms});
        },
        .json => try stdout.print(
            "{{\"path\":{f},\"destination\":{f},\"bytes_copied\":{d},\"pages\":{d},\"pages_flushed\":{d},\"duration_ns\":{d}}}\n",
            .{ std.json.fmt(path, .{}), std.json.fmt(dest, .{}), stats.bytes_copied, stats.pages_copied, stats.pages_flushed, stats.duration_ns },
        ),
        .csv => {
            try stdout.writeAll("path,destination,bytes_copied,pages,pages_flushed,duration_ns\n");
            try stdout.print(
                "{s},{s},{d},{d},{d},{d}\n",
                .{ path, dest, stats.bytes_copied, stats.pages_copied, stats.pages_flushed, stats.duration_ns },
            );
        },
    }
}

/// Print what one replication pass did, in whichever format was asked for.
fn reportReplicationPass(
    stdout: anytype,
    format: args_mod.OutputFormat,
    path: []const u8,
    dest: []const u8,
    stats: lattice.storage.replicate.ReplicateStats,
) !void {
    switch (format) {
        .table => {
            if (stats.started_generation) {
                output.printSuccess(
                    stdout,
                    "Started generation {d} for {s} in {s}",
                    .{ stats.generation, path, dest },
                );
                try stdout.print("  Snapshot bytes:  {d}\n", .{stats.snapshot_bytes});
            } else if (stats.frames_shipped == 0) {
                output.printSuccess(
                    stdout,
                    "Nothing new to ship for {s}",
                    .{path},
                );
            } else {
                output.printSuccess(
                    stdout,
                    "Shipped {s} to {s}",
                    .{ path, dest },
                );
            }
            try stdout.print("  Generation:      {d}\n", .{stats.generation});
            try stdout.print("  Frames shipped:  {d}\n", .{stats.frames_shipped});
            try stdout.print("  Bytes shipped:   {d}\n", .{stats.bytes_shipped});
            try stdout.print("  Duration:        {d} ms\n", .{stats.duration_ns / std.time.ns_per_ms});
        },
        .json => try stdout.print(
            "{{\"path\":{f},\"destination\":{f},\"generation\":{d},\"started_generation\":{}," ++
                "\"frames_shipped\":{d},\"bytes_shipped\":{d},\"snapshot_bytes\":{d},\"duration_ns\":{d}}}\n",
            .{
                std.json.fmt(path, .{}), std.json.fmt(dest, .{}),
                stats.generation,        stats.started_generation,
                stats.frames_shipped,    stats.bytes_shipped,
                stats.snapshot_bytes,    stats.duration_ns,
            },
        ),
        .csv => try stdout.print(
            "{s},{s},{d},{},{d},{d},{d},{d}\n",
            .{
                path,                 dest,
                stats.generation,     stats.started_generation,
                stats.frames_shipped, stats.bytes_shipped,
                stats.snapshot_bytes, stats.duration_ns,
            },
        ),
    }
}

fn cmdReplicate(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;
    const dest = parsed_args.to orelse {
        return failCommand(stderr, "No destination provided. Use --to=<directory>", .{});
    };

    // The CSV header belongs above the rows rather than repeated per pass.
    if (parsed_args.format == .csv) {
        try stdout.writeAll(
            "path,destination,generation,started_generation,frames_shipped,bytes_shipped,snapshot_bytes,duration_ns\n",
        );
    }

    const interval_ns = @as(u64, parsed_args.interval_secs) * std.time.ns_per_s;

    // Each pass opens the database and closes it again. Holding it open
    // between passes would hold the file lock for as long as --follow runs,
    // and then no other process could write anything for it to ship.
    var first_pass = true;
    while (true) : (first_pass = false) {
        _ = try replicationPass(allocator, stdout, stderr, parsed_args, path, dest, !first_pass);
        // A follower is read through a pipe or a log file, one pass at a time.
        stdout.flush() catch {};
        stderr.flush() catch {};

        if (!parsed_args.follow) break;
        @import("compat").sleep(interval_ns);
    }
}

const PassOutcome = enum { shipped, skipped_busy };

/// One replication pass on a handle of its own.
///
/// `tolerate_busy` is for the passes of --follow after the first: a database
/// another process has open at that moment is skipped until the next
/// interval, where the first pass, like a single run, reports it and stops.
fn replicationPass(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
    path: []const u8,
    dest: []const u8,
    tolerate_busy: bool,
) !PassOutcome {
    const db = Database.open(allocator, path, openOptions(parsed_args, .read_write)) catch |err| {
        if (tolerate_busy and err == DatabaseError.DatabaseLocked) {
            output.printError(stderr, "{s} is open in another process; skipping this pass", .{path});
            return .skipped_busy;
        }
        return failOpen(stderr, path, err, parsed_args.enable_vector);
    };
    defer db.close();

    const stats = db.replicateTo(dest) catch |err| switch (err) {
        error.UuidMismatch => return failCommand(
            stderr,
            "{s} already holds backups of a different database. A database upgraded with 'compact --upgrade-id-keys' counts as a different one: replicate it to a new directory (the old one still restores it as it was before the upgrade)",
            .{dest},
        ),
        error.NoWal => return failCommand(
            stderr,
            "Database has no write-ahead log, so there is nothing to follow",
            .{},
        ),
        error.UnsupportedManifest => return failCommand(
            stderr,
            "{s} holds a manifest this version does not understand",
            .{dest},
        ),
        else => return failCommand(stderr, "Failed to replicate: {s}", .{@errorName(err)}),
    };

    try reportReplicationPass(stdout, parsed_args.format, path, dest, stats);
    return .shipped;
}

const OpenMode = enum { read_only, read_write };

/// The options every command that opens an existing database passes.
///
/// A database with a vector index records its configuration and opens with
/// it, so the vector options are not needed to open one. They still serve two
/// purposes: creating an index in a database that has none, and opening a
/// database written by 0.16.0 whose vector pages cannot be read for their
/// dimensions. Without --vector-dims the dimensions are the file's.
fn openOptions(parsed_args: *const Args, mode: OpenMode) OpenOptions {
    return .{
        .read_only = mode == .read_only,
        .lock = !parsed_args.no_lock,
        .encryption_key = parsed_args.encryption_key,
        .config = .{
            .enable_vector = parsed_args.enable_vector,
            .vector_dimensions = if (parsed_args.vector_dims_set) parsed_args.vector_dims else 0,
            .changefeed_retention = parsed_args.changefeed_retention,
        },
    };
}

/// Open the database named on the command line, or explain why it would not.
fn openDatabase(
    allocator: std.mem.Allocator,
    stderr: anytype,
    parsed_args: *const Args,
    mode: OpenMode,
) !*Database {
    const path = parsed_args.path.?;
    const db = Database.open(allocator, path, openOptions(parsed_args, mode)) catch |err| {
        return failOpen(stderr, path, err, parsed_args.enable_vector);
    };
    applyAutoCheckpoint(db, parsed_args);
    return db;
}

/// How commits checkpoint: --auto-checkpoint, else
/// LATTICE_AUTO_CHECKPOINT_FRAMES, else the engine's default. Off (0) stops
/// the checkpoints commits run; the database is still folded into its file
/// when the command closes it.
fn applyAutoCheckpoint(db: *Database, parsed_args: *const Args) void {
    const AutoCheckpointConfig = lattice.storage.checkpoint.AutoCheckpointConfig;
    if (parsed_args.auto_checkpoint_frames) |frames| {
        db.setAutoCheckpoint(if (frames == 0) null else .{ .max_wal_frames = frames });
    } else if (AutoCheckpointConfig.fromEnvironment()) |setting| {
        db.setAutoCheckpoint(setting.get());
    }
}

/// What a file in a format this build cannot read gets, from every command.
const newer_format_message = "{s} was written by a newer LatticeDB, in a format this version cannot read. Use that newer version.";

/// Report a database that would not open.
///
/// The engine's error names say what happened and not what to do about it, so
/// the ones with a likely remedy get wording that names it.
fn failOpen(stderr: anytype, path: []const u8, err: anyerror, vectors_enabled: bool) anyerror {
    if (err == DatabaseError.DatabaseLocked) {
        return failCommand(
            stderr,
            "{s} is open in another process. Close it first, or pass --no-lock if you are certain nothing is writing to it.",
            .{path},
        );
    }
    if (err == DatabaseError.NotFound or err == error.FileNotFound) {
        return failCommand(stderr, "Database not found: {s}. Create it first with 'lattice create'.", .{path});
    }
    if (err == DatabaseError.VersionTooNew) {
        return failCommand(stderr, newer_format_message, .{path});
    }
    if (err == DatabaseError.NeedsNewerWriter) {
        return failCommand(
            stderr,
            "{s} was written by a newer LatticeDB that does not let this version write to it. " ++
                "info, count, labels, types, schema, export, dump, backup, query and exec (for statements that only read) " ++
                "still read it; use that newer version for anything else.",
            .{path},
        );
    }
    if (err == DatabaseError.VectorConfigMismatch) {
        return failCommand(
            stderr,
            "Failed to open database {s}: its vector index has a different number of dimensions than --vector-dims " ++
                "gives. A database with a vector index opens with it as it was created; leave out --vector-dims.",
            .{path},
        );
    }
    if (err == DatabaseError.InvalidArgument and vectors_enabled) {
        return failCommand(
            stderr,
            "Failed to open database {s}: it has no vector index to open. To create one, give its dimensions " ++
                "with --vector-dims=<n>.",
            .{path},
        );
    }
    // A database written by 0.16.0 records no vector configuration. Its
    // dimensions are read from its vector pages, and only when that fails
    // does replaying vector changes in its log need them spelled out.
    if (err == DatabaseError.IoError and !vectors_enabled) {
        return failCommand(
            stderr,
            "Failed to open database {s}: IoError. If it was written by LatticeDB 0.16.0 and stores vectors, its " ++
                "write-ahead log may hold vector changes that need the vector index. Retry with --enable-vector " ++
                "--vector-dims=<n>, where <n> is the number of dimensions the database was created with.",
            .{path},
        );
    }
    if (err == DatabaseError.IoError and vectors_enabled) {
        return failCommand(
            stderr,
            "Failed to open database {s}: IoError. With --enable-vector, check that --vector-dims matches the " ++
                "number of dimensions the database was created with.",
            .{path},
        );
    }
    return failCommand(stderr, "Failed to open database {s}: {s}", .{ path, @errorName(err) });
}

fn cmdRestore(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const source = parsed_args.path.?;
    const output_path = parsed_args.output orelse {
        return failCommand(stderr, "No output path provided. Use --output=<path>", .{});
    };

    const stats = lattice.storage.restore.restore(allocator, source, output_path, .{
        .at_ms = parsed_args.at_ms,
        .overwrite = parsed_args.force,
    }) catch |err| switch (err) {
        error.NoBackup => return failCommand(
            stderr,
            "{s} does not hold a backup, so there is nothing to restore",
            .{source},
        ),
        error.OutputExists => return failCommand(
            stderr,
            "{s} already exists. Pass --force to overwrite it",
            .{output_path},
        ),
        error.NothingAtThatTime => return failCommand(
            stderr,
            "No backup had been taken yet at that moment",
            .{},
        ),
        error.MissingData => return failCommand(
            stderr,
            "A snapshot or segment the backup names is missing or unreadable",
            .{},
        ),
        error.UnsupportedManifest => return failCommand(
            stderr,
            "{s} holds a backup this version does not understand",
            .{source},
        ),
        else => return failCommand(stderr, "Failed to restore: {s}", .{@errorName(err)}),
    };

    switch (parsed_args.format) {
        .table => {
            output.printSuccess(stdout, "Restored {s} to {s}", .{ source, output_path });
            try stdout.print("  Generation:      {d}\n", .{stats.generation});
            try stdout.print("  Segments:        {d}\n", .{stats.segments_applied});
            try stdout.print("  Frames replayed: {d}\n", .{stats.frames_applied});
            try stdout.print("  Bytes written:   {d}\n", .{stats.bytes_written});
            var when: [32]u8 = undefined;
            try stdout.print(
                "  Restored to:     {s}\n",
                .{args_mod.formatTimestamp(&when, stats.restored_to_ms)},
            );
            try stdout.print("  Duration:        {d} ms\n", .{stats.duration_ns / std.time.ns_per_ms});
        },
        .json => try stdout.print(
            "{{\"source\":{f},\"output\":{f},\"generation\":{d},\"segments_applied\":{d}," ++
                "\"frames_applied\":{d},\"bytes_written\":{d},\"restored_to_ms\":{d},\"duration_ns\":{d}}}\n",
            .{
                std.json.fmt(source, .{}),
                std.json.fmt(output_path, .{}),
                stats.generation,
                stats.segments_applied,
                stats.frames_applied,
                stats.bytes_written,
                stats.restored_to_ms,
                stats.duration_ns,
            },
        ),
        .csv => {
            try stdout.writeAll(
                "source,output,generation,segments_applied,frames_applied,bytes_written,restored_to_ms,duration_ns\n",
            );
            try stdout.print(
                "{s},{s},{d},{d},{d},{d},{d},{d}\n",
                .{
                    source,
                    output_path,
                    stats.generation,
                    stats.segments_applied,
                    stats.frames_applied,
                    stats.bytes_written,
                    stats.restored_to_ms,
                    stats.duration_ns,
                },
            );
        },
    }
}

/// Show the changefeed's policy and what it holds, and with --trim apply
/// the policy now. --changefeed=<policy> sets the policy first.
fn cmdChangefeed(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;
    const writes = parsed_args.trim or parsed_args.changefeed_retention != null;
    const db = try openDatabase(allocator, stderr, parsed_args, if (writes) .read_write else .read_only);
    defer db.close();

    var removed: u64 = 0;
    if (parsed_args.trim) {
        removed = db.trimChangefeed() catch |err| {
            return failCommand(stderr, "Failed to trim the changefeed: {s}", .{@errorName(err)});
        };
    }
    const feed = db.changefeedStatus() catch |err| {
        return failCommand(stderr, "Failed to read the changefeed: {s}", .{@errorName(err)});
    };
    const held = db.changefeedSize() catch |err| {
        return failCommand(stderr, "Failed to read the changefeed: {s}", .{@errorName(err)});
    };
    var policy_buf: [48]u8 = undefined;
    const policy = feed.retention.format(&policy_buf);

    switch (parsed_args.format) {
        .table => {
            try stdout.print("Changefeed of {s}\n", .{path});
            try stdout.print("  Retention:      {s}\n", .{policy});
            try stdout.print("  Events held:    {d}", .{held.events});
            if (held.legacy_events > 0) try stdout.print(" ({d} in the 0.16 format)", .{held.legacy_events});
            try stdout.writeAll("\n");
            try stdout.print("  Bytes:          {d}\n", .{held.bytes});
            if (feed.oldest_sequence) |oldest| {
                try stdout.print("  Sequences:      {d}..{d}\n", .{ oldest, feed.last_sequence });
            } else {
                try stdout.print("  Last sequence:  {d}\n", .{feed.last_sequence});
            }
            if (parsed_args.trim) try stdout.print("  Trimmed:        {d} events\n", .{removed});
        },
        .json => try stdout.print(
            "{{\"path\":{f},\"retention\":{f},\"events\":{d},\"legacy_events\":{d},\"bytes\":{d},\"oldest_sequence\":{d},\"last_sequence\":{d},\"trimmed\":{d}}}\n",
            .{ std.json.fmt(path, .{}), std.json.fmt(policy, .{}), held.events, held.legacy_events, held.bytes, feed.oldest_sequence orelse 0, feed.last_sequence, removed },
        ),
        .csv => {
            try stdout.writeAll("property,value\n");
            try stdout.print("retention,{s}\n", .{policy});
            try stdout.print("events,{d}\n", .{held.events});
            try stdout.print("legacy_events,{d}\n", .{held.legacy_events});
            try stdout.print("bytes,{d}\n", .{held.bytes});
            try stdout.print("oldest_sequence,{d}\n", .{feed.oldest_sequence orelse 0});
            try stdout.print("last_sequence,{d}\n", .{feed.last_sequence});
            try stdout.print("trimmed,{d}\n", .{removed});
        },
    }
}

fn cmdCheckpoint(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;
    const db = try openDatabase(allocator, stderr, parsed_args, .read_write);
    defer db.close();

    const maybe_stats = db.checkpoint(.truncate) catch |err| {
        return failCommand(stderr, "Failed to checkpoint database: {s}", .{@errorName(err)});
    };

    const stats = maybe_stats orelse {
        return failCommand(stderr, "Database has no write-ahead log to checkpoint", .{});
    };

    switch (parsed_args.format) {
        .table => {
            output.printSuccess(stdout, "Checkpointed database: {s}", .{path});
            try stdout.print("  Pages flushed:   {d}\n", .{stats.pages_flushed});
            try stdout.print("  Checkpoint LSN:  {d}\n", .{stats.checkpoint_lsn});
            try stdout.print("  WAL truncated:   {s}\n", .{if (stats.wal_truncated) "yes" else "no"});
            try stdout.print("  Duration:        {d} ms\n", .{stats.duration_ns / std.time.ns_per_ms});
        },
        .json => try stdout.print(
            "{{\"path\":{f},\"pages_flushed\":{d},\"checkpoint_lsn\":{d},\"wal_truncated\":{},\"duration_ns\":{d}}}\n",
            .{ std.json.fmt(path, .{}), stats.pages_flushed, stats.checkpoint_lsn, stats.wal_truncated, stats.duration_ns },
        ),
        .csv => {
            try stdout.writeAll("path,pages_flushed,checkpoint_lsn,wal_truncated,duration_ns\n");
            try stdout.print(
                "{s},{d},{d},{},{d}\n",
                .{ path, stats.pages_flushed, stats.checkpoint_lsn, stats.wal_truncated, stats.duration_ns },
            );
        },
    }
}

fn cmdMetrics(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;
    const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
    defer db.close();

    if (parsed_args.prometheus_format) {
        const prom = db.formatMetricsPrometheus(allocator) catch |err| {
            return failCommand(stderr, "Failed to export Prometheus metrics: {s}", .{@errorName(err)});
        };
        defer allocator.free(prom);
        try stdout.writeAll(prom);
        return;
    }

    switch (parsed_args.format) {
        .json => {
            const json_bytes = db.formatMetricsJson(allocator) catch |err| {
                return failCommand(stderr, "Failed to export JSON metrics: {s}", .{@errorName(err)});
            };
            defer allocator.free(json_bytes);
            try stdout.writeAll(json_bytes);
            try stdout.writeAll("\n");
        },
        .table => {
            const bp = db.buffer_pool.metricsSnapshot();
            const qcache = db.queryCacheStats();
            const page_size: u64 = db.page_manager.getPageSize();
            const pages_total: u64 = db.page_manager.pageCount();
            const file_bytes: u64 = db.page_manager.file.size() catch (pages_total * page_size);
            const cf = db.changefeedStatus() catch Database.ChangefeedStatus{
                .retention = db.changefeed_retention,
                .oldest_sequence = null,
                .last_sequence = 0,
            };
            const lags = db.collectConsumerLag(allocator) catch |err| {
                return failCommand(stderr, "Failed to collect stream consumer lag: {s}", .{@errorName(err)});
            };
            defer Database.freeConsumerLag(allocator, lags);

            try stdout.print("LatticeDB Metrics: {s}\n", .{path});
            try stdout.writeAll("────────────────────────────────────────────\n");
            try stdout.print("Graph:          {d} nodes, {d} edges\n", .{ db.nodeCount(), db.edgeCount() });
            try stdout.print("Storage:        {d} pages ({d} KB), page_size={d} B\n", .{
                pages_total,
                file_bytes / 1024,
                page_size,
            });
            try stdout.print("Disk I/O:       reads={d}, writes={d}, syncs={d}\n", .{
                db.page_manager.disk_reads.load(.monotonic),
                db.page_manager.disk_writes.load(.monotonic),
                db.page_manager.disk_syncs.load(.monotonic),
            });
            try stdout.print("Buffer Pool:    {d}/{d} frames resident, hit_ratio={d:.2}% (hits={d}, misses={d}, evictions={d})\n", .{
                bp.resident_frames,
                bp.capacity_frames,
                bp.hit_ratio * 100.0,
                bp.hits_total,
                bp.misses_total,
                bp.evictions_total,
            });
            try stdout.print("Query Cache:    {d} entries (hits={d}, misses={d})\n", .{
                qcache.entries,
                qcache.hits,
                qcache.misses,
            });
            try stdout.print("Changefeed:     last_sequence={d}, oldest_sequence={d}\n", .{
                cf.last_sequence,
                cf.oldest_sequence orelse 0,
            });
            if (lags.len == 0) {
                try stdout.writeAll("Consumers:      none registered\n");
            } else {
                try stdout.writeAll("Consumers:\n");
                for (lags) |lag_entry| {
                    try stdout.print("  {s} / {s}: offset={d}, head={d}, lag={d}\n", .{
                        lag_entry.stream,
                        lag_entry.consumer,
                        lag_entry.offset,
                        lag_entry.last_sequence,
                        lag_entry.lag,
                    });
                }
            }
        },
        .csv => {
            const bp = db.buffer_pool.metricsSnapshot();
            const lags = db.collectConsumerLag(allocator) catch |err| {
                return failCommand(stderr, "Failed to collect stream consumer lag: {s}", .{@errorName(err)});
            };
            defer Database.freeConsumerLag(allocator, lags);
            try stdout.writeAll("metric,value\n");
            try stdout.print("graph_nodes,{d}\n", .{db.nodeCount()});
            try stdout.print("graph_edges,{d}\n", .{db.edgeCount()});
            try stdout.print("storage_pages_total,{d}\n", .{db.page_manager.pageCount()});
            try stdout.print("storage_disk_reads_total,{d}\n", .{db.page_manager.disk_reads.load(.monotonic)});
            try stdout.print("storage_disk_writes_total,{d}\n", .{db.page_manager.disk_writes.load(.monotonic)});
            try stdout.print("buffer_pool_resident_frames,{d}\n", .{bp.resident_frames});
            try stdout.print("buffer_pool_hits_total,{d}\n", .{bp.hits_total});
            try stdout.print("buffer_pool_misses_total,{d}\n", .{bp.misses_total});
            try stdout.print("buffer_pool_hit_ratio,{d:.6}\n", .{bp.hit_ratio});
            for (lags) |lag_entry| {
                try stdout.print("stream_consumer_lag:{s}:{s},{d}\n", .{
                    lag_entry.stream,
                    lag_entry.consumer,
                    lag_entry.lag,
                });
            }
        },
    }
}

fn cmdCheck(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;
    const stats = checkDatabaseFileWithKey(allocator, path, !parsed_args.no_lock, parsed_args.encryption_key) catch |err| switch (err) {
        error.FileNotFound => return failCommand(stderr, "Database file not found: {s}", .{path}),
        error.PermissionDenied => return failCommand(stderr, "Permission denied while checking: {s}", .{path}),
        error.InvalidDatabase => return failCommand(stderr, "Invalid database file: {s}", .{path}),
        error.VersionTooNew => return failCommand(stderr, newer_format_message, .{path}),
        error.ChecksumMismatch => return failCommand(stderr, "Checksum mismatch detected in database file: {s}", .{path}),
        error.DatabaseLocked => return failCommand(
            stderr,
            "{s} is open in another process. Checking it while it is being written would report damage that is not there. Close it first, or pass --no-lock.",
            .{path},
        ),
        error.OutOfMemory => return err,
        else => return failCommand(stderr, "Failed to check database file: {s}", .{@errorName(err)}),
    };

    switch (parsed_args.format) {
        .table => {
            output.printSuccess(stdout, "Database file checks passed", .{});
            try stdout.print("  Pages checked: {d}\n", .{stats.pages_checked});
            if (stats.blobs_checked > 0 or stats.blob_chunks_checked > 0) {
                try stdout.print("  Blobs checked: {d} ({d} chunks)\n", .{ stats.blobs_checked, stats.blob_chunks_checked });
            }
            try writeReaderVersionLine(stdout, "  Min reader:    ", stats.min_reader_version, stats.min_reader_reasons);
            if (stats.blank_pages > 0) {
                try stdout.print("  Blank pages:   {d} (never written; a crash can leave these unused)\n", .{stats.blank_pages});
            }
            if (stats.journal_applied) {
                try stdout.writeAll("  Note: an interrupted flush was finished from the journal in memory; the file is unchanged until a read-write open finishes it\n");
            }
            if (stats.wal_present) {
                try stdout.writeAll("  Note: sibling WAL file exists but was not validated\n");
            }
        },
        .json => {
            try stdout.print("{{\"path\":{f},\"pages_checked\":{d},\"blank_pages\":{d},\"blobs_checked\":{d},\"blob_chunks_checked\":{d},\"journal_applied\":{},\"wal_present\":{},\"wal_validated\":false,\"min_reader_version\":{d},\"min_reader_reasons\":[", .{
                std.json.fmt(path, .{}),
                stats.pages_checked,
                stats.blank_pages,
                stats.blobs_checked,
                stats.blob_chunks_checked,
                stats.journal_applied,
                stats.wal_present,
                stats.min_reader_version,
            });
            try writeReaderReasons(stdout, stats.min_reader_reasons, ",", true);
            try stdout.writeAll("]}\n");
        },
        .csv => {
            try stdout.writeAll("property,value\n");
            try stdout.print("path,{s}\n", .{path});
            try stdout.print("pages_checked,{d}\n", .{stats.pages_checked});
            try stdout.print("blank_pages,{d}\n", .{stats.blank_pages});
            try stdout.print("blobs_checked,{d}\n", .{stats.blobs_checked});
            try stdout.print("blob_chunks_checked,{d}\n", .{stats.blob_chunks_checked});
            try stdout.print("journal_applied,{}\n", .{stats.journal_applied});
            try stdout.print("wal_present,{}\n", .{stats.wal_present});
            try stdout.writeAll("wal_validated,false\n");
            try stdout.print("min_reader_version,{d}\nmin_reader_reasons,", .{stats.min_reader_version});
            try writeReaderReasons(stdout, stats.min_reader_reasons, ";", false);
            try stdout.writeAll("\n");
        },
    }
}

/// Verify every page checksum in the main database file.
///
/// Takes a shared lock by default, because reading pages while another process
/// flushes them reports corruption that is not there.
///
/// A flush that a crash cut short leaves pages half written in place and the
/// journal that finishes it. The engine applies the journal before it reads
/// anything; so does the check, as a read-only open does, on an overlay that
/// keeps what it writes in memory, so the file and the journal are left as
/// they are. Without it the check refused such a file, or would report
/// damage the journal repairs.
fn checkDatabaseFile(allocator: std.mem.Allocator, path: []const u8, lock: bool) CheckError!CheckStats {
    return checkDatabaseFileWithKey(allocator, path, lock, null);
}

fn checkDatabaseFileWithKey(
    allocator: std.mem.Allocator,
    path: []const u8,
    lock: bool,
    encryption_key: ?[]const u8,
) CheckError!CheckStats {
    var posix_vfs = PosixVfs.init(allocator);
    const raw_vfs = posix_vfs.vfs();

    const effective_key = lattice.storage.database.effectiveEncryptionKey(.{
        .encryption_key = encryption_key,
    });
    var maybe_enc: ?EncryptedVfs = if (effective_key) |key|
        (EncryptedVfs.init(allocator, raw_vfs, key) catch |err| return switch (err) {
            error.OutOfMemory => CheckError.OutOfMemory,
            error.InvalidKey => CheckError.InvalidDatabase,
        })
    else
        null;
    defer if (maybe_enc) |*enc| enc.deinit();

    const vfs_impl = if (maybe_enc) |*enc| enc.vfs() else raw_vfs;

    // The lock is held from before the journal is read, so that no writer
    // can start a flush under the check. Locks belong to the open file, so
    // the handles opened below do not disturb it.
    const locked_file: ?lattice.storage.vfs.File = if (lock) blk: {
        const file = raw_vfs.open(path, .{ .read = true }) catch |err| return switch (err) {
            error.FileNotFound => CheckError.FileNotFound,
            error.PermissionDenied => CheckError.PermissionDenied,
            else => CheckError.IoError,
        };
        errdefer file.close();
        const acquired = file.tryLock(.shared) catch return CheckError.IoError;
        if (!acquired) return CheckError.DatabaseLocked;
        break :blk file;
    } else null;
    defer if (locked_file) |file| {
        file.unlock();
        file.close();
    };

    const journal_path = std.fmt.allocPrint(allocator, "{s}-journal", .{path}) catch return CheckError.OutOfMemory;
    defer allocator.free(journal_path);
    const journal_size: u64 = if (vfs_impl.exists(journal_path)) blk: {
        const file = vfs_impl.open(journal_path, .{ .read = true }) catch break :blk 0;
        defer file.close();
        break :blk file.size() catch 0;
    } else 0;

    // The overlay holds at most the pages the journal carries.
    const overlay_budget = std.math.cast(usize, journal_size +| 1024 * 1024) orelse return CheckError.OutOfMemory;
    var overlay = OverlayVfs.init(allocator, vfs_impl, overlay_budget);
    defer overlay.deinit();
    const check_vfs = overlay.vfs();

    var journal_applied = false;
    if (journal_size > 0) {
        const db_file = check_vfs.open(path, .{ .read = true, .write = true }) catch |err| {
            if (maybe_enc) |*enc| {
                if (enc.hadAuthFailure()) return CheckError.InvalidDatabase;
            }
            return switch (err) {
                error.FileNotFound => CheckError.FileNotFound,
                error.PermissionDenied => CheckError.PermissionDenied,
                else => CheckError.IoError,
            };
        };
        defer db_file.close();
        journal_applied = journal_mod.recover(allocator, check_vfs, journal_path, db_file, false) catch |err| {
            if (maybe_enc) |*enc| {
                if (enc.hadAuthFailure()) return CheckError.InvalidDatabase;
            }
            return switch (err) {
                error.OutOfMemory => CheckError.OutOfMemory,
                else => CheckError.IoError,
            };
        };
    }

    var page_manager = PageManager.init(allocator, check_vfs, path, .{
        .read_only = true,
        .lock = false,
    }) catch |err| {
        if (maybe_enc) |*enc| {
            if (enc.hadAuthFailure()) return CheckError.InvalidDatabase;
        }
        return mapPageManagerCheckError(err);
    };
    defer page_manager.deinit();

    const page_size: usize = @intCast(page_manager.getPageSize());
    const page_alignment = comptime std.mem.Alignment.fromByteUnits(@alignOf(PageHeader));
    const page_buf = allocator.alignedAlloc(u8, page_alignment, page_size) catch {
        return CheckError.OutOfMemory;
    };
    defer allocator.free(page_buf);

    // A blank page is one the file was extended with and nothing wrote,
    // which a crash can leave behind unused. Whether anything refers to one
    // is not known here; the engine refuses to read one that is in use in a
    // file whose pages are all sealed.
    const page_count = page_manager.pageCount();
    var blank_pages: u32 = 0;
    var page_id: u32 = 1;
    while (page_id < page_count) : (page_id += 1) {
        const blank = page_manager.readPageForScan(page_id, page_buf) catch |err| return mapPageManagerCheckError(err);
        if (blank) blank_pages += 1;
    }

    try verifyDatabaseVectorTiers(allocator, &page_manager, page_buf);
    try verifyScopedVectorTiers(allocator, &page_manager);

    const wal_present = hasWalSibling(path);
    var blobs_checked: u64 = 0;
    var blob_chunks_checked: u64 = 0;
    if (!wal_present and page_manager.getHeader().storedBlobsRootPage() != lattice.core.types.NULL_PAGE) {
        const ro_db = Database.openWithVfs(allocator, path, .{
            .read_only = true,
            .lock = false,
            .config = .{
                .enable_wal = false,
                .enable_fts = false,
            },
        }, check_vfs) catch |err| return switch (err) {
            error.OutOfMemory => CheckError.OutOfMemory,
            else => CheckError.InvalidDatabase,
        };
        defer ro_db.close();
        const bstats = ro_db.verifyBlobsIntegrity(true) catch |err| return switch (err) {
            error.OutOfMemory => CheckError.OutOfMemory,
            else => CheckError.InvalidDatabase,
        };
        blobs_checked = bstats.blobs_checked;
        blob_chunks_checked = bstats.chunks_checked;
    }

    return .{
        .blank_pages = blank_pages,
        .journal_applied = journal_applied,
        .min_reader_version = page_manager.getHeader().min_reader_version,
        .min_reader_reasons = page_manager.getHeader().readerReasons(),
        .pages_checked = page_count -| 1,
        .wal_present = wal_present,
        .blobs_checked = blobs_checked,
        .blob_chunks_checked = blob_chunks_checked,
    };
}

fn cmdBlobs(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    if (parsed_args.positional.len < 2 or !std.mem.eql(u8, parsed_args.positional[0], "gc")) {
        return failCommand(stderr, "Usage: lattice blobs gc <path> [options]", .{});
    }
    const db_path = parsed_args.positional[1];
    const db = Database.open(allocator, db_path, .{
        .create = false,
        .read_only = false,
        .lock = !parsed_args.no_lock,
        .encryption_key = parsed_args.encryption_key,
        .config = .{ .enable_fts = false },
    }) catch |err| return failOpen(stderr, db_path, err, false);
    defer db.close();

    const stats = db.blobsGc() catch |err| {
        return failCommand(stderr, "Failed to compact blob chunks: {s}", .{@errorName(err)});
    };

    switch (parsed_args.format) {
        .table => {
            output.printSuccess(stdout, "Blob chunk compaction complete", .{});
            try stdout.print("  Chunks scanned:   {d}\n", .{stats.chunks_scanned});
            try stdout.print("  Chunks compacted: {d}\n", .{stats.chunks_compacted});
            try stdout.print("  Blobs relocated:  {d}\n", .{stats.blobs_relocated});
            try stdout.print("  Bytes reclaimed:  {d}\n", .{stats.bytes_reclaimed});
        },
        .json => {
            try stdout.print(
                "{{\"path\":{f},\"chunks_scanned\":{d},\"chunks_compacted\":{d},\"blobs_relocated\":{d},\"bytes_reclaimed\":{d}}}\n",
                .{
                    std.json.fmt(db_path, .{}),
                    stats.chunks_scanned,
                    stats.chunks_compacted,
                    stats.blobs_relocated,
                    stats.bytes_reclaimed,
                },
            );
        },
        .csv => {
            try stdout.writeAll("property,value\n");
            try stdout.print("path,{s}\n", .{db_path});
            try stdout.print("chunks_scanned,{d}\n", .{stats.chunks_scanned});
            try stdout.print("chunks_compacted,{d}\n", .{stats.chunks_compacted});
            try stdout.print("blobs_relocated,{d}\n", .{stats.blobs_relocated});
            try stdout.print("bytes_reclaimed,{d}\n", .{stats.bytes_reclaimed});
        },
    }
}

fn verifyDatabaseVectorTiers(
    allocator: std.mem.Allocator,
    page_manager: *PageManager,
    page_buf: []u8,
) CheckError!void {
    const NULL_PAGE = lattice.core.types.NULL_PAGE;
    const header = page_manager.getHeader();
    const f32_page = header.vector_segment_page;
    const sq8_page = header.storedVectorSq8Page();
    const hnsw_root = header.getTreeRoot(.hnsw_node);

    if (f32_page == NULL_PAGE and sq8_page == NULL_PAGE and hnsw_root == NULL_PAGE) {
        if (header.hasExtension() and header.vector_sq8_sync_tag != 0) {
            return CheckError.InvalidDatabase;
        }
        return;
    }

    if (f32_page == NULL_PAGE) {
        return CheckError.InvalidDatabase;
    }
    if (sq8_page != NULL_PAGE and header.vector_sq8_sync_tag == 0) {
        return CheckError.InvalidDatabase;
    }

    const vc: FileHeader.VectorConfig = if (header.storedVectorConfig()) |stored|
        stored
    else blk: {
        if (header.hasExtension() and header.vector_dimensions != 0) {
            return CheckError.InvalidDatabase;
        }
        if (sq8_page != NULL_PAGE) {
            return CheckError.InvalidDatabase;
        }
        if (!page_manager.isValidPage(f32_page)) return CheckError.InvalidDatabase;
        page_manager.readPage(f32_page, page_buf) catch |err| return mapPageManagerCheckError(err);
        if (page_buf[0] != @intFromEnum(lattice.storage.page.PageType.vector_data)) {
            return CheckError.InvalidDatabase;
        }
        const dims = lattice.vector.storage.VectorPageHeader.read(page_buf).dimensions;
        break :blk FileHeader.VectorConfig.legacy(dims);
    };

    if (!lattice.core.types.isValidVectorDimensions(vc.dimensions) or
        vc.m < 2 or vc.m > 32 or
        vc.m_max0 < 2 or vc.m_max0 > 64)
    {
        return CheckError.InvalidDatabase;
    }

    const pool_bytes: usize = @max(@as(usize, 8 * 1024 * 1024), @as(usize, page_manager.getPageSize()) * 64);
    var bp = lattice.storage.buffer_pool.BufferPool.init(allocator, page_manager, pool_bytes) catch |err| return switch (err) {
        error.OutOfMemory => CheckError.OutOfMemory,
        else => CheckError.IoError,
    };
    defer bp.deinit();

    const sq8_metric: lattice.vector.distance.Sq8Metric = switch (vc.metric) {
        .cosine => .cosine,
        .euclidean => .euclidean,
        .dot_product => .inner_product,
        _ => return CheckError.InvalidDatabase,
    };
    const sq8_sync_valid = header.isSq8SyncTagValid();

    var verified = lattice.vector.storage.VectorStorage.verifyTwoTierIntegrityQuantized(
        allocator,
        &bp,
        f32_page,
        sq8_page,
        sq8_sync_valid,
        vc.dimensions,
        sq8_metric,
        vc.quantization,
    ) catch |err| return switch (err) {
        error.OutOfMemory => CheckError.OutOfMemory,
        error.IoError, error.BufferPoolError => CheckError.IoError,
        else => CheckError.InvalidDatabase,
    };
    defer verified.storage.deinit();

    if (hnsw_root != NULL_PAGE) {
        if (!page_manager.isValidPage(hnsw_root)) return CheckError.InvalidDatabase;
        var hnsw_tree = lattice.storage.btree.BTree.open(allocator, &bp, hnsw_root);
        var hnsw = lattice.vector.hnsw.HnswIndex.init(
            allocator,
            &bp,
            &verified.storage,
            .{
                .dimensions = vc.dimensions,
                .m = vc.m,
                .m_max0 = vc.m_max0,
                .ef_construction = if (vc.ef_construction == 0) 200 else vc.ef_construction,
                .metric = switch (vc.metric) {
                    .euclidean => .euclidean,
                    .dot_product => .inner_product,
                    else => .cosine,
                },
            },
        );
        defer hnsw.deinit();

        const loaded = hnsw.loadFromTree(&hnsw_tree, header.idKeyOrder()) catch |err| return switch (err) {
            error.OutOfMemory => CheckError.OutOfMemory,
            error.BufferPoolError => CheckError.IoError,
            else => CheckError.InvalidDatabase,
        };
        if (!loaded or hnsw.nodes.count() != verified.stats.live_f32_count) {
            return CheckError.InvalidDatabase;
        }
    } else if (sq8_page != NULL_PAGE and sq8_sync_valid and verified.stats.live_f32_count > 0) {
        return CheckError.InvalidDatabase;
    }
}

fn verifyScopedVectorTiers(
    allocator: std.mem.Allocator,
    page_manager: *PageManager,
) CheckError!void {
    const NULL_PAGE = lattice.core.types.NULL_PAGE;
    const header = page_manager.getHeader();
    const catalog_root = header.getTreeRoot(.property_index_catalog);
    if (catalog_root == NULL_PAGE) return;
    if (!page_manager.isValidPage(catalog_root)) return CheckError.InvalidDatabase;

    const pool_bytes: usize = @max(@as(usize, 8 * 1024 * 1024), @as(usize, page_manager.getPageSize()) * 64);
    var bp = lattice.storage.buffer_pool.BufferPool.init(allocator, page_manager, pool_bytes) catch |err| return switch (err) {
        error.OutOfMemory => CheckError.OutOfMemory,
        else => CheckError.IoError,
    };
    defer bp.deinit();

    var catalog_tree = lattice.storage.btree.BTree.open(allocator, &bp, catalog_root);
    var catalog = lattice.vector.catalog.VectorCatalog.init(&catalog_tree);

    var defs: std.ArrayListUnmanaged(lattice.vector.catalog.VectorDefinition) = .empty;
    defer defs.deinit(allocator);
    {
        var iter: lattice.vector.catalog.VectorCatalog.DefinitionIterator = undefined;
        catalog.iterate(.node, &iter) catch |err| return switch (err) {
            error.OutOfMemory => CheckError.OutOfMemory,
            error.InvalidData => CheckError.InvalidDatabase,
            else => CheckError.IoError,
        };
        defer iter.deinit();
        while (iter.next() catch |err| return switch (err) {
            error.OutOfMemory => CheckError.OutOfMemory,
            error.InvalidData => CheckError.InvalidDatabase,
            else => CheckError.IoError,
        }) |def| {
            defs.append(allocator, def) catch return CheckError.OutOfMemory;
        }
    }

    for (defs.items) |def| {
        if (def.vector_first_page == NULL_PAGE or def.hnsw_tree_root == NULL_PAGE) {
            return CheckError.InvalidDatabase;
        }
        if (!page_manager.isValidPage(def.hnsw_tree_root)) return CheckError.InvalidDatabase;
        const sq8_metric: lattice.vector.distance.Sq8Metric = switch (def.metric) {
            .cosine => .cosine,
            .euclidean => .euclidean,
            .dot_product => .inner_product,
            _ => return CheckError.InvalidDatabase,
        };
        var verified = lattice.vector.storage.VectorStorage.verifyTwoTierIntegrityQuantized(
            allocator,
            &bp,
            def.vector_first_page,
            def.vector_sq8_first_page,
            def.isSq8SyncValid(),
            def.dimensions,
            sq8_metric,
            def.quantization,
        ) catch |err| return switch (err) {
            error.OutOfMemory => CheckError.OutOfMemory,
            error.IoError, error.BufferPoolError => CheckError.IoError,
            else => CheckError.InvalidDatabase,
        };
        defer verified.storage.deinit();

        var hnsw_tree = lattice.storage.btree.BTree.open(allocator, &bp, def.hnsw_tree_root);
        var hnsw = lattice.vector.hnsw.HnswIndex.init(
            allocator,
            &bp,
            &verified.storage,
            .{
                .dimensions = def.dimensions,
                .m = def.m,
                .m_max0 = def.m_max0,
                .ef_construction = def.ef_construction,
                .metric = switch (def.metric) {
                    .euclidean => .euclidean,
                    .dot_product => .inner_product,
                    else => .cosine,
                },
            },
        );
        defer hnsw.deinit();

        const loaded = hnsw.loadFromTree(&hnsw_tree, .big) catch |err| return switch (err) {
            error.OutOfMemory => CheckError.OutOfMemory,
            error.BufferPoolError => CheckError.IoError,
            else => CheckError.InvalidDatabase,
        };
        if (!loaded or hnsw.nodes.count() != verified.stats.live_f32_count) {
            return CheckError.InvalidDatabase;
        }
    }
}

fn mapPageManagerCheckError(err: PageManagerError) CheckError {
    return switch (err) {
        error.FileNotFound => CheckError.FileNotFound,
        error.PermissionDenied => CheckError.PermissionDenied,
        error.ChecksumMismatch => CheckError.ChecksumMismatch,
        error.DatabaseLocked => CheckError.DatabaseLocked,
        error.VersionTooNew => CheckError.VersionTooNew,
        error.InvalidHeader, error.InvalidMagic, error.InvalidPageId, error.PageNotAllocated => CheckError.InvalidDatabase,
        else => CheckError.IoError,
    };
}

fn hasWalSibling(path: []const u8) bool {
    var wal_path_buf: [512]u8 = undefined;
    const wal_path = std.fmt.bufPrint(&wal_path_buf, "{s}-wal", .{path}) catch return false;
    @import("compat").fs.cwd().access(wal_path, .{}) catch return false;
    return true;
}

fn cmdImport(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;
    const file = parsed_args.file orelse {
        return failCommand(stderr, "No import file specified. Use --file=<path>", .{});
    };

    // Turtle and N-Triples, by --format or by extension.
    if (rdf.command.syntaxOf(parsed_args, file)) |syntax| {
        const db = try openDatabase(allocator, stderr, parsed_args, .read_write);
        defer db.close();
        return rdf.command.runImport(allocator, stdout, stderr, db, parsed_args, file, syntax);
    }

    // Detect file format by extension
    const is_json = std.mem.endsWith(u8, file, ".json");
    const is_jsonl = std.mem.endsWith(u8, file, ".jsonl");
    const is_csv = std.mem.endsWith(u8, file, ".csv");

    if (!is_json and !is_jsonl and !is_csv) {
        return failCommand(stderr, "Unknown file format. Use a .json, .jsonl, or .csv extension.", .{});
    }

    // A CSV export writes <base>_nodes.csv and <base>_edges.csv. Naming the
    // export's own --file value imports both, so edges can refer to nodes by
    // the _id values the nodes file was written with.
    var csv_pair_storage: CsvPair = .{};
    var csv_pair: ?*const CsvPair = null;
    if (is_csv and !fileExists(file)) {
        try findCsvPair(stderr, file, &csv_pair_storage);
        csv_pair = &csv_pair_storage;
    }

    const db = try openImportTarget(allocator, stderr, parsed_args, if (is_json) file else null);
    defer db.close();

    if (csv_pair) |pair| {
        output.printInfo(stdout, "Importing {s} and {s} into {s}...", .{
            pair.nodes orelse "(no nodes file)",
            pair.edges orelse "(no edges file)",
            path,
        });
    } else {
        output.printInfo(stdout, "Importing {s} into {s}...", .{ file, path });
    }

    var diagnostics = import_export.Diagnostics.init(allocator);
    defer diagnostics.deinit();
    const import_options: import_export.ImportOptions = .{
        .batch_size = parsed_args.batch_size,
        .on_error_skip = parsed_args.on_error_skip,
        .diagnostics = &diagnostics,
    };

    const stats = if (is_json)
        import_export.importJson(allocator, db, file, import_options)
    else if (is_jsonl)
        import_export.importJsonl(allocator, db, file, import_options)
    else if (csv_pair) |pair|
        import_export.importCsvFiles(allocator, db, pair.nodes, pair.edges, import_options)
    else
        import_export.importCsv(allocator, db, file, import_options);

    if (stats) |s| {
        // --on-error=skip goes on past bad records; say which ones it left out.
        for (diagnostics.messages.items) |message| {
            try stderr.print("Skipped {s}\n", .{message});
        }
        if (diagnostics.omitted > 0) {
            try stderr.print("Skipped {d} more records.\n", .{diagnostics.omitted});
        }
        switch (parsed_args.format) {
            .table => {
                output.printSuccess(stdout, "Import complete", .{});
                try stdout.print("  Nodes imported: {d}\n", .{s.nodes_imported});
                if (s.nodes_failed > 0) {
                    try stdout.print("  Nodes failed:   {d}\n", .{s.nodes_failed});
                }
                try stdout.print("  Edges imported: {d}\n", .{s.edges_imported});
                if (s.edges_failed > 0) {
                    try stdout.print("  Edges failed:   {d}\n", .{s.edges_failed});
                }
            },
            .json => {
                try stdout.print("{{\"nodes_imported\":{d},\"nodes_failed\":{d},\"edges_imported\":{d},\"edges_failed\":{d}}}\n", .{
                    s.nodes_imported,
                    s.nodes_failed,
                    s.edges_imported,
                    s.edges_failed,
                });
            },
            .csv => {
                try stdout.writeAll("metric,count\n");
                try stdout.print("nodes_imported,{d}\n", .{s.nodes_imported});
                try stdout.print("nodes_failed,{d}\n", .{s.nodes_failed});
                try stdout.print("edges_imported,{d}\n", .{s.edges_imported});
                try stdout.print("edges_failed,{d}\n", .{s.edges_failed});
            },
        }
    } else |err| {
        if (diagnostics.messages.items.len > 0) {
            const committed = diagnostics.committed;
            // The failure that stopped the import is the last message; any
            // before it are records --on-error=skip went past.
            const messages = diagnostics.messages.items;
            output.printError(stderr, "Import failed at {s}", .{messages[messages.len - 1]});
            if (committed.nodes_imported + committed.edges_imported > 0) {
                try stderr.print(
                    "{d} nodes and {d} edges imported in earlier batches were kept.",
                    .{ committed.nodes_imported, committed.edges_imported },
                );
            } else {
                try stderr.writeAll("Nothing was imported.");
            }
            // Skipping goes past a bad record, not past text that cannot be
            // read, and is no advice to someone already skipping.
            if (diagnostics.syntax or parsed_args.on_error_skip) {
                try stderr.writeAll(" Fix the file and import it again.\n");
            } else {
                try stderr.writeAll(" Use --on-error=skip to import the records that are valid.\n");
            }
            return error.CommandFailed;
        }
        return switch (err) {
            error.VectorsNotEnabled => if (is_json) failCommand(
                stderr,
                "Import failed: {s} contains vectors, and {s} has no vector index. Retry with --enable-vector: " ++
                    "the index is created with the dimensions, metric and HNSW settings the file declares " ++
                    "(--vector-dims=<n> where it declares none).",
                .{ file, path },
            ) else failCommand(
                stderr,
                "Import failed: {s} contains vectors, and {s} has no vector index. Retry with --enable-vector " ++
                    "--vector-dims=<n>, where <n> is the number of numbers in each vector.",
                .{ file, path },
            ),
            error.VectorDimensionMismatch => failCommand(
                stderr,
                "Import failed: the vectors in {s} do not have the {d} dimensions {s} was opened with.",
                .{ file, import_export.vectorDimensions(db) orelse 0, path },
            ),
            error.UnsupportedVersion => failCommand(
                stderr,
                "Import failed: {s} was written in an export format version this lattice does not know. Upgrade lattice.",
                .{file},
            ),
            else => failCommand(stderr, "Import failed: {s}", .{@errorName(err)}),
        };
    }
}

/// Open the database an import writes to.
///
/// With --enable-vector, a database that has no vector index gets one. A
/// JSON export says which index its vectors came from: dimensions, metric
/// and HNSW settings. The new index takes them from there, --vector-dims
/// winning over the file's dimensions. A database that already has an index
/// keeps it as it is: the file's settings are not imposed on it, and an
/// import whose vectors have other dimensions fails as before.
fn openImportTarget(
    allocator: std.mem.Allocator,
    stderr: anytype,
    parsed_args: *const Args,
    json_file: ?[]const u8,
) !*Database {
    const path = parsed_args.path.?;
    const plain = openOptions(parsed_args, .read_write);
    const json_path = json_file orelse return openDatabase(allocator, stderr, parsed_args, .read_write);
    if (!parsed_args.enable_vector) return openDatabase(allocator, stderr, parsed_args, .read_write);

    const declared = blk: {
        const json = compat.fs.cwd().openFile(json_path, .{}) catch {
            return failCommand(stderr, "Import failed: cannot read {s}", .{json_path});
        };
        defer json.close();
        const content = json.readToEndAlloc(allocator, import_export.max_import_file_bytes) catch {
            return failCommand(stderr, "Import failed: cannot read {s}", .{json_path});
        };
        defer allocator.free(content);
        break :blk import_export.declaredVectorConfig(allocator, content) catch {
            return failCommand(stderr, "Import failed: {s} is not a JSON export (its vector fields could not be read)", .{json_path});
        };
    };

    var options = plain;
    if (!parsed_args.vector_dims_set) {
        if (declared.dimensions) |dims| options.config.vector_dimensions = dims;
    }
    options.config.vector_metric = declared.metric;
    options.config.vector_m = declared.m;
    options.config.vector_ef_construction = declared.ef_construction;

    const db = Database.open(allocator, path, options) catch |err| blk: {
        // A database with an index that the file's settings contradict:
        // open it with its own, which the import then checks the vectors
        // against.
        if (err == DatabaseError.VectorConfigMismatch) {
            break :blk Database.open(allocator, path, plain) catch |retry_err| {
                return failOpen(stderr, path, retry_err, parsed_args.enable_vector);
            };
        }
        return failOpen(stderr, path, err, parsed_args.enable_vector);
    };
    applyAutoCheckpoint(db, parsed_args);
    return db;
}

const CsvPair = struct {
    nodes: ?[]const u8 = null,
    edges: ?[]const u8 = null,
    nodes_buf: [1024]u8 = undefined,
    edges_buf: [1024]u8 = undefined,
};

fn fileExists(path: []const u8) bool {
    @import("compat").fs.cwd().access(path, .{}) catch return false;
    return true;
}

/// The nodes and edges files a CSV export wrote for this --file value.
fn findCsvPair(stderr: anytype, file: []const u8, pair: *CsvPair) !void {
    const base = file[0 .. file.len - ".csv".len];
    const nodes = std.fmt.bufPrint(&pair.nodes_buf, "{s}_nodes.csv", .{base}) catch {
        return failCommand(stderr, "Path too long", .{});
    };
    const edges = std.fmt.bufPrint(&pair.edges_buf, "{s}_edges.csv", .{base}) catch {
        return failCommand(stderr, "Path too long", .{});
    };
    if (fileExists(nodes)) pair.nodes = nodes;
    if (fileExists(edges)) pair.edges = edges;
    if (pair.nodes == null and pair.edges == null) {
        return failCommand(stderr, "Cannot read {s}, nor {s} or {s}", .{ file, nodes, edges });
    }
}

fn cmdExport(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;
    const file = parsed_args.file orelse {
        return failCommand(stderr, "No export file specified. Use --file=<path>", .{});
    };

    // Open database
    const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
    defer db.close();

    var query_result: ?QueryResult = null;
    defer if (query_result) |*result| result.deinit();
    const scope = try exportScope(stderr, db, parsed_args, &query_result);

    output.printInfo(stdout, "Exporting {s} to {s}...", .{ path, file });
    warnIfVectorsLeftOut(stderr, db, path);

    if (rdf.command.syntaxOf(parsed_args, file)) |syntax| {
        return rdf.command.runExport(allocator, stdout, stderr, db, parsed_args, file, syntax, scope);
    }

    const ExportKind = enum { json, jsonl, csv, dot };
    const export_kind: ExportKind = blk: {
        if (std.mem.endsWith(u8, file, ".json")) break :blk .json;
        if (std.mem.endsWith(u8, file, ".jsonl")) break :blk .jsonl;
        if (std.mem.endsWith(u8, file, ".csv")) break :blk .csv;
        if (std.mem.endsWith(u8, file, ".dot")) break :blk .dot;
        return failCommand(stderr, "Unknown file format. Use .json, .jsonl, .csv, or .dot extension.", .{});
    };

    if (export_kind != .csv) {
        // Single-file exports: JSON, JSONL, DOT.
        const out_file = @import("compat").fs.cwd().createFile(file, .{}) catch |err| {
            return failCommand(stderr, "Cannot create output file: {s}", .{@errorName(err)});
        };
        defer out_file.close();

        var out_buffer: [export_buffer_size]u8 = undefined;
        var out_writer = out_file.file.writerStreaming(compat.io, &out_buffer);
        const writer = &out_writer.interface;
        const stats = finishExport(switch (export_kind) {
            .json => import_export.exportJson(allocator, db, writer, scope),
            .jsonl => import_export.exportJsonl(allocator, db, writer, scope),
            .dot => import_export.exportDot(allocator, db, writer, scope),
            .csv => unreachable,
        }, &.{writer}, &.{file});

        if (stats) |s| {
            switch (parsed_args.format) {
                .table => {
                    output.printSuccess(stdout, "Export complete", .{});
                    try stdout.print("  Nodes exported: {d}\n", .{s.nodes_exported});
                    try stdout.print("  Edges exported: {d}\n", .{s.edges_exported});
                },
                .json => {
                    try stdout.print("{{\"nodes_exported\":{d},\"edges_exported\":{d}}}\n", .{
                        s.nodes_exported,
                        s.edges_exported,
                    });
                },
                .csv => {
                    try stdout.writeAll("metric,count\n");
                    try stdout.print("nodes_exported,{d}\n", .{s.nodes_exported});
                    try stdout.print("edges_exported,{d}\n", .{s.edges_exported});
                },
            }
        } else |err| {
            return failExport(stderr, err);
        }
    } else {
        // Export to CSV - creates two files: file_nodes.csv and file_edges.csv
        const base_name = file[0 .. file.len - 4]; // Remove .csv

        var nodes_path_buf: [1024]u8 = undefined;
        const nodes_path = std.fmt.bufPrint(&nodes_path_buf, "{s}_nodes.csv", .{base_name}) catch {
            return failCommand(stderr, "Path too long", .{});
        };

        var edges_path_buf: [1024]u8 = undefined;
        const edges_path = std.fmt.bufPrint(&edges_path_buf, "{s}_edges.csv", .{base_name}) catch {
            return failCommand(stderr, "Path too long", .{});
        };

        const nodes_file = @import("compat").fs.cwd().createFile(nodes_path, .{}) catch |err| {
            return failCommand(stderr, "Cannot create nodes file: {s}", .{@errorName(err)});
        };
        defer nodes_file.close();

        const edges_file = @import("compat").fs.cwd().createFile(edges_path, .{}) catch |err| {
            return failCommand(stderr, "Cannot create edges file: {s}", .{@errorName(err)});
        };
        defer edges_file.close();

        var nodes_buffer: [export_buffer_size]u8 = undefined;
        var nodes_file_writer = nodes_file.file.writerStreaming(compat.io, &nodes_buffer);
        const nodes_writer = &nodes_file_writer.interface;
        var edges_buffer: [export_buffer_size]u8 = undefined;
        var edges_file_writer = edges_file.file.writerStreaming(compat.io, &edges_buffer);
        const edges_writer = &edges_file_writer.interface;

        const stats = finishExport(
            import_export.exportCsv(allocator, db, nodes_writer, edges_writer, scope),
            &.{ nodes_writer, edges_writer },
            &.{ nodes_path, edges_path },
        );

        if (stats) |s| {
            switch (parsed_args.format) {
                .table => {
                    output.printSuccess(stdout, "Export complete", .{});
                    try stdout.print("  Nodes exported: {d} -> {s}\n", .{ s.nodes_exported, nodes_path });
                    try stdout.print("  Edges exported: {d} -> {s}\n", .{ s.edges_exported, edges_path });
                },
                .json => {
                    try stdout.print("{{\"nodes_exported\":{d},\"edges_exported\":{d},\"nodes_file\":{f},\"edges_file\":{f}}}\n", .{
                        s.nodes_exported,
                        s.edges_exported,
                        std.json.fmt(nodes_path, .{}),
                        std.json.fmt(edges_path, .{}),
                    });
                },
                .csv => {
                    try stdout.writeAll("metric,value\n");
                    try stdout.print("nodes_exported,{d}\n", .{s.nodes_exported});
                    try stdout.print("edges_exported,{d}\n", .{s.edges_exported});
                    try stdout.print("nodes_file,{s}\n", .{nodes_path});
                    try stdout.print("edges_file,{s}\n", .{edges_path});
                },
            }
        } else |err| {
            return failExport(stderr, err);
        }
    }
}

/// Work out what an export covers, running its query if it has one.
///
/// The query's result is kept in `result_slot`, which the caller frees once the
/// export is written.
fn exportScope(
    stderr: anytype,
    db: *Database,
    parsed_args: *const Args,
    result_slot: *?QueryResult,
) !import_export.ExportScope {
    const query = parsed_args.query_string orelse return .{ .label_filter = parsed_args.label_filter };
    if (parsed_args.label_filter != null) {
        return failCommand(stderr, "--labels and --query cannot be combined. Match the labels in the query instead.", .{});
    }

    var detailed = db.queryDetailed(query) catch |err| {
        return failCommand(stderr, "Query failed: {s}", .{@errorName(err)});
    };
    switch (detailed) {
        .failure => |*failure| {
            output.printQueryFailure(stderr, query, failure.*);
            failure.deinit();
            return error.CommandFailed;
        },
        .success => |result| result_slot.* = result,
    }
    return .{ .query_result = &result_slot.*.? };
}

const export_buffer_size = 64 * 1024;

/// Flush an export's files, and remove them when it failed, so a failed
/// export does not leave a file that looks like a complete one.
fn finishExport(
    result: anyerror!import_export.ExportStats,
    writers: []const *std.Io.Writer,
    paths: []const []const u8,
) anyerror!import_export.ExportStats {
    const stats = result catch |err| {
        for (paths) |path| compat.fs.cwd().deleteFile(path) catch {};
        return err;
    };
    for (writers) |writer| {
        writer.flush() catch |err| {
            for (paths) |path| compat.fs.cwd().deleteFile(path) catch {};
            return err;
        };
    }
    return stats;
}

fn failExport(stderr: anytype, err: anyerror) anyerror {
    if (err == error.QueryReturnedNoGraph) {
        return failCommand(
            stderr,
            "Export failed: the query returned no nodes or relationships to export. Return them, for example MATCH (n:Person) RETURN n.",
            .{},
        );
    }
    return failCommand(stderr, "Export failed: {s}", .{@errorName(err)});
}

/// Say so when a database has vectors that an export or dump will not include.
///
/// Vectors can only be read through the vector index. A database opens with
/// its index whenever the file records the index's configuration or its
/// vector pages show the dimensions, so this only fires for a 0.16.0 database
/// where neither works and the command was not told the dimensions.
fn warnIfVectorsLeftOut(stderr: anytype, db: *Database, path: []const u8) void {
    if (!db.hasPersistedVectorIndex() or import_export.vectorDimensions(db) != null) return;
    stderr.print(
        "Warning: {s} has a vector index, and vectors are not included without --enable-vector " ++
            "--vector-dims=<n>, where <n> is the number of dimensions the database was created with.\n",
        .{path},
    ) catch {};
}

fn cmdDump(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {

    // Open database
    const db = try openDatabase(allocator, stderr, parsed_args, .read_only);
    defer db.close();

    // Dump to stdout as canonical JSON
    var query_result: ?QueryResult = null;
    defer if (query_result) |*result| result.deinit();
    const scope = try exportScope(stderr, db, parsed_args, &query_result);

    warnIfVectorsLeftOut(stderr, db, parsed_args.path.?);
    const stats = import_export.dumpCanonicalJson(allocator, db, stdout, scope);

    if (stats) |s| {
        // Print stats to stderr so they don't mix with JSON output
        try stderr.print("Dumped {d} nodes, {d} edges\n", .{ s.nodes_exported, s.edges_exported });
    } else |err| {
        return failExport(stderr, err);
    }
}

fn cmdMcp(
    io: std.Io,
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    var resolved = (try mcp_mod.resolveMcpPaths(allocator, .{
        .explicit_path = parsed_args.path,
        .memory = parsed_args.memory,
        .watch = parsed_args.watch,
        .watch_dir = parsed_args.watch_dir,
        .allow_default = parsed_args.print_config != null,
    })) orelse {
        output.printError(stderr, "Missing database path", .{});
        try stderr.writeAll("Usage: lattice mcp [<path>] [--memory] [--watch <dir>] [--print-config <editor>]\n");
        return error.CommandFailed;
    };
    defer resolved.deinit(allocator);

    if (parsed_args.print_config) |editor_raw| {
        const editor = mcp_mod.ConfigEditor.fromString(editor_raw) orelse {
            return failCommand(
                stderr,
                "Unknown editor '{s}' for --print-config. Supported editors: claude, cursor, codex, zed",
                .{editor_raw},
            );
        };

        const exe_alloc = std.process.executablePathAlloc(io, allocator) catch null;
        defer if (exe_alloc) |ep| allocator.free(ep);
        const exe_path: []const u8 = if (exe_alloc) |ep| ep else "lattice";

        const cwd_alloc = std.process.currentPathAlloc(io, allocator) catch null;
        defer if (cwd_alloc) |cp| allocator.free(cp);

        const cfg_db_path = if (!std.fs.path.isAbsolute(resolved.db_path) and
            !lattice.storage.database.isMemoryPath(resolved.db_path) and
            cwd_alloc != null)
            try std.fs.path.resolve(allocator, &.{ cwd_alloc.?, resolved.db_path })
        else
            try allocator.dupe(u8, resolved.db_path);
        defer allocator.free(cfg_db_path);

        const cfg_watch_dir: ?[]u8 = if (resolved.watch_dir) |wd|
            (if (!std.fs.path.isAbsolute(wd) and cwd_alloc != null)
                try std.fs.path.resolve(allocator, &.{ cwd_alloc.?, wd })
            else
                try allocator.dupe(u8, wd))
        else
            null;
        defer if (cfg_watch_dir) |wd| allocator.free(wd);

        const config_text = try mcp_mod.formatEditorConfig(allocator, editor, .{
            .exe_path = exe_path,
            .db_path = cfg_db_path,
            .memory = parsed_args.memory,
            .watch_dir = cfg_watch_dir,
            .watch_interval_ms = if (parsed_args.watch_interval_ms_set) parsed_args.watch_interval_ms else null,
            .embed_model = parsed_args.embed_model,
            .read_only = parsed_args.read_only,
            .studio_enabled = parsed_args.studio_enabled,
            .studio_port = parsed_args.studio_port,
        });
        defer allocator.free(config_text);

        try stdout.writeAll(config_text);
        try stdout.flush();
        return;
    }

    const path = resolved.db_path;
    if (!parsed_args.read_only and !lattice.storage.database.isMemoryPath(path)) {
        if (std.fs.path.dirname(path)) |parent_dir| {
            if (parent_dir.len > 0 and !pathIsExistingDir(parent_dir)) {
                compat.fs.cwd().makePath(parent_dir) catch |err| {
                    if (!pathIsExistingDir(parent_dir)) {
                        return failCommand(stderr, "Failed to create parent directory '{s}': {s}", .{ parent_dir, @errorName(err) });
                    }
                };
            }
        }
    }

    var effective_args = parsed_args.*;
    effective_args.path = path;

    const mode: OpenMode = if (parsed_args.read_only) .read_only else .read_write;
    var opts = openOptions(&effective_args, mode);
    // For zero-friction MCP client configs (`lattice mcp ~/.agent/memory.ltdb` or
    // `lattice mcp --memory --watch .`), auto-create the database file when running writable.
    if (!parsed_args.read_only) {
        opts.create = true;
    }

    const db = Database.open(allocator, path, opts) catch |err| blk: {
        if (!parsed_args.read_only and err == DatabaseError.NeedsNewerWriter) {
            break :blk try openDatabase(allocator, stderr, &effective_args, .read_only);
        }
        return failOpen(stderr, path, err, parsed_args.enable_vector);
    };
    defer db.close();
    applyAutoCheckpoint(db, &effective_args);

    const effective_read_only = parsed_args.read_only or db.isReadOnly();
    if (parsed_args.memory and !effective_read_only) {
        mcp_mod.ensureMemorySchema(db) catch |err| {
            return failCommand(stderr, "Failed to initialize --memory indexes: {s}", .{@errorName(err)});
        };
    }

    var shared_rwlock: compat.RwLock = .{};
    var bg_studio: ?*studio_mod.BackgroundStudio = null;
    defer if (bg_studio) |bg| bg.stop();

    var bg_watcher: ?*mcp_mod.LiveDirWatcher = null;
    defer if (bg_watcher) |bw| bw.stop();
    var watch_idx_opts_opt: ?lattice.graph.indexer.IndexOptions = null;

    if (resolved.watch_dir) |wdir| {
        if (effective_read_only) {
            return failCommand(stderr, "Cannot use --watch on a read-only database", .{});
        }
        const idx_opts = mcp_mod.resolveWatchIndexOptions(
            db,
            parsed_args.embed_model,
            parsed_args.use_local_embed,
            parsed_args.use_hash_embed,
            !parsed_args.no_prune,
        );
        watch_idx_opts_opt = idx_opts;
        if (mcp_mod.runWatchIndexPass(allocator, db, wdir, idx_opts)) |st| {
            stderr.print(
                "Indexed '{s}': +{d} added, ~{d} updated, ={d} unchanged, -{d} deleted ({d} sections, {d} symbols, {d} links)\n",
                .{ wdir, st.files_added, st.files_updated, st.files_unchanged, st.files_deleted, st.sections_created, st.symbols_created, st.links_created },
            ) catch {};
            stderr.flush() catch {};
        } else |err| {
            return failCommand(stderr, "Failed initial index of '{s}': {s}", .{ wdir, @errorName(err) });
        }

        const watch_interval_ms: u64 = if (parsed_args.watch_interval_ms_set)
            parsed_args.watch_interval_ms
        else if (parsed_args.interval_set)
            @as(u64, parsed_args.interval_secs) * 1000
        else
            parsed_args.watch_interval_ms;

        bg_watcher = mcp_mod.LiveDirWatcher.start(
            allocator,
            db,
            wdir,
            idx_opts,
            watch_interval_ms,
            &shared_rwlock,
        ) catch |err| {
            return failCommand(stderr, "Failed to start directory watcher for '{s}': {s}", .{ wdir, @errorName(err) });
        };
    }

    if (parsed_args.studio_enabled) {
        // Log Studio's listening URL to stderr so MCP JSON-RPC frames on stdout remain uncorrupted.
        bg_studio = studio_mod.BackgroundStudio.start(
            io,
            allocator,
            db,
            stderr,
            stderr,
            .{
                .host = parsed_args.host,
                .port = parsed_args.studio_port orelse parsed_args.port,
                .read_only = effective_read_only,
                .open_browser = parsed_args.open_browser,
                .db_path = path,
                .embed_model = parsed_args.embed_model,
            },
            &shared_rwlock,
        ) catch |err| {
            return failCommand(stderr, "Failed to start co-hosted Lattice Studio: {s}", .{@errorName(err)});
        };
    }

    var file_ctx = mcp_mod.IoFileCtx{
        .io = io,
        .file = std.Io.File.stdin(),
    };
    var input = mcp_mod.InputStream.fromIoFile(&file_ctx);
    try mcp_mod.serve(allocator, db, &input, stdout, stderr, .{
        .read_only = effective_read_only,
        .rwlock = if (bg_studio != null or bg_watcher != null) &shared_rwlock else null,
        .embed_model = parsed_args.embed_model,
        .watch_dir = resolved.watch_dir,
        .watch_index_options = watch_idx_opts_opt,
        .watcher = bg_watcher,
    });
}

fn fileHasEncryptedMagic(path: []const u8) bool {
    if (path.len == 0 or std.mem.eql(u8, path, ":memory:")) return false;
    var f = compat.fs.cwd().openFile(path, .{}) catch return false;
    defer f.close();
    var hdr: [4]u8 = undefined;
    const n = f.preadAll(&hdr, 0) catch return false;
    return n == 4 and lattice.storage.encrypted_vfs.hasEncryptedMagic(&hdr);
}

fn cmdStudio(
    io: std.Io,
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const path = parsed_args.path.?;
    const mode: OpenMode = if (parsed_args.read_only) .read_only else .read_write;
    var opts = openOptions(parsed_args, mode);
    if (parsed_args.create and !parsed_args.read_only) {
        opts.create = true;
    }

    const db_opt: ?*Database = Database.open(allocator, path, opts) catch |err| blk: {
        if (!parsed_args.read_only and err == DatabaseError.NeedsNewerWriter) {
            break :blk try openDatabase(allocator, stderr, parsed_args, .read_only);
        }
        if (err == DatabaseError.InvalidDatabase and opts.encryption_key == null and fileHasEncryptedMagic(path)) {
            break :blk null;
        }
        return failOpen(stderr, path, err, parsed_args.enable_vector);
    };
    defer if (db_opt) |d| d.close();
    if (db_opt) |d| applyAutoCheckpoint(d, parsed_args);

    try studio_mod.serve(io, allocator, db_opt, stdout, stderr, .{
        .host = parsed_args.host,
        .port = parsed_args.studio_port orelse parsed_args.port,
        .read_only = parsed_args.read_only or (if (db_opt) |d| d.isReadOnly() else false),
        .open_browser = parsed_args.open_browser,
        .db_path = path,
        .embed_model = parsed_args.embed_model,
    });
}

fn cmdModels(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const registry = lattice.vector.model_registry;
    const accel = lattice.vector.apple_accel;
    const hw_backend = if (accel.metalAvailable())
        "apple_metal_amx"
    else if (accel.is_apple)
        "apple_accelerate_amx"
    else
        "simd_cpu";

    const sub = if (parsed_args.positional.len > 0) parsed_args.positional[0] else "list";

    if (std.mem.eql(u8, sub, "list")) {
        const cache_dir = registry.resolveCacheDir(allocator) catch |err| {
            return failCommand(stderr, "Failed to resolve model cache directory: {s}", .{@errorName(err)});
        };
        defer allocator.free(cache_dir);
        const active_default = registry.effectiveModelSpec(parsed_args.embed_model);

        if (parsed_args.format == .json) {
            var jbuf = mcp_mod.JsonBuf.init(allocator);
            defer jbuf.deinit();
            const w = &jbuf;
            try w.writeAll("{\"backend\":");
            try mcp_mod.writeJsonString(w, hw_backend);
            try w.writeAll(",\"cache_dir\":");
            try mcp_mod.writeJsonString(w, cache_dir);
            try w.writeAll(",\"default_model\":");
            try mcp_mod.writeJsonString(w, active_default);
            try w.writeAll(",\"models\":[");
            for (registry.presets, 0..) |p, idx| {
                if (idx > 0) try w.writeByte(',');
                const cpath = registry.presetCachedPath(allocator, &p) catch "";
                defer if (cpath.len > 0) allocator.free(cpath);
                const is_cached = cpath.len > 0 and registry.fileExistsNonEmpty(cpath);
                try w.writeAll("{\"name\":");
                try mcp_mod.writeJsonString(w, p.canonical_name);
                try w.print(",\"dimensions\":{d},\"size_bytes\":{d},\"cached\":{},\"is_reranker\":{},\"path\":", .{
                    p.dimensions,
                    p.approx_bytes,
                    is_cached,
                    p.is_reranker,
                });
                try mcp_mod.writeJsonString(w, cpath);
                try w.writeAll(",\"hf_repo\":");
                try mcp_mod.writeJsonString(w, p.hf_repo);
                try w.writeAll(",\"filename\":");
                try mcp_mod.writeJsonString(w, p.filename);
                try w.writeAll(",\"description\":");
                try mcp_mod.writeJsonString(w, p.description);
                try w.writeByte('}');
            }
            try w.writeAll("]}\n");
            try stdout.writeAll(jbuf.list.items);
            return;
        }

        try stdout.print("Native Embedding Engine\n", .{});
        try stdout.print("  Hardware backend: {s}\n", .{hw_backend});
        try stdout.print("  Cache directory:  {s}\n", .{cache_dir});
        try stdout.print("  Active default:   {s}\n\n", .{active_default});
        try stdout.writeAll("Presets:\n");
        for (registry.presets) |p| {
            const cpath = registry.presetCachedPath(allocator, &p) catch "";
            defer if (cpath.len > 0) allocator.free(cpath);
            const is_cached = cpath.len > 0 and registry.fileExistsNonEmpty(cpath);
            const mb: f64 = @as(f64, @floatFromInt(p.approx_bytes)) / (1024.0 * 1024.0);
            try stdout.print("  {s:<15} {d:>4}-d  {d:>5.1} MB  {s:<10}  {s}\n", .{
                p.canonical_name,
                p.dimensions,
                mb,
                if (is_cached) "[cached]" else "[remote]",
                p.description,
            });
        }
        try stdout.writeAll("\nPull a model with: lattice models pull [bge-small | minilm | hf://org/repo/model.gguf]\n");
        return;
    }

    if (std.mem.eql(u8, sub, "pull")) {
        const spec: ?[]const u8 = if (parsed_args.positional.len > 1)
            parsed_args.positional[1]
        else
            parsed_args.embed_model;
        const effective = registry.effectiveModelSpec(spec);
        if (parsed_args.format != .json) {
            try stderr.print("Resolving and loading embedding model '{s}'...\n", .{effective});
            stderr.flush() catch {};
        }
        const acquired = registry.acquireGlobalEngine(spec) catch |err| {
            return failCommand(stderr, "Failed to pull/load model '{s}': {s}", .{ effective, @errorName(err) });
        };

        if (parsed_args.format == .json) {
            var jbuf = mcp_mod.JsonBuf.init(allocator);
            defer jbuf.deinit();
            const w = &jbuf;
            try w.writeAll("{\"model\":");
            try mcp_mod.writeJsonString(w, effective);
            try w.writeAll(",\"path\":");
            try mcp_mod.writeJsonString(w, acquired.resolved_path);
            try w.writeAll(",\"backend\":");
            try mcp_mod.writeJsonString(w, acquired.engine.backendName());
            try w.print(",\"dimensions\":{d},\"layers\":{d}}}\n", .{
                acquired.engine.dimensions(),
                acquired.engine.model.hparams.block_count,
            });
            try stdout.writeAll(jbuf.list.items);
        } else {
            try stdout.print("Model ready: {s}\n", .{effective});
            try stdout.print("  Path:       {s}\n", .{acquired.resolved_path});
            try stdout.print("  Dimensions: {d}\n", .{acquired.engine.dimensions()});
            try stdout.print("  Layers:     {d}\n", .{acquired.engine.model.hparams.block_count});
            try stdout.print("  Backend:    {s}\n", .{acquired.engine.backendName()});
        }
        return;
    }

    if (std.mem.eql(u8, sub, "path")) {
        const spec: ?[]const u8 = if (parsed_args.positional.len > 1)
            parsed_args.positional[1]
        else
            parsed_args.embed_model;
        const resolved = registry.resolveModelPath(allocator, spec, false) catch |err| {
            return failCommand(stderr, "Model not cached locally ({s}). Run 'lattice models pull' first.", .{@errorName(err)});
        };
        defer allocator.free(resolved);
        try stdout.print("{s}\n", .{resolved});
        return;
    }

    return failCommand(stderr, "Unknown models subcommand '{s}'. Use: list, pull, or path.", .{sub});
}

fn cmdEmbed(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const text: []const u8 = if (parsed_args.positional.len > 0)
        parsed_args.positional[0]
    else if (parsed_args.query_string) |q|
        q
    else
        return failCommand(stderr, "Missing text to embed. Usage: lattice embed \"<text>\" [--model=<spec>]", .{});

    const registry = lattice.vector.model_registry;
    const effective = registry.effectiveModelSpec(parsed_args.embed_model);
    const acquired = registry.acquireGlobalEngine(parsed_args.embed_model) catch |err| {
        return failCommand(stderr, "Failed to load embedding model '{s}': {s}", .{ effective, @errorName(err) });
    };
    const vec = acquired.engine.embed(allocator, text) catch |err| {
        return failCommand(stderr, "Embedding inference failed: {s}", .{@errorName(err)});
    };
    defer allocator.free(vec);

    switch (parsed_args.format) {
        .json => {
            var jbuf = mcp_mod.JsonBuf.init(allocator);
            defer jbuf.deinit();
            const w = &jbuf;
            try w.writeAll("{\"model\":");
            try mcp_mod.writeJsonString(w, effective);
            try w.writeAll(",\"path\":");
            try mcp_mod.writeJsonString(w, acquired.resolved_path);
            try w.writeAll(",\"backend\":");
            try mcp_mod.writeJsonString(w, acquired.engine.backendName());
            try w.print(",\"dimensions\":{d},\"vector\":[", .{vec.len});
            for (vec, 0..) |v, i| {
                if (i > 0) try w.writeByte(',');
                try w.print("{d:.7}", .{v});
            }
            try w.writeAll("]}\n");
            try stdout.writeAll(jbuf.list.items);
        },
        .csv => {
            for (vec, 0..) |v, i| {
                if (i > 0) try stdout.writeByte(',');
                try stdout.print("{d:.7}", .{v});
            }
            try stdout.writeByte('\n');
        },
        .table => {
            try stdout.print("Model:      {s} ({s})\n", .{ effective, acquired.engine.backendName() });
            try stdout.print("Dimensions: {d}\n", .{vec.len});
            try stdout.writeAll("Preview:    [");
            const show = @min(vec.len, 8);
            for (vec[0..show], 0..) |v, i| {
                if (i > 0) try stdout.writeAll(", ");
                try stdout.print("{d:.5}", .{v});
            }
            if (vec.len > show) try stdout.print(", ... +{d} more", .{vec.len - show});
            try stdout.writeAll("]\n");
        },
    }
}

fn cmdRerank(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const query: []const u8 = if (parsed_args.query_string) |q|
        q
    else if (parsed_args.positional.len >= 2)
        parsed_args.positional[0]
    else
        return failCommand(stderr, "Usage: lattice rerank \"<query>\" \"<doc1>\" [\"<doc2>\" ...] [--model=<spec>]", .{});

    const docs: []const []const u8 = if (parsed_args.query_string != null)
        parsed_args.positional
    else
        parsed_args.positional[1..];
    if (docs.len == 0) {
        return failCommand(stderr, "Provide at least one candidate document to rerank.", .{});
    }

    const registry = lattice.vector.model_registry;
    const effective = registry.effectiveRerankModelSpec(parsed_args.embed_model);
    const acquired = registry.acquireGlobalRerankEngine(parsed_args.embed_model) catch |err| {
        return failCommand(stderr, "Failed to load reranker model '{s}': {s}", .{ effective, @errorName(err) });
    };

    const scores = try allocator.alloc(f32, docs.len);
    defer allocator.free(scores);
    acquired.engine.rerankBatch(allocator, query, docs, scores) catch |err| {
        return failCommand(stderr, "Cross-encoder reranking failed: {s}", .{@errorName(err)});
    };

    const RankedIdx = struct {
        index: usize,
        score: f32,
    };
    const order = try allocator.alloc(RankedIdx, docs.len);
    defer allocator.free(order);
    for (scores, 0..) |s, i| {
        order[i] = .{ .index = i, .score = s };
    }
    std.mem.sort(RankedIdx, order, {}, struct {
        fn desc(_: void, a: RankedIdx, b: RankedIdx) bool {
            if (a.score != b.score) return a.score > b.score;
            return a.index < b.index;
        }
    }.desc);

    switch (parsed_args.format) {
        .json => {
            var jbuf = mcp_mod.JsonBuf.init(allocator);
            defer jbuf.deinit();
            const w = &jbuf;
            try w.writeAll("{\"model\":");
            try mcp_mod.writeJsonString(w, effective);
            try w.writeAll(",\"backend\":");
            try mcp_mod.writeJsonString(w, acquired.engine.backendName());
            try w.print(",\"cross_encoder\":{},\"results\":[", .{acquired.engine.isCrossEncoder()});
            for (order, 0..) |item, rank| {
                if (rank > 0) try w.writeByte(',');
                try w.print("{{\"rank\":{d},\"index\":{d},\"score\":{d:.6},\"text\":", .{
                    rank + 1,
                    item.index,
                    item.score,
                });
                try mcp_mod.writeJsonString(w, docs[item.index]);
                try w.writeByte('}');
            }
            try w.writeAll("]}\n");
            try stdout.writeAll(jbuf.list.items);
        },
        .csv => {
            try stdout.writeAll("rank,index,score,text\n");
            for (order, 0..) |item, rank| {
                try stdout.print("{d},{d},{d:.6},{f}\n", .{
                    rank + 1,
                    item.index,
                    item.score,
                    std.json.fmt(docs[item.index], .{}),
                });
            }
        },
        .table => {
            try stdout.print("Model:   {s} ({s}, {s})\n", .{
                effective,
                acquired.engine.backendName(),
                if (acquired.engine.isCrossEncoder()) "cross-encoder" else "bi-encoder fallback",
            });
            try stdout.print("Query:   {s}\n\n", .{query});
            for (order, 0..) |item, rank| {
                try stdout.print("  #{d:<2} [{d:.4}] (doc {d}) {s}\n", .{
                    rank + 1,
                    item.score,
                    item.index,
                    docs[item.index],
                });
            }
        },
    }
}

// ============================================
// Incremental Directory / Repo Graph Indexer
// ============================================

fn buildCliIndexOptions(parsed_args: *const Args) lattice.graph.indexer.IndexOptions {
    const want_local = parsed_args.use_local_embed or parsed_args.embed_model != null;
    return .{
        .prune_deleted = !parsed_args.no_prune,
        .use_hash_embed = !want_local and parsed_args.use_hash_embed,
        .use_local_embed = want_local,
        .embed_model = parsed_args.embed_model,
    };
}

fn pathIsExistingDir(path: []const u8) bool {
    if (@hasDecl(std.Io, "Dir")) {
        var d = std.Io.Dir.cwd().openDir(compat.io, path, .{}) catch return false;
        d.close(compat.io);
        return true;
    } else {
        var d = std.fs.cwd().openDir(path, .{}) catch return false;
        d.close();
        return true;
    }
}

fn resolveIndexCliPaths(parsed_args: *const Args) ?struct { dir: []const u8, db_path: []const u8 } {
    if (parsed_args.dir_path) |dp| {
        if (parsed_args.positional.len >= 1) {
            return .{ .dir = dp, .db_path = parsed_args.positional[0] };
        }
        return null;
    }
    if (parsed_args.watch_dir) |wd| {
        if (parsed_args.positional.len >= 1) {
            return .{ .dir = wd, .db_path = parsed_args.positional[0] };
        }
        return null;
    }
    if (parsed_args.positional.len >= 2) {
        const a0 = parsed_args.positional[0];
        const a1 = parsed_args.positional[1];
        if (pathIsExistingDir(a0) and !pathIsExistingDir(a1)) {
            return .{ .dir = a0, .db_path = a1 };
        }
        if (pathIsExistingDir(a1) and !pathIsExistingDir(a0)) {
            return .{ .dir = a1, .db_path = a0 };
        }
        return .{ .dir = a0, .db_path = a1 };
    }
    return null;
}

fn writeIndexStatsOutput(
    allocator: std.mem.Allocator,
    stdout: anytype,
    format: args_mod.OutputFormat,
    dir_path: []const u8,
    db_path: []const u8,
    stats: lattice.graph.indexer.IndexStats,
) !void {
    const ms: f64 = @as(f64, @floatFromInt(stats.duration_ns)) / 1_000_000.0;
    switch (format) {
        .json => {
            var jbuf = mcp_mod.JsonBuf.init(allocator);
            defer jbuf.deinit();
            const w = &jbuf;
            try w.writeAll("{\"directory\":");
            try mcp_mod.writeJsonString(w, dir_path);
            try w.writeAll(",\"database\":");
            try mcp_mod.writeJsonString(w, db_path);
            try w.print(
                ",\"files_scanned\":{d},\"files_added\":{d},\"files_updated\":{d},\"files_unchanged\":{d},\"files_deleted\":{d},\"files_skipped\":{d},\"sections_created\":{d},\"symbols_created\":{d},\"links_created\":{d},\"embeddings_computed\":{d},\"duration_ms\":{d:.2}}}\n",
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
                    ms,
                },
            );
            try stdout.writeAll(jbuf.list.items);
        },
        .csv => {
            try stdout.writeAll("files_scanned,files_added,files_updated,files_unchanged,files_deleted,files_skipped,sections_created,symbols_created,links_created,embeddings_computed,duration_ms\n");
            try stdout.print(
                "{d},{d},{d},{d},{d},{d},{d},{d},{d},{d},{d:.2}\n",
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
                    ms,
                },
            );
        },
        .table => {
            try stdout.print("Indexed {s} -> {s} ({d:.1} ms)\n", .{ dir_path, db_path, ms });
            try stdout.print("  Files:      {d} scanned (+{d} added, ~{d} updated, ={d} unchanged, -{d} deleted, {d} skipped)\n", .{
                stats.files_scanned,
                stats.files_added,
                stats.files_updated,
                stats.files_unchanged,
                stats.files_deleted,
                stats.files_skipped,
            });
            try stdout.print("  Graph:      +{d} sections, +{d} symbols, +{d} cross-links", .{
                stats.sections_created,
                stats.symbols_created,
                stats.links_created,
            });
            if (stats.embeddings_computed > 0) {
                try stdout.print(", {d} embeddings\n", .{stats.embeddings_computed});
            } else {
                try stdout.writeByte('\n');
            }
        },
    }
    stdout.flush() catch {};
}

fn cmdIndex(
    io: std.Io,
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const resolved = resolveIndexCliPaths(parsed_args) orelse {
        return failCommand(
            stderr,
            "Usage: lattice index <directory> <db_path> [--watch] [--embed-model=<spec>] [--hash-embed] [--studio]",
            .{},
        );
    };

    var opts = openOptions(parsed_args, .read_write);
    opts.create = true;
    const db = Database.open(allocator, resolved.db_path, opts) catch |err| {
        return failOpen(stderr, resolved.db_path, err, parsed_args.enable_vector);
    };
    defer db.close();
    applyAutoCheckpoint(db, parsed_args);

    const idx_opts = buildCliIndexOptions(parsed_args);
    const initial_stats = db.indexDirectory(allocator, resolved.dir, idx_opts) catch |err| {
        return failCommand(stderr, "Failed to index directory '{s}': {s}", .{ resolved.dir, @errorName(err) });
    };

    try writeIndexStatsOutput(allocator, stdout, parsed_args.format, resolved.dir, resolved.db_path, initial_stats);

    const watch_active = parsed_args.watch or parsed_args.follow;
    if (!watch_active and !parsed_args.studio_enabled) return;

    var shared_rwlock: compat.RwLock = .{};
    var bg_studio: ?*studio_mod.BackgroundStudio = null;
    defer if (bg_studio) |bg| bg.stop();

    if (parsed_args.studio_enabled and watch_active) {
        bg_studio = studio_mod.BackgroundStudio.start(
            io,
            allocator,
            db,
            stderr,
            stderr,
            .{
                .host = parsed_args.host,
                .port = parsed_args.studio_port orelse parsed_args.port,
                .read_only = false,
                .open_browser = parsed_args.open_browser,
                .db_path = resolved.db_path,
                .embed_model = parsed_args.embed_model,
            },
            &shared_rwlock,
        ) catch |err| {
            return failCommand(stderr, "Failed to start co-hosted Lattice Studio: {s}", .{@errorName(err)});
        };
    } else if (parsed_args.studio_enabled) {
        try studio_mod.serve(io, allocator, db, stdout, stderr, .{
            .host = parsed_args.host,
            .port = parsed_args.studio_port orelse parsed_args.port,
            .read_only = false,
            .open_browser = parsed_args.open_browser,
            .db_path = resolved.db_path,
            .embed_model = parsed_args.embed_model,
        });
        return;
    }

    const watch_secs: u32 = if (parsed_args.interval_set) parsed_args.interval_secs else 3;
    try stderr.print("Watching '{s}' for changes every {d}s (Ctrl-C to stop)...\n", .{ resolved.dir, watch_secs });
    stderr.flush() catch {};

    while (true) {
        compat.sleep(@as(u64, watch_secs) * std.time.ns_per_s);
        shared_rwlock.lock();
        const pass_res = db.indexDirectory(allocator, resolved.dir, idx_opts);
        shared_rwlock.unlock();
        if (pass_res) |st| {
            if (st.files_added > 0 or st.files_updated > 0 or st.files_deleted > 0) {
                try writeIndexStatsOutput(allocator, stdout, parsed_args.format, resolved.dir, resolved.db_path, st);
            }
        } else |_| {}
    }
}

fn cmdDocs(
    allocator: std.mem.Allocator,
    stdout: anytype,
    stderr: anytype,
    parsed_args: *const Args,
) !void {
    const sub = if (parsed_args.positional.len > 0) parsed_args.positional[0] else "overview";

    if (std.ascii.eqlIgnoreCase(sub, "install-skill") or std.ascii.eqlIgnoreCase(sub, "skill")) {
        const target_dir = if (parsed_args.output) |o|
            o
        else if (parsed_args.dir_path) |d|
            d
        else if (parsed_args.positional.len > 1)
            parsed_args.positional[1]
        else
            ".agents/skills/latticedb";

        agent_docs.installSkill(target_dir) catch |err| {
            return failCommand(stderr, "Failed to install LatticeDB skill into '{s}': {s}", .{ target_dir, @errorName(err) });
        };
        if (parsed_args.format == .json) {
            var jbuf = mcp_mod.JsonBuf.init(allocator);
            defer jbuf.deinit();
            const w = &jbuf;
            try w.writeAll("{\"status\":\"installed\",\"skill\":\"latticedb\",\"directory\":");
            try mcp_mod.writeJsonString(w, target_dir);
            try w.writeAll("}\n");
            try stdout.writeAll(jbuf.list.items);
        } else {
            try stdout.print("Installed LatticeDB agent skill -> {s}/SKILL.md (+ {d} SDK/Cypher reference files)\n", .{
                target_dir,
                agent_docs.Topic.reference_topics.len,
            });
        }
        stdout.flush() catch {};
        return;
    }

    if (std.ascii.eqlIgnoreCase(sub, "list") or std.ascii.eqlIgnoreCase(sub, "topics")) {
        if (parsed_args.format == .json) {
            var jbuf = mcp_mod.JsonBuf.init(allocator);
            defer jbuf.deinit();
            const w = &jbuf;
            try w.writeAll("{\"version\":");
            try mcp_mod.writeJsonString(w, VERSION);
            try w.writeAll(",\"topics\":[");
            for (agent_docs.Topic.all, 0..) |t, idx| {
                if (idx > 0) try w.writeByte(',');
                try w.writeAll("{\"topic\":");
                try mcp_mod.writeJsonString(w, t.slug());
                try w.writeAll(",\"title\":");
                try mcp_mod.writeJsonString(w, t.title());
                try w.writeAll(",\"summary\":");
                try mcp_mod.writeJsonString(w, t.summary());
                try w.writeByte('}');
            }
            try w.writeAll("]}\n");
            try stdout.writeAll(jbuf.list.items);
        } else {
            try stdout.print("LatticeDB v{s} Agent & Developer Reference Topics:\n\n", .{VERSION});
            for (agent_docs.Topic.all) |t| {
                try stdout.print("  {s:<12} {s}\n", .{ t.slug(), t.summary() });
            }
            try stdout.writeAll("  all          Print every topic concatenated in one Markdown stream\n");
            try stdout.writeAll("  install-skill [dir]  Write SKILL.md + references/*.md (default: .agents/skills/latticedb)\n");
        }
        stdout.flush() catch {};
        return;
    }

    if (std.ascii.eqlIgnoreCase(sub, "all") or std.ascii.eqlIgnoreCase(sub, "full")) {
        if (parsed_args.format == .json) {
            var jbuf = mcp_mod.JsonBuf.init(allocator);
            defer jbuf.deinit();
            const w = &jbuf;
            try w.writeAll("{\"version\":");
            try mcp_mod.writeJsonString(w, VERSION);
            try w.writeAll(",\"topics\":{");
            for (agent_docs.Topic.all, 0..) |t, idx| {
                if (idx > 0) try w.writeByte(',');
                try mcp_mod.writeJsonString(w, t.slug());
                try w.writeByte(':');
                try mcp_mod.writeJsonString(w, t.markdown());
            }
            try w.writeAll("}}\n");
            try stdout.writeAll(jbuf.list.items);
        } else {
            for (agent_docs.Topic.all, 0..) |t, idx| {
                if (idx > 0) try stdout.writeAll("\n---\n\n");
                try stdout.writeAll(t.markdown());
            }
        }
        stdout.flush() catch {};
        return;
    }

    const topic = agent_docs.Topic.fromString(sub) orelse {
        return failCommand(
            stderr,
            "Unknown docs topic '{s}'. Available topics: overview, cypher, python, typescript, java, go, swift, dotnet, all, list, install-skill",
            .{sub},
        );
    };

    if (parsed_args.format == .json) {
        var jbuf = mcp_mod.JsonBuf.init(allocator);
        defer jbuf.deinit();
        const w = &jbuf;
        try w.writeAll("{\"version\":");
        try mcp_mod.writeJsonString(w, VERSION);
        try w.writeAll(",\"topic\":");
        try mcp_mod.writeJsonString(w, topic.slug());
        try w.writeAll(",\"title\":");
        try mcp_mod.writeJsonString(w, topic.title());
        try w.writeAll(",\"markdown\":");
        try mcp_mod.writeJsonString(w, topic.markdown());
        try w.writeAll("}\n");
        try stdout.writeAll(jbuf.list.items);
    } else {
        try stdout.writeAll(topic.markdown());
    }
    stdout.flush() catch {};
}

// ============================================
// Help and Version
// ============================================

fn printVersion(writer: anytype) void {
    writer.print("LatticeDB v{s}\n", .{VERSION}) catch {};
    writer.print("Format version: {d}\n", .{lattice.core.types.FORMAT_VERSION}) catch {};
}

fn printUsage(writer: anytype) void {
    writer.writeAll(
        \\LatticeDB - Embedded knowledge graph database
        \\
        \\Usage: lattice <command> [options] [path]
        \\
        \\Commands:
        \\  Database:
        \\    create <path>       Create a new database
        \\    info <path>         Show database information
        \\    compact <path>      Reclaim free pages from physical EOF
        \\    checkpoint <path>   Flush pending writes and reset the WAL
        \\    changefeed <path>   Show or trim the changefeed (__lattice_changes)
        \\    backup <path>       Copy to another file, database stays open
        \\    snapshot <subcmd>   Create/apply incremental LSM1 manifests & LSD1 binary deltas
        \\    replicate <path>    Ship changes to a directory, once or continuously
        \\    restore <dir>       Rebuild a database from what replication shipped
        \\    check <path>        Verify main database file checksums
        \\
        \\  Query:
        \\    query <path>        Interactive Cypher REPL
        \\    exec <path>         Execute a single query
        \\
        \\  Import/Export:
        \\    import <path>       Import data from JSON/JSONL/CSV, Turtle/N-Triples
        \\    export <path>       Export data to JSON/JSONL/CSV/DOT, Turtle/N-Triples
        \\    dump <path>         Dump full database as canonical JSON
        \\
        \\  Introspection:
        \\    labels <path>       List all node labels
        \\    types <path>        List all edge types
        \\    schema <path>       Show inferred schema
        \\    count <path>        Show node/edge counts
        \\    metrics <path>      Export engine metrics (table, json, prometheus)
        \\
        \\  Agents & Studio:
        \\    index <dir> <path>  Incrementally index a repo or Markdown vault into a graph
        \\    mcp <path>          Run Model Context Protocol (MCP) server over stdio
        \\    studio <path>       Launch local visual inspector in your browser
        \\    docs [topic]        Print LLM/agent Cypher & SDK cheat sheets or install skill
        \\
        \\  Local Embeddings & Reranking:
        \\    models [list|pull]  List or pull native GGUF embedding/reranker models
        \\    embed "<text>"      Generate a vector embedding locally (Accelerate/Metal/SIMD)
        \\    rerank "<q>" "<d>"  Score candidate texts locally with native cross-encoder
        \\
        \\  Utility:
        \\    update              Update the local LatticeDB installation
        \\    version             Show version information
        \\    help                Show this help message
        \\
        \\Options:
        \\  --format=<fmt>        Output format: table, json, csv (default: table)
        \\  --enable-vector       Create a vector index. A database that has one
        \\                        opens with it without this flag. The
        \\                        --vector-* options need it.
        \\  --vector-dims=<n>     Vector dimensions, 1..4096 (default for create: 128)
        \\  --vector-metric=<m>   With create: cosine, euclidean or dot_product
        \\                        (default: cosine)
        \\  --enable-fts          Enable full-text search (default: on)
        \\  --no-fts              Disable full-text search
        \\  --cache-size=<mb>     Buffer pool size in MB (default: LATTICE_BUFFER_POOL_MB, else 64)
        \\  --page-size=<bytes>   Page size in bytes, 4096..65535 (default: 4096)
        \\  --auto-checkpoint=<n> Checkpoint after n log frames, 0 for never during
        \\                        the command (default: LATTICE_AUTO_CHECKPOINT_FRAMES,
        \\                        else an eighth of the cache, 1000 to 16384 frames;
        \\                        2048 with the 64 MB cache). Closing still checkpoints.
        \\  --file=<path>         Input/output file for import/export
        \\  --query=<cypher>      Query string for exec command
        \\  --no-lock             Skip the file lock, for filesystems without one
        \\  --encryption-key=<k>  Secret/passphrase for XChaCha20-Poly1305 encrypted-at-rest
        \\                        vaults (or set LATTICE_ENCRYPTION_KEY)
        \\  --changefeed=<policy> How much of the changefeed to keep: all, off,
        \\                        last:<events> or age:<duration> (7d, 12h, 30m).
        \\                        Recorded in the file; a writing command sets it.
        \\  -h, --help            Show help for a command
        \\  -v, --version         Show version
        \\
        \\Examples:
        \\  lattice create mydb.lattice --enable-vector --vector-dims=384
        \\  lattice query mydb.lattice
        \\  lattice exec mydb.lattice --query="MATCH (n) RETURN n LIMIT 10"
        \\  lattice count mydb.lattice --format=json
        \\  lattice check mydb.lattice
        \\  lattice export mydb.lattice --file=backup.json
        \\  lattice update
        \\
    ) catch {};
}

fn printCommandHelp(writer: anytype, command: Command) void {
    switch (command) {
        .create => writer.writeAll(
            \\Usage: lattice create <path> [options]
            \\
            \\Create a new LatticeDB database file.
            \\
            \\Options:
            \\  --enable-vector       Enable HNSW vector index (the --vector-*
            \\                        options below need it)
            \\  --vector-dims=<n>     Vector dimensions (default: 128, max: 4096)
            \\  --vector-metric=<m>   Distance: cosine, euclidean or dot_product
            \\                        (negative dot product) (default: cosine)
            \\  --vector-m=<n>        HNSW connections per node, 2..32 (default: 16)
            \\  --vector-ef-construction=<n>
            \\                        HNSW build candidate list, 1..4096 (default: 200)
            \\  --enable-fts          Enable BM25 full-text search (default: on)
            \\  --no-fts              Disable full-text search
            \\  --cache-size=<mb>     Buffer pool size in MB (default: LATTICE_BUFFER_POOL_MB, else 64)
            \\  --page-size=<bytes>   Page size in bytes (default: 4096)
            \\  --encryption-key=<k>  Encrypt database and WAL at rest with XChaCha20-Poly1305
            \\                        (or set LATTICE_ENCRYPTION_KEY)
            \\
            \\Examples:
            \\  lattice create mydb.lattice
            \\  lattice create embeddings.lattice --enable-vector --vector-dims=1536
            \\
            \\The vector index's configuration is stored in the database, and
            \\later commands open the index with it without any vector flags.
            \\
        ) catch {},
        .update => writer.writeAll(
            \\Usage: lattice update
            \\
            \\Update the local LatticeDB installation to the latest release.
            \\The updater streams download and install progress directly to
            \\the terminal.
            \\
        ) catch {},
        .mcp => writer.writeAll(
            \\Usage: lattice mcp [<path>] [options]
            \\
            \\Run a Model Context Protocol (MCP) JSON-RPC 2.0 server over stdio.
            \\When <path> is omitted with --memory or --watch <dir>, defaults to
            \\<watch_dir>/.lattice/memory.ltdb (or .lattice/memory.ltdb) and creates
            \\missing parent directories automatically.
            \\
            \\Options:
            \\  --memory              Turnkey agent memory mode (auto-creates database and
            \\                        Memory(key), Memory(text) FTS, Entity(name) + FTS indexes)
            \\  --watch <dir>         Index <dir> on startup and watch for live repo changes
            \\  --watch-interval-ms=<ms>
            \\                        Watcher polling interval in milliseconds (default: 2000)
            \\  --print-config <ed>   Print ready-to-paste MCP config for claude, cursor,
            \\                        codex, or zed and exit
            \\  --embed-model=<spec>  Enable native local GGUF embeddings for memories,
            \\                        recall, vector search, and entity resolution
            \\                        (e.g. bge-small, minilm, or path/to/model.gguf)
            \\  --studio              Co-host Lattice Studio visual inspector in-process
            \\                        on the same open database (default port: 7474)
            \\  --studio-port=<n>     Co-host Lattice Studio on port <n> (0 for ephemeral)
            \\  --host=<addr>         Studio bind address when co-hosted (default: 127.0.0.1)
            \\  --open                Open co-hosted Studio in your default browser
            \\  --read-only           Serve read-only tools and reject write queries
            \\  --enable-vector       Create a global vector index if the database has none
            \\  --vector-dims=<n>     Dimensions for a new global vector index
            \\  --cache-size=<mb>     Buffer pool size in MB
            \\  --no-lock             Skip the file lock, for filesystems without one
            \\
            \\Examples:
            \\  lattice mcp --memory --watch .
            \\  lattice mcp --memory --watch . --print-config claude
            \\  lattice mcp /path/to/memory.ltdb --embed-model=bge-small --studio
            \\
        ) catch {},
        .models => writer.writeAll(
            \\Usage: lattice models [list | pull [spec] | path [spec]] [options]
            \\
            \\Manage native GGUF BERT-family embedding models cached locally in
            \\~/.cache/latticedb/models (or $LATTICE_MODEL_CACHE_DIR).
            \\
            \\Subcommands:
            \\  list                  Show built-in presets, cache status, and GPU/SIMD backend
            \\  pull [spec]           Download (if needed), SHA-256 verify, and warm-load a model
            \\  path [spec]           Print the resolved local file path for a cached model
            \\
            \\Options:
            \\  --model=<spec>        Model alias (bge-small, minilm, bge-small-f16),
            \\                        hf://org/repo/file.gguf, https://..., or local .gguf path
            \\  --format=<fmt>        Output format: table (default) or json
            \\
            \\Environment:
            \\  LATTICE_EMBED_MODEL       Default model spec (default: bge-small)
            \\  LATTICE_MODEL_CACHE_DIR   Custom local cache directory
            \\  LATTICE_MODEL_BASE_URL    Custom self-hosted mirror tried before HuggingFace
            \\  HF_ENDPOINT / HF_TOKEN    Custom HuggingFace mirror or bearer token
            \\
        ) catch {},
        .embed => writer.writeAll(
            \\Usage: lattice embed "<text>" [options]
            \\
            \\Generate an L2-normalized embedding vector locally using LatticeDB's
            \\native GGUF execution engine (Apple Accelerate AMX, Metal GPU, or SIMD).
            \\
            \\Options:
            \\  --model=<spec>        Model alias (default: bge-small), hf://..., or .gguf path
            \\  --format=<fmt>        Output format: table (preview), json (full vector), or csv
            \\
            \\Examples:
            \\  lattice embed "write-ahead log crash recovery"
            \\  lattice embed "graph personalized pagerank" --model=minilm --format=json
            \\
        ) catch {},
        .rerank => writer.writeAll(
            \\Usage: lattice rerank "<query>" "<doc1>" ["<doc2>" ...] [options]
            \\
            \\Score and rank candidate texts against a query locally in [0.0, 1.0]
            \\using LatticeDB's native GGUF cross-encoder sequence-classification engine
            \\(Apple Accelerate AMX, Metal GPU, or SIMD).
            \\
            \\Options:
            \\  --model=<spec>        Model alias (default: ms-marco-minilm or $LATTICE_RERANK_MODEL),
            \\                        hf://..., or local .gguf path
            \\  --format=<fmt>        Output format: table (default), json, or csv
            \\
            \\Examples:
            \\  lattice rerank "how does crash recovery work?" "ARIES WAL redo pass" "pasta recipe"
            \\  lattice rerank "graph pagerank" "Forward-Push PPR" "B+Tree split" --format=json
            \\
        ) catch {},
        .index => writer.writeAll(
            \\Usage: lattice index <directory> <db_path> [options]
            \\
            \\Incrementally index a directory, multi-language codebase, or Markdown/Obsidian
            \\vault into a LatticeDB knowledge graph (:Document, :Section, :Symbol) with
            \\automatic BM25 full-text indexes, cross-file :LINKS_TO / :IMPORTS / :MENTIONS
            \\relationships, and optional HNSW vector embeddings.
            \\
            \\Unchanged files are skipped in O(1) via SHA-256 content digests.
            \\
            \\Options:
            \\  --embed-model=<spec>  Compute native GGUF embeddings (bge-small, minilm, or .gguf)
            \\  --local-embed         Enable native GGUF embeddings with the default model
            \\  --hash-embed          Compute zero-model deterministic hash embeddings
            \\  --no-prune            Keep Document nodes whose files were deleted on disk
            \\  --watch               Re-index incrementally on an interval
            \\  --interval=<seconds>  Polling interval for --watch (default: 3)
            \\  --studio              Co-host Lattice Studio visual graph inspector
            \\  --studio-port=<n>     HTTP port for co-hosted Lattice Studio (default: 7474)
            \\  --open                Open Lattice Studio automatically in your browser
            \\  --format=<fmt>        Output format: table (default), json, or csv
            \\
            \\Examples:
            \\  lattice index ./docs knowledge.ltdb --hash-embed
            \\  lattice index ./src repo.ltdb --embed-model=bge-small --watch --studio --open
            \\
        ) catch {},
        .docs => writer.writeAll(
            \\Usage: lattice docs [topic | list | all | install-skill [dir]] [options]
            \\
            \\Print concise, version-matched Cypher and SDK reference guides designed for
            \\AI coding agents and developers, or install the official LatticeDB Agent Skill
            \\into a project workspace.
            \\
            \\Topics:
            \\  overview              Mental model + LatticeDB vs Neo4j/SQL guardrails (default)
            \\  cypher                Cypher syntax, <=>, @@, embed(), rerank(), AS OF, CALL procedures
            \\  python                Python SDK (latticedb) contract & recipes
            \\  typescript            TypeScript / Node.js SDK (@hajewski/latticedb) contract & recipes
            \\  java                  Java 17+ SDK (org.latticedb:latticedb) contract & recipes
            \\  go                    Go SDK (bindings/go) contract & recipes
            \\  swift                 Swift 6 SDK (latticedb-swift) contract & recipes
            \\  all                   Print all topics in a single Markdown stream
            \\  list                  List available topics
            \\  install-skill [dir]   Write SKILL.md + references/*.md (default: .agents/skills/latticedb)
            \\
            \\Options:
            \\  --output=<dir>        Target directory for install-skill
            \\  --format=<fmt>        Output format: table/markdown (default) or json
            \\
            \\Examples:
            \\  lattice docs
            \\  lattice docs cypher
            \\  lattice docs java
            \\  lattice docs install-skill
            \\  lattice docs install-skill .claude/skills/latticedb
            \\
        ) catch {},
        .studio => writer.writeAll(
            \\Usage: lattice studio <path> [options]
            \\
            \\Launch the embedded Lattice Studio visual property-graph, Cypher,
            \\vector, changefeed, and GraphRAG Personalized PageRank inspector.
            \\
            \\Options:
            \\  --port=<n>            HTTP port to listen on (default: 7474, 0 for ephemeral)
            \\  --host=<addr>         Bind address (default: 127.0.0.1)
            \\  --open                Open Studio automatically in your default browser
            \\  --read-only           Open database read-only and disable all mutations
            \\  --create              Create <path> if it does not exist yet
            \\  --cache-size=<mb>     Buffer pool size in MB
            \\  --no-lock             Skip the file lock, for filesystems without one
            \\
            \\Examples:
            \\  lattice studio mydb.lattice --open
            \\  lattice studio memory.ltdb --create --port=8080
            \\  lattice studio prod-snapshot.lattice --read-only
            \\
        ) catch {},
        .metrics => writer.writeAll(
            \\Usage: lattice metrics <path> [options]
            \\
            \\Export storage, buffer pool, WAL, query cache, and stream consumer-lag
            \\telemetry for a database file.
            \\
            \\Options:
            \\  --format=<fmt>        Output format: table (default), json, csv, prometheus
            \\  --no-lock             Skip the file lock, for filesystems without one
            \\
            \\Examples:
            \\  lattice metrics mydb.lattice
            \\  lattice metrics mydb.lattice --format=prometheus
            \\  lattice metrics mydb.lattice --format=json
            \\
        ) catch {},
        .query => writer.writeAll(
            \\Usage: lattice query <path>
            \\
            \\Start an interactive Cypher query shell.
            \\
            \\Options:
            \\  --enable-vector       Create a vector index if the database has
            \\                        none (needs --vector-dims). A database with
            \\                        one opens with it without this flag.
            \\  --vector-dims=<n>     Dimensions for a new index, or for a 0.16.0
            \\                        database whose dimensions cannot be read
            \\
            \\REPL Commands:
            \\  .help                 Show REPL help
            \\  .labels               List all node labels
            \\  .types                List all edge types
            \\  .schema               Show inferred schema
            \\  .format <table|json|csv>  Set output format
            \\  .timing on|off        Toggle query timing
            \\  .exit, .quit          Exit the REPL
            \\
            \\Example:
            \\  lattice query mydb.lattice
            \\
        ) catch {},
        .snapshot => snapshot_cmd.printUsage(writer) catch {},
        .backup => writer.writeAll(
            \\Usage: lattice backup <path> --file=<destination>
            \\
            \\Copy a database to another file. The source stays open and usable
            \\afterwards; you do not have to stop anything first.
            \\
            \\Pending writes are flushed into the file before the copy starts, so
            \\the destination is a complete database on its own and needs no
            \\write-ahead log beside it.
            \\
            \\The copy is written next to the destination and renamed into place
            \\once it is complete, so an interrupted backup does not leave a
            \\partial file that looks usable.
            \\
            \\Options:
            \\  --file=<path>         Where to write the copy
            \\  --format=<fmt>        Output format: table, json, csv
            \\  --enable-vector       Create a vector index if the database has
            \\                        none (needs --vector-dims). A database with
            \\                        one opens with it without this flag.
            \\  --vector-dims=<n>     Dimensions for a new index, or for a 0.16.0
            \\                        database whose dimensions cannot be read
            \\
            \\Example:
            \\  lattice backup mydb.lattice --file=/backups/mydb-$(date +%F).lattice
            \\
        ) catch {},
        .replicate => writer.writeAll(
            \\Usage: lattice replicate <path> --to=<directory> [options]
            \\
            \\Ship a database's changes into a directory, so a disk failure costs
            \\you the last few seconds rather than everything since your last
            \\manual copy.
            \\
            \\The first pass writes a full snapshot. Every pass after that copies
            \\only the write-ahead log frames that have appeared since, which is
            \\why running it often is cheap. A pass with nothing to ship is normal
            \\and is not an error.
            \\
            \\Whenever the write-ahead log is reset, frame numbering restarts and
            \\a new generation begins with a fresh snapshot. Older generations are
            \\left in place, because restoring to a point inside one still needs
            \\its frames.
            \\
            \\A process that writes and then closes the database folds the log
            \\into the file and resets it, so the pass after it starts a new
            \\generation. A pass with nothing changed ships nothing.
            \\
            \\Each pass opens the database for writing, which takes the file lock,
            \\and closes it again. A single run fails if another process has the
            \\database open. With --follow, other processes can use the database
            \\between passes, and a pass that finds it open elsewhere is skipped
            \\until the next interval. To replicate a database your application
            \\keeps open, call replicateTo on your own handle instead.
            \\
            \\Options:
            \\  --to=<directory>      Where to ship to, created if missing
            \\  --follow              Keep running, shipping on an interval
            \\  --interval=<seconds>  With --follow, how long to wait between passes
            \\                        (default 10)
            \\  --format=<fmt>        Output format: table, json, csv
            \\  --enable-vector       Create a vector index if the database has
            \\                        none (needs --vector-dims). A database with
            \\                        one opens with it without this flag.
            \\  --vector-dims=<n>     Dimensions for a new index, or for a 0.16.0
            \\                        database whose dimensions cannot be read
            \\
            \\Examples:
            \\  lattice replicate mydb.lattice --to=/mnt/backup/mydb
            \\  lattice replicate mydb.lattice --to=/mnt/backup/mydb --follow --interval=30
            \\
        ) catch {},
        .restore => writer.writeAll(
            \\Usage: lattice restore <directory> --output=<path> [options]
            \\
            \\Rebuild a database from a directory that lattice replicate has been
            \\shipping to.
            \\
            \\The snapshot is copied, the changes shipped after it are replayed on
            \\top the same way recovery replays them, and the result is folded into
            \\a single file. What you get back is a database you can open, copy, or
            \\move on its own.
            \\
            \\With --at you get the state as of a moment in the past. What that
            \\lands on is the last replication pass at or before the moment you
            \\asked for, so whatever interval you replicate on is also how precisely
            \\you can rewind. Times are read as UTC.
            \\
            \\Options:
            \\  --output=<path>       Where to write the restored database
            \\  --at=<time>           Restore as of this moment, UTC
            \\  --force               Overwrite whatever is at the output path
            \\  --format=<fmt>        Output format: table, json, csv
            \\
            \\Examples:
            \\  lattice restore /mnt/backup/social --output=recovered.lattice
            \\  lattice restore /mnt/backup/social --output=recovered.lattice --at="2026-08-25T14:00:00Z"
            \\
        ) catch {},
        .changefeed => writer.writeAll(
            \\Usage: lattice changefeed <path> [options]
            \\
            \\Show the changefeed (__lattice_changes): its retention policy, how
            \\many events it holds and their sequence numbers.
            \\
            \\The file records the policy. Every event is kept unless a policy
            \\says otherwise. Retention drops the oldest events as the database
            \\checkpoints, a bounded number at a time; --trim applies it in full.
            \\
            \\Options:
            \\  --changefeed=<policy> Set the policy: all, off, last:<events>, or
            \\                        age:<duration> with ms, s, m, h or d
            \\  --trim                Drop what the policy no longer keeps, now
            \\  --format=<fmt>        Output format: table, json, csv
            \\
            \\A reader that asks for the events after one that has been dropped
            \\gets an error rather than a silent gap. With the policy off, no
            \\events are written and reading the changefeed is an error.
            \\
            \\Examples:
            \\  lattice changefeed mydb.lattice
            \\  lattice changefeed mydb.lattice --changefeed=age:30d --trim
            \\  lattice changefeed mydb.lattice --changefeed=all
            \\
        ) catch {},
        .checkpoint => writer.writeAll(
            \\Usage: lattice checkpoint <path> [options]
            \\
            \\Flush pending writes into the database file and reset the
            \\write-ahead log. Use this to bound WAL growth on a database that
            \\stays open for a long time, or to reach a clean point before
            \\copying the file.
            \\
            \\Unlike compact, this does not move or reclaim pages. The database
            \\file does not shrink; the WAL does.
            \\
            \\Options:
            \\  --format=<fmt>        Output format: table, json, csv
            \\  --enable-vector       Create a vector index if the database has
            \\                        none (needs --vector-dims). A database with
            \\                        one opens with it without this flag.
            \\  --vector-dims=<n>     Dimensions for a new index, or for a 0.16.0
            \\                        database whose dimensions cannot be read
            \\
            \\Example:
            \\  lattice checkpoint mydb.lattice
            \\
        ) catch {},
        .compact => writer.writeAll(
            \\Usage: lattice compact <path> [options]
            \\
            \\Flush durable state, rebuild the retained freelist, and truncate
            \\contiguous free pages from the physical end of the database.
            \\Live pages are never relocated.
            \\
            \\Options:
            \\  --format=<fmt>        Output format: table, json, csv
            \\  --enable-vector       Create a vector index if the database has
            \\                        none (needs --vector-dims). A database with
            \\                        one opens with it without this flag.
            \\  --vector-dims=<n>     Dimensions for a new index, or for a 0.16.0
            \\                        database whose dimensions cannot be read
            \\  --upgrade-indexes     First rebuild property indexes an older
            \\                        release created (equality only) so they
            \\                        answer ranges and sorting. 0.16.0 cannot
            \\                        open the file afterwards.
            \\  --upgrade-id-keys     First convert a database created before
            \\                        format 5 to big-endian id keys, the layout
            \\                        a new database has. The upgrade is written
            \\                        to a copy, checked against the original,
            \\                        and only then put in its place. One-way:
            \\                        0.18 and earlier cannot open the result,
            \\                        and the file gets a new id, so replication
            \\                        has to start again in a new directory.
            \\  --apply               Go ahead with --upgrade-id-keys. Without
            \\                        it the command says what the upgrade costs
            \\                        and changes nothing.
            \\
            \\Examples:
            \\  lattice compact mydb.lattice
            \\  lattice compact mydb.lattice --upgrade-id-keys --apply
            \\
        ) catch {},
        .check => writer.writeAll(
            \\Usage: lattice check <path> [options]
            \\
            \\Open the main database file read-only and verify the stored
            \\ per-page checksums, vector tiers, and content-addressed blob integrity.
            \\
            \\Options:
            \\  --format=<fmt>        Output format: table, json, csv
            \\
            \\Notes:
            \\  A sibling <path>-wal file is reported if present, but WAL
            \\  frames are not currently validated by this command.
            \\
            \\Example:
            \\  lattice check mydb.lattice
            \\
        ) catch {},
        .blobs => writer.writeAll(
            \\Usage: lattice blobs gc <path> [options]
            \\
            \\Repack fragmented (<50% live) content-addressed blob chunks without
            \\rewriting any graph node or edge records.
            \\
            \\Options:
            \\  --format=<fmt>        Output format: table, json, csv
            \\  --encryption-key=<k>  Vault passphrase (or LATTICE_ENCRYPTION_KEY)
            \\
            \\Example:
            \\  lattice blobs gc mydb.lattice
            \\
        ) catch {},
        .exec => writer.writeAll(
            \\Usage: lattice exec <path> --query="<cypher>" [options]
            \\
            \\Execute a single Cypher query and exit.
            \\
            \\Options:
            \\  --query=<cypher>      The Cypher query to execute
            \\  --file=<path>         Read query from file instead
            \\  --format=<fmt>        Output format: table, json, csv
            \\  --enable-vector       Create a vector index if the database has
            \\                        none (needs --vector-dims). A database with
            \\                        one opens with it without this flag.
            \\  --vector-dims=<n>     Dimensions for a new index, or for a 0.16.0
            \\                        database whose dimensions cannot be read
            \\
            \\Examples:
            \\  lattice exec mydb.lattice --query="MATCH (n) RETURN count(n)"
            \\  lattice exec mydb.lattice --file=query.cypher --format=json
            \\
        ) catch {},
        .import => writer.writeAll(
            \\Usage: lattice import <path> --file=<input> [options]
            \\
            \\Import data from JSON, JSONL, or CSV files, such as those export writes,
            \\or RDF in Turtle or N-Triples.
            \\
            \\Options:
            \\  --file=<path>         Input file (.json, .jsonl, .csv, .ttl, .nt)
            \\  --batch-size=<n>      Commit every N items (default: 1000)
            \\  --on-error=skip       Skip invalid records instead of aborting
            \\  --enable-vector       Create a vector index if the database has
            \\                        none (needs --vector-dims). A database with
            \\                        one opens with it without this flag.
            \\  --vector-dims=<n>     Dimensions for a new index, or for a 0.16.0
            \\                        database whose dimensions cannot be read
            \\
            \\A JSON export records the vector index its vectors came from:
            \\dimensions, metric, M and ef_construction. With --enable-vector, a
            \\database that has no vector index gets one with those settings
            \\(--vector-dims wins over the file's dimensions); one that has an
            \\index keeps it. JSONL and CSV exports cannot record them: pass
            \\--vector-dims, and create the database with `lattice create` first
            \\if the metric or HNSW settings are not the defaults.
            \\
            \\Without --on-error=skip, the import stops at the first invalid record
            \\and says which it was; batches committed before it are kept. With it,
            \\each record is committed on its own, an invalid one is left out whole,
            \\and each one left out is listed.
            \\
            \\JSON format:
            \\  {"nodes": [...], "edges": [...]}
            \\
            \\CSV format (nodes):
            \\  _id,_labels,name,age
            \\  n1,"Person;Employee",Alice,30
            \\
            \\CSV format (edges):
            \\  _source,_target,_type,since
            \\  n1,n2,KNOWS,2020
            \\
            \\RDF (Turtle .ttl, N-Triples .nt):
            \\  Each IRI becomes a node labelled Resource with an iri property, found
            \\  again by the index Resource(iri) the import declares; literals become
            \\  properties, other objects edges, rdf:type labels. Names are
            \\  <prefix>_<local>, such as foaf_name; the table of names and prefixes
            \\  is kept in the database for export. A record is one statement: an
            \\  invalid one is left out whole, and --batch-size counts triples,
            \\  committed at the end of a statement. A Turtle syntax error stops
            \\  the import; in N-Triples, --on-error=skip goes on at the next line.
            \\
            \\  --format=turtle|ntriples   The syntax, when the extension does not say
            \\  --base=<iri>               Base for relative IRIs (default: the file's
            \\                             file:// URL)
            \\  --rdf-types=<mode>         rdf:type as labels, edges, or auto: labels
            \\                             unless there are over 1000 classes (default)
            \\  --rdf-lang=<tag>           Language whose strings take the plain name;
            \\                             others get <name>_<tag> (default: en)
            \\  --rdf-decimal=<mode>       xsd:decimal as float when that is exact, else
            \\                             string (float, default), or always string
            \\  --rdf-vectors=omit         Leave lattice:vector values out
            \\  --rdf-fts=<names>          Declare full-text indexes on these
            \\                             properties of Resource (comma-separated)
            \\
            \\Examples:
            \\  lattice import mydb.lattice --file=data.json
            \\  lattice import mydb.lattice --file=skos.ttl --rdf-fts=skos_prefLabel
            \\
        ) catch {},
        .@"export" => writer.writeAll(
            \\Usage: lattice export <path> --file=<output> [options]
            \\
            \\Export data to JSON, JSONL, CSV, or DOT files, or RDF in Turtle or
            \\N-Triples.
            \\
            \\Vectors are exported with their nodes. A JSON export (and dump) also
            \\records the vector index's dimensions, metric, M and ef_construction,
            \\which an import that creates an index uses; JSONL, CSV and DOT
            \\exports cannot record them.
            \\
            \\Options:
            \\  --file=<path>         Output file path (.json, .jsonl, .csv, .dot,
            \\                        .ttl, .nt)
            \\  --format=<fmt>        CLI output format: table, json, csv
            \\  --enable-vector       Create a vector index if the database has
            \\                        none (needs --vector-dims). A database with
            \\                        one opens with it without this flag.
            \\  --vector-dims=<n>     Dimensions for a new index, or for a 0.16.0
            \\                        database whose dimensions cannot be read
            \\  --labels=<list>       Filter by labels (comma-separated)
            \\  --query=<cypher>      Export query results instead
            \\
            \\RDF (Turtle .ttl, N-Triples .nt):
            \\  Nodes and names imported from RDF get their IRIs back. Other names are
            \\  written under the base, other nodes as blank nodes, or under the base
            \\  when --base is given. Turtle groups each node's triples and
            \\  abbreviates with the prefixes the database knows.
            \\
            \\  --format=turtle|ntriples     The syntax, when the extension does not say
            \\  --base=<iri>                 Base for names and nodes without an IRI
            \\                               (default for names: urn:lattice:)
            \\  --rdf-edge-properties=<mode> Edge properties as RDF-star annotations
            \\                               (star, default), rdf:Statement nodes
            \\                               (reify), or left out (drop)
            \\  --rdf-vectors=omit           Leave node vectors out
            \\
            \\Examples:
            \\  lattice export mydb.lattice --file=backup.json
            \\  lattice export mydb.lattice --file=graph.jsonl
            \\  lattice export mydb.lattice --file=graph.dot
            \\  lattice export mydb.lattice --file=people.csv --labels=Person
            \\  lattice export mydb.lattice --file=graph.ttl --base=https://example.org/
            \\
        ) catch {},
        else => {
            if (!command.requiresPath()) {
                writer.print("Usage: lattice {s}\n\n{s}\n", .{ @tagName(command), command.description() }) catch {};
                return;
            }
            writer.print("Usage: lattice {s} <path> [options]\n\n", .{@tagName(command)}) catch {};
            writer.print("{s}\n\n", .{command.description()}) catch {};
            writer.writeAll(
                \\Options:
                \\  --format=<fmt>        Output format: table, json, csv
                \\  --enable-vector       Create a vector index if the database has
                \\                        none (needs --vector-dims)
                \\  --vector-dims=<n>     Dimensions for a new index, or for a 0.16.0
                \\                        database whose dimensions cannot be read
                \\  --no-lock             Skip the file lock, for filesystems without one
                \\
            ) catch {};
        },
    }
}

fn cleanupTestDatabaseFiles(path: []const u8) void {
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var wal_path_buf: [512]u8 = undefined;
    const wal_path = std.fmt.bufPrint(&wal_path_buf, "{s}-wal", .{path}) catch return;
    @import("compat").fs.cwd().deleteFile(wal_path) catch {};
}

test "checkDatabaseFile validates database pages" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_cli_check_ok.ltdb";
    cleanupTestDatabaseFiles(path);
    defer cleanupTestDatabaseFiles(path);

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });

    _ = try db.createNode(null, &[_][]const u8{"Person"});
    db.close();

    const stats = try checkDatabaseFile(allocator, path, true);
    try std.testing.expect(stats.pages_checked > 0);
    try std.testing.expect(!stats.wal_present);
}

test "checkDatabaseFile detects checksum mismatches" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_cli_check_corrupt.ltdb";
    cleanupTestDatabaseFiles(path);
    defer cleanupTestDatabaseFiles(path);

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });

    _ = try db.createNode(null, &[_][]const u8{"Person"});
    db.close();

    var file = try @import("compat").fs.cwd().openFile(path, .{ .mode = .read_write });
    defer file.close();
    try file.pwriteAll(&[_]u8{0xFF}, 4096 + 16);

    try std.testing.expectError(CheckError.ChecksumMismatch, checkDatabaseFile(allocator, path, true));
}

test "checkDatabaseFile verifies two-tier VSQ8, VOF1 overflow f32, and HNSW vector integrity" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_cli_check_vsq8.ltdb";
    cleanupTestDatabaseFiles(path);
    defer cleanupTestDatabaseFiles(path);

    const dims: u16 = 1536;
    {
        var db = try Database.open(allocator, path, .{
            .create = true,
            .config = .{
                .enable_wal = false,
                .enable_fts = false,
                .enable_vector = true,
                .vector_dimensions = dims,
            },
        });
        var vec = [_]f32{0.0} ** dims;
        for (0..4) |i| {
            const nid = try db.createNode(null, &[_][]const u8{"Chunk"});
            @memset(&vec, 0.0);
            vec[i * 64] = 1.0;
            vec[i * 64 + 1] = 0.5;
            try db.setNodeVector(nid, &vec);
        }
        db.close();
    }

    const ok_stats = try checkDatabaseFile(allocator, path, true);
    try std.testing.expect(ok_stats.pages_checked > 4);

    // Save clean baseline bytes so we can test each structural corruption independently
    // with properly sealed page CRC32C checksums.
    var posix_vfs = PosixVfs.init(allocator);
    const baseline = blk: {
        const f = try posix_vfs.vfs().open(path, .{ .read = true });
        defer f.close();
        const sz: usize = @intCast(try f.size());
        const buf = try allocator.alloc(u8, sz);
        const n = try f.read(0, buf);
        try std.testing.expectEqual(sz, n);
        break :blk buf;
    };
    defer allocator.free(baseline);

    const restoreBaseline = struct {
        fn run(vfs_impl: lattice.storage.vfs.Vfs, p: []const u8, bytes: []const u8) !void {
            const f = try vfs_impl.open(p, .{ .read = true, .write = true });
            defer f.close();
            try f.write(0, bytes);
        }
    }.run;

    const page_align = comptime std.mem.Alignment.fromByteUnits(@alignOf(PageHeader));
    const page_buf = try allocator.alignedAlloc(u8, page_align, 4096);
    defer allocator.free(page_buf);

    // 1. Corrupt VSQ8 page layout magic while recomputing valid page CRC32C.
    {
        try restoreBaseline(posix_vfs.vfs(), path, baseline);
        var pm = try PageManager.init(allocator, posix_vfs.vfs(), path, .{});
        const sq8_page = pm.getHeader().storedVectorSq8Page();
        try std.testing.expect(sq8_page != lattice.core.types.NULL_PAGE);
        try pm.readPage(sq8_page, page_buf);
        var vph = lattice.vector.storage.VectorPageHeader.read(page_buf);
        vph._reserved = 0x5653_5130; // Bad magic
        vph.write(page_buf);
        try pm.writePage(sq8_page, page_buf);
        pm.deinit();

        try std.testing.expectError(CheckError.InvalidDatabase, checkDatabaseFile(allocator, path, true));
    }

    // 2. Duplicate live vector_id on VSQ8 page (slot 1 copies slot 0's vector_id).
    {
        try restoreBaseline(posix_vfs.vfs(), path, baseline);
        var pm = try PageManager.init(allocator, posix_vfs.vfs(), path, .{});
        const sq8_page = pm.getHeader().storedVectorSq8Page();
        try pm.readPage(sq8_page, page_buf);
        const vph = lattice.vector.storage.VectorPageHeader.read(page_buf);
        try std.testing.expect(vph.vector_count >= 2);
        const slot0_off = @sizeOf(PageHeader) + lattice.vector.storage.VectorPageHeader.SIZE;
        const slot1_off = slot0_off + vph.bytes_per_vector;
        @memcpy(page_buf[slot1_off..][0..8], page_buf[slot0_off..][0..8]);
        try pm.writePage(sq8_page, page_buf);
        pm.deinit();

        try std.testing.expectError(CheckError.InvalidDatabase, checkDatabaseFile(allocator, path, true));
    }

    // 3. Delete one live vector from VSQ8 only (breaking f32 <-> VSQ8 live-ID parity).
    {
        try restoreBaseline(posix_vfs.vfs(), path, baseline);
        var pm = try PageManager.init(allocator, posix_vfs.vfs(), path, .{});
        const sq8_page = pm.getHeader().storedVectorSq8Page();
        try pm.readPage(sq8_page, page_buf);
        const slot0_off = @sizeOf(PageHeader) + lattice.vector.storage.VectorPageHeader.SIZE;
        std.mem.writeInt(u64, page_buf[slot0_off..][0..8], 0, .little);
        try pm.writePage(sq8_page, page_buf);
        pm.deinit();

        try std.testing.expectError(CheckError.InvalidDatabase, checkDatabaseFile(allocator, path, true));
    }

    // 4. Corrupt Sq8Meta scale to negative float with valid CRC32C.
    {
        try restoreBaseline(posix_vfs.vfs(), path, baseline);
        var pm = try PageManager.init(allocator, posix_vfs.vfs(), path, .{});
        const sq8_page = pm.getHeader().storedVectorSq8Page();
        try pm.readPage(sq8_page, page_buf);
        const meta_off = @sizeOf(PageHeader) + lattice.vector.storage.VectorPageHeader.SIZE + 8;
        var bad_meta = lattice.vector.distance.Sq8Meta.read(page_buf[meta_off..][0..16]);
        bad_meta.scale = -1.0;
        bad_meta.write(page_buf[meta_off..][0..16]);
        try pm.writePage(sq8_page, page_buf);
        pm.deinit();

        try std.testing.expectError(CheckError.InvalidDatabase, checkDatabaseFile(allocator, path, true));
    }
}

test "parse and run version" {
    // Basic smoke test
    const allocator = std.testing.allocator;
    var args = try Args.parse(allocator, &.{ "lattice", "version" });
    defer args.deinit(allocator);
    try std.testing.expectEqual(Command.version, args.command.?);
}

fn runForTest(allocator: std.mem.Allocator, argv: []const []const u8, out: *std.Io.Writer.Allocating) !void {
    var err_buf: std.Io.Writer.Allocating = .init(allocator);
    defer err_buf.deinit();
    var parsed = try Args.parse(allocator, argv);
    defer parsed.deinit(allocator);
    switch (parsed.command.?) {
        .changefeed => try cmdChangefeed(allocator, &out.writer, &err_buf.writer, &parsed),
        .info => try cmdInfo(allocator, &out.writer, &err_buf.writer, &parsed),
        .check => try cmdCheck(allocator, &out.writer, &err_buf.writer, &parsed),
        .blobs => try cmdBlobs(allocator, &out.writer, &err_buf.writer, &parsed),
        .checkpoint => try cmdCheckpoint(allocator, &out.writer, &err_buf.writer, &parsed),
        .backup => try cmdBackup(allocator, &out.writer, &err_buf.writer, &parsed),
        .snapshot => {
            const rc = try snapshot_cmd.run(allocator, parsed.positional, &out.writer, &err_buf.writer);
            if (rc != 0) return error.CommandFailed;
        },
        .metrics => try cmdMetrics(allocator, &out.writer, &err_buf.writer, &parsed),
        .models => try cmdModels(allocator, &out.writer, &err_buf.writer, &parsed),
        .embed => try cmdEmbed(allocator, &out.writer, &err_buf.writer, &parsed),
        .rerank => try cmdRerank(allocator, &out.writer, &err_buf.writer, &parsed),
        .index => try cmdIndex(compat.io, allocator, &out.writer, &err_buf.writer, &parsed),
        .docs => try cmdDocs(allocator, &out.writer, &err_buf.writer, &parsed),
        else => unreachable,
    }
}

test "lcy an unreadable CSV import does not suggest --on-error=skip" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lcy_cli_csv_syntax.ltdb";
    const csv_path = "/tmp/lcy_cli_csv_syntax.csv";
    cleanupTestDatabaseFiles(path);
    defer cleanupTestDatabaseFiles(path);
    defer @import("compat").fs.cwd().deleteFile(csv_path) catch {};
    {
        var db = try Database.open(allocator, path, .{ .create = true, .config = .{ .enable_fts = false } });
        db.close();
    }

    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();
    var err: std.Io.Writer.Allocating = .init(allocator);
    defer err.deinit();
    const Case = struct { text: []const u8, skip: bool, advice: []const u8 };
    const cases = [_]Case{
        // An unclosed quote: no record past it can be read, skipping or not.
        // Both runs said "Use --on-error=skip to import the records that are
        // valid".
        .{ .text = "_id,_labels,name\n1,P,\"bob\n2,P,ann\n", .skip = false, .advice = "Nothing was imported. Fix the file and import it again.\n" },
        .{ .text = "_id,_labels,name\n1,P,\"bob\n2,P,ann\n", .skip = true, .advice = "Nothing was imported. Fix the file and import it again.\n" },
        // A bad record: skipping it is the way on.
        .{ .text = "_id,_labels,age:json\n1,P,{\n", .skip = false, .advice = "Nothing was imported. Use --on-error=skip to import the records that are valid.\n" },
    };
    for (cases) |case| {
        {
            const f = try @import("compat").fs.cwd().createFile(csv_path, .{ .truncate = true });
            defer f.close();
            try f.pwriteAll(case.text, 0);
        }
        out.clearRetainingCapacity();
        err.clearRetainingCapacity();
        const argv: []const []const u8 = if (case.skip)
            &.{ "lattice", "import", path, "--file=" ++ csv_path, "--on-error=skip" }
        else
            &.{ "lattice", "import", path, "--file=" ++ csv_path };
        var parsed = try Args.parse(allocator, argv);
        defer parsed.deinit(allocator);
        try std.testing.expectError(error.CommandFailed, cmdImport(allocator, &out.writer, &err.writer, &parsed));
        try std.testing.expect(std.mem.endsWith(u8, err.written(), case.advice));
    }
}

test "lcf changefeed command sets the policy, trims and reports it" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lcf_cli_changefeed.ltdb";
    cleanupTestDatabaseFiles(path);
    defer cleanupTestDatabaseFiles(path);

    {
        var db = try Database.open(allocator, path, .{
            .create = true,
            .config = .{ .enable_fts = false },
        });
        // Closing checkpoints, so the next open has no log to fold in (a
        // checkpoint applies the policy too).
        defer db.close();
        for (0..5) |_| {
            var txn = try db.beginTransaction(.read_write);
            _ = try db.createNode(&txn, &.{"N"});
            try db.commitTransaction(&txn);
        } // events 1..10
    }

    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();

    // Reading leaves everything as it is: the default keeps every event.
    try runForTest(allocator, &.{ "lattice", "changefeed", path, "--format=json" }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "\"retention\":\"all\",\"events\":10,") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "\"oldest_sequence\":1,\"last_sequence\":10,\"trimmed\":0") != null);

    // Setting a policy and trimming drops what it no longer keeps.
    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "changefeed", path, "--changefeed=last:4", "--trim", "--format=json" }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "\"retention\":\"last:4\",\"events\":4,") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "\"oldest_sequence\":7,\"last_sequence\":10,\"trimmed\":6") != null);

    // The file keeps the policy; info shows it.
    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "info", path }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "Changefeed:   keep last:4, events 7..10") != null);
    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "info", path, "--format=csv" }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "changefeed_retention,last:4\n") != null);

    // Off: nothing held, and the last sequence stays where it was.
    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "changefeed", path, "--changefeed=off", "--trim" }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "Retention:      off") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "Events held:    0") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "Last sequence:  10") != null);
}

test "cli metrics command exports table json and prometheus formats" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_cli_metrics_cmd.ltdb";
    cleanupTestDatabaseFiles(path);
    defer cleanupTestDatabaseFiles(path);

    {
        var db = try Database.open(allocator, path, .{
            .create = true,
            .config = .{ .enable_fts = false },
        });
        defer db.close();
        var txn = try db.beginTransaction(.read_write);
        _ = try db.createNode(&txn, &.{"Service"});
        try db.setStreamOffset(&txn, "__lattice_changes", "worker_a", 1);
        try db.commitTransaction(&txn);
    }

    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();

    try runForTest(allocator, &.{ "lattice", "metrics", path }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "Buffer Pool:") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "worker_a") != null);

    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "metrics", path, "--format=prometheus" }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "lattice_graph_nodes 1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "lattice_stream_consumer_lag{stream=\"__lattice_changes\",consumer=\"worker_a\"}") != null);

    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "metrics", path, "--format=json" }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "\"buffer_pool\":") != null);
}

test "cli json output escapes backslashes in Windows-style paths" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_cli_win\\U\\test.ltdb";
    const dest = "/tmp/lattice_cli_win\\U\\backup.ltdb";
    try compat.fs.cwd().makePath("/tmp/lattice_cli_win/U");
    cleanupTestDatabaseFiles(path);
    cleanupTestDatabaseFiles(dest);
    defer {
        cleanupTestDatabaseFiles(path);
        cleanupTestDatabaseFiles(dest);
        compat.fs.cwd().deleteTree("/tmp/lattice_cli_win") catch {};
    }

    {
        var db = try Database.open(allocator, path, .{
            .create = true,
            .config = .{ .enable_fts = false },
        });
        defer db.close();
        var txn = try db.beginTransaction(.read_write);
        _ = try db.createNode(&txn, &.{"WinNode"});
        try db.commitTransaction(&txn);
    }

    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();

    inline for (.{
        &[_][]const u8{ "lattice", "info", path, "--format=json" },
        &[_][]const u8{ "lattice", "check", path, "--format=json" },
        &[_][]const u8{ "lattice", "changefeed", path, "--format=json" },
        &[_][]const u8{ "lattice", "checkpoint", path, "--format=json" },
        &[_][]const u8{ "lattice", "backup", path, "--file=" ++ dest, "--format=json" },
    }) |argv| {
        out.clearRetainingCapacity();
        try runForTest(allocator, argv, &out);
        var parsed_json = try std.json.parseFromSlice(std.json.Value, allocator, out.written(), .{});
        defer parsed_json.deinit();
        try std.testing.expectEqualStrings(path, parsed_json.value.object.get("path").?.string);
    }
}

test "cli docs command prints agent topics, json metadata, and installs skill bundle" {
    const allocator = std.testing.allocator;
    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();

    try runForTest(allocator, &.{ "lattice", "docs" }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "Critical Guardrails") != null);

    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "docs", "java" }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "org.latticedb:latticedb") != null);

    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "docs", "dotnet" }, &out);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "using LatticeDB;") != null);

    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "docs", "list", "--format=json" }, &out);
    var parsed_list = try std.json.parseFromSlice(std.json.Value, allocator, out.written(), .{});
    defer parsed_list.deinit();
    try std.testing.expectEqual(@as(usize, agent_docs.Topic.all.len), parsed_list.value.object.get("topics").?.array.items.len);

    const tmp_skill = "/tmp/lattice_cli_docs_skill";
    compat.fs.cwd().deleteTree(tmp_skill) catch {};
    defer compat.fs.cwd().deleteTree(tmp_skill) catch {};

    out.clearRetainingCapacity();
    try runForTest(allocator, &.{ "lattice", "docs", "install-skill", tmp_skill }, &out);
    const f = try compat.fs.cwd().openFile(tmp_skill ++ "/SKILL.md", .{});
    f.close();
}
