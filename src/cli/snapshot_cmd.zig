//! CLI subcommand handler for `lattice snapshot`.
//!
//! Subcommands:
//!   - `lattice snapshot manifest <db.ltdb> -o <manifest.lsm> [--json]`
//!   - `lattice snapshot diff <db.ltdb> [--base <manifest.lsm>] -o <delta.lsd> [--json]`
//!   - `lattice snapshot apply [<base.ltdb>] <delta.lsd> -o <target.ltdb> [--in-place] [--json]`
//!   - `lattice snapshot inspect <delta.lsd> [--json]`
//!
//! Works transparently on both plaintext `.ltdb` databases and encrypted `LENC`
//! vaults in zero-knowledge mode (no encryption key required).

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const snapshot_delta = if (@hasDecl(lattice.storage, "snapshot_delta"))
    lattice.storage.snapshot_delta
else
    @import("snapshot_delta");

const Allocator = std.mem.Allocator;
const SnapshotError = snapshot_delta.SnapshotError;
const vfs_mod = lattice.storage.vfs;

const MAX_INPUT_ARTIFACT_BYTES: usize = 2 * 1024 * 1024 * 1024;

fn writeFmt(allocator: Allocator, writer: anytype, comptime fmt: []const u8, args: anytype) !void {
    const rendered = try std.fmt.allocPrint(allocator, fmt, args);
    defer allocator.free(rendered);
    try writer.writeAll(rendered);
}

fn writeError(allocator: Allocator, stderr: anytype, comptime fmt: []const u8, args: anytype) u8 {
    writeFmt(allocator, stderr, "Error: " ++ fmt ++ "\n", args) catch {};
    return 1;
}

fn formatHex16(bytes: [16]u8) [32]u8 {
    const hex_chars = "0123456789abcdef";
    var out: [32]u8 = undefined;
    for (bytes, 0..) |b, i| {
        out[i * 2] = hex_chars[b >> 4];
        out[i * 2 + 1] = hex_chars[b & 0x0F];
    }
    return out;
}

fn formatHex32(val: u32) [8]u8 {
    var out: [8]u8 = undefined;
    _ = std.fmt.bufPrint(&out, "{x:0>8}", .{val}) catch {
        @memset(&out, '0');
    };
    return out;
}

fn writeJsonString(writer: anytype, text: []const u8) !void {
    try writer.writeByte('"');
    for (text) |c| {
        switch (c) {
            '"' => try writer.writeAll("\\\""),
            '\\' => try writer.writeAll("\\\\"),
            '\n' => try writer.writeAll("\\n"),
            '\r' => try writer.writeAll("\\r"),
            '\t' => try writer.writeAll("\\t"),
            0x00...0x08, 0x0B, 0x0C, 0x0E...0x1F => {
                var esc: [6]u8 = undefined;
                const s = std.fmt.bufPrint(&esc, "\\u{x:0>4}", .{@as(u16, c)}) catch unreachable;
                try writer.writeAll(s);
            },
            else => try writer.writeByte(c),
        }
    }
    try writer.writeByte('"');
}

fn writeFileAtomic(allocator: Allocator, out_path: []const u8, bytes: []const u8) SnapshotError!void {
    if (out_path.len == 0) return SnapshotError.IoError;

    const partial_path = std.fmt.allocPrint(allocator, "{s}.partial", .{out_path}) catch {
        return SnapshotError.OutOfMemory;
    };
    defer allocator.free(partial_path);

    const file = compat.fs.cwd().createFile(partial_path, .{ .truncate = true }) catch |err| {
        return switch (err) {
            error.FileNotFound => SnapshotError.FileNotFound,
            error.AccessDenied, error.PermissionDenied => SnapshotError.PermissionDenied,
            else => SnapshotError.IoError,
        };
    };
    var open = true;
    errdefer {
        if (open) file.close();
        compat.fs.cwd().deleteFile(partial_path) catch {};
    }

    file.pwriteAll(bytes, 0) catch return SnapshotError.IoError;
    file.sync() catch return SnapshotError.IoError;
    file.close();
    open = false;

    compat.fs.cwd().rename(partial_path, out_path) catch return SnapshotError.IoError;

    var posix = vfs_mod.PosixVfs.init(allocator);
    posix.vfs().syncParentDir(out_path);
}

fn readFileAlloc(allocator: Allocator, path: []const u8) SnapshotError![]u8 {
    const file = compat.fs.cwd().openFile(path, .{}) catch |err| {
        return switch (err) {
            error.FileNotFound => SnapshotError.FileNotFound,
            error.AccessDenied, error.PermissionDenied => SnapshotError.PermissionDenied,
            else => SnapshotError.IoError,
        };
    };
    defer file.close();
    return file.readToEndAlloc(allocator, MAX_INPUT_ARTIFACT_BYTES) catch |err| switch (err) {
        error.OutOfMemory => SnapshotError.OutOfMemory,
        else => SnapshotError.IoError,
    };
}

fn describeSnapshotError(err: SnapshotError) []const u8 {
    return switch (err) {
        SnapshotError.InvalidDatabase => "file is not a valid Lattice database (.ltdb) or encrypted vault (LENC)",
        SnapshotError.InvalidManifest => "invalid or unsupported LSM1 manifest format",
        SnapshotError.InvalidDelta => "invalid or unsupported LSD1 delta format",
        SnapshotError.CorruptDeltaPayload => "corrupted compressed block payload inside LSD1 delta",
        SnapshotError.ChecksumMismatch => "CRC32C checksum mismatch (corrupted manifest, delta, or base file)",
        SnapshotError.DatabaseIdentityMismatch => "database identity mismatch (UUID, encryption salt, or block geometry differs)",
        SnapshotError.TruncatedBaseFile => "base database file is truncated (smaller than expected by delta)",
        SnapshotError.BaseSizeMismatch => "base database file size does not match base block count in delta",
        SnapshotError.MissingBaseFile => "incremental LSD1 delta requires a base database file",
        SnapshotError.TransactionConflict => "cannot export snapshot while a write transaction is active",
        SnapshotError.FileNotFound => "file not found",
        SnapshotError.PermissionDenied => "permission denied",
        SnapshotError.IoError => "I/O error while reading or writing snapshot files",
        SnapshotError.OutOfMemory => "out of memory",
    };
}

pub fn printUsage(writer: anytype) !void {
    try writer.writeAll(
        \\Usage:
        \\  lattice snapshot manifest <db.ltdb> -o <manifest.lsm> [--json]
        \\  lattice snapshot diff <db.ltdb> [--base <manifest.lsm>] -o <delta.lsd> [--json]
        \\  lattice snapshot apply [<base.ltdb>] <delta.lsd> -o <target.ltdb> [--in-place] [--json]
        \\  lattice snapshot inspect <delta.lsd> [--json]
        \\
        \\Options:
        \\  -o, --output <path>   Output file path for manifest, delta, or patched database
        \\  -b, --base <path>     Base LSM1 manifest (for `diff`) or base `.ltdb` (for `apply`)
        \\      --in-place        Atomically patch `<base.ltdb>` in place (for `apply`)
        \\      --json            Emit machine-readable JSON summary
        \\  -h, --help            Show this help message
        \\
    );
}

fn matchFlagWithValue(
    args: []const []const u8,
    idx: *usize,
    short_opt: ?[]const u8,
    long_opt: []const u8,
) ?[]const u8 {
    const arg = args[idx.*];
    if (short_opt) |s| {
        if (std.mem.eql(u8, arg, s)) {
            if (idx.* + 1 < args.len) {
                idx.* += 1;
                return args[idx.*];
            }
            return "";
        }
        if (std.mem.startsWith(u8, arg, s) and arg.len > s.len and arg[s.len] == '=') {
            return arg[s.len + 1 ..];
        }
    }
    if (std.mem.eql(u8, arg, long_opt)) {
        if (idx.* + 1 < args.len) {
            idx.* += 1;
            return args[idx.*];
        }
        return "";
    }
    if (std.mem.startsWith(u8, arg, long_opt) and arg.len > long_opt.len and arg[long_opt.len] == '=') {
        return arg[long_opt.len + 1 ..];
    }
    return null;
}

/// Entry point for `lattice snapshot <subcommand> ...`.
/// Accepts `sub_args` either starting at the subcommand (`manifest`, `diff`, `apply`, `inspect`)
/// or prefixed with `"snapshot"`. Returns process exit code (`0` on success, `1` on error).
pub fn run(
    allocator: Allocator,
    sub_args: []const []const u8,
    stdout: anytype,
    stderr: anytype,
) !u8 {
    const args = if (sub_args.len > 0 and std.mem.eql(u8, sub_args[0], "snapshot"))
        sub_args[1..]
    else
        sub_args;

    if (args.len == 0 or
        std.mem.eql(u8, args[0], "help") or
        std.mem.eql(u8, args[0], "-h") or
        std.mem.eql(u8, args[0], "--help"))
    {
        try printUsage(stdout);
        return 0;
    }

    const action = args[0];
    const rest = args[1..];

    if (std.mem.eql(u8, action, "manifest")) {
        return runManifest(allocator, rest, stdout, stderr);
    }
    if (std.mem.eql(u8, action, "diff")) {
        return runDiff(allocator, rest, stdout, stderr);
    }
    if (std.mem.eql(u8, action, "apply")) {
        return runApply(allocator, rest, stdout, stderr);
    }
    if (std.mem.eql(u8, action, "inspect")) {
        return runInspect(allocator, rest, stdout, stderr);
    }

    return writeError(
        allocator,
        stderr,
        "unknown snapshot subcommand '{s}'. Expected: manifest, diff, apply, or inspect",
        .{action},
    );
}

fn runManifest(
    allocator: Allocator,
    args: []const []const u8,
    stdout: anytype,
    stderr: anytype,
) !u8 {
    var db_path_opt: ?[]const u8 = null;
    var out_path_opt: ?[]const u8 = null;
    var json_mode = false;

    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "-h") or std.mem.eql(u8, arg, "--help")) {
            try printUsage(stdout);
            return 0;
        }
        if (std.mem.eql(u8, arg, "--json")) {
            json_mode = true;
            continue;
        }
        if (matchFlagWithValue(args, &i, "-o", "--output")) |val| {
            if (val.len == 0) return writeError(allocator, stderr, "missing path for -o/--output", .{});
            out_path_opt = val;
            continue;
        }
        if (std.mem.startsWith(u8, arg, "-")) {
            return writeError(allocator, stderr, "unknown option '{s}' for 'snapshot manifest'", .{arg});
        }
        if (db_path_opt != null) {
            return writeError(allocator, stderr, "unexpected extra argument '{s}'", .{arg});
        }
        db_path_opt = arg;
    }

    const db_path = db_path_opt orelse {
        return writeError(allocator, stderr, "missing <db.ltdb> path. Usage: lattice snapshot manifest <db.ltdb> -o <manifest.lsm>", .{});
    };
    const out_path = out_path_opt orelse {
        return writeError(allocator, stderr, "missing -o <manifest.lsm> output path", .{});
    };

    const manifest_bytes = snapshot_delta.createManifestFromFile(allocator, db_path) catch |err| {
        return writeError(allocator, stderr, "failed to create manifest for '{s}': {s}", .{ db_path, describeSnapshotError(err) });
    };
    defer allocator.free(manifest_bytes);

    const info = snapshot_delta.inspectManifest(manifest_bytes) catch |err| {
        return writeError(allocator, stderr, "manifest verification failed: {s}", .{describeSnapshotError(err)});
    };

    writeFileAtomic(allocator, out_path, manifest_bytes) catch |err| {
        return writeError(allocator, stderr, "failed to write manifest '{s}': {s}", .{ out_path, describeSnapshotError(err) });
    };

    const db_id_hex = formatHex16(info.db_id);
    const crc_hex = formatHex32(info.manifest_crc32c);

    if (json_mode) {
        try stdout.writeAll("{\"action\":\"manifest\",\"format\":\"LSM1\",\"database\":");
        try writeJsonString(stdout, db_path);
        try stdout.writeAll(",\"output\":");
        try writeJsonString(stdout, out_path);
        try writeFmt(
            allocator,
            stdout,
            ",\"is_encrypted\":{},\"header_size\":{d},\"block_size\":{d},\"block_count\":{d},\"db_id\":\"{s}\",\"source_file_bytes\":{d},\"manifest_bytes\":{d},\"manifest_crc32c\":\"{s}\"}}\n",
            .{
                info.is_encrypted,
                info.header_size,
                info.block_size,
                info.block_count,
                db_id_hex,
                info.source_file_bytes,
                info.manifest_bytes,
                crc_hex,
            },
        );
    } else {
        try writeFmt(
            allocator,
            stdout,
            "Wrote LSM1 manifest to {s} ({s}, {d} blocks x {d} B, manifest {d} B, id {s})\n",
            .{
                out_path,
                if (info.is_encrypted) "encrypted LENC" else "plaintext LTDB",
                info.block_count,
                info.block_size,
                info.manifest_bytes,
                db_id_hex,
            },
        );
    }

    return 0;
}

fn runDiff(
    allocator: Allocator,
    args: []const []const u8,
    stdout: anytype,
    stderr: anytype,
) !u8 {
    var db_path_opt: ?[]const u8 = null;
    var base_manifest_path_opt: ?[]const u8 = null;
    var out_path_opt: ?[]const u8 = null;
    var json_mode = false;

    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "-h") or std.mem.eql(u8, arg, "--help")) {
            try printUsage(stdout);
            return 0;
        }
        if (std.mem.eql(u8, arg, "--json")) {
            json_mode = true;
            continue;
        }
        if (matchFlagWithValue(args, &i, "-b", "--base")) |val| {
            if (val.len == 0) return writeError(allocator, stderr, "missing path for --base", .{});
            base_manifest_path_opt = val;
            continue;
        }
        if (matchFlagWithValue(args, &i, "-o", "--output")) |val| {
            if (val.len == 0) return writeError(allocator, stderr, "missing path for -o/--output", .{});
            out_path_opt = val;
            continue;
        }
        if (std.mem.startsWith(u8, arg, "-")) {
            return writeError(allocator, stderr, "unknown option '{s}' for 'snapshot diff'", .{arg});
        }
        if (db_path_opt != null) {
            return writeError(allocator, stderr, "unexpected extra argument '{s}'", .{arg});
        }
        db_path_opt = arg;
    }

    const db_path = db_path_opt orelse {
        return writeError(allocator, stderr, "missing <db.ltdb> path. Usage: lattice snapshot diff <db.ltdb> [--base <manifest.lsm>] -o <delta.lsd>", .{});
    };
    const out_path = out_path_opt orelse {
        return writeError(allocator, stderr, "missing -o <delta.lsd> output path", .{});
    };

    const base_manifest_bytes: ?[]u8 = if (base_manifest_path_opt) |bm_path| blk: {
        break :blk readFileAlloc(allocator, bm_path) catch |err| {
            return writeError(allocator, stderr, "failed to read base manifest '{s}': {s}", .{ bm_path, describeSnapshotError(err) });
        };
    } else null;
    defer if (base_manifest_bytes) |bm| allocator.free(bm);

    const delta_bytes = snapshot_delta.computeDeltaFromFile(allocator, base_manifest_bytes, db_path) catch |err| {
        return writeError(allocator, stderr, "failed to compute delta for '{s}': {s}", .{ db_path, describeSnapshotError(err) });
    };
    defer allocator.free(delta_bytes);

    const info = snapshot_delta.inspectDelta(delta_bytes) catch |err| {
        return writeError(allocator, stderr, "delta verification failed: {s}", .{describeSnapshotError(err)});
    };

    writeFileAtomic(allocator, out_path, delta_bytes) catch |err| {
        return writeError(allocator, stderr, "failed to write delta '{s}': {s}", .{ out_path, describeSnapshotError(err) });
    };

    const db_id_hex = formatHex16(info.db_id);
    const target_crc_hex = formatHex32(info.expected_target_crc32c);
    const delta_crc_hex = formatHex32(info.delta_crc32c);

    if (json_mode) {
        try stdout.writeAll("{\"action\":\"diff\",\"format\":\"LSD1\",\"database\":");
        try writeJsonString(stdout, db_path);
        try stdout.writeAll(",\"output\":");
        try writeJsonString(stdout, out_path);
        try writeFmt(
            allocator,
            stdout,
            ",\"is_encrypted\":{},\"is_bootstrap\":{},\"header_size\":{d},\"block_size\":{d},\"base_blocks\":{d},\"target_blocks\":{d},\"changed_blocks\":{d},\"unchanged_blocks\":{d},\"db_id\":\"{s}\",\"delta_bytes\":{d},\"target_file_bytes\":{d},\"savings_ratio\":{d:.6},\"expected_target_crc32c\":\"{s}\",\"delta_crc32c\":\"{s}\"}}\n",
            .{
                info.is_encrypted,
                info.is_bootstrap,
                info.header_size,
                info.block_size,
                info.base_blocks,
                info.target_blocks,
                info.changed_blocks,
                info.unchanged_blocks,
                db_id_hex,
                info.delta_bytes,
                info.target_file_bytes,
                info.savings_ratio,
                target_crc_hex,
                delta_crc_hex,
            },
        );
    } else {
        try writeFmt(
            allocator,
            stdout,
            "Wrote LSD1 {s} delta to {s} ({s}, {d}/{d} blocks changed, {d} B vs {d} B target, {d:.2}% saved)\n",
            .{
                if (info.is_bootstrap) "bootstrap" else "incremental",
                out_path,
                if (info.is_encrypted) "encrypted LENC" else "plaintext LTDB",
                info.changed_blocks,
                info.target_blocks,
                info.delta_bytes,
                info.target_file_bytes,
                info.savings_ratio * 100.0,
            },
        );
    }

    return 0;
}

fn runApply(
    allocator: Allocator,
    args: []const []const u8,
    stdout: anytype,
    stderr: anytype,
) !u8 {
    var positionals: [2][]const u8 = undefined;
    var pos_count: usize = 0;
    var explicit_base_opt: ?[]const u8 = null;
    var out_path_opt: ?[]const u8 = null;
    var in_place = false;
    var json_mode = false;

    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "-h") or std.mem.eql(u8, arg, "--help")) {
            try printUsage(stdout);
            return 0;
        }
        if (std.mem.eql(u8, arg, "--json")) {
            json_mode = true;
            continue;
        }
        if (std.mem.eql(u8, arg, "--in-place")) {
            in_place = true;
            continue;
        }
        if (matchFlagWithValue(args, &i, "-b", "--base")) |val| {
            if (val.len == 0) return writeError(allocator, stderr, "missing path for --base", .{});
            explicit_base_opt = val;
            continue;
        }
        if (matchFlagWithValue(args, &i, "-o", "--output")) |val| {
            if (val.len == 0) return writeError(allocator, stderr, "missing path for -o/--output", .{});
            out_path_opt = val;
            continue;
        }
        if (std.mem.startsWith(u8, arg, "-")) {
            return writeError(allocator, stderr, "unknown option '{s}' for 'snapshot apply'", .{arg});
        }
        if (pos_count >= positionals.len) {
            return writeError(allocator, stderr, "unexpected extra argument '{s}'", .{arg});
        }
        positionals[pos_count] = arg;
        pos_count += 1;
    }

    var base_path_opt: ?[]const u8 = null;
    var delta_path: []const u8 = undefined;

    if (explicit_base_opt) |eb| {
        if (pos_count != 1) {
            return writeError(allocator, stderr, "expected <delta.lsd> positional argument when --base is specified", .{});
        }
        base_path_opt = eb;
        delta_path = positionals[0];
    } else if (pos_count == 2) {
        base_path_opt = positionals[0];
        delta_path = positionals[1];
    } else if (pos_count == 1) {
        base_path_opt = null;
        delta_path = positionals[0];
    } else {
        return writeError(
            allocator,
            stderr,
            "missing <delta.lsd>. Usage: lattice snapshot apply [<base.ltdb>] <delta.lsd> -o <target.ltdb> [--in-place]",
            .{},
        );
    }

    const target_path: []const u8 = if (in_place) blk: {
        const bp = base_path_opt orelse {
            return writeError(allocator, stderr, "--in-place requires a <base.ltdb> file", .{});
        };
        if (out_path_opt) |op| {
            if (!std.mem.eql(u8, op, bp)) {
                return writeError(allocator, stderr, "cannot combine --in-place with a different -o/--output path", .{});
            }
        }
        break :blk bp;
    } else (out_path_opt orelse {
        return writeError(allocator, stderr, "missing -o <target.ltdb> (or pass --in-place)", .{});
    });

    const stats = snapshot_delta.applyDeltaToFile(allocator, base_path_opt, delta_path, target_path) catch |err| {
        return writeError(allocator, stderr, "failed to apply delta '{s}': {s}", .{ delta_path, describeSnapshotError(err) });
    };

    const crc_hex = formatHex32(stats.target_crc32c);

    if (json_mode) {
        try stdout.writeAll("{\"action\":\"apply\",\"delta\":");
        try writeJsonString(stdout, delta_path);
        try stdout.writeAll(",\"base\":");
        if (base_path_opt) |bp| {
            try writeJsonString(stdout, bp);
        } else {
            try stdout.writeAll("null");
        }
        try stdout.writeAll(",\"output\":");
        try writeJsonString(stdout, target_path);
        try writeFmt(
            allocator,
            stdout,
            ",\"in_place\":{},\"is_encrypted\":{},\"is_bootstrap\":{},\"block_size\":{d},\"base_blocks\":{d},\"target_blocks\":{d},\"changed_blocks\":{d},\"reused_blocks\":{d},\"delta_bytes\":{d},\"bytes_written\":{d},\"target_crc32c\":\"{s}\"}}\n",
            .{
                in_place,
                stats.is_encrypted,
                stats.is_bootstrap,
                stats.block_size,
                stats.base_blocks,
                stats.target_blocks,
                stats.changed_blocks,
                stats.reused_blocks,
                stats.delta_bytes,
                stats.bytes_written,
                crc_hex,
            },
        );
    } else {
        try writeFmt(
            allocator,
            stdout,
            "Applied LSD1 delta to {s} ({s}, {d} blocks patched, {d} reused, {d} B verified CRC32C 0x{s})\n",
            .{
                target_path,
                if (stats.is_encrypted) "encrypted LENC" else "plaintext LTDB",
                stats.changed_blocks,
                stats.reused_blocks,
                stats.bytes_written,
                crc_hex,
            },
        );
    }

    return 0;
}

fn runInspect(
    allocator: Allocator,
    args: []const []const u8,
    stdout: anytype,
    stderr: anytype,
) !u8 {
    var delta_path_opt: ?[]const u8 = null;
    var json_mode = false;

    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "-h") or std.mem.eql(u8, arg, "--help")) {
            try printUsage(stdout);
            return 0;
        }
        if (std.mem.eql(u8, arg, "--json")) {
            json_mode = true;
            continue;
        }
        if (std.mem.startsWith(u8, arg, "-")) {
            return writeError(allocator, stderr, "unknown option '{s}' for 'snapshot inspect'", .{arg});
        }
        if (delta_path_opt != null) {
            return writeError(allocator, stderr, "unexpected extra argument '{s}'", .{arg});
        }
        delta_path_opt = arg;
    }

    const delta_path = delta_path_opt orelse {
        return writeError(allocator, stderr, "missing <delta.lsd> path. Usage: lattice snapshot inspect <delta.lsd> [--json]", .{});
    };

    const delta_bytes = readFileAlloc(allocator, delta_path) catch |err| {
        return writeError(allocator, stderr, "failed to read '{s}': {s}", .{ delta_path, describeSnapshotError(err) });
    };
    defer allocator.free(delta_bytes);

    const info = snapshot_delta.inspectDelta(delta_bytes) catch |err| {
        return writeError(allocator, stderr, "failed to inspect '{s}': {s}", .{ delta_path, describeSnapshotError(err) });
    };

    const db_id_hex = formatHex16(info.db_id);
    const target_crc_hex = formatHex32(info.expected_target_crc32c);
    const delta_crc_hex = formatHex32(info.delta_crc32c);

    if (json_mode) {
        try stdout.writeAll("{\"action\":\"inspect\",\"format\":\"LSD1\",\"path\":");
        try writeJsonString(stdout, delta_path);
        try writeFmt(
            allocator,
            stdout,
            ",\"is_encrypted\":{},\"is_bootstrap\":{},\"header_size\":{d},\"block_size\":{d},\"base_blocks\":{d},\"target_blocks\":{d},\"changed_blocks\":{d},\"unchanged_blocks\":{d},\"db_id\":\"{s}\",\"delta_bytes\":{d},\"target_file_bytes\":{d},\"savings_ratio\":{d:.6},\"expected_target_crc32c\":\"{s}\",\"delta_crc32c\":\"{s}\"}}\n",
            .{
                info.is_encrypted,
                info.is_bootstrap,
                info.header_size,
                info.block_size,
                info.base_blocks,
                info.target_blocks,
                info.changed_blocks,
                info.unchanged_blocks,
                db_id_hex,
                info.delta_bytes,
                info.target_file_bytes,
                info.savings_ratio,
                target_crc_hex,
                delta_crc_hex,
            },
        );
    } else {
        try writeFmt(
            allocator,
            stdout,
            \\Snapshot Delta (LSD1): {s}
            \\  Mode:            {s}
            \\  Encryption:      {s}
            \\  Database ID:     {s}
            \\  Header size:     {d} bytes
            \\  Block size:      {d} bytes
            \\  Base blocks:     {d}
            \\  Target blocks:   {d}
            \\  Changed blocks:  {d} ({d} unchanged)
            \\  Delta size:      {d} bytes
            \\  Target size:     {d} bytes
            \\  Savings:         {d:.2}%
            \\  Target CRC32C:   0x{s}
            \\  Delta CRC32C:    0x{s}
            \\
        ,
            .{
                delta_path,
                if (info.is_bootstrap) "bootstrap (self-contained)" else "incremental",
                if (info.is_encrypted) "encrypted (LENC zero-knowledge)" else "plaintext (LTDB)",
                db_id_hex,
                info.header_size,
                info.block_size,
                info.base_blocks,
                info.target_blocks,
                info.changed_blocks,
                info.unchanged_blocks,
                info.delta_bytes,
                info.target_file_bytes,
                info.savings_ratio * 100.0,
                target_crc_hex,
                delta_crc_hex,
            },
        );
    }

    return 0;
}
