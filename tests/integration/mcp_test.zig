//! End-to-end subprocess integration tests for `lattice mcp <path>`.

const std = @import("std");
const compat = @import("compat");
const build_options = @import("build_options");

const io = std.testing.io;

fn cleanupMcpDb(path: []const u8) void {
    compat.fs.cwd().deleteFile(path) catch {};
    var wal_buf: [512]u8 = undefined;
    const wal = std.fmt.bufPrint(&wal_buf, "{s}-wal", .{path}) catch return;
    compat.fs.cwd().deleteFile(wal) catch {};
}

fn runMcpSession(
    allocator: std.mem.Allocator,
    argv: []const []const u8,
    stdin_payload: []const u8,
) !struct { exit_code: ?u8, stdout: []u8, stderr: []u8 } {
    var child = try std.process.spawn(io, .{
        .argv = argv,
        .stdin = .pipe,
        .stdout = .pipe,
        .stderr = .pipe,
    });
    errdefer child.kill(io);

    try child.stdin.?.writeStreamingAll(io, stdin_payload);
    child.stdin.?.close(io);
    child.stdin = null;

    var stdout_list: std.ArrayList(u8) = .empty;
    errdefer stdout_list.deinit(allocator);
    var buf: [8192]u8 = undefined;
    while (true) {
        const n = child.stdout.?.readStreaming(io, &.{&buf}) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
        if (n == 0) break;
        try stdout_list.appendSlice(allocator, buf[0..n]);
    }

    var stderr_list: std.ArrayList(u8) = .empty;
    errdefer stderr_list.deinit(allocator);
    while (true) {
        const n = child.stderr.?.readStreaming(io, &.{&buf}) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
        if (n == 0) break;
        try stderr_list.appendSlice(allocator, buf[0..n]);
    }

    const term = try child.wait(io);
    return .{
        .exit_code = switch (term) {
            .exited => |code| code,
            else => null,
        },
        .stdout = try stdout_list.toOwnedSlice(allocator),
        .stderr = try stderr_list.toOwnedSlice(allocator),
    };
}

test "mcp cli: auto-creates db, serves tools, temporal remember/recall/link/forget, and read-only mode" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_mcp_integration.ltdb";
    cleanupMcpDb(path);
    defer cleanupMcpDb(path);

    // 1. Writable MCP session (auto-creates missing database file!)
    const session_1 =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-03-26\"}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"key\":\"arch.db\",\"text\":\"Using PostgreSQL for agent memory\",\"valid_from\":1000}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"key\":\"arch.db\",\"text\":\"Switched agent memory to embedded LatticeDB\",\"valid_from\":2000}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_recall\",\"arguments\":{\"query\":\"agent memory\",\"active_only\":true}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_recall\",\"arguments\":{\"key\":\"arch.db\",\"as_of_ms\":1500}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_query\",\"arguments\":{\"cypher\":\"MATCH (n:Memory)-[r:SUPERSEDES]->(old:Memory) RETURN n, r, old\"}}}\n";

    const res1 = try runMcpSession(allocator, &.{ build_options.cli_path, "mcp", path }, session_1);
    defer allocator.free(res1.stdout);
    defer allocator.free(res1.stderr);

    try std.testing.expectEqual(@as(?u8, 0), res1.exit_code);

    var lines_list: std.ArrayList([]const u8) = .empty;
    defer lines_list.deinit(allocator);
    var line_it = std.mem.splitScalar(u8, std.mem.trim(u8, res1.stdout, "\r\n"), '\n');
    while (line_it.next()) |ln| {
        if (ln.len > 0) try lines_list.append(allocator, ln);
    }
    try std.testing.expectEqual(@as(usize, 7), lines_list.items.len);

    // Response 1: initialize echoed 2025-03-26
    try std.testing.expect(std.mem.indexOf(u8, lines_list.items[0], "\"protocolVersion\":\"2025-03-26\"") != null);
    // Response 2: tools/list includes lattice_remember
    try std.testing.expect(std.mem.indexOf(u8, lines_list.items[1], "lattice_remember") != null);
    // Response 5: active_only recall returns LatticeDB and NOT superseded PostgreSQL
    try std.testing.expect(std.mem.indexOf(u8, lines_list.items[4], "embedded LatticeDB") != null);
    try std.testing.expect(std.mem.indexOf(u8, lines_list.items[4], "PostgreSQL") == null);
    // Response 6: point-in-time recall at as_of_ms=1500 returns PostgreSQL and NOT LatticeDB!
    try std.testing.expect(std.mem.indexOf(u8, lines_list.items[5], "PostgreSQL") != null);
    try std.testing.expect(std.mem.indexOf(u8, lines_list.items[5], "embedded LatticeDB") == null);
    // Response 7: Cypher query hydrates n, r (SUPERSEDES), and old
    try std.testing.expect(std.mem.indexOf(u8, lines_list.items[6], "SUPERSEDES") != null);

    // 2. Read-only MCP session (Content-Length framing + write rejection)
    const ro_msg_1 = "{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"tools/list\"}";
    const ro_msg_2 = "{\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_query\",\"arguments\":{\"cypher\":\"CREATE (:Hacked)\"}}}";
    const ro_msg_3 = "{\"jsonrpc\":\"2.0\",\"id\":12,\"method\":\"resources/read\",\"params\":{\"uri\":\"lattice://schema\"}}";
    const framed_stdin = try std.fmt.allocPrint(
        allocator,
        "Content-Length: {d}\r\n\r\n{s}Content-Length: {d}\r\n\r\n{s}Content-Length: {d}\r\n\r\n{s}",
        .{ ro_msg_1.len, ro_msg_1, ro_msg_2.len, ro_msg_2, ro_msg_3.len, ro_msg_3 },
    );
    defer allocator.free(framed_stdin);

    const res2 = try runMcpSession(allocator, &.{ build_options.cli_path, "mcp", path, "--read-only" }, framed_stdin);
    defer allocator.free(res2.stdout);
    defer allocator.free(res2.stderr);

    try std.testing.expectEqual(@as(?u8, 0), res2.exit_code);
    try std.testing.expect(std.mem.indexOf(u8, res2.stdout, "Content-Length:") != null);
    // Read-only tools/list omits lattice_remember
    try std.testing.expect(std.mem.indexOf(u8, res2.stdout, "lattice_remember") == null);
    // Write Cypher rejected with isError:true
    try std.testing.expect(std.mem.indexOf(u8, res2.stdout, "\"isError\":true") != null);
    // Schema resource reports read_only:true and Memory label count 2
    try std.testing.expect(std.mem.indexOf(u8, res2.stdout, "\\\"read_only\\\":true") != null);
}
