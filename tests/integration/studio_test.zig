//! End-to-end subprocess + loopback TCP integration tests for `lattice studio <path>`.

const std = @import("std");
const compat = @import("compat");
const build_options = @import("build_options");

const io = std.testing.io;

fn cleanupStudioDb(path: []const u8) void {
    compat.fs.cwd().deleteFile(path) catch {};
    var wal_buf: [512]u8 = undefined;
    if (std.fmt.bufPrint(&wal_buf, "{s}-wal", .{path})) |wal| {
        compat.fs.cwd().deleteFile(wal) catch {};
    } else |_| {}
}

fn readListeningPortFromFile(file: std.Io.File) !u16 {
    var line_buf: [512]u8 = undefined;
    var len: usize = 0;
    while (len < line_buf.len) {
        var one: [1]u8 = undefined;
        const n = try file.readStreaming(io, &.{&one});
        if (n == 0) return error.UnexpectedEof;
        if (one[0] == '\n') break;
        line_buf[len] = one[0];
        len += 1;
    }
    const line = line_buf[0..len];
    const prefix = "http://127.0.0.1:";
    const start_idx = (std.mem.indexOf(u8, line, prefix) orelse return error.MissingListeningUrl) + prefix.len;
    var end_idx = start_idx;
    while (end_idx < line.len and std.ascii.isDigit(line[end_idx])) : (end_idx += 1) {}
    return try std.fmt.parseInt(u16, line[start_idx..end_idx], 10);
}

fn readListeningPort(child: *std.process.Child) !u16 {
    return readListeningPortFromFile(child.stdout.?);
}

fn readLineAllocFromFile(allocator: std.mem.Allocator, file: std.Io.File) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    while (true) {
        var one: [1]u8 = undefined;
        const n = try file.readStreaming(io, &.{&one});
        if (n == 0) return error.UnexpectedEof;
        if (one[0] == '\n') break;
        if (one[0] != '\r') try out.append(allocator, one[0]);
    }
    return try out.toOwnedSlice(allocator);
}

fn httpCall(
    allocator: std.mem.Allocator,
    port: u16,
    method: []const u8,
    target: []const u8,
    body: []const u8,
) ![]u8 {
    const addr = try std.Io.net.IpAddress.parse("127.0.0.1", port);
    const stream = try addr.connect(io, .{ .mode = .stream });
    defer stream.close(io);

    var wbuf: [4096]u8 = undefined;
    var sw = stream.writer(io, &wbuf);
    const w = &sw.interface;
    try w.print(
        "{s} {s} HTTP/1.1\r\nHost: 127.0.0.1:{d}\r\nContent-Type: application/json\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n",
        .{ method, target, port, body.len },
    );
    if (body.len > 0) {
        try w.writeAll(body);
    }
    try w.flush();

    var resp: std.ArrayList(u8) = .empty;
    errdefer resp.deinit(allocator);
    var rbuf: [8192]u8 = undefined;
    while (true) {
        var dest: [1][]u8 = .{&rbuf};
        const n = io.vtable.netRead(io.userdata, stream.socket.handle, &dest) catch |err| switch (err) {
            error.ConnectionResetByPeer => break,
            else => return err,
        };
        if (n == 0) break;
        try resp.appendSlice(allocator, rbuf[0..n]);
    }
    return try resp.toOwnedSlice(allocator);
}

test "studio cli: serves embedded UI and HTTP API over loopback TCP in writable and read-only modes" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_studio_integration.ltdb";
    cleanupStudioDb(path);
    defer cleanupStudioDb(path);

    // 1. Writable Studio session with --create and ephemeral --port=0
    {
        var child = try std.process.spawn(io, .{
            .argv = &.{ build_options.cli_path, "studio", path, "--create", "--port=0" },
            .stdin = .ignore,
            .stdout = .pipe,
            .stderr = .pipe,
        });
        defer {
            child.kill(io);
        }

        const port = try readListeningPort(&child);
        try std.testing.expect(port > 0);

        // Embedded HTML UI
        const html_resp = try httpCall(allocator, port, "GET", "/", "");
        defer allocator.free(html_resp);
        try std.testing.expect(std.mem.startsWith(u8, html_resp, "HTTP/1.1 200 OK"));
        try std.testing.expect(std.mem.indexOf(u8, html_resp, "Lattice Studio") != null);

        // Create two nodes, a connecting relationship, and an FTS index
        const n1 = try httpCall(
            allocator,
            port,
            "POST",
            "/api/node",
            "{\"action\":\"create\",\"labels\":[\"Paper\"],\"properties\":{\"title\":\"Personalized PageRank\",\"body\":\"Forward push local graph context retrieval\"}}",
        );
        defer allocator.free(n1);
        try std.testing.expect(std.mem.startsWith(u8, n1, "HTTP/1.1 200 OK"));

        const n2 = try httpCall(
            allocator,
            port,
            "POST",
            "/api/node",
            "{\"action\":\"create\",\"labels\":[\"Paper\"],\"properties\":{\"title\":\"Copy-on-Write Forking\",\"body\":\"Instant zero copy database branching for agents\"}}",
        );
        defer allocator.free(n2);
        try std.testing.expect(std.mem.startsWith(u8, n2, "HTTP/1.1 200 OK"));

        const e1 = try httpCall(
            allocator,
            port,
            "POST",
            "/api/edge",
            "{\"action\":\"create\",\"source_id\":1,\"target_id\":2,\"type\":\"REFERENCES\"}",
        );
        defer allocator.free(e1);
        try std.testing.expect(std.mem.startsWith(u8, e1, "HTTP/1.1 200 OK"));

        const idx = try httpCall(
            allocator,
            port,
            "POST",
            "/api/index",
            "{\"action\":\"create\",\"kind\":\"fts\",\"label\":\"Paper\",\"property\":\"body\"}",
        );
        defer allocator.free(idx);
        try std.testing.expect(std.mem.startsWith(u8, idx, "HTTP/1.1 200 OK"));

        // Cypher query + automatic subgraph projection
        const q = try httpCall(
            allocator,
            port,
            "POST",
            "/api/query",
            "{\"cypher\":\"MATCH (p:Paper) RETURN p\",\"mode\":\"run\"}",
        );
        defer allocator.free(q);
        try std.testing.expect(std.mem.indexOf(u8, q, "\"row_count\":2") != null);
        try std.testing.expect(std.mem.indexOf(u8, q, "\"REFERENCES\"") != null);

        // Shortest path
        const sp = try httpCall(
            allocator,
            port,
            "POST",
            "/api/shortest-path",
            "{\"source_id\":1,\"target_id\":2}",
        );
        defer allocator.free(sp);
        try std.testing.expect(std.mem.indexOf(u8, sp, "\"found\":true,\"hops\":1") != null);

        // GraphRAG Context Lab
        const ctx = try httpCall(
            allocator,
            port,
            "POST",
            "/api/context",
            "{\"query_text\":\"retrieval\",\"max_hops\":2,\"max_nodes\":10,\"max_tokens\":1000}",
        );
        defer allocator.free(ctx);
        try std.testing.expect(std.mem.indexOf(u8, ctx, "Copy-on-Write Forking") != null);

        // Prometheus /metrics scrape endpoint & JSON /api/metrics + flight recorder controls
        const slow_cfg = try httpCall(
            allocator,
            port,
            "POST",
            "/api/metrics",
            "{\"action\":\"set_slow_threshold_us\",\"threshold_us\":0}",
        );
        defer allocator.free(slow_cfg);
        try std.testing.expect(std.mem.indexOf(u8, slow_cfg, "\"ok\":true") != null);

        const q_metrics = try httpCall(
            allocator,
            port,
            "POST",
            "/api/query",
            "{\"cypher\":\"CALL db.metrics() YIELD name, category, value RETURN name, category, value LIMIT 5\",\"mode\":\"run\"}",
        );
        defer allocator.free(q_metrics);
        try std.testing.expect(std.mem.indexOf(u8, q_metrics, "\"row_count\":5") != null);

        const prom = try httpCall(allocator, port, "GET", "/metrics", "");
        defer allocator.free(prom);
        try std.testing.expect(std.mem.startsWith(u8, prom, "HTTP/1.1 200 OK"));
        try std.testing.expect(std.mem.indexOf(u8, prom, "Content-Type: text/plain; version=0.0.4") != null);
        try std.testing.expect(std.mem.indexOf(u8, prom, "lattice_graph_nodes 2") != null);

        const obs_json = try httpCall(allocator, port, "GET", "/api/metrics", "");
        defer allocator.free(obs_json);
        try std.testing.expect(std.mem.indexOf(u8, obs_json, "\"slow_queries\":[{") != null);

        // Changefeed polling & WAL checkpoint so persisted file has all state before process termination
        const ch = try httpCall(allocator, port, "GET", "/api/changes?after=0&limit=20", "");
        defer allocator.free(ch);
        try std.testing.expect(std.mem.indexOf(u8, ch, "node.insert") != null);

        const ckpt = try httpCall(allocator, port, "POST", "/api/maintenance", "{\"action\":\"checkpoint\"}");
        defer allocator.free(ckpt);
        try std.testing.expect(std.mem.indexOf(u8, ckpt, "\"ok\":true") != null);
    }

    // 2. Read-Only Studio session on the persisted database file
    {
        var ro_child = try std.process.spawn(io, .{
            .argv = &.{ build_options.cli_path, "studio", path, "--read-only", "--port=0" },
            .stdin = .ignore,
            .stdout = .pipe,
            .stderr = .pipe,
        });
        defer {
            ro_child.kill(io);
        }

        const ro_port = try readListeningPort(&ro_child);
        const sub = try httpCall(allocator, ro_port, "GET", "/api/subgraph?limit=50", "");
        defer allocator.free(sub);
        try std.testing.expect(std.mem.startsWith(u8, sub, "HTTP/1.1 200 OK"));
        try std.testing.expect(std.mem.indexOf(u8, sub, "Personalized PageRank") != null);

        const blocked = try httpCall(
            allocator,
            ro_port,
            "POST",
            "/api/node",
            "{\"action\":\"create\",\"labels\":[\"Blocked\"]}",
        );
        defer allocator.free(blocked);
        try std.testing.expect(std.mem.startsWith(u8, blocked, "HTTP/1.1 403 Forbidden"));
    }
}

test "mcp --studio-port=0: co-hosts live Studio HTTP inspector alongside stdio MCP without stdout pollution" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_mcp_cohosted_studio.ltdb";
    cleanupStudioDb(path);
    defer cleanupStudioDb(path);

    var child = try std.process.spawn(io, .{
        .argv = &.{ build_options.cli_path, "mcp", path, "--studio-port=0" },
        .stdin = .pipe,
        .stdout = .pipe,
        .stderr = .pipe,
    });
    var waited = false;
    defer if (!waited) child.kill(io);

    // Studio banner MUST arrive on stderr, leaving stdout pure JSON-RPC.
    const port = try readListeningPortFromFile(child.stderr.?);
    try std.testing.expect(port > 0);

    var wbuf: [4096]u8 = undefined;
    var stdin_writer = child.stdin.?.writerStreaming(io, &wbuf);
    const mcp_in = &stdin_writer.interface;

    // 1. Initialize MCP over stdio and remember an agent memory
    try mcp_in.writeAll("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2024-11-05\"}}\n");
    try mcp_in.writeAll("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"key\":\"arch.storage\",\"text\":\"Co-hosted MCP and Studio share one Database handle\",\"kind\":\"fact\"}}}\n");
    try mcp_in.flush();

    const init_resp = try readLineAllocFromFile(allocator, child.stdout.?);
    defer allocator.free(init_resp);
    try std.testing.expect(std.mem.startsWith(u8, init_resp, "{\"jsonrpc\":\"2.0\",\"id\":1,"));

    const rem_resp = try readLineAllocFromFile(allocator, child.stdout.?);
    defer allocator.free(rem_resp);
    try std.testing.expect(std.mem.indexOf(u8, rem_resp, "Co-hosted MCP and Studio share one Database handle") != null);

    // 2. Studio HTTP immediately sees the MCP write on the same live database without lock contention
    const sub = try httpCall(allocator, port, "GET", "/api/subgraph?limit=50", "");
    defer allocator.free(sub);
    try std.testing.expect(std.mem.startsWith(u8, sub, "HTTP/1.1 200 OK"));
    try std.testing.expect(std.mem.indexOf(u8, sub, "Co-hosted MCP and Studio share one Database handle") != null);

    // 3. Mutate from Studio HTTP and verify MCP stdio sees it immediately
    const studio_node = try httpCall(
        allocator,
        port,
        "POST",
        "/api/node",
        "{\"action\":\"create\",\"labels\":[\"Topic\"],\"properties\":{\"name\":\"Live Agent Brain\"}}",
    );
    defer allocator.free(studio_node);
    try std.testing.expect(std.mem.startsWith(u8, studio_node, "HTTP/1.1 200 OK"));

    try mcp_in.writeAll("{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_query\",\"arguments\":{\"cypher\":\"MATCH (t:Topic) RETURN t.name AS name\"}}}\n");
    try mcp_in.flush();

    const query_resp = try readLineAllocFromFile(allocator, child.stdout.?);
    defer allocator.free(query_resp);
    try std.testing.expect(std.mem.indexOf(u8, query_resp, "Live Agent Brain") != null);

    // 4. Closing MCP stdin cleanly stops co-hosted Studio and checkpoints/closes the database
    child.stdin.?.close(io);
    child.stdin = null;
    const term = try child.wait(io);
    waited = true;
    try std.testing.expectEqual(std.process.Child.Term{ .exited = 0 }, term);
}
