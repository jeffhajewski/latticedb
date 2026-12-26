//! Lattice Studio (`lattice studio <path>`) — Embedded local visual graph,
//! Cypher, vector, changefeed, and GraphRAG Personalized PageRank inspector.
//!
//! Zero external runtime dependencies: embeds `studio_ui.html` directly into the
//! `lattice` binary and serves an HTTP/1.1 JSON + Server-Sent Events (SSE) API
//! guarded by a reader-writer lock (`compat.RwLock`) so concurrent queries and
//! long-lived SSE changefeed streams never block one another.

const std = @import("std");
const builtin = @import("builtin");
const compat = @import("compat");
const lattice = @import("lattice");
const mcp = @import("mcp.zig");

const Allocator = std.mem.Allocator;
const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;
const PropertyValue = lattice.core.types.PropertyValue;
const VectorMetric = lattice.storage.database.VectorMetric;
const NodeId = lattice.core.types.NodeId;
const EdgeId = lattice.core.types.EdgeId;
const ResultValue = lattice.storage.database.ResultValue;
const context_mod = lattice.graph.context;

const studio_html = @embedFile("studio_ui.html");
const max_http_body_bytes: usize = 16 * 1024 * 1024;

pub const StudioOptions = struct {
    host: []const u8 = "127.0.0.1",
    port: u16 = 7474,
    read_only: bool = false,
    open_browser: bool = false,
    db_path: []const u8 = ":memory:",
    embed_model: ?[]const u8 = null,
};

pub const StudioState = struct {
    allocator: Allocator,
    db: *Database,
    db_path: []const u8,
    read_only: bool,
    embed_model: ?[]const u8 = null,
    owned_rwlock: compat.RwLock = .{},
    external_rwlock: ?*compat.RwLock = null,
    stop_requested: std.atomic.Value(bool) = .init(false),
    active_connections: std.atomic.Value(usize) = .init(0),
    close_after_request: bool = false,

    pub fn init(allocator: Allocator, db: *Database, db_path: []const u8, read_only: bool) StudioState {
        return .{
            .allocator = allocator,
            .db = db,
            .db_path = db_path,
            .read_only = read_only or db.isReadOnly(),
        };
    }

    pub inline fn lockShared(self: *StudioState) void {
        if (self.external_rwlock) |lk| lk.lockShared() else self.owned_rwlock.lockShared();
    }

    pub inline fn unlockShared(self: *StudioState) void {
        if (self.external_rwlock) |lk| lk.unlockShared() else self.owned_rwlock.unlockShared();
    }

    pub inline fn lockExclusive(self: *StudioState) void {
        if (self.external_rwlock) |lk| lk.lock() else self.owned_rwlock.lock();
    }

    pub inline fn unlockExclusive(self: *StudioState) void {
        if (self.external_rwlock) |lk| lk.unlock() else self.owned_rwlock.unlock();
    }
};

pub const HttpResponse = struct {
    status_code: u16 = 200,
    status_text: []const u8 = "OK",
    content_type: []const u8 = "application/json; charset=utf-8",
    body: []const u8,
};

const ConnectionArgs = struct {
    io: std.Io,
    state: *StudioState,
    stream: std.Io.net.Stream,
};

pub fn serve(
    io: std.Io,
    allocator: Allocator,
    db: *Database,
    stdout: anytype,
    stderr: anytype,
    options: StudioOptions,
) !void {
    const host_ip = if (std.mem.eql(u8, options.host, "localhost")) "127.0.0.1" else options.host;
    const addr = std.Io.net.IpAddress.parse(host_ip, options.port) catch {
        try stderr.print("Error: Invalid bind address '{s}:{d}'\n", .{ options.host, options.port });
        return error.InvalidAddress;
    };

    var server = addr.listen(io, .{ .reuse_address = true }) catch |err| {
        try stderr.print("Error: Failed to listen on {s}:{d}: {s}\n", .{ host_ip, options.port, @errorName(err) });
        return err;
    };
    defer server.deinit(io);

    const bound_port = server.socket.address.getPort();
    var state = StudioState.init(allocator, db, options.db_path, options.read_only);
    state.embed_model = options.embed_model;

    var url_buf: [256]u8 = undefined;
    const display_host = if (std.mem.indexOfScalar(u8, host_ip, ':') != null) "localhost" else host_ip;
    const url = try std.fmt.bufPrint(&url_buf, "http://{s}:{d}", .{ display_host, bound_port });

    try stdout.print("Lattice Studio listening on {s} ({s}{s})\n", .{
        url,
        options.db_path,
        if (state.read_only) ", read-only" else "",
    });
    flushIfSupported(stdout);

    if (options.open_browser) {
        tryOpenBrowser(io, url);
    }

    while (!state.stop_requested.load(.acquire)) {
        const stream = server.accept(io) catch |err| switch (err) {
            error.ConnectionAborted => continue,
            error.SocketNotListening => break,
            else => return err,
        };

        const conn_args = allocator.create(ConnectionArgs) catch {
            stream.close(io);
            continue;
        };
        conn_args.* = .{
            .io = io,
            .state = &state,
            .stream = stream,
        };

        _ = state.active_connections.fetchAdd(1, .acq_rel);
        const thread = std.Thread.spawn(.{}, connectionWorker, .{conn_args}) catch {
            allocator.destroy(conn_args);
            defer _ = state.active_connections.fetchSub(1, .acq_rel);
            handleConnection(io, &state, stream);
            continue;
        };
        thread.detach();
    }
}

pub const BackgroundStudio = struct {
    io: std.Io,
    allocator: Allocator,
    server: std.Io.net.Server,
    wake_ip: []u8,
    bound_port: u16,
    state: StudioState,
    accept_thread: ?std.Thread = null,

    pub fn start(
        io: std.Io,
        allocator: Allocator,
        db: *Database,
        log_writer: anytype,
        err_writer: anytype,
        options: StudioOptions,
        shared_rwlock: ?*compat.RwLock,
    ) !*BackgroundStudio {
        const host_ip = if (std.mem.eql(u8, options.host, "localhost")) "127.0.0.1" else options.host;
        const addr = std.Io.net.IpAddress.parse(host_ip, options.port) catch {
            try err_writer.print("Error: Invalid bind address '{s}:{d}'\n", .{ options.host, options.port });
            flushIfSupported(err_writer);
            return error.InvalidAddress;
        };

        var server = addr.listen(io, .{ .reuse_address = true }) catch |err| {
            try err_writer.print("Error: Failed to listen on {s}:{d}: {s}\n", .{ host_ip, options.port, @errorName(err) });
            flushIfSupported(err_writer);
            return err;
        };
        errdefer server.deinit(io);

        const bound_port = server.socket.address.getPort();
        const wake_host = if (std.mem.eql(u8, host_ip, "0.0.0.0"))
            "127.0.0.1"
        else if (std.mem.eql(u8, host_ip, "::"))
            "::1"
        else
            host_ip;
        const wake_ip = try allocator.dupe(u8, wake_host);
        errdefer allocator.free(wake_ip);

        const bg = try allocator.create(BackgroundStudio);
        errdefer allocator.destroy(bg);

        var st = StudioState.init(allocator, db, options.db_path, options.read_only);
        st.embed_model = options.embed_model;
        st.external_rwlock = shared_rwlock;
        st.close_after_request = true;

        bg.* = .{
            .io = io,
            .allocator = allocator,
            .server = server,
            .wake_ip = wake_ip,
            .bound_port = bound_port,
            .state = st,
            .accept_thread = null,
        };

        var url_buf: [256]u8 = undefined;
        const display_host = if (std.mem.indexOfScalar(u8, host_ip, ':') != null) "localhost" else host_ip;
        const url = try std.fmt.bufPrint(&url_buf, "http://{s}:{d}", .{ display_host, bound_port });

        try log_writer.print("Lattice Studio listening on {s} ({s}{s})\n", .{
            url,
            options.db_path,
            if (bg.state.read_only) ", read-only" else "",
        });
        flushIfSupported(log_writer);

        if (options.open_browser) {
            tryOpenBrowser(io, url);
        }

        bg.accept_thread = try std.Thread.spawn(.{}, backgroundAcceptLoop, .{bg});
        return bg;
    }

    pub fn stop(self: *BackgroundStudio) void {
        self.state.stop_requested.store(true, .release);

        if (std.Io.net.IpAddress.parse(self.wake_ip, self.bound_port)) |wake_addr| {
            if (wake_addr.connect(self.io, .{ .mode = .stream })) |wake_stream| {
                wake_stream.close(self.io);
            } else |_| {}
        } else |_| {}

        if (self.accept_thread) |thread| {
            thread.join();
            self.accept_thread = null;
        }

        var spins: usize = 0;
        while (self.state.active_connections.load(.acquire) > 0 and spins < 400) : (spins += 1) {
            compat.sleep(5 * std.time.ns_per_ms);
        }

        self.state.lockExclusive();
        self.state.unlockExclusive();

        self.server.deinit(self.io);
        const alloc = self.allocator;
        alloc.free(self.wake_ip);
        alloc.destroy(self);
    }

    fn backgroundAcceptLoop(self: *BackgroundStudio) void {
        while (!self.state.stop_requested.load(.acquire)) {
            const stream = self.server.accept(self.io) catch |err| switch (err) {
                error.ConnectionAborted => continue,
                error.SocketNotListening => break,
                else => break,
            };

            if (self.state.stop_requested.load(.acquire)) {
                stream.close(self.io);
                break;
            }

            const conn_args = self.allocator.create(ConnectionArgs) catch {
                stream.close(self.io);
                continue;
            };
            conn_args.* = .{
                .io = self.io,
                .state = &self.state,
                .stream = stream,
            };

            _ = self.state.active_connections.fetchAdd(1, .acq_rel);
            const thread = std.Thread.spawn(.{}, connectionWorker, .{conn_args}) catch {
                self.allocator.destroy(conn_args);
                defer _ = self.state.active_connections.fetchSub(1, .acq_rel);
                handleConnection(self.io, &self.state, stream);
                continue;
            };
            thread.detach();
        }
    }
};

fn flushIfSupported(writer: anytype) void {
    const T = @TypeOf(writer);
    const info = @typeInfo(T);
    if (info == .pointer) {
        if (@hasDecl(info.pointer.child, "flush")) {
            writer.flush() catch {};
        }
    } else if (@hasDecl(T, "flush")) {
        var copy = writer;
        copy.flush() catch {};
    }
}

fn tryOpenBrowser(io: std.Io, url: []const u8) void {
    if (!std.process.can_spawn) return;
    const argv: []const []const u8 = switch (builtin.os.tag) {
        .macos => &.{ "open", url },
        .linux => &.{ "xdg-open", url },
        .windows => &.{ "cmd", "/c", "start", url },
        else => return,
    };
    var child = std.process.spawn(io, .{
        .argv = argv,
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
    }) catch return;
    _ = child.wait(io) catch {};
}

fn connectionWorker(args: *ConnectionArgs) void {
    const io = args.io;
    const state = args.state;
    const stream = args.stream;
    state.allocator.destroy(args);
    defer _ = state.active_connections.fetchSub(1, .acq_rel);
    handleConnection(io, state, stream);
}

const SocketReader = struct {
    io: std.Io,
    stream: std.Io.net.Stream,
    buf: [8192]u8 = undefined,
    pos: usize = 0,
    end: usize = 0,
    eof: bool = false,

    fn readByte(self: *SocketReader) ?u8 {
        if (self.pos >= self.end) {
            if (self.eof) return null;
            var dest: [1][]u8 = .{&self.buf};
            const n = self.io.vtable.netRead(self.io.userdata, self.stream.socket.handle, &dest) catch {
                self.eof = true;
                return null;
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

    fn readLineAlloc(self: *SocketReader, allocator: Allocator, max_len: usize) !?[]u8 {
        var line: std.ArrayList(u8) = .empty;
        errdefer line.deinit(allocator);

        while (true) {
            const b = self.readByte() orelse {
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
            if (line.items.len >= max_len) return error.HeaderTooLarge;
            try line.append(allocator, b);
        }
    }

    fn readExact(self: *SocketReader, dest: []u8) bool {
        var i: usize = 0;
        while (i < dest.len) : (i += 1) {
            dest[i] = self.readByte() orelse return false;
        }
        return true;
    }
};

fn handleConnection(io: std.Io, state: *StudioState, stream: std.Io.net.Stream) void {
    defer stream.close(io);

    var reader = SocketReader{ .io = io, .stream = stream };
    var wbuf: [16384]u8 = undefined;
    var sw = stream.writer(io, &wbuf);
    const out = &sw.interface;

    // Support HTTP/1.1 keep-alive requests on the same socket until EOF or SSE upgrade.
    while (!state.stop_requested.load(.acquire)) {
        var arena = std.heap.ArenaAllocator.init(state.allocator);
        defer arena.deinit();
        const req_alloc = arena.allocator();

        const req_line = (reader.readLineAlloc(req_alloc, 16384) catch return) orelse return;
        const trimmed_line = std.mem.trim(u8, req_line, " \t\r");
        if (trimmed_line.len == 0) continue;

        var parts = std.mem.tokenizeScalar(u8, trimmed_line, ' ');
        const method = parts.next() orelse return;
        const target = parts.next() orelse return;

        var content_len: usize = 0;
        var close_conn = state.close_after_request or state.stop_requested.load(.acquire);

        while (true) {
            const hdr = (reader.readLineAlloc(req_alloc, 16384) catch return) orelse return;
            if (hdr.len == 0) break;
            if (std.mem.indexOfScalar(u8, hdr, ':')) |colon| {
                const name = std.mem.trim(u8, hdr[0..colon], " \t");
                const val = std.mem.trim(u8, hdr[colon + 1 ..], " \t");
                if (std.ascii.eqlIgnoreCase(name, "content-length")) {
                    content_len = std.fmt.parseInt(usize, val, 10) catch return;
                } else if (std.ascii.eqlIgnoreCase(name, "connection")) {
                    if (std.ascii.eqlIgnoreCase(val, "close")) close_conn = true;
                }
            }
        }

        if (content_len > max_http_body_bytes) {
            writeHttpResponse(out, .{
                .status_code = 413,
                .status_text = "Payload Too Large",
                .body = "{\"error\":\"Payload exceeds 16 MiB limit\"}",
            }, true) catch {};
            return;
        }

        const body = req_alloc.alloc(u8, content_len) catch return;
        if (content_len > 0 and !reader.readExact(body)) return;

        const path_only = splitPathAndQuery(target).path;
        if (std.mem.eql(u8, method, "GET") and std.mem.eql(u8, path_only, "/api/events")) {
            serveSseEvents(req_alloc, state, out, splitPathAndQuery(target).query);
            return;
        }

        if (std.mem.eql(u8, method, "OPTIONS")) {
            writeHttpResponse(out, .{
                .status_code = 204,
                .status_text = "No Content",
                .body = "",
            }, close_conn) catch return;
            if (close_conn) return;
            continue;
        }

        const resp = handleHttpRequest(req_alloc, state, method, target, body) catch |err| HttpResponse{
            .status_code = 500,
            .status_text = "Internal Server Error",
            .body = std.fmt.allocPrint(req_alloc, "{{\"error\":\"{s}\"}}", .{@errorName(err)}) catch "{\"error\":\"InternalError\"}",
        };

        writeHttpResponse(out, resp, close_conn) catch return;
        if (close_conn) return;
    }
}

fn writeHttpResponse(out: *std.Io.Writer, resp: HttpResponse, close_conn: bool) !void {
    try out.print(
        "HTTP/1.1 {d} {s}\r\n" ++
            "Content-Type: {s}\r\n" ++
            "Content-Length: {d}\r\n" ++
            "Cache-Control: no-store\r\n" ++
            "Access-Control-Allow-Origin: *\r\n" ++
            "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n" ++
            "Access-Control-Allow-Headers: Content-Type\r\n" ++
            "Connection: {s}\r\n\r\n",
        .{
            resp.status_code,
            resp.status_text,
            resp.content_type,
            resp.body.len,
            if (close_conn) "close" else "keep-alive",
        },
    );
    if (resp.body.len > 0) {
        try out.writeAll(resp.body);
    }
    try out.flush();
}

fn serveSseEvents(
    allocator: Allocator,
    state: *StudioState,
    out: *std.Io.Writer,
    query_string: []const u8,
) void {
    out.writeAll(
        "HTTP/1.1 200 OK\r\n" ++
            "Content-Type: text/event-stream; charset=utf-8\r\n" ++
            "Cache-Control: no-cache, no-store\r\n" ++
            "Connection: keep-alive\r\n" ++
            "X-Accel-Buffering: no\r\n" ++
            "Access-Control-Allow-Origin: *\r\n\r\n" ++
            ": connected\n\n",
    ) catch return;
    out.flush() catch return;

    var cursor: u64 = parseQueryU64(allocator, query_string, "after") orelse 0;
    var idle_ticks: usize = 0;

    while (!state.stop_requested.load(.acquire)) {
        var step_arena = std.heap.ArenaAllocator.init(state.allocator);
        defer step_arena.deinit();
        const step_alloc = step_arena.allocator();

        var frames_out = mcp.JsonBuf.init(step_alloc);
        var emitted = false;

        {
            state.lockShared();
            defer state.unlockShared();

            if (state.db.readChanges(cursor, 64, 0)) |*batch_val| {
                var batch = batch_val.*;
                defer batch.deinit();

                for (batch.records) |rec| {
                    if (rec.sequence > cursor) cursor = rec.sequence;
                    emitted = true;
                    frames_out.print("id: {d}\nevent: change\ndata: {{\"sequence\":{d},\"kind\":", .{ rec.sequence, rec.sequence }) catch break;
                    mcp.writeJsonString(&frames_out, rec.kind) catch break;
                    frames_out.writeAll(",\"payload\":") catch break;
                    mcp.writePropertyValueJson(&frames_out, rec.payload, false) catch break;
                    frames_out.writeAll("}\n\n") catch break;
                }
            } else |err| switch (err) {
                DatabaseError.ChangesTrimmed => {
                    const status = state.db.changefeedStatus() catch null;
                    if (status) |st| {
                        cursor = if (st.oldest_sequence) |oldest| oldest -| 1 else st.last_sequence;
                    }
                },
                else => {},
            }
        }

        if (emitted) {
            idle_ticks = 0;
            out.writeAll(frames_out.list.items) catch return;
            out.flush() catch return;
            continue;
        }

        var tick: usize = 0;
        while (tick < 5) : (tick += 1) {
            if (state.stop_requested.load(.acquire)) return;
            compat.sleep(50 * std.time.ns_per_ms);
        }
        idle_ticks += 1;
        if (idle_ticks >= 16) {
            idle_ticks = 0;
            out.writeAll(": keepalive\n\n") catch return;
            out.flush() catch return;
        }
    }
}

// ============================================================================
// Pure HTTP Router & Endpoint Handlers
// ============================================================================

const SplitTarget = struct {
    path: []const u8,
    query: []const u8,
};

fn splitPathAndQuery(target: []const u8) SplitTarget {
    if (std.mem.indexOfScalar(u8, target, '?')) |q_idx| {
        return .{ .path = target[0..q_idx], .query = target[q_idx + 1 ..] };
    }
    return .{ .path = target, .query = "" };
}

pub fn handleHttpRequest(
    allocator: Allocator,
    state: *StudioState,
    method: []const u8,
    target: []const u8,
    body: []const u8,
) !HttpResponse {
    const split = splitPathAndQuery(target);
    const path = split.path;
    const query = split.query;

    if (std.mem.eql(u8, method, "GET")) {
        if (std.mem.eql(u8, path, "/") or std.mem.eql(u8, path, "/index.html")) {
            return .{
                .status_code = 200,
                .status_text = "OK",
                .content_type = "text/html; charset=utf-8",
                .body = studio_html,
            };
        }
        if (std.mem.eql(u8, path, "/metrics")) {
            state.lockShared();
            defer state.unlockShared();
            const prom = try state.db.formatMetricsPrometheus(allocator);
            return .{
                .status_code = 200,
                .status_text = "OK",
                .content_type = "text/plain; version=0.0.4; charset=utf-8",
                .body = prom,
            };
        }
        if (std.mem.eql(u8, path, "/api/metrics")) {
            state.lockShared();
            defer state.unlockShared();
            const json = try state.db.formatMetricsJson(allocator);
            return .{ .body = json };
        }
        if (std.mem.eql(u8, path, "/api/info")) {
            return try handleGetInfo(allocator, state);
        }
        if (std.mem.eql(u8, path, "/api/schema")) {
            state.lockShared();
            defer state.unlockShared();
            const json = try mcp.buildSchemaJson(allocator, state.db, state.read_only);
            return .{ .body = json };
        }
        if (std.mem.eql(u8, path, "/api/subgraph")) {
            return try handleGetSubgraph(allocator, state, query);
        }
        if (std.mem.eql(u8, path, "/api/node")) {
            return try handleGetNodeDetail(allocator, state, query);
        }
        if (std.mem.eql(u8, path, "/api/changes")) {
            return try handleGetChanges(allocator, state, query);
        }
        if (std.mem.eql(u8, path, "/api/models")) {
            return try handleGetModels(allocator, state);
        }
        return jsonError(allocator, 404, "Not Found", "Unknown GET endpoint");
    }

    if (std.mem.eql(u8, method, "POST")) {
        if (std.mem.eql(u8, path, "/api/query")) {
            return try handlePostQuery(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/context")) {
            return try handlePostContext(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/embed")) {
            return try handlePostEmbed(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/shortest-path")) {
            return try handlePostShortestPath(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/similar") or std.mem.eql(u8, path, "/api/search")) {
            return try handlePostSimilar(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/node")) {
            return try handlePostNode(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/edge")) {
            return try handlePostEdge(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/index")) {
            return try handlePostIndex(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/maintenance")) {
            return try handlePostMaintenance(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/metrics")) {
            return try handlePostMetrics(allocator, state, body);
        }
        return jsonError(allocator, 404, "Not Found", "Unknown POST endpoint");
    }

    return jsonError(allocator, 405, "Method Not Allowed", "Unsupported HTTP method");
}

fn jsonError(allocator: Allocator, code: u16, status_text: []const u8, msg: []const u8) !HttpResponse {
    var out = mcp.JsonBuf.init(allocator);
    try out.writeAll("{\"error\":");
    try mcp.writeJsonString(&out, msg);
    try out.writeByte('}');
    return .{
        .status_code = code,
        .status_text = status_text,
        .body = try out.toOwnedSlice(),
    };
}

fn handleGetModels(allocator: Allocator, state: *StudioState) !HttpResponse {
    const registry = lattice.vector.model_registry;
    const accel = lattice.vector.apple_accel;
    const hw_backend = if (accel.metalAvailable())
        "apple_metal_amx"
    else if (accel.is_apple)
        "apple_accelerate_amx"
    else
        "simd_cpu";
    const cache_dir = registry.resolveCacheDir(allocator) catch "";
    const active = registry.effectiveModelSpec(state.embed_model);

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"backend\":");
    try mcp.writeJsonString(w, hw_backend);
    try w.writeAll(",\"cache_dir\":");
    try mcp.writeJsonString(w, cache_dir);
    try w.writeAll(",\"active_model\":");
    try mcp.writeJsonString(w, active);
    try w.writeAll(",\"models\":[");
    for (registry.presets, 0..) |p, i| {
        if (i > 0) try w.writeByte(',');
        const cpath = registry.presetCachedPath(allocator, &p) catch "";
        const cached = cpath.len > 0 and registry.fileExistsNonEmpty(cpath);
        try w.writeAll("{\"name\":");
        try mcp.writeJsonString(w, p.canonical_name);
        try w.print(",\"dimensions\":{d},\"size_bytes\":{d},\"cached\":{},\"description\":", .{
            p.dimensions,
            p.approx_bytes,
            cached,
        });
        try mcp.writeJsonString(w, p.description);
        try w.writeByte('}');
    }
    try w.writeAll("]}");
    return .{ .body = try out.toOwnedSlice() };
}

fn handlePostEmbed(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;
    const text_val = obj.get("text") orelse return jsonError(allocator, 400, "Bad Request", "Missing required string: text");
    if (text_val != .string) return jsonError(allocator, 400, "Bad Request", "text must be a string");

    const model_spec = optNonEmptyString(obj, "model") orelse state.embed_model;
    const start_ns = compat.nanoTimestamp();
    const acquired = lattice.vector.model_registry.acquireGlobalEngine(model_spec) catch |err| {
        return jsonError(allocator, 400, "Bad Request", @errorName(err));
    };
    const vec = acquired.engine.embed(allocator, text_val.string) catch |err| {
        return jsonError(allocator, 500, "Internal Server Error", @errorName(err));
    };
    const duration_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"backend\":");
    try mcp.writeJsonString(w, acquired.engine.backendName());
    try w.writeAll(",\"path\":");
    try mcp.writeJsonString(w, acquired.resolved_path);
    try w.print(",\"dimensions\":{d},\"duration_us\":{d},\"vector\":[", .{ vec.len, duration_us });
    for (vec, 0..) |v, i| {
        if (i > 0) try w.writeByte(',');
        try w.print("{d:.7}", .{v});
    }
    try w.writeAll("]}");
    return .{ .body = try out.toOwnedSlice() };
}

fn handleGetInfo(allocator: Allocator, state: *StudioState) !HttpResponse {
    state.lockShared();
    defer state.unlockShared();

    const db = state.db;
    const hdr = db.page_manager.getHeader();
    const bp_stats = db.buffer_pool.getStats();
    const qc_stats = db.queryCacheStats();
    const feed = try db.changefeedStatus();
    var policy_buf: [48]u8 = undefined;
    const policy = feed.retention.format(&policy_buf);
    const file_bytes: u64 = db.page_manager.file.size() catch 0;
    const wal_frames: u64 = if (db.wal) |w| w.header.frame_count else 0;

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"version\":");
    try mcp.writeJsonString(w, lattice.VERSION);
    try w.writeAll(",\"path\":");
    try mcp.writeJsonString(w, state.db_path);
    try w.print(
        ",\"read_only\":{},\"node_count\":{d},\"edge_count\":{d},\"page_size\":{d},\"page_count\":{d},\"file_bytes\":{d},\"format_version\":{d},\"min_reader_version\":{d},\"id_key_order\":",
        .{
            state.read_only,
            db.nodeCount(),
            db.edgeCount(),
            db.page_manager.getPageSize(),
            db.page_manager.pageCount(),
            file_bytes,
            hdr.format_version,
            hdr.min_reader_version,
        },
    );
    try mcp.writeJsonString(w, hdr.idKeyOrder().name());
    try w.print(
        ",\"wal_enabled\":{},\"wal_frames\":{d},\"fts_enabled\":{},\"vector_enabled\":{},\"scoped_vector_count\":{d}",
        .{
            db.wal != null,
            wal_frames,
            db.hasPersistedFtsIndex(),
            db.hasPersistedVectorIndex(),
            db.scoped_vector_indexes.items.len,
        },
    );
    try w.print(
        ",\"buffer_pool\":{{\"total_frames\":{d},\"free_frames\":{d},\"pinned_frames\":{d},\"dirty_frames\":{d}}}",
        .{ bp_stats.total_frames, bp_stats.free_frames, bp_stats.pinned_frames, bp_stats.dirty_frames },
    );
    try w.print(
        ",\"query_cache\":{{\"entries\":{d},\"hits\":{d},\"misses\":{d}}}",
        .{ qc_stats.entries, qc_stats.hits, qc_stats.misses },
    );
    try w.writeAll(",\"changefeed\":{\"retention\":");
    try mcp.writeJsonString(w, policy);
    try w.print(
        ",\"oldest_sequence\":{d},\"last_sequence\":{d}}}}}",
        .{ feed.oldest_sequence orelse 0, feed.last_sequence },
    );

    return .{ .body = try out.toOwnedSlice() };
}

fn handleGetSubgraph(allocator: Allocator, state: *StudioState, query: []const u8) !HttpResponse {
    state.lockShared();
    defer state.unlockShared();

    const db = state.db;
    const node_id_opt = parseQueryU64(allocator, query, "node_id");
    const label_opt = try parseQueryString(allocator, query, "label");
    const hops_raw = parseQueryU64(allocator, query, "hops") orelse 1;
    const hops: usize = @intCast(@min(hops_raw, 3));
    const limit_raw = parseQueryU64(allocator, query, "limit") orelse 120;
    const limit: usize = @intCast(@max(@as(u64, 1), @min(limit_raw, 400)));

    var node_order: std.ArrayList(NodeId) = .empty;
    var node_depths = std.AutoHashMap(NodeId, usize).init(allocator);
    var truncated = false;

    if (node_id_opt) |seed_id| {
        if (seed_id > 0 and (db.nodeExists(seed_id) catch false)) {
            try node_depths.put(seed_id, 0);
            try node_order.append(allocator, seed_id);
        }
    } else if (label_opt) |lbl| {
        if (lbl.len > 0) {
            if (db.getNodesByLabel(lbl)) |ids| {
                defer db.allocator.free(ids);
                for (ids) |nid| {
                    if (node_order.items.len >= limit) {
                        truncated = true;
                        break;
                    }
                    if (!node_depths.contains(nid)) {
                        try node_depths.put(nid, 0);
                        try node_order.append(allocator, nid);
                    }
                }
            } else |_| {}
        }
    }

    // Overview fallback when neither node_id nor non-empty label filter was passed
    if (node_id_opt == null and (label_opt == null or label_opt.?.len == 0)) {
        var qbuf: [96]u8 = undefined;
        const cypher = try std.fmt.bufPrint(&qbuf, "MATCH (n) RETURN n LIMIT {d}", .{limit});
        if (db.query(cypher)) |*qres_val| {
            var qres = qres_val.*;
            defer qres.deinit();
            for (qres.rows) |row| {
                if (row.values.len > 0 and row.values[0] == .node_id) {
                    const nid = row.values[0].node_id;
                    if (!node_depths.contains(nid)) {
                        try node_depths.put(nid, 0);
                        try node_order.append(allocator, nid);
                    }
                }
            }
        } else |_| {}
    }

    // BFS neighborhood expansion when centered on node_id (or when room remains under limit)
    if (hops > 0 and (node_id_opt != null or node_order.items.len < limit)) {
        var q_idx: usize = 0;
        while (q_idx < node_order.items.len and node_order.items.len < limit) : (q_idx += 1) {
            const cur = node_order.items[q_idx];
            const d = node_depths.get(cur) orelse 0;
            if (d >= hops) continue;

            if (db.getOutgoingEdgesInTxn(null, cur, 64)) |out_edges| {
                defer db.freeEdgeInfos(out_edges);
                for (out_edges) |e| {
                    if (node_order.items.len >= limit) {
                        truncated = true;
                        break;
                    }
                    if (!node_depths.contains(e.target)) {
                        if (db.nodeExists(e.target) catch false) {
                            try node_depths.put(e.target, d + 1);
                            try node_order.append(allocator, e.target);
                        }
                    }
                }
            } else |_| {}

            if (db.getIncomingEdgesInTxn(null, cur, 64)) |in_edges| {
                defer db.freeEdgeInfos(in_edges);
                for (in_edges) |e| {
                    if (node_order.items.len >= limit) {
                        truncated = true;
                        break;
                    }
                    if (!node_depths.contains(e.source)) {
                        if (db.nodeExists(e.source) catch false) {
                            try node_depths.put(e.source, d + 1);
                            try node_order.append(allocator, e.source);
                        }
                    }
                }
            } else |_| {}
        }
    }

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"nodes\":[");
    for (node_order.items, 0..) |nid, i| {
        if (i > 0) try w.writeByte(',');
        try mcp.writeHydratedNodeJson(w, db, null, nid, false);
    }
    try w.writeAll("],\"edges\":[");

    var seen_edges = std.AutoHashMap(EdgeId, void).init(allocator);
    var edge_written: usize = 0;
    for (node_order.items) |nid| {
        const out_edges = db.getOutgoingEdgesInTxn(null, nid, 96) catch continue;
        defer db.freeEdgeInfos(out_edges);
        for (out_edges) |e| {
            if (!node_depths.contains(e.target)) continue;
            if (seen_edges.contains(e.id)) continue;
            try seen_edges.put(e.id, {});
            if (edge_written > 0) try w.writeByte(',');
            try mcp.writeHydratedEdgeJson(w, db, null, e.id, false);
            edge_written += 1;
            if (edge_written >= 800) break;
        }
        if (edge_written >= 800) break;
    }

    try w.print("],\"truncated\":{}}}", .{truncated});
    return .{ .body = try out.toOwnedSlice() };
}

fn handleGetNodeDetail(allocator: Allocator, state: *StudioState, query: []const u8) !HttpResponse {
    const node_id = parseQueryU64(allocator, query, "id") orelse {
        return jsonError(allocator, 400, "Bad Request", "Missing positive integer query parameter: id");
    };
    if (node_id == 0) {
        return jsonError(allocator, 400, "Bad Request", "Node id must be positive");
    }

    state.lockShared();
    defer state.unlockShared();

    const db = state.db;
    if (!(db.nodeExists(node_id) catch false)) {
        return jsonError(allocator, 404, "Not Found", "Node not found");
    }

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"node\":");
    try mcp.writeHydratedNodeJson(w, db, null, node_id, false);

    // Collect stored vectors (global `embedding` + any matching scoped vector indexes)
    try w.writeAll(",\"vectors\":[");
    var vec_count: usize = 0;

    if (db.hnsw_index != null) {
        if (db.getNodeVectorInTxn(null, node_id) catch null) |gvec| {
            defer db.allocator.free(gvec);
            try writeVectorSummaryJson(w, "*", "embedding", gvec);
            vec_count += 1;
        }
    }

    const scoped_list = try db.listNodeVectorIndexes(allocator);
    defer Database.freeNodeVectorIndexInfos(allocator, scoped_list);

    for (scoped_list) |sv| {
        if (nodeHasLabelName(db, node_id, sv.label)) {
            if (db.getNodeVectorByKeyInTxn(null, node_id, sv.property) catch null) |svec| {
                defer db.allocator.free(svec);
                if (vec_count > 0) try w.writeByte(',');
                try writeVectorSummaryJson(w, sv.label, sv.property, svec);
                vec_count += 1;
            }
        }
    }

    // Outgoing & Incoming incident edges with hydrated peer nodes
    try w.writeAll("],\"outgoing\":[");
    if (db.getOutgoingEdgesInTxn(null, node_id, 64)) |out_edges| {
        defer db.freeEdgeInfos(out_edges);
        var idx: usize = 0;
        for (out_edges) |e| {
            if (!(db.nodeExists(e.target) catch false)) continue;
            if (idx > 0) try w.writeByte(',');
            idx += 1;
            try w.writeAll("{\"edge\":");
            try mcp.writeHydratedEdgeJson(w, db, null, e.id, false);
            try w.writeAll(",\"peer\":");
            try mcp.writeHydratedNodeJson(w, db, null, e.target, false);
            try w.writeByte('}');
        }
    } else |_| {}

    try w.writeAll("],\"incoming\":[");
    if (db.getIncomingEdgesInTxn(null, node_id, 64)) |in_edges| {
        defer db.freeEdgeInfos(in_edges);
        var idx: usize = 0;
        for (in_edges) |e| {
            if (!(db.nodeExists(e.source) catch false)) continue;
            if (idx > 0) try w.writeByte(',');
            idx += 1;
            try w.writeAll("{\"edge\":");
            try mcp.writeHydratedEdgeJson(w, db, null, e.id, false);
            try w.writeAll(",\"peer\":");
            try mcp.writeHydratedNodeJson(w, db, null, e.source, false);
            try w.writeByte('}');
        }
    } else |_| {}

    try w.writeAll("]}");
    return .{ .body = try out.toOwnedSlice() };
}

fn writeVectorSummaryJson(w: *mcp.JsonBuf, scope: []const u8, key: []const u8, vec: []const f32) !void {
    var norm_sq: f64 = 0.0;
    var min_v: f32 = if (vec.len > 0) vec[0] else 0.0;
    var max_v: f32 = if (vec.len > 0) vec[0] else 0.0;
    for (vec) |val| {
        if (std.math.isFinite(val)) {
            norm_sq += @as(f64, val) * @as(f64, val);
            if (val < min_v) min_v = val;
            if (val > max_v) max_v = val;
        }
    }
    const norm = @sqrt(norm_sq);

    try w.writeAll("{\"scope\":");
    try mcp.writeJsonString(w, scope);
    try w.writeAll(",\"key\":");
    try mcp.writeJsonString(w, key);
    try w.print(
        ",\"dimensions\":{d},\"norm\":{d:.6},\"min\":{d:.6},\"max\":{d:.6},\"preview\":[",
        .{
            vec.len,
            norm,
            if (std.math.isFinite(min_v)) min_v else 0.0,
            if (std.math.isFinite(max_v)) max_v else 0.0,
        },
    );

    const max_preview: usize = 96;
    const count = @min(vec.len, max_preview);
    for (0..count) |i| {
        if (i > 0) try w.writeByte(',');
        const sample_idx = if (vec.len <= max_preview) i else (i * vec.len) / max_preview;
        const v = vec[sample_idx];
        if (std.math.isFinite(v)) {
            try w.print("{d:.5}", .{v});
        } else {
            try w.writeAll("0");
        }
    }
    try w.writeAll("]}");
}

fn handleGetChanges(allocator: Allocator, state: *StudioState, query: []const u8) !HttpResponse {
    const after = parseQueryU64(allocator, query, "after") orelse 0;
    const limit_raw = parseQueryU64(allocator, query, "limit") orelse 60;
    const limit: usize = @intCast(@max(@as(u64, 1), @min(limit_raw, 250)));

    state.lockShared();
    defer state.unlockShared();

    const feed = try state.db.changefeedStatus();
    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.print("{{\"last_sequence\":{d},\"events\":[", .{feed.last_sequence});

    if (state.db.readChanges(after, limit, 0)) |*batch_val| {
        var batch = batch_val.*;
        defer batch.deinit();
        for (batch.records, 0..) |rec, i| {
            if (i > 0) try w.writeByte(',');
            try w.print("{{\"sequence\":{d},\"kind\":", .{rec.sequence});
            try mcp.writeJsonString(w, rec.kind);
            try w.writeAll(",\"payload\":");
            try mcp.writePropertyValueJson(w, rec.payload, false);
            try w.writeByte('}');
        }
    } else |_| {}

    try w.writeAll("]}");
    return .{ .body = try out.toOwnedSlice() };
}

fn startsWithWordIgnoreCase(text: []const u8, word: []const u8) bool {
    const trimmed = std.mem.trimStart(u8, text, " \t\r\n");
    if (trimmed.len < word.len) return false;
    if (!std.ascii.eqlIgnoreCase(trimmed[0..word.len], word)) return false;
    if (trimmed.len == word.len) return true;
    return std.ascii.isWhitespace(trimmed[word.len]);
}

fn collectResultGraphEntities(
    allocator: Allocator,
    db: *Database,
    val: ResultValue,
    node_set: *std.AutoHashMap(NodeId, void),
    node_list: *std.ArrayList(NodeId),
    edge_set: *std.AutoHashMap(EdgeId, void),
    edge_list: *std.ArrayList(EdgeId),
) !void {
    switch (val) {
        .node_id => |nid| {
            if (node_list.items.len < 300 and !node_set.contains(nid)) {
                if (db.nodeExists(nid) catch false) {
                    try node_set.put(nid, {});
                    try node_list.append(allocator, nid);
                }
            }
        },
        .edge_id => |eid| {
            if (edge_list.items.len < 600 and !edge_set.contains(eid)) {
                var edge_opt = db.getEdgeInTxn(null, eid) catch null;
                if (edge_opt) |*edge| {
                    defer edge.deinit(db.allocator);
                    try edge_set.put(eid, {});
                    try edge_list.append(allocator, eid);
                    inline for (.{ edge.source, edge.target }) |endpoint| {
                        if (node_list.items.len < 300 and !node_set.contains(endpoint)) {
                            if (db.nodeExists(endpoint) catch false) {
                                try node_set.put(endpoint, {});
                                try node_list.append(allocator, endpoint);
                            }
                        }
                    }
                }
            }
        },
        .list_val => |items| {
            for (items) |item| {
                try collectResultGraphEntities(allocator, db, item, node_set, node_list, edge_set, edge_list);
            }
        },
        .map_val => |entries| {
            for (entries) |entry| {
                try collectResultGraphEntities(allocator, db, entry.value, node_set, node_list, edge_set, edge_list);
            }
        },
        else => {},
    }
}

fn handlePostQuery(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;

    const cypher_val = obj.get("cypher") orelse return jsonError(allocator, 400, "Bad Request", "Missing cypher string");
    if (cypher_val != .string or std.mem.trim(u8, cypher_val.string, " \t\r\n").len == 0) {
        return jsonError(allocator, 400, "Bad Request", "cypher must be a non-empty string");
    }
    const raw_cypher = cypher_val.string;
    const mode = if (obj.get("mode")) |m| (if (m == .string) m.string else "run") else "run";
    const include_vectors = if (obj.get("include_vectors")) |iv| (iv == .bool and iv.bool) else false;

    const effective_cypher = if (std.mem.eql(u8, mode, "explain") and
        !startsWithWordIgnoreCase(raw_cypher, "EXPLAIN") and
        !startsWithWordIgnoreCase(raw_cypher, "PROFILE"))
        try std.fmt.allocPrint(allocator, "EXPLAIN {s}", .{raw_cypher})
    else if (std.mem.eql(u8, mode, "profile") and
        !startsWithWordIgnoreCase(raw_cypher, "PROFILE") and
        !startsWithWordIgnoreCase(raw_cypher, "EXPLAIN"))
        try std.fmt.allocPrint(allocator, "PROFILE {s}", .{raw_cypher})
    else
        raw_cypher;

    const is_explain_only = startsWithWordIgnoreCase(effective_cypher, "EXPLAIN");
    const will_write = !is_explain_only and state.db.queryWrites(raw_cypher);

    if (state.read_only and will_write) {
        return jsonError(allocator, 403, "Forbidden", "Mutating Cypher queries are disabled in --read-only mode");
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

    if (obj.get("params")) |p_val| {
        if (p_val == .object) {
            var pit = p_val.object.iterator();
            while (pit.next()) |entry| {
                const pv = try mcp.jsonToPropertyValue(allocator, entry.value_ptr.*);
                try param_map.put(entry.key_ptr.*, pv);
            }
        }
    }

    if (will_write) state.lockExclusive() else state.lockShared();
    defer if (will_write) state.unlockExclusive() else state.unlockShared();

    const start_ns = compat.nanoTimestamp();
    var detailed = (if (param_map.count() > 0)
        state.db.queryWithParamsDetailed(effective_cypher, &param_map)
    else
        state.db.queryDetailed(effective_cypher)) catch |err| {
        return jsonError(allocator, 400, "Bad Request", @errorName(err));
    };
    defer detailed.deinit();
    const duration_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

    switch (detailed) {
        .failure => |failure| {
            var err_out = mcp.JsonBuf.init(allocator);
            const ew = &err_out;
            try ew.writeAll("{\"error\":");
            try mcp.writeJsonString(ew, failure.message);
            try ew.print(",\"stage\":\"{s}\"", .{@tagName(failure.stage)});
            if (failure.code) |code| {
                if (code.len > 0) {
                    try ew.writeAll(",\"code\":");
                    try mcp.writeJsonString(ew, code);
                }
            }
            if (failure.location) |loc| {
                try ew.print(",\"line\":{d},\"column\":{d}", .{ loc.line, loc.column });
            }
            try ew.writeByte('}');
            return .{
                .status_code = 400,
                .status_text = "Bad Request",
                .body = try err_out.toOwnedSlice(),
            };
        },
        .success => |result| {
            var node_set = std.AutoHashMap(NodeId, void).init(allocator);
            var node_list: std.ArrayList(NodeId) = .empty;
            var edge_set = std.AutoHashMap(EdgeId, void).init(allocator);
            var edge_list: std.ArrayList(EdgeId) = .empty;

            var out = mcp.JsonBuf.init(allocator);
            const w = &out;
            try w.writeAll("{\"columns\":[");
            for (result.columns, 0..) |col, i| {
                if (i > 0) try w.writeByte(',');
                try mcp.writeJsonString(w, col);
            }
            try w.writeAll("],\"rows\":[");
            for (result.rows, 0..) |row, r_idx| {
                if (r_idx > 0) try w.writeByte(',');
                try w.writeByte('{');
                for (result.columns, 0..) |col, c_idx| {
                    if (c_idx > 0) try w.writeByte(',');
                    try mcp.writeJsonString(w, col);
                    try w.writeByte(':');
                    if (c_idx < row.values.len) {
                        try mcp.writeResultValueJson(w, state.db, null, row.values[c_idx], include_vectors);
                        try collectResultGraphEntities(allocator, state.db, row.values[c_idx], &node_set, &node_list, &edge_set, &edge_list);
                    } else {
                        try w.writeAll("null");
                    }
                }
                try w.writeByte('}');
            }
            try w.writeAll("],\"table_rows\":[");
            for (result.rows, 0..) |row, r_idx| {
                if (r_idx > 0) try w.writeByte(',');
                try w.writeByte('[');
                for (0..result.columns.len) |c_idx| {
                    if (c_idx > 0) try w.writeByte(',');
                    if (c_idx < row.values.len) {
                        try mcp.writeResultValueJson(w, state.db, null, row.values[c_idx], include_vectors);
                    } else {
                        try w.writeAll("null");
                    }
                }
                try w.writeByte(']');
            }

            // Include induced connecting edges among returned nodes for rich canvas projection
            for (node_list.items) |nid| {
                if (edge_list.items.len >= 600) break;
                const out_edges = state.db.getOutgoingEdgesInTxn(null, nid, 48) catch continue;
                defer state.db.freeEdgeInfos(out_edges);
                for (out_edges) |e| {
                    if (!node_set.contains(e.target)) continue;
                    if (edge_set.contains(e.id)) continue;
                    try edge_set.put(e.id, {});
                    try edge_list.append(allocator, e.id);
                    if (edge_list.items.len >= 600) break;
                }
            }

            try w.print(
                "],\"row_count\":{d},\"duration_us\":{d},\"mutated\":{},\"graph\":{{\"nodes\":[",
                .{ result.rows.len, duration_us, will_write },
            );
            for (node_list.items, 0..) |nid, i| {
                if (i > 0) try w.writeByte(',');
                try mcp.writeHydratedNodeJson(w, state.db, null, nid, false);
            }
            try w.writeAll("],\"edges\":[");
            for (edge_list.items, 0..) |eid, i| {
                if (i > 0) try w.writeByte(',');
                try mcp.writeHydratedEdgeJson(w, state.db, null, eid, false);
            }
            try w.writeAll("]}}");

            return .{ .body = try out.toOwnedSlice() };
        },
    }
}

fn handlePostContext(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;

    var seeds: std.ArrayList(NodeId) = .empty;
    if (obj.get("seed_node_ids")) |sval| {
        if (sval == .array) {
            for (sval.array.items) |item| {
                if (jsonToI64(item)) |id_i64| {
                    if (id_i64 > 0) try seeds.append(allocator, @intCast(id_i64));
                }
            }
        }
    }

    var qvec_list: std.ArrayList(f32) = .empty;
    if (obj.get("query_vector")) |vval| {
        if (vval == .array) {
            for (vval.array.items) |elem| {
                try qvec_list.append(allocator, jsonToF32(elem) orelse return jsonError(allocator, 400, "Bad Request", "query_vector elements must be numeric"));
            }
        }
    }

    const req_embed_model = optNonEmptyString(obj, "embed_model") orelse state.embed_model;
    const req_use_local = if (obj.get("use_local_embed")) |v|
        (v == .bool and v.bool)
    else
        (req_embed_model != null);

    const opts = context_mod.ContextOptions{
        .query_text = optNonEmptyString(obj, "query_text"),
        .fts_label = optNonEmptyString(obj, "fts_label"),
        .fts_property = optNonEmptyString(obj, "fts_property"),
        .query_vector = if (qvec_list.items.len > 0) qvec_list.items else null,
        .vector_label = optNonEmptyString(obj, "vector_label"),
        .vector_property = optNonEmptyString(obj, "vector_property"),
        .use_hash_embed = if (obj.get("use_hash_embed")) |v| (v == .bool and v.bool) else false,
        .use_local_embed = req_use_local,
        .embed_model = req_embed_model,
        .seed_node_ids = seeds.items,
        .damping = if (obj.get("damping")) |v| (jsonToF64(v) orelse 0.85) else 0.85,
        .epsilon = if (obj.get("epsilon")) |v| (jsonToF64(v) orelse 1e-4) else 1e-4,
        .max_hops = @intCast(@max(@as(i64, 0), @min(if (obj.get("max_hops")) |v| (jsonToI64(v) orelse 2) else 2, 8))),
        .max_nodes = @intCast(@max(@as(i64, 1), @min(if (obj.get("max_nodes")) |v| (jsonToI64(v) orelse 25) else 25, 250))),
        .max_tokens = @intCast(@max(@as(i64, 32), @min(if (obj.get("max_tokens")) |v| (jsonToI64(v) orelse 2000) else 2000, 128000))),
        .penalize_hubs = if (obj.get("penalize_hubs")) |v| (if (v == .bool) v.bool else true) else true,
        .active_only = if (obj.get("active_only")) |v| (v == .bool and v.bool) else false,
        .as_of_ms = if (obj.get("as_of_ms")) |v| jsonToI64(v) else null,
        .recency_half_life_ms = if (obj.get("recency_half_life_ms")) |v| blk: {
            const hl = jsonToI64(v) orelse 0;
            break :blk if (hl > 0) @intCast(hl) else 0;
        } else 0,
        .reference_time_ms = if (obj.get("reference_time_ms")) |v| jsonToI64(v) else null,
        .recency_property = optNonEmptyString(obj, "recency_property"),
        .importance_property = optNonEmptyString(obj, "importance_property"),
        .importance_weight = if (obj.get("importance_weight")) |v| (jsonToF64(v) orelse 0.0) else 0.0,
    };

    state.lockShared();
    defer state.unlockShared();

    const start_ns = compat.nanoTimestamp();
    var ctx_res = state.db.retrieveContext(allocator, opts) catch |err| {
        return jsonError(allocator, 400, "Bad Request", @errorName(err));
    };
    defer ctx_res.deinit();
    const duration_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.print(
        "{{\"duration_us\":{d},\"estimated_tokens\":{d},\"truncated\":{},\"rendered_text\":",
        .{ duration_us, ctx_res.estimated_tokens, ctx_res.truncated },
    );
    try mcp.writeJsonString(w, ctx_res.rendered_text);
    try w.writeAll(",\"nodes\":[");
    for (ctx_res.nodes, 0..) |pn, i| {
        if (i > 0) try w.writeByte(',');
        try w.print("{{\"score\":{d:.6},\"hop\":{d},\"is_seed\":{},\"node\":", .{ pn.score, pn.hop, pn.is_seed });
        try mcp.writeHydratedNodeJson(w, state.db, null, pn.node_id, false);
        try w.writeByte('}');
    }
    try w.writeAll("],\"edges\":[");
    for (ctx_res.edges, 0..) |e, i| {
        if (i > 0) try w.writeByte(',');
        try mcp.writeHydratedEdgeJson(w, state.db, null, e.id, false);
    }
    try w.writeAll("]}");

    return .{ .body = try out.toOwnedSlice() };
}

fn handlePostShortestPath(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;

    const src_i64 = (if (obj.get("source_id")) |v| jsonToI64(v) else null) orelse
        return jsonError(allocator, 400, "Bad Request", "Missing positive integer source_id");
    const dst_i64 = (if (obj.get("target_id")) |v| jsonToI64(v) else null) orelse
        return jsonError(allocator, 400, "Bad Request", "Missing positive integer target_id");
    if (src_i64 <= 0 or dst_i64 <= 0) return jsonError(allocator, 400, "Bad Request", "source_id and target_id must be positive");

    const source_id: NodeId = @intCast(src_i64);
    const target_id: NodeId = @intCast(dst_i64);
    const max_hops: u16 = @intCast(@max(@as(i64, 1), @min(if (obj.get("max_hops")) |v| (jsonToI64(v) orelse 8) else 8, 16)));
    const undirected = if (obj.get("undirected")) |v| (if (v == .bool) v.bool else false) else false;

    state.lockShared();
    defer state.unlockShared();

    const db = state.db;
    const start_ns = compat.nanoTimestamp();

    if (!(db.nodeExists(source_id) catch false) or !(db.nodeExists(target_id) catch false)) {
        return jsonError(allocator, 404, "Not Found", "source_id or target_id does not exist");
    }

    const Step = struct {
        prev_node: NodeId,
        edge_id: EdgeId,
        depth: u16,
    };

    var visited = std.AutoHashMap(NodeId, Step).init(allocator);
    try visited.put(source_id, .{ .prev_node = 0, .edge_id = 0, .depth = 0 });

    var queue: std.ArrayList(NodeId) = .empty;
    try queue.append(allocator, source_id);

    var found = (source_id == target_id);
    var q_idx: usize = 0;

    while (!found and q_idx < queue.items.len and visited.count() < 25_000) : (q_idx += 1) {
        const cur = queue.items[q_idx];
        const cur_step = visited.get(cur).?;
        if (cur_step.depth >= max_hops) continue;

        if (db.getOutgoingEdgesInTxn(null, cur, 128)) |out_edges| {
            defer db.freeEdgeInfos(out_edges);
            for (out_edges) |e| {
                if (!visited.contains(e.target) and (db.nodeExists(e.target) catch false)) {
                    try visited.put(e.target, .{ .prev_node = cur, .edge_id = e.id, .depth = cur_step.depth + 1 });
                    if (e.target == target_id) {
                        found = true;
                        break;
                    }
                    try queue.append(allocator, e.target);
                }
            }
        } else |_| {}

        if (!found and undirected) {
            if (db.getIncomingEdgesInTxn(null, cur, 128)) |in_edges| {
                defer db.freeEdgeInfos(in_edges);
                for (in_edges) |e| {
                    if (!visited.contains(e.source) and (db.nodeExists(e.source) catch false)) {
                        try visited.put(e.source, .{ .prev_node = cur, .edge_id = e.id, .depth = cur_step.depth + 1 });
                        if (e.source == target_id) {
                            found = true;
                            break;
                        }
                        try queue.append(allocator, e.source);
                    }
                }
            } else |_| {}
        }
    }

    const duration_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));
    if (!found) {
        var miss = mcp.JsonBuf.init(allocator);
        try miss.print("{{\"found\":false,\"hops\":0,\"duration_us\":{d},\"node_ids\":[],\"edge_ids\":[],\"nodes\":[],\"edges\":[]}}", .{duration_us});
        return .{ .body = try miss.toOwnedSlice() };
    }

    var rev_nodes: std.ArrayList(NodeId) = .empty;
    var rev_edges: std.ArrayList(EdgeId) = .empty;
    var walk = target_id;
    while (true) {
        try rev_nodes.append(allocator, walk);
        const step = visited.get(walk).?;
        if (walk == source_id or step.prev_node == 0) break;
        try rev_edges.append(allocator, step.edge_id);
        walk = step.prev_node;
    }
    std.mem.reverse(NodeId, rev_nodes.items);
    std.mem.reverse(EdgeId, rev_edges.items);

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.print("{{\"found\":true,\"hops\":{d},\"duration_us\":{d},\"node_ids\":[", .{ rev_edges.items.len, duration_us });
    for (rev_nodes.items, 0..) |nid, i| {
        if (i > 0) try w.writeByte(',');
        try w.print("{d}", .{nid});
    }
    try w.writeAll("],\"edge_ids\":[");
    for (rev_edges.items, 0..) |eid, i| {
        if (i > 0) try w.writeByte(',');
        try w.print("{d}", .{eid});
    }
    try w.writeAll("],\"nodes\":[");
    for (rev_nodes.items, 0..) |nid, i| {
        if (i > 0) try w.writeByte(',');
        try mcp.writeHydratedNodeJson(w, db, null, nid, false);
    }
    try w.writeAll("],\"edges\":[");
    for (rev_edges.items, 0..) |eid, i| {
        if (i > 0) try w.writeByte(',');
        try mcp.writeHydratedEdgeJson(w, db, null, eid, false);
    }
    try w.writeAll("]}");

    return .{ .body = try out.toOwnedSlice() };
}

fn handlePostSimilar(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;

    const mode = optNonEmptyString(obj, "mode") orelse "vector";
    const label_opt = optNonEmptyString(obj, "label");
    const prop_opt = optNonEmptyString(obj, "property");
    const query_opt = optNonEmptyString(obj, "query");
    const limit: u32 = @intCast(@max(@as(i64, 1), @min(if (obj.get("limit")) |v| (jsonToI64(v) orelse 10) else 10, 200)));

    state.lockShared();
    defer state.unlockShared();

    const db = state.db;
    const start_ns = compat.nanoTimestamp();
    var out = mcp.JsonBuf.init(allocator);
    const w = &out;

    if (std.mem.eql(u8, mode, "fts") or std.mem.eql(u8, mode, "fuzzy")) {
        const label = label_opt orelse return jsonError(allocator, 400, "Bad Request", "label is required for fts/fuzzy search");
        const prop = prop_opt orelse return jsonError(allocator, 400, "Bad Request", "property is required for fts/fuzzy search");
        const q = query_opt orelse return jsonError(allocator, 400, "Bad Request", "query string is required for fts/fuzzy search");

        const hits = (if (std.mem.eql(u8, mode, "fuzzy"))
            db.ftsSearchIndexFuzzy(null, .node, label, prop, q, limit, 0, 0)
        else
            db.ftsSearchIndex(.node, label, prop, q, limit)) catch |err| {
            return jsonError(allocator, 400, "Bad Request", @errorName(err));
        };
        defer db.freeFtsSearchResults(hits);
        const duration_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

        try w.writeAll("{\"mode\":");
        try mcp.writeJsonString(w, mode);
        try w.print(",\"duration_us\":{d},\"results\":[", .{duration_us});
        for (hits, 0..) |h, i| {
            if (i > 0) try w.writeByte(',');
            try w.print("{{\"score\":{d:.6},\"node\":", .{h.score});
            try mcp.writeHydratedNodeJson(w, db, null, h.doc_id, false);
            try w.writeByte('}');
        }
        try w.writeAll("]}");
        return .{ .body = try out.toOwnedSlice() };
    }

    // Vector similarity search: from node_id's stored vector, explicit float array, or hashEmbed(query)
    var resolved_label: ?[]const u8 = if (label_opt) |l| (if (std.mem.eql(u8, l, "*")) null else l) else null;
    var resolved_prop: ?[]const u8 = prop_opt;
    var query_vec: []f32 = &.{};

    if (obj.get("node_id")) |nid_val| {
        const nid_i64 = jsonToI64(nid_val) orelse return jsonError(allocator, 400, "Bad Request", "node_id must be integer");
        if (nid_i64 <= 0) return jsonError(allocator, 400, "Bad Request", "node_id must be positive");
        const nid: NodeId = @intCast(nid_i64);

        if (resolved_label != null and resolved_prop != null) {
            if (db.getNodeVectorByKeyInTxn(null, nid, resolved_prop) catch null) |owned_vec| {
                defer db.allocator.free(owned_vec);
                query_vec = try allocator.dupe(f32, owned_vec);
            }
        } else if (db.hnsw_index != null and (resolved_prop == null or std.mem.eql(u8, resolved_prop.?, "embedding"))) {
            if (db.getNodeVectorInTxn(null, nid) catch null) |owned_vec| {
                defer db.allocator.free(owned_vec);
                query_vec = try allocator.dupe(f32, owned_vec);
                resolved_label = null;
                resolved_prop = "embedding";
            }
        }

        if (query_vec.len == 0) {
            const scoped_list = try db.listNodeVectorIndexes(allocator);
            defer Database.freeNodeVectorIndexInfos(allocator, scoped_list);
            for (scoped_list) |sv| {
                if (resolved_prop != null and !std.mem.eql(u8, resolved_prop.?, sv.property)) continue;
                if (nodeHasLabelName(db, nid, sv.label)) {
                    if (db.getNodeVectorByKeyInTxn(null, nid, sv.property) catch null) |owned_vec| {
                        defer db.allocator.free(owned_vec);
                        query_vec = try allocator.dupe(f32, owned_vec);
                        resolved_label = try allocator.dupe(u8, sv.label);
                        resolved_prop = try allocator.dupe(u8, sv.property);
                        break;
                    }
                }
            }
        }
        if (query_vec.len == 0) {
            return jsonError(allocator, 404, "Not Found", "Node has no stored vector in any declared index");
        }
    } else if (obj.get("vector")) |v_arr| {
        if (v_arr != .array or v_arr.array.items.len == 0) {
            return jsonError(allocator, 400, "Bad Request", "vector must be a non-empty float array");
        }
        query_vec = try allocator.alloc(f32, v_arr.array.items.len);
        for (v_arr.array.items, 0..) |item, i| {
            query_vec[i] = jsonToF32(item) orelse return jsonError(allocator, 400, "Bad Request", "vector elements must be numeric");
        }
    } else if (query_opt) |q_text| {
        const dims: u16 = if (resolved_label != null and resolved_prop != null) blk: {
            const inst = db.findScopedVectorIndex(resolved_label.?, resolved_prop.?) orelse
                return jsonError(allocator, 404, "Not Found", "Scoped vector index not found for Label.property");
            break :blk inst.definition.dimensions;
        } else if (db.vectorConfig()) |cfg| blk: {
            break :blk cfg.dimensions;
        } else if (db.scoped_vector_indexes.items.len > 0) blk: {
            const first = db.scoped_vector_indexes.items[0];
            const tmp_lbl = try db.symbol_table.resolve(first.definition.scope_id);
            defer db.allocator.free(tmp_lbl);
            const tmp_prop = try db.symbol_table.resolve(first.definition.property_id);
            defer db.allocator.free(tmp_prop);
            resolved_label = try allocator.dupe(u8, tmp_lbl);
            resolved_prop = try allocator.dupe(u8, tmp_prop);
            break :blk first.definition.dimensions;
        } else {
            return jsonError(allocator, 400, "Bad Request", "Database has no global or scoped vector indexes");
        };
        const req_model = optNonEmptyString(obj, "embed_model") orelse state.embed_model;
        const want_local = if (obj.get("use_local_embed")) |v| (v == .bool and v.bool) else (req_model != null);
        if (want_local) {
            if (lattice.vector.model_registry.embedTextGlobal(allocator, q_text, req_model) catch null) |lv| {
                if (lv.len == dims) query_vec = lv;
            }
        }
        if (query_vec.len == 0) {
            query_vec = try lattice.vector.hash_embed.hashEmbed(allocator, q_text, .{ .dimensions = dims });
        }
    } else {
        return jsonError(allocator, 400, "Bad Request", "Provide node_id, vector array, or query text");
    }

    const hits = (if (resolved_label != null and resolved_prop != null)
        db.scopedVectorSearchInTxn(null, resolved_label.?, resolved_prop.?, query_vec, limit, null)
    else
        db.vectorSearch(query_vec, limit, null)) catch |err| {
        return jsonError(allocator, 400, "Bad Request", @errorName(err));
    };
    defer db.freeVectorSearchResults(hits);
    const duration_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

    try w.print("{{\"mode\":\"vector\",\"duration_us\":{d},\"results\":[", .{duration_us});
    for (hits, 0..) |h, i| {
        if (i > 0) try w.writeByte(',');
        try w.print("{{\"distance\":{d:.6},\"score\":{d:.6},\"node\":", .{ h.distance, h.distance });
        try mcp.writeHydratedNodeJson(w, db, null, h.node_id, false);
        try w.writeByte('}');
    }
    try w.writeAll("]}");
    return .{ .body = try out.toOwnedSlice() };
}

fn handlePostNode(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    if (state.read_only) {
        return jsonError(allocator, 403, "Forbidden", "Node mutations are disabled in --read-only mode");
    }

    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;
    const action = optNonEmptyString(obj, "action") orelse "create";

    state.lockExclusive();
    defer state.unlockExclusive();

    const db = state.db;

    if (std.mem.eql(u8, action, "create")) {
        var labels: std.ArrayList([]const u8) = .empty;
        if (obj.get("labels")) |lval| {
            if (lval == .array) {
                for (lval.array.items) |item| {
                    if (item == .string and item.string.len > 0) {
                        try labels.append(allocator, item.string);
                    }
                }
            }
        }

        var txn = db.beginTransaction(.read_write) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        var committed = false;
        defer if (!committed) db.abortTransaction(&txn) catch {};

        const nid = db.createNode(&txn, labels.items) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));

        if (obj.get("properties")) |pval| {
            if (pval == .object) {
                var pit = pval.object.iterator();
                while (pit.next()) |kv| {
                    if (kv.value_ptr.* == .null) continue;
                    var pv = try mcp.jsonToPropertyValue(allocator, kv.value_ptr.*);
                    defer pv.deinit(allocator);
                    db.setNodeProperty(&txn, nid, kv.key_ptr.*, pv) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
                }
            }
        }

        db.commitTransaction(&txn) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        committed = true;

        var out = mcp.JsonBuf.init(allocator);
        try out.writeAll("{\"node\":");
        try mcp.writeHydratedNodeJson(&out, db, null, nid, false);
        try out.writeByte('}');
        return .{ .body = try out.toOwnedSlice() };
    }

    const id_i64 = (if (obj.get("id")) |v| jsonToI64(v) else null) orelse
        return jsonError(allocator, 400, "Bad Request", "Missing positive integer id");
    if (id_i64 <= 0) return jsonError(allocator, 400, "Bad Request", "id must be positive");
    const nid: NodeId = @intCast(id_i64);

    if (std.mem.eql(u8, action, "delete")) {
        var txn = db.beginTransaction(.read_write) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        var committed = false;
        defer if (!committed) db.abortTransaction(&txn) catch {};

        if (!(db.nodeExistsInTxn(&txn, nid) catch false)) {
            return jsonError(allocator, 404, "Not Found", "Node not found");
        }
        db.detachDeleteNode(&txn, nid) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        db.commitTransaction(&txn) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        committed = true;

        var out = mcp.JsonBuf.init(allocator);
        try out.print("{{\"deleted\":{d}}}", .{nid});
        return .{ .body = try out.toOwnedSlice() };
    }

    if (std.mem.eql(u8, action, "update")) {
        var txn = db.beginTransaction(.read_write) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        var committed = false;
        defer if (!committed) db.abortTransaction(&txn) catch {};

        if (!(db.nodeExistsInTxn(&txn, nid) catch false)) {
            return jsonError(allocator, 404, "Not Found", "Node not found");
        }

        if (obj.get("add_labels")) |al| {
            if (al == .array) {
                for (al.array.items) |it| {
                    if (it == .string and it.string.len > 0) {
                        db.addNodeLabel(&txn, nid, it.string) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
                    }
                }
            }
        }
        if (obj.get("remove_labels")) |rl| {
            if (rl == .array) {
                for (rl.array.items) |it| {
                    if (it == .string and it.string.len > 0) {
                        db.removeNodeLabel(&txn, nid, it.string) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
                    }
                }
            }
        }
        if (obj.get("set_properties")) |sp| {
            if (sp == .object) {
                var pit = sp.object.iterator();
                while (pit.next()) |kv| {
                    if (kv.value_ptr.* == .null) {
                        db.removeNodeProperty(&txn, nid, kv.key_ptr.*) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
                    } else {
                        var pv = try mcp.jsonToPropertyValue(allocator, kv.value_ptr.*);
                        defer pv.deinit(allocator);
                        db.setNodeProperty(&txn, nid, kv.key_ptr.*, pv) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
                    }
                }
            }
        }
        if (obj.get("remove_properties")) |rp| {
            if (rp == .array) {
                for (rp.array.items) |it| {
                    if (it == .string and it.string.len > 0) {
                        db.removeNodeProperty(&txn, nid, it.string) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
                    }
                }
            }
        }

        db.commitTransaction(&txn) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        committed = true;

        var out = mcp.JsonBuf.init(allocator);
        try out.writeAll("{\"node\":");
        try mcp.writeHydratedNodeJson(&out, db, null, nid, false);
        try out.writeByte('}');
        return .{ .body = try out.toOwnedSlice() };
    }

    return jsonError(allocator, 400, "Bad Request", "Unknown node action");
}

fn handlePostEdge(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    if (state.read_only) {
        return jsonError(allocator, 403, "Forbidden", "Relationship mutations are disabled in --read-only mode");
    }

    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;
    const action = optNonEmptyString(obj, "action") orelse "create";

    state.lockExclusive();
    defer state.unlockExclusive();

    const db = state.db;

    if (std.mem.eql(u8, action, "create")) {
        const src_i64 = (if (obj.get("source_id")) |v| jsonToI64(v) else null) orelse
            return jsonError(allocator, 400, "Bad Request", "Missing source_id");
        const dst_i64 = (if (obj.get("target_id")) |v| jsonToI64(v) else null) orelse
            return jsonError(allocator, 400, "Bad Request", "Missing target_id");
        const rel_type = optNonEmptyString(obj, "type") orelse
            return jsonError(allocator, 400, "Bad Request", "Missing relationship type");
        if (src_i64 <= 0 or dst_i64 <= 0) return jsonError(allocator, 400, "Bad Request", "Node IDs must be positive");

        var txn = db.beginTransaction(.read_write) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        var committed = false;
        defer if (!committed) db.abortTransaction(&txn) catch {};

        const eid = db.createEdgeAndGetId(&txn, @intCast(src_i64), @intCast(dst_i64), rel_type) catch |err| {
            return jsonError(allocator, 400, "Bad Request", @errorName(err));
        };

        if (obj.get("properties")) |pval| {
            if (pval == .object) {
                var pit = pval.object.iterator();
                while (pit.next()) |kv| {
                    if (kv.value_ptr.* == .null) continue;
                    var pv = try mcp.jsonToPropertyValue(allocator, kv.value_ptr.*);
                    defer pv.deinit(allocator);
                    db.setEdgePropertyById(&txn, eid, kv.key_ptr.*, pv) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
                }
            }
        }

        db.commitTransaction(&txn) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        committed = true;

        var out = mcp.JsonBuf.init(allocator);
        try out.writeAll("{\"edge\":");
        try mcp.writeHydratedEdgeJson(&out, db, null, eid, false);
        try out.writeByte('}');
        return .{ .body = try out.toOwnedSlice() };
    }

    if (std.mem.eql(u8, action, "delete")) {
        const id_i64 = (if (obj.get("id")) |v| jsonToI64(v) else null) orelse
            return jsonError(allocator, 400, "Bad Request", "Missing edge id");
        if (id_i64 <= 0) return jsonError(allocator, 400, "Bad Request", "Edge id must be positive");
        const eid: EdgeId = @intCast(id_i64);

        var txn = db.beginTransaction(.read_write) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        var committed = false;
        defer if (!committed) db.abortTransaction(&txn) catch {};

        db.deleteEdgeById(&txn, eid) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        db.commitTransaction(&txn) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        committed = true;

        var out = mcp.JsonBuf.init(allocator);
        try out.print("{{\"deleted\":{d}}}", .{eid});
        return .{ .body = try out.toOwnedSlice() };
    }

    return jsonError(allocator, 400, "Bad Request", "Unknown edge action");
}

fn handlePostIndex(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    if (state.read_only) {
        return jsonError(allocator, 403, "Forbidden", "Index DDL is disabled in --read-only mode");
    }

    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;

    const action = optNonEmptyString(obj, "action") orelse "create";
    const kind = optNonEmptyString(obj, "kind") orelse "property";
    const label = optNonEmptyString(obj, "label") orelse return jsonError(allocator, 400, "Bad Request", "Missing label");
    const property = optNonEmptyString(obj, "property") orelse return jsonError(allocator, 400, "Bad Request", "Missing property");

    state.lockExclusive();
    defer state.unlockExclusive();

    const db = state.db;

    if (std.mem.eql(u8, action, "create")) {
        if (std.mem.eql(u8, kind, "property")) {
            db.createNodePropertyIndex(label, property) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        } else if (std.mem.eql(u8, kind, "fts")) {
            db.createNodeFtsIndex(label, property) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        } else if (std.mem.eql(u8, kind, "vector")) {
            const dims_i64 = if (obj.get("dimensions")) |v| (jsonToI64(v) orelse 128) else 128;
            if (dims_i64 <= 0 or dims_i64 > 4096) return jsonError(allocator, 400, "Bad Request", "dimensions must be in 1..4096");
            const metric_str = optNonEmptyString(obj, "metric") orelse "cosine";
            const metric: VectorMetric = if (std.mem.eql(u8, metric_str, "euclidean"))
                .euclidean
            else if (std.mem.eql(u8, metric_str, "dot_product"))
                .dot_product
            else
                .cosine;

            db.createNodeVectorIndex(label, property, .{
                .dimensions = @intCast(dims_i64),
                .metric = metric,
            }) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        } else {
            return jsonError(allocator, 400, "Bad Request", "Unsupported index kind");
        }
    } else if (std.mem.eql(u8, action, "drop")) {
        if (std.mem.eql(u8, kind, "property")) {
            db.dropNodePropertyIndex(label, property) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        } else if (std.mem.eql(u8, kind, "fts")) {
            db.dropNodeFtsIndex(label, property) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        } else if (std.mem.eql(u8, kind, "vector")) {
            db.dropNodeVectorIndex(label, property) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        } else {
            return jsonError(allocator, 400, "Bad Request", "Unsupported index kind");
        }
    } else {
        return jsonError(allocator, 400, "Bad Request", "Unknown index action");
    }

    return .{ .body = "{\"ok\":true}" };
}

fn handlePostMaintenance(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;
    const action = optNonEmptyString(obj, "action") orelse return jsonError(allocator, 400, "Bad Request", "Missing maintenance action");

    if (std.mem.eql(u8, action, "clear_cache")) {
        state.lockExclusive();
        defer state.unlockExclusive();
        state.db.clearQueryCache();
        return .{ .body = "{\"ok\":true,\"action\":\"clear_cache\"}" };
    }

    if (state.read_only) {
        return jsonError(allocator, 403, "Forbidden", "Storage maintenance operations require writable mode");
    }

    state.lockExclusive();
    defer state.unlockExclusive();

    if (std.mem.eql(u8, action, "checkpoint")) {
        const stats_opt = state.db.checkpoint(.truncate) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        var out = mcp.JsonBuf.init(allocator);
        if (stats_opt) |s| {
            try out.print(
                "{{\"ok\":true,\"pages_flushed\":{d},\"checkpoint_lsn\":{d},\"wal_truncated\":{},\"duration_ns\":{d}}}",
                .{ s.pages_flushed, s.checkpoint_lsn, s.wal_truncated, s.duration_ns },
            );
        } else {
            try out.writeAll("{\"ok\":true,\"pages_flushed\":0,\"checkpoint_lsn\":0,\"wal_truncated\":false,\"duration_ns\":0}");
        }
        return .{ .body = try out.toOwnedSlice() };
    }

    if (std.mem.eql(u8, action, "trim_changefeed")) {
        const removed = state.db.trimChangefeed() catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        var out = mcp.JsonBuf.init(allocator);
        try out.print("{{\"ok\":true,\"removed\":{d}}}", .{removed});
        return .{ .body = try out.toOwnedSlice() };
    }

    if (std.mem.eql(u8, action, "backup")) {
        const dest = optNonEmptyString(obj, "path") orelse return jsonError(allocator, 400, "Bad Request", "Missing backup destination path");
        const stats = state.db.backup(dest) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        var out = mcp.JsonBuf.init(allocator);
        try out.print(
            "{{\"ok\":true,\"bytes_copied\":{d},\"pages_copied\":{d},\"pages_flushed\":{d},\"duration_ns\":{d}}}",
            .{ stats.bytes_copied, stats.pages_copied, stats.pages_flushed, stats.duration_ns },
        );
        return .{ .body = try out.toOwnedSlice() };
    }

    return jsonError(allocator, 400, "Bad Request", "Unknown maintenance action");
}

fn handlePostMetrics(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;
    const action = optNonEmptyString(obj, "action") orelse return jsonError(allocator, 400, "Bad Request", "Missing metrics action");

    state.lockShared();
    defer state.unlockShared();

    if (std.mem.eql(u8, action, "reset")) {
        state.db.resetMetrics();
        return .{ .body = "{\"ok\":true,\"action\":\"reset\"}" };
    }
    if (std.mem.eql(u8, action, "clear_slow_queries")) {
        state.db.clearSlowQueries();
        return .{ .body = "{\"ok\":true,\"action\":\"clear_slow_queries\"}" };
    }
    if (std.mem.eql(u8, action, "set_slow_threshold_us")) {
        const val = obj.get("threshold_us") orelse return jsonError(allocator, 400, "Bad Request", "Missing threshold_us");
        const raw_i64 = jsonToI64(val) orelse return jsonError(allocator, 400, "Bad Request", "threshold_us must be a non-negative integer");
        if (raw_i64 < 0) return jsonError(allocator, 400, "Bad Request", "threshold_us must not be negative");
        const threshold_us: u64 = @intCast(raw_i64);
        state.db.setSlowQueryThresholdUs(threshold_us);
        var out = mcp.JsonBuf.init(allocator);
        try out.print("{{\"ok\":true,\"action\":\"set_slow_threshold_us\",\"threshold_us\":{d}}}", .{threshold_us});
        return .{ .body = try out.toOwnedSlice() };
    }

    return jsonError(allocator, 400, "Bad Request", "Unknown metrics action");
}

// ============================================================================
// Query String & JSON Value Helpers
// ============================================================================

fn parseQueryU64(allocator: Allocator, query: []const u8, key: []const u8) ?u64 {
    const val = (parseQueryString(allocator, query, key) catch null) orelse return null;
    return std.fmt.parseInt(u64, val, 10) catch null;
}

fn parseQueryString(allocator: Allocator, query: []const u8, key: []const u8) !?[]u8 {
    if (query.len == 0) return null;
    var pairs = std.mem.splitScalar(u8, query, '&');
    while (pairs.next()) |pair| {
        if (pair.len == 0) continue;
        const eq = std.mem.indexOfScalar(u8, pair, '=') orelse continue;
        const k = pair[0..eq];
        if (std.mem.eql(u8, k, key)) {
            return try percentDecode(allocator, pair[eq + 1 ..]);
        }
    }
    return null;
}

fn percentDecode(allocator: Allocator, raw: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);

    var i: usize = 0;
    while (i < raw.len) : (i += 1) {
        if (raw[i] == '+') {
            try out.append(allocator, ' ');
        } else if (raw[i] == '%' and i + 2 < raw.len) {
            if (std.fmt.parseInt(u8, raw[i + 1 .. i + 3], 16)) |byte| {
                try out.append(allocator, byte);
                i += 2;
            } else |_| {
                try out.append(allocator, raw[i]);
            }
        } else {
            try out.append(allocator, raw[i]);
        }
    }
    return try out.toOwnedSlice(allocator);
}

fn optNonEmptyString(obj: std.json.ObjectMap, key: []const u8) ?[]const u8 {
    const val = obj.get(key) orelse return null;
    if (val != .string) return null;
    const trimmed = std.mem.trim(u8, val.string, " \t\r\n");
    return if (trimmed.len > 0) trimmed else null;
}

fn jsonToI64(val: std.json.Value) ?i64 {
    return switch (val) {
        .integer => |i| i,
        .float => |f| if (std.math.isFinite(f)) @intFromFloat(f) else null,
        .number_string => |s| std.fmt.parseInt(i64, s, 10) catch null,
        else => null,
    };
}

fn jsonToF64(val: std.json.Value) ?f64 {
    return switch (val) {
        .integer => |i| @floatFromInt(i),
        .float => |f| if (std.math.isFinite(f)) f else null,
        .number_string => |s| std.fmt.parseFloat(f64, s) catch null,
        else => null,
    };
}

fn nodeHasLabelName(db: *Database, node_id: NodeId, label_name: []const u8) bool {
    const label_id = db.symbol_table.lookup(label_name) catch return false;
    return db.nodeHasLabelInTxn(null, node_id, label_id) catch false;
}

fn jsonToF32(val: std.json.Value) ?f32 {
    const f = jsonToF64(val) orelse return null;
    return @floatCast(f);
}

// ============================================================================
// Unit Tests (In-Memory Router Verification)
// ============================================================================

test "studio router: serves UI, CRUD, Cypher subgraph projection, shortest path, GraphRAG PPR, and read-only guard" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    var state = StudioState.init(allocator, db, ":memory:", false);

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. UI HTML
    const ui_resp = try handleHttpRequest(a, &state, "GET", "/", "");
    try std.testing.expectEqual(@as(u16, 200), ui_resp.status_code);
    try std.testing.expect(std.mem.indexOf(u8, ui_resp.body, "Lattice Studio") != null);

    // 2. Create nodes, edges, and FTS + scoped vector indexes
    const n1_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/node",
        "{\"action\":\"create\",\"labels\":[\"Doc\"],\"properties\":{\"title\":\"GraphRAG Architecture\",\"body\":\"Forward push personalized pagerank over embedded graphs\"}}",
    );
    try std.testing.expectEqual(@as(u16, 200), n1_resp.status_code);

    const n2_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/node",
        "{\"action\":\"create\",\"labels\":[\"Doc\"],\"properties\":{\"title\":\"Two-Tier HNSW\",\"body\":\"Quantized SQ8 search with exact f32 reranking\"}}",
    );
    try std.testing.expectEqual(@as(u16, 200), n2_resp.status_code);

    const e_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/edge",
        "{\"action\":\"create\",\"source_id\":1,\"target_id\":2,\"type\":\"CITES\"}",
    );
    try std.testing.expectEqual(@as(u16, 200), e_resp.status_code);

    const idx_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/index",
        "{\"action\":\"create\",\"kind\":\"fts\",\"label\":\"Doc\",\"property\":\"body\"}",
    );
    try std.testing.expectEqual(@as(u16, 200), idx_resp.status_code);

    // 3. Cypher query projects connected subgraph automatically
    const q_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/query",
        "{\"cypher\":\"MATCH (d:Doc) RETURN d\",\"mode\":\"run\"}",
    );
    try std.testing.expectEqual(@as(u16, 200), q_resp.status_code);
    try std.testing.expect(std.mem.indexOf(u8, q_resp.body, "\"CITES\"") != null);

    // 4. Shortest path
    const sp_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/shortest-path",
        "{\"source_id\":1,\"target_id\":2}",
    );
    try std.testing.expectEqual(@as(u16, 200), sp_resp.status_code);
    try std.testing.expect(std.mem.indexOf(u8, sp_resp.body, "\"found\":true,\"hops\":1") != null);

    // 5. GraphRAG Context Lab (BM25 seed + Local PPR expansion)
    const ctx_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/context",
        "{\"query_text\":\"pagerank\",\"max_hops\":2,\"max_nodes\":10,\"max_tokens\":1000}",
    );
    try std.testing.expectEqual(@as(u16, 200), ctx_resp.status_code);
    try std.testing.expect(std.mem.indexOf(u8, ctx_resp.body, "Two-Tier HNSW") != null);

    // 5b. Observability endpoints: Prometheus /metrics, JSON /api/metrics, and slow-query flight recorder controls
    const set_slow = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/metrics",
        "{\"action\":\"set_slow_threshold_us\",\"threshold_us\":0}",
    );
    try std.testing.expectEqual(@as(u16, 200), set_slow.status_code);

    _ = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/query",
        "{\"cypher\":\"CALL db.metrics() YIELD name, category, value RETURN name, value LIMIT 5\",\"mode\":\"run\"}",
    );

    const prom_resp = try handleHttpRequest(a, &state, "GET", "/metrics", "");
    try std.testing.expectEqual(@as(u16, 200), prom_resp.status_code);
    try std.testing.expectEqualStrings("text/plain; version=0.0.4; charset=utf-8", prom_resp.content_type);
    try std.testing.expect(std.mem.indexOf(u8, prom_resp.body, "lattice_graph_nodes 2") != null);

    const metrics_json = try handleHttpRequest(a, &state, "GET", "/api/metrics", "");
    try std.testing.expectEqual(@as(u16, 200), metrics_json.status_code);
    try std.testing.expect(std.mem.indexOf(u8, metrics_json.body, "\"slow_queries\":[{") != null);

    const clear_slow = try handleHttpRequest(a, &state, "POST", "/api/metrics", "{\"action\":\"clear_slow_queries\"}");
    try std.testing.expectEqual(@as(u16, 200), clear_slow.status_code);

    // 6. Read-only guard rejects mutating queries and node writes with 403
    var ro_state = StudioState.init(allocator, db, ":memory:", true);
    const ro_node = try handleHttpRequest(a, &ro_state, "POST", "/api/node", "{\"action\":\"create\",\"labels\":[\"X\"]}");
    try std.testing.expectEqual(@as(u16, 403), ro_node.status_code);

    const ro_cypher = try handleHttpRequest(a, &ro_state, "POST", "/api/query", "{\"cypher\":\"CREATE (x:Blocked)\"}");
    try std.testing.expectEqual(@as(u16, 403), ro_cypher.status_code);
}
