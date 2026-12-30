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
const analytics_mod = lattice.graph.analytics;
const filter_ops = lattice.query.operators.filter;
const parser_mod = lattice.query.parser;
const encrypted_vfs_mod = lattice.storage.encrypted_vfs;
const PosixVfs = lattice.storage.vfs.PosixVfs;
const Vfs = lattice.storage.vfs.Vfs;
const RecordCache = lattice.graph.node.RecordCache;
const SymbolId = lattice.graph.symbols.SymbolId;
const SymbolError = lattice.graph.symbols.SymbolError;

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
    db: ?*Database = null,
    db_path: []const u8,
    read_only: bool,
    is_encrypted: bool = false,
    locked: bool = false,
    owned_encrypted_db: ?*Database = null,
    backing_vfs: ?Vfs = null,
    embed_model: ?[]const u8 = null,
    owned_rwlock: compat.RwLock = .{},
    external_rwlock: ?*compat.RwLock = null,
    stop_requested: std.atomic.Value(bool) = .init(false),
    active_connections: std.atomic.Value(usize) = .init(0),
    close_after_request: bool = false,

    pub fn init(allocator: Allocator, db: ?*Database, db_path: []const u8, read_only: bool) StudioState {
        if (db) |d| {
            return .{
                .allocator = allocator,
                .db = d,
                .db_path = db_path,
                .read_only = read_only or d.isReadOnly(),
                .is_encrypted = d.encryptionKey() != null,
                .locked = false,
            };
        }
        var posix = PosixVfs.init(allocator);
        return .{
            .allocator = allocator,
            .db = null,
            .db_path = db_path,
            .read_only = read_only,
            .is_encrypted = vfsHasEncryptedMagic(posix.vfs(), db_path),
            .locked = true,
        };
    }

    pub fn initLocked(allocator: Allocator, db_path: []const u8, read_only: bool) StudioState {
        var posix = PosixVfs.init(allocator);
        const has_magic = vfsHasEncryptedMagic(posix.vfs(), db_path);
        return .{
            .allocator = allocator,
            .db = null,
            .db_path = db_path,
            .read_only = read_only,
            .is_encrypted = has_magic or !std.mem.eql(u8, db_path, ":memory:"),
            .locked = true,
        };
    }

    pub fn initLockedWithVfs(allocator: Allocator, db_path: []const u8, read_only: bool, vfs: Vfs) StudioState {
        const has_magic = vfsHasEncryptedMagic(vfs, db_path);
        return .{
            .allocator = allocator,
            .db = null,
            .db_path = db_path,
            .read_only = read_only,
            .is_encrypted = has_magic or !std.mem.eql(u8, db_path, ":memory:"),
            .locked = true,
            .backing_vfs = vfs,
        };
    }

    pub fn deinit(self: *StudioState) void {
        if (self.owned_encrypted_db) |owned| {
            owned.close();
            self.owned_encrypted_db = null;
            self.db = null;
        }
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

fn vfsHasEncryptedMagic(vfs: Vfs, path: []const u8) bool {
    if (path.len == 0 or std.mem.eql(u8, path, ":memory:")) return false;
    if (!vfs.exists(path)) return false;
    const f = vfs.open(path, .{ .read = true }) catch return false;
    defer f.close();
    var hdr: [4]u8 = undefined;
    const n = f.read(0, &hdr) catch return false;
    return n == 4 and encrypted_vfs_mod.hasEncryptedMagic(&hdr);
}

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
    db: ?*Database,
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
    var state = if (db) |d|
        StudioState.init(allocator, d, options.db_path, options.read_only)
    else
        StudioState.initLocked(allocator, options.db_path, options.read_only);
    defer state.deinit();
    state.embed_model = options.embed_model;

    var url_buf: [256]u8 = undefined;
    const display_host = if (std.mem.indexOfScalar(u8, host_ip, ':') != null) "localhost" else host_ip;
    const url = try std.fmt.bufPrint(&url_buf, "http://{s}:{d}", .{ display_host, bound_port });

    try stdout.print("Lattice Studio listening on {s} ({s}{s}{s})\n", .{
        url,
        options.db_path,
        if (state.read_only) ", read-only" else "",
        if (state.locked) ", locked vault" else "",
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
        self.state.deinit();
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
            const is_locked = blk: {
                state.lockShared();
                defer state.unlockShared();
                break :blk state.locked or state.db == null;
            };
            if (is_locked) {
                const locked_resp = jsonLockedError(req_alloc, state) catch HttpResponse{
                    .status_code = 423,
                    .status_text = "Locked",
                    .body = "{\"error\":\"Database vault is locked\",\"encrypted\":true,\"locked\":true}",
                };
                writeHttpResponse(out, locked_resp, close_conn) catch return;
                if (close_conn) return;
                continue;
            }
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

            const db = state.db orelse return;
            if (state.locked) return;

            if (db.readChanges(cursor, 64, 0)) |*batch_val| {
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
                    const status = db.changefeedStatus() catch null;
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
        if (std.mem.eql(u8, path, "/api/status") or std.mem.eql(u8, path, "/api/meta")) {
            return try handleGetStatus(allocator, state);
        }
        if (std.mem.eql(u8, path, "/api/models")) {
            return try handleGetModels(allocator, state);
        }
        if (std.mem.eql(u8, path, "/metrics")) {
            state.lockShared();
            defer state.unlockShared();
            if (state.locked or state.db == null) return jsonLockedError(allocator, state);
            const prom = try state.db.?.formatMetricsPrometheus(allocator);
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
            if (state.locked or state.db == null) return jsonLockedError(allocator, state);
            const json = try state.db.?.formatMetricsJson(allocator);
            return .{ .body = json };
        }
        if (std.mem.eql(u8, path, "/api/info") or std.mem.eql(u8, path, "/api/overview")) {
            return try handleGetInfo(allocator, state);
        }
        if (std.mem.eql(u8, path, "/api/schema")) {
            state.lockShared();
            defer state.unlockShared();
            if (state.locked or state.db == null) return jsonLockedError(allocator, state);
            const json = try mcp.buildSchemaJson(allocator, state.db.?, state.read_only);
            return .{ .body = json };
        }
        if (std.mem.eql(u8, path, "/api/subgraph") or std.mem.eql(u8, path, "/api/graph")) {
            return try handleGetSubgraph(allocator, state, query);
        }
        if (std.mem.eql(u8, path, "/api/timeline")) {
            return try handleGetTimeline(allocator, state);
        }
        if (std.mem.eql(u8, path, "/api/node")) {
            return try handleGetNodeDetail(allocator, state, query);
        }
        if (std.mem.eql(u8, path, "/api/changes")) {
            return try handleGetChanges(allocator, state, query);
        }
        return jsonError(allocator, 404, "Not Found", "Unknown GET endpoint");
    }

    if (std.mem.eql(u8, method, "POST")) {
        if (std.mem.eql(u8, path, "/api/unlock")) {
            return try handlePostUnlock(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/embed")) {
            return try handlePostEmbed(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/analytics")) {
            return try handlePostAnalytics(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/profile")) {
            return try handlePostProfile(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/query")) {
            return try handlePostQuery(allocator, state, body);
        }
        if (std.mem.eql(u8, path, "/api/context")) {
            return try handlePostContext(allocator, state, body);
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

fn jsonLockedError(allocator: Allocator, state: *const StudioState) !HttpResponse {
    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"error\":\"Database vault is locked. Provide passphrase via POST /api/unlock.\",\"encrypted\":true,\"locked\":true,\"cipher\":\"XChaCha20-Poly1305\",\"path\":");
    try mcp.writeJsonString(w, state.db_path);
    try w.writeByte('}');
    return .{
        .status_code = 423,
        .status_text = "Locked",
        .body = try out.toOwnedSlice(),
    };
}

fn handleGetStatus(allocator: Allocator, state: *StudioState) !HttpResponse {
    state.lockShared();
    defer state.unlockShared();

    const encrypted = state.is_encrypted or (if (state.db) |d| d.encryptionKey() != null else false);
    const is_locked = state.locked or state.db == null;

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.writeAll("{\"version\":");
    try mcp.writeJsonString(w, lattice.VERSION);
    try w.writeAll(",\"path\":");
    try mcp.writeJsonString(w, state.db_path);
    try w.print(",\"read_only\":{},\"encrypted\":{},\"is_encrypted\":{},\"locked\":{}", .{
        state.read_only,
        encrypted,
        encrypted,
        is_locked,
    });
    if (encrypted) {
        try w.writeAll(",\"cipher\":\"XChaCha20-Poly1305\",\"kdf\":\"HKDF-SHA256\"");
    } else {
        try w.writeAll(",\"cipher\":null,\"kdf\":null");
    }
    if (!is_locked) {
        if (state.db) |db| {
            try w.print(",\"node_count\":{d},\"edge_count\":{d}", .{ db.nodeCount(), db.edgeCount() });
        }
    }
    try w.writeByte('}');
    return .{ .body = try out.toOwnedSlice() };
}

fn handlePostUnlock(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    // Parse from a mutable copy in a dedicated buffer so all transient key bytes are securely zeroed on exit.
    const body_copy = try allocator.dupe(u8, body);
    defer {
        std.crypto.secureZero(u8, body_copy);
        allocator.free(body_copy);
    }

    var key_arena = std.heap.ArenaAllocator.init(allocator);
    defer key_arena.deinit();
    const ka = key_arena.allocator();

    const parsed = std.json.parseFromSlice(std.json.Value, ka, body_copy, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;
    const key_val = obj.get("encryption_key") orelse obj.get("passphrase") orelse
        return jsonError(allocator, 400, "Bad Request", "Missing non-empty string: encryption_key");
    if (key_val != .string or key_val.string.len == 0) {
        return jsonError(allocator, 400, "Bad Request", "encryption_key must be a non-empty string");
    }

    const key_buf = try allocator.dupe(u8, key_val.string);
    defer {
        std.crypto.secureZero(u8, key_buf);
        allocator.free(key_buf);
    }
    // Zero the parsed string slice inside key_arena if it was heap-allocated rather than borrowed from body_copy.
    if (@intFromPtr(key_val.string.ptr) < @intFromPtr(body_copy.ptr) or
        @intFromPtr(key_val.string.ptr) >= @intFromPtr(body_copy.ptr) + body_copy.len)
    {
        std.crypto.secureZero(u8, @constCast(key_val.string));
    }

    state.lockExclusive();
    defer state.unlockExclusive();

    if (!state.locked and state.db != null) {
        const db = state.db.?;
        const encrypted = state.is_encrypted or db.encryptionKey() != null;
        var out = mcp.JsonBuf.init(allocator);
        try out.print(
            "{{\"ok\":true,\"encrypted\":{},\"locked\":false,\"read_only\":{},\"node_count\":{d},\"edge_count\":{d}}}",
            .{ encrypted, state.read_only, db.nodeCount(), db.edgeCount() },
        );
        return .{ .body = try out.toOwnedSlice() };
    }

    var posix = PosixVfs.init(state.allocator);
    const probe_vfs = state.backing_vfs orelse posix.vfs();

    if (state.db_path.len == 0 or std.mem.eql(u8, state.db_path, ":memory:")) {
        return jsonError(allocator, 400, "Bad Request", "Cannot unlock an in-memory path without an LENC vault file");
    }
    if (!probe_vfs.exists(state.db_path)) {
        return jsonError(allocator, 404, "Not Found", "Encrypted vault file not found");
    }
    if (!vfsHasEncryptedMagic(probe_vfs, state.db_path)) {
        return jsonError(allocator, 400, "Bad Request", "Target file does not carry an LENC encrypted vault header");
    }

    var open_opts = lattice.storage.database.OpenOptions{
        .create = false,
        .read_only = state.read_only,
        .encryption_key = key_buf,
    };

    const opened_db = blk: {
        const first_try = if (state.backing_vfs) |ext_vfs|
            Database.openWithVfs(state.allocator, state.db_path, open_opts, ext_vfs)
        else
            Database.open(state.allocator, state.db_path, open_opts);

        if (first_try) |db_ptr| break :blk db_ptr else |err| {
            if (!state.read_only and err == DatabaseError.NeedsNewerWriter) {
                open_opts.read_only = true;
                const ro_try = if (state.backing_vfs) |ext_vfs|
                    Database.openWithVfs(state.allocator, state.db_path, open_opts, ext_vfs)
                else
                    Database.open(state.allocator, state.db_path, open_opts);
                if (ro_try) |ro_db| break :blk ro_db else |ro_err| {
                    return mapUnlockOpenError(allocator, ro_err);
                }
            }
            return mapUnlockOpenError(allocator, err);
        }
    };

    if (state.owned_encrypted_db) |prev| {
        prev.close();
    }
    state.owned_encrypted_db = opened_db;
    state.db = opened_db;
    state.is_encrypted = true;
    state.locked = false;
    state.read_only = state.read_only or opened_db.isReadOnly();

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.print(
        "{{\"ok\":true,\"encrypted\":true,\"locked\":false,\"cipher\":\"XChaCha20-Poly1305\",\"read_only\":{},\"node_count\":{d},\"edge_count\":{d}}}",
        .{ state.read_only, opened_db.nodeCount(), opened_db.edgeCount() },
    );
    return .{ .body = try out.toOwnedSlice() };
}

fn mapUnlockOpenError(allocator: Allocator, err: DatabaseError) !HttpResponse {
    return switch (err) {
        DatabaseError.InvalidDatabase, DatabaseError.InvalidArgument => blk: {
            var out = mcp.JsonBuf.init(allocator);
            try out.writeAll("{\"error\":\"Invalid encryption key: XChaCha20-Poly1305 AEAD header authentication failed\",\"encrypted\":true,\"locked\":true}");
            break :blk .{
                .status_code = 401,
                .status_text = "Unauthorized",
                .body = try out.toOwnedSlice(),
            };
        },
        DatabaseError.FileNotFound => jsonError(allocator, 404, "Not Found", "Encrypted vault file not found"),
        DatabaseError.DatabaseLocked => jsonError(allocator, 409, "Conflict", "Vault file is currently locked by another writer process"),
        else => jsonError(allocator, 500, "Internal Server Error", @errorName(err)),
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

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;
    const encrypted = state.is_encrypted or db.encryptionKey() != null;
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
        ",\"read_only\":{},\"encrypted\":{},\"is_encrypted\":{},\"locked\":false",
        .{ state.read_only, encrypted, encrypted },
    );
    if (encrypted) {
        try w.writeAll(",\"cipher\":\"XChaCha20-Poly1305\"");
    } else {
        try w.writeAll(",\"cipher\":null");
    }
    try w.print(
        ",\"node_count\":{d},\"edge_count\":{d},\"page_size\":{d},\"page_count\":{d},\"file_bytes\":{d},\"format_version\":{d},\"min_reader_version\":{d},\"id_key_order\":",
        .{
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

const TemporalStatus = enum {
    active,
    superseded,
    future,

    fn isActive(self: TemporalStatus) bool {
        return self == .active;
    }

    fn isSuperseded(self: TemporalStatus) bool {
        return self == .superseded;
    }

    fn name(self: TemporalStatus) []const u8 {
        return switch (self) {
            .active => "active",
            .superseded => "superseded",
            .future => "future",
        };
    }
};

fn evaluatePropertyEntriesTemporalStatus(
    props: []const Database.PropertyEntry,
    as_of_ms: i64,
) TemporalStatus {
    var vf_ms: ?i64 = null;
    var vt_ms: ?i64 = null;
    var ca_ms: ?i64 = null;
    var ts_ms: ?i64 = null;

    for (props) |p| {
        if (std.mem.eql(u8, p.key, "valid_from")) {
            vf_ms = filter_ops.propertyToTimestampMs(p.value);
        } else if (std.mem.eql(u8, p.key, "valid_to")) {
            vt_ms = filter_ops.propertyToTimestampMs(p.value);
        } else if (std.mem.eql(u8, p.key, "created_at")) {
            ca_ms = filter_ops.propertyToTimestampMs(p.value);
        } else if (std.mem.eql(u8, p.key, "timestamp")) {
            ts_ms = filter_ops.propertyToTimestampMs(p.value);
        }
    }

    if (vf_ms != null or vt_ms != null) {
        if (vf_ms) |vf| {
            if (vf > as_of_ms) return .future;
        }
        if (vt_ms) |vt| {
            if (vt <= as_of_ms) return .superseded;
        }
        return .active;
    }

    if (ca_ms orelse ts_ms) |start| {
        if (start > as_of_ms) return .future;
    }
    return .active;
}

fn writeHydratedNodeJsonWithAsOf(
    writer: *mcp.JsonBuf,
    db: *Database,
    node_id: NodeId,
    include_vectors: bool,
    as_of_ms: ?i64,
) !TemporalStatus {
    if (as_of_ms == null) {
        try mcp.writeHydratedNodeJson(writer, db, null, node_id, include_vectors);
        return .active;
    }
    const labels = try db.getNodeLabelsInTxn(null, node_id);
    defer {
        for (labels) |lbl| db.allocator.free(lbl);
        db.allocator.free(labels);
    }
    const props = try db.getNodePropertiesInTxn(null, node_id);
    defer db.freePropertyEntries(props);

    const status = evaluatePropertyEntriesTemporalStatus(props, as_of_ms.?);
    try writer.print("{{\"_type\":\"node\",\"id\":{d},\"labels\":[", .{node_id});
    for (labels, 0..) |lbl, i| {
        if (i > 0) try writer.writeByte(',');
        try mcp.writeJsonString(writer, lbl);
    }
    try writer.print(
        "],\"temporal_active\":{},\"temporal_superseded\":{},\"temporal_state\":\"{s}\",\"properties\":{{",
        .{ status.isActive(), status.isSuperseded(), status.name() },
    );
    for (props, 0..) |prop, i| {
        if (i > 0) try writer.writeByte(',');
        try mcp.writeJsonString(writer, prop.key);
        try writer.writeByte(':');
        try mcp.writePropertyValueJson(writer, prop.value, include_vectors);
    }
    try writer.writeAll("}}");
    return status;
}

fn writeHydratedEdgeJsonWithAsOf(
    writer: *mcp.JsonBuf,
    db: *Database,
    edge_id: EdgeId,
    include_vectors: bool,
    as_of_ms: ?i64,
) !TemporalStatus {
    if (as_of_ms == null) {
        try mcp.writeHydratedEdgeJson(writer, db, null, edge_id, include_vectors);
        return .active;
    }
    var edge_opt = try db.getEdgeInTxn(null, edge_id);
    if (edge_opt) |*edge| {
        defer edge.deinit(db.allocator);
        const type_name = db.symbol_table.resolve(edge.edge_type) catch try db.allocator.dupe(u8, "UNKNOWN");
        defer db.allocator.free(type_name);
        const props = try db.getEdgePropertiesInTxn(null, edge_id);
        defer db.freePropertyEntries(props);

        const status = evaluatePropertyEntriesTemporalStatus(props, as_of_ms.?);
        try writer.print(
            "{{\"_type\":\"edge\",\"id\":{d},\"source\":{d},\"target\":{d},\"type\":",
            .{ edge_id, edge.source, edge.target },
        );
        try mcp.writeJsonString(writer, type_name);
        try writer.print(
            ",\"temporal_active\":{},\"temporal_superseded\":{},\"temporal_state\":\"{s}\",\"properties\":{{",
            .{ status.isActive(), status.isSuperseded(), status.name() },
        );
        for (props, 0..) |prop, i| {
            if (i > 0) try writer.writeByte(',');
            try mcp.writeJsonString(writer, prop.key);
            try writer.writeByte(':');
            try mcp.writePropertyValueJson(writer, prop.value, include_vectors);
        }
        try writer.writeAll("}}");
        return status;
    } else {
        try writer.print("{{\"_type\":\"edge\",\"id\":{d},\"temporal_active\":false,\"temporal_superseded\":false,\"temporal_state\":\"superseded\"}}", .{edge_id});
        return .superseded;
    }
}

fn handleGetSubgraph(allocator: Allocator, state: *StudioState, query: []const u8) !HttpResponse {
    state.lockShared();
    defer state.unlockShared();

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;
    const node_id_opt = parseQueryU64(allocator, query, "node_id");
    const label_opt = try parseQueryString(allocator, query, "label");
    const as_of_ms = parseQueryTimestampMs(allocator, query, "as_of_ms");
    const active_only = parseQueryBool(allocator, query, "active_only") orelse false;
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
    var kept_nodes = std.AutoHashMap(NodeId, void).init(allocator);
    var node_written: usize = 0;
    var active_nodes_count: usize = 0;

    for (node_order.items) |nid| {
        if (active_only and as_of_ms != null) {
            const props = db.getNodePropertiesInTxn(null, nid) catch continue;
            defer db.freePropertyEntries(props);
            if (!evaluatePropertyEntriesTemporalStatus(props, as_of_ms.?).isActive()) continue;
        }
        if (node_written > 0) try w.writeByte(',');
        const st = try writeHydratedNodeJsonWithAsOf(w, db, nid, false, as_of_ms);
        if (st.isActive()) active_nodes_count += 1;
        try kept_nodes.put(nid, {});
        node_written += 1;
    }
    try w.writeAll("],\"edges\":[");

    var seen_edges = std.AutoHashMap(EdgeId, void).init(allocator);
    var edge_written: usize = 0;
    var active_edges_count: usize = 0;
    var superseded_edges_count: usize = 0;

    for (node_order.items) |nid| {
        if (!kept_nodes.contains(nid)) continue;
        const out_edges = db.getOutgoingEdgesInTxn(null, nid, 96) catch continue;
        defer db.freeEdgeInfos(out_edges);
        for (out_edges) |e| {
            if (!kept_nodes.contains(e.target)) continue;
            if (seen_edges.contains(e.id)) continue;
            if (active_only and as_of_ms != null) {
                const eprops = db.getEdgePropertiesInTxn(null, e.id) catch continue;
                defer db.freePropertyEntries(eprops);
                if (!evaluatePropertyEntriesTemporalStatus(eprops, as_of_ms.?).isActive()) continue;
            }
            try seen_edges.put(e.id, {});
            if (edge_written > 0) try w.writeByte(',');
            const est = try writeHydratedEdgeJsonWithAsOf(w, db, e.id, false, as_of_ms);
            if (est.isActive()) active_edges_count += 1;
            if (est.isSuperseded()) superseded_edges_count += 1;
            edge_written += 1;
            if (edge_written >= 800) break;
        }
        if (edge_written >= 800) break;
    }

    try w.print("],\"truncated\":{},\"as_of_ms\":", .{truncated});
    if (as_of_ms) |ts| {
        try w.print("{d}", .{ts});
    } else {
        try w.writeAll("null");
    }
    try w.print(
        ",\"active_nodes\":{d},\"active_edges\":{d},\"superseded_edges\":{d}}}",
        .{ active_nodes_count, active_edges_count, superseded_edges_count },
    );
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

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;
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

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;
    const feed = try db.changefeedStatus();
    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.print("{{\"last_sequence\":{d},\"events\":[", .{feed.last_sequence});

    if (db.readChanges(after, limit, 0)) |*batch_val| {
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

fn cypherStatementWrites(allocator: Allocator, cypher: []const u8) bool {
    var parser = parser_mod.Parser.init(allocator, cypher);
    defer parser.deinit();
    const parse_result = parser.parse();
    const parsed = parse_result.query orelse return false;
    return parsed.writesData();
}

fn stripExplainOrProfilePrefix(cypher: []const u8) []const u8 {
    var cur = std.mem.trimStart(u8, cypher, " \t\r\n");
    if (startsWithWordIgnoreCase(cur, "EXPLAIN")) {
        cur = std.mem.trimStart(u8, cur["EXPLAIN".len..], " \t\r\n");
    } else if (startsWithWordIgnoreCase(cur, "PROFILE")) {
        cur = std.mem.trimStart(u8, cur["PROFILE".len..], " \t\r\n");
    }
    return cur;
}

fn handleGetTimeline(allocator: Allocator, state: *StudioState) !HttpResponse {
    state.lockShared();
    defer state.unlockShared();

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;
    const start_ns = compat.nanoTimestamp();

    const lookupOpt = struct {
        fn find(d: *Database, name: []const u8) ?SymbolId {
            return d.symbol_table.lookup(name) catch |err| switch (err) {
                SymbolError.NotFound => null,
                else => null,
            };
        }
    }.find;

    const vf_sym = lookupOpt(db, "valid_from");
    const vt_sym = lookupOpt(db, "valid_to");
    const ca_sym = lookupOpt(db, "created_at");
    const ua_sym = lookupOpt(db, "updated_at");
    const ts_sym = lookupOpt(db, "timestamp");

    if (vf_sym == null and vt_sym == null and ca_sym == null and ua_sym == null and ts_sym == null) {
        const elapsed_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));
        var out = mcp.JsonBuf.init(allocator);
        try out.print(
            "{{\"has_temporal_data\":false,\"min_ms\":null,\"max_ms\":null,\"distinct_points\":[],\"buckets\":[],\"active_edges\":{d},\"historical_edges\":0,\"temporal_nodes\":0,\"temporal_edges\":0,\"elapsed_us\":{d}}}",
            .{ db.edgeCount(), elapsed_us },
        );
        return .{ .body = try out.toOwnedSlice() };
    }

    const NodeSpan = struct {
        start_ms: ?i64,
        end_ms: ?i64,
    };

    var event_points: std.ArrayList(i64) = .empty;
    var node_spans: std.ArrayList(NodeSpan) = .empty;

    const max_node_scan: usize = 25_000;
    const max_edge_scan: usize = 25_000;
    var temporal_nodes: usize = 0;
    var temporal_edges: usize = 0;
    var active_edges: usize = 0;
    var historical_edges: usize = 0;

    // 1. Bounded Node Temporal Scan
    if (db.getAllNodeIdsInTxn(null)) |all_nids| {
        defer db.allocator.free(all_nids);
        const take_nodes = @min(all_nids.len, max_node_scan);
        var node_cache = RecordCache{};
        for (all_nids[0..take_nodes]) |nid| {
            const readKey = struct {
                fn get(d: *Database, id: NodeId, sym_opt: ?SymbolId, alloc: Allocator, cache: *RecordCache) ?i64 {
                    const sym = sym_opt orelse return null;
                    const prop_opt = (d.getNodePropertyByKeyInTxn(null, id, sym, alloc, cache) catch null) orelse return null;
                    return filter_ops.propertyToTimestampMs(prop_opt);
                }
            }.get;

            const vf = readKey(db, nid, vf_sym, allocator, &node_cache);
            const vt = readKey(db, nid, vt_sym, allocator, &node_cache);
            const ca = readKey(db, nid, ca_sym, allocator, &node_cache);
            const ua = readKey(db, nid, ua_sym, allocator, &node_cache);
            const ts = readKey(db, nid, ts_sym, allocator, &node_cache);

            if (vf != null or vt != null or ca != null or ua != null or ts != null) {
                temporal_nodes += 1;
                if (vf) |v| try event_points.append(allocator, v);
                if (vt) |v| try event_points.append(allocator, v);
                if (ca) |v| try event_points.append(allocator, v);
                if (ua) |v| try event_points.append(allocator, v);
                if (ts) |v| try event_points.append(allocator, v);
                try node_spans.append(allocator, .{
                    .start_ms = vf orelse ca orelse ts orelse ua,
                    .end_ms = vt,
                });
            }
        }
    } else |_| {}

    // 2. Bounded Edge Temporal Scan
    if (db.scanEdgeRefsInTxn(null, null)) |all_erefs| {
        defer db.allocator.free(all_erefs);
        const take_edges = @min(all_erefs.len, max_edge_scan);
        var edge_cache = RecordCache{};
        for (all_erefs[0..take_edges]) |eref| {
            const readEdgeKey = struct {
                fn get(d: *Database, eid: EdgeId, sym_opt: ?SymbolId, alloc: Allocator, cache: *RecordCache) ?i64 {
                    const sym = sym_opt orelse return null;
                    const prop_opt = (d.getEdgePropertyByKeyInTxn(null, eid, sym, alloc, cache) catch null) orelse return null;
                    return filter_ops.propertyToTimestampMs(prop_opt);
                }
            }.get;

            const vf = readEdgeKey(db, eref.id, vf_sym, allocator, &edge_cache);
            const vt = readEdgeKey(db, eref.id, vt_sym, allocator, &edge_cache);
            const ca = readEdgeKey(db, eref.id, ca_sym, allocator, &edge_cache);
            const ua = readEdgeKey(db, eref.id, ua_sym, allocator, &edge_cache);
            const ts = readEdgeKey(db, eref.id, ts_sym, allocator, &edge_cache);

            if (vt != null) {
                historical_edges += 1;
            } else {
                active_edges += 1;
            }

            if (vf != null or vt != null or ca != null or ua != null or ts != null) {
                temporal_edges += 1;
                if (vf) |v| try event_points.append(allocator, v);
                if (vt) |v| try event_points.append(allocator, v);
                if (ca) |v| try event_points.append(allocator, v);
                if (ua) |v| try event_points.append(allocator, v);
                if (ts) |v| try event_points.append(allocator, v);
            }
        }
    } else |_| {}

    const elapsed_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));
    if (event_points.items.len == 0) {
        var out = mcp.JsonBuf.init(allocator);
        try out.print(
            "{{\"has_temporal_data\":false,\"min_ms\":null,\"max_ms\":null,\"distinct_points\":[],\"buckets\":[],\"active_edges\":{d},\"historical_edges\":{d},\"temporal_nodes\":0,\"temporal_edges\":0,\"elapsed_us\":{d}}}",
            .{ active_edges, historical_edges, elapsed_us },
        );
        return .{ .body = try out.toOwnedSlice() };
    }

    std.mem.sort(i64, event_points.items, {}, std.sort.asc(i64));
    const min_ms = event_points.items[0];
    const max_ms = event_points.items[event_points.items.len - 1];

    // Deduplicate sorted points and downsample up to 128 key timestamps
    var unique_points: std.ArrayList(i64) = .empty;
    for (event_points.items) |pt| {
        if (unique_points.items.len == 0 or unique_points.items[unique_points.items.len - 1] != pt) {
            try unique_points.append(allocator, pt);
        }
    }

    const max_distinct: usize = 128;
    var distinct_out: std.ArrayList(i64) = .empty;
    if (unique_points.items.len <= max_distinct) {
        try distinct_out.appendSlice(allocator, unique_points.items);
    } else {
        for (0..max_distinct) |i| {
            const idx = (i * (unique_points.items.len - 1)) / (max_distinct - 1);
            try distinct_out.append(allocator, unique_points.items[idx]);
        }
    }

    // Build 24 histogram buckets across [min_ms, max_ms]
    const span_i128: i128 = @as(i128, max_ms) - @as(i128, min_ms);
    const num_buckets: usize = if (span_i128 <= 0) 1 else @min(@as(usize, 24), @max(@as(usize, 8), unique_points.items.len));

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.print(
        "{{\"has_temporal_data\":true,\"min_ms\":{d},\"max_ms\":{d},\"distinct_points\":[",
        .{ min_ms, max_ms },
    );
    for (distinct_out.items, 0..) |pt, i| {
        if (i > 0) try w.writeByte(',');
        try w.print("{d}", .{pt});
    }
    try w.writeAll("],\"buckets\":[");

    for (0..num_buckets) |b_idx| {
        const b_start: i64 = if (num_buckets == 1)
            min_ms
        else
            @intCast(@as(i128, min_ms) + @divTrunc(span_i128 * @as(i128, @intCast(b_idx)), @as(i128, @intCast(num_buckets))));
        const b_end: i64 = if (num_buckets == 1 or b_idx + 1 == num_buckets)
            max_ms
        else
            @intCast(@as(i128, min_ms) + @divTrunc(span_i128 * @as(i128, @intCast(b_idx + 1)), @as(i128, @intCast(num_buckets))));

        var events_in_bucket: usize = 0;
        for (event_points.items) |pt| {
            const in_b = if (b_idx + 1 == num_buckets)
                (pt >= b_start and pt <= b_end)
            else
                (pt >= b_start and pt < b_end);
            if (in_b) events_in_bucket += 1;
        }

        var active_nodes_in_bucket: usize = 0;
        for (node_spans.items) |sp| {
            const s = sp.start_ms orelse min_ms;
            if (s > b_end) continue;
            if (sp.end_ms) |e_ms| {
                if (e_ms <= b_start and b_start < b_end) continue;
                if (b_start == b_end and e_ms <= b_start) continue;
            }
            active_nodes_in_bucket += 1;
        }

        if (b_idx > 0) try w.writeByte(',');
        try w.print(
            "{{\"start_ms\":{d},\"end_ms\":{d},\"active_nodes\":{d},\"events\":{d}}}",
            .{ b_start, b_end, active_nodes_in_bucket, events_in_bucket },
        );
    }

    try w.print(
        "],\"active_edges\":{d},\"historical_edges\":{d},\"temporal_nodes\":{d},\"temporal_edges\":{d},\"elapsed_us\":{d}}}",
        .{ active_edges, historical_edges, temporal_nodes, temporal_edges, elapsed_us },
    );
    return .{ .body = try out.toOwnedSlice() };
}

fn handlePostAnalytics(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;

    const alg_raw = optNonEmptyString(obj, "algorithm") orelse "leiden";
    const label_opt = optNonEmptyString(obj, "label");
    const rel_opt = optNonEmptyString(obj, "relationship_type");
    const resolution: f64 = if (obj.get("resolution")) |v| (jsonToF64(v) orelse 1.0) else 1.0;
    const damping: f64 = if (obj.get("damping")) |v| (jsonToF64(v) orelse 0.85) else 0.85;
    const max_results: u32 = @intCast(@max(
        @as(i64, 1),
        @min(if (obj.get("max_results")) |v| (jsonToI64(v) orelse 50_000) else 50_000, 200_000),
    ));

    state.lockShared();
    defer state.unlockShared();

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;

    if (std.ascii.eqlIgnoreCase(alg_raw, "leiden") or std.ascii.eqlIgnoreCase(alg_raw, "louvain")) {
        if (!std.math.isFinite(resolution) or resolution <= 0.0 or resolution > 20.0) {
            return jsonError(allocator, 400, "Bad Request", "resolution must be a finite number in (0, 20]");
        }
        const max_iters: u32 = @intCast(@max(
            @as(i64, 1),
            @min(if (obj.get("max_iterations")) |v| (jsonToI64(v) orelse 20) else 20, 200),
        ));
        const max_levels: u32 = @intCast(@max(
            @as(i64, 1),
            @min(if (obj.get("max_levels")) |v| (jsonToI64(v) orelse 4) else 4, 10),
        ));
        const is_leiden = std.ascii.eqlIgnoreCase(alg_raw, "leiden");
        const start_ns = compat.nanoTimestamp();
        var res = (if (is_leiden)
            analytics_mod.leiden(allocator, db, .{
                .resolution = resolution,
                .max_iterations = max_iters,
                .max_levels = max_levels,
                .label = label_opt,
                .relationship_type = rel_opt,
            })
        else
            analytics_mod.louvain(allocator, db, .{
                .resolution = resolution,
                .max_iterations = max_iters,
                .max_levels = max_levels,
                .label = label_opt,
                .relationship_type = rel_opt,
            })) catch |err| {
            return jsonError(allocator, 400, "Bad Request", @errorName(err));
        };
        defer res.deinit();
        const elapsed_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));
        const safe_modularity = if (std.math.isFinite(res.modularity)) res.modularity else 0.0;

        try w.print(
            "{{\"algorithm\":\"{s}\",\"elapsed_us\":{d},\"resolution\":{d:.4},\"modularity\":{d:.6},\"community_count\":{d},\"node_count\":{d},\"assignments\":[",
            .{ if (is_leiden) "leiden" else "louvain", elapsed_us, resolution, safe_modularity, res.community_count, res.entries.len },
        );
        for (res.entries, 0..) |e, i| {
            if (i > 0) try w.writeByte(',');
            try w.print(
                "{{\"node_id\":{d},\"community_id\":{d},\"community_size\":{d}}}",
                .{ e.node_id, e.community_id, e.community_size },
            );
        }
        try w.writeAll("]}");
        return .{ .body = try out.toOwnedSlice() };
    }

    if (std.ascii.eqlIgnoreCase(alg_raw, "pagerank")) {
        if (!std.math.isFinite(damping) or damping <= 0.0 or damping >= 1.0) {
            return jsonError(allocator, 400, "Bad Request", "damping must be a finite number in (0, 1)");
        }
        const max_iters: u32 = @intCast(@max(
            @as(i64, 1),
            @min(if (obj.get("max_iterations")) |v| (jsonToI64(v) orelse 30) else 30, 250),
        ));
        const start_ns = compat.nanoTimestamp();
        const scores = analytics_mod.pageRank(allocator, db, .{
            .damping = damping,
            .max_iterations = max_iters,
            .max_results = max_results,
            .label = label_opt,
            .relationship_type = rel_opt,
        }) catch |err| {
            return jsonError(allocator, 400, "Bad Request", @errorName(err));
        };
        defer allocator.free(scores);
        const elapsed_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

        const max_score: f64 = if (scores.len > 0 and std.math.isFinite(scores[0].score)) scores[0].score else 0.0;
        const min_score: f64 = if (scores.len > 0 and std.math.isFinite(scores[scores.len - 1].score)) scores[scores.len - 1].score else 0.0;

        try w.print(
            "{{\"algorithm\":\"pagerank\",\"elapsed_us\":{d},\"damping\":{d:.4},\"node_count\":{d},\"max_score\":{d:.8},\"min_score\":{d:.8},\"scores\":[",
            .{ elapsed_us, damping, scores.len, max_score, min_score },
        );
        for (scores, 0..) |s, i| {
            if (i > 0) try w.writeByte(',');
            const safe_s = if (std.math.isFinite(s.score)) s.score else 0.0;
            try w.print(
                "{{\"node_id\":{d},\"score\":{d:.8},\"rank\":{d}}}",
                .{ s.node_id, safe_s, s.rank },
            );
        }
        try w.writeAll("]}");
        return .{ .body = try out.toOwnedSlice() };
    }

    if (std.ascii.eqlIgnoreCase(alg_raw, "wcc") or std.ascii.eqlIgnoreCase(alg_raw, "weakly_connected_components")) {
        const start_ns = compat.nanoTimestamp();
        const comps = analytics_mod.wcc(allocator, db, .{
            .label = label_opt,
            .relationship_type = rel_opt,
        }) catch |err| {
            return jsonError(allocator, 400, "Bad Request", @errorName(err));
        };
        defer allocator.free(comps);
        const elapsed_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

        var comp_count: u64 = 0;
        for (comps) |c| {
            if (c.component_id + 1 > comp_count) comp_count = c.component_id + 1;
        }

        try w.print(
            "{{\"algorithm\":\"wcc\",\"elapsed_us\":{d},\"component_count\":{d},\"community_count\":{d},\"node_count\":{d},\"components\":[",
            .{ elapsed_us, comp_count, comp_count, comps.len },
        );
        for (comps, 0..) |c, i| {
            if (i > 0) try w.writeByte(',');
            try w.print(
                "{{\"node_id\":{d},\"component_id\":{d},\"component_size\":{d}}}",
                .{ c.node_id, c.component_id, c.component_size },
            );
        }
        try w.writeAll("],\"assignments\":[");
        for (comps, 0..) |c, i| {
            if (i > 0) try w.writeByte(',');
            try w.print(
                "{{\"node_id\":{d},\"community_id\":{d},\"community_size\":{d}}}",
                .{ c.node_id, c.component_id, c.component_size },
            );
        }
        try w.writeAll("]}");
        return .{ .body = try out.toOwnedSlice() };
    }

    if (std.ascii.eqlIgnoreCase(alg_raw, "degree") or std.ascii.eqlIgnoreCase(alg_raw, "degree_centrality")) {
        const dir_str = optNonEmptyString(obj, "direction") orelse "both";
        const dir: analytics_mod.Direction = if (std.ascii.eqlIgnoreCase(dir_str, "outgoing"))
            .outgoing
        else if (std.ascii.eqlIgnoreCase(dir_str, "incoming"))
            .incoming
        else
            .both;

        const start_ns = compat.nanoTimestamp();
        const degs = analytics_mod.degree(allocator, db, .{
            .max_results = max_results,
            .direction = dir,
            .label = label_opt,
            .relationship_type = rel_opt,
        }) catch |err| {
            return jsonError(allocator, 400, "Bad Request", @errorName(err));
        };
        defer allocator.free(degs);
        const elapsed_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

        try w.print(
            "{{\"algorithm\":\"degree\",\"elapsed_us\":{d},\"direction\":\"{s}\",\"node_count\":{d},\"scores\":[",
            .{ elapsed_us, @tagName(dir), degs.len },
        );
        for (degs, 0..) |d, i| {
            if (i > 0) try w.writeByte(',');
            try w.print(
                "{{\"node_id\":{d},\"in_degree\":{d},\"out_degree\":{d},\"degree\":{d},\"rank\":{d}}}",
                .{ d.node_id, d.in_degree, d.out_degree, d.degree, i + 1 },
            );
        }
        try w.writeAll("]}");
        return .{ .body = try out.toOwnedSlice() };
    }

    return jsonError(allocator, 400, "Bad Request", "Unsupported algorithm. Expected: leiden, louvain, pagerank, wcc, or degree");
}

fn handlePostProfile(allocator: Allocator, state: *StudioState, body: []const u8) !HttpResponse {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;

    const query_val = obj.get("query") orelse obj.get("cypher") orelse
        return jsonError(allocator, 400, "Bad Request", "Missing query string");
    if (query_val != .string or std.mem.trim(u8, query_val.string, " \t\r\n").len == 0) {
        return jsonError(allocator, 400, "Bad Request", "query must be a non-empty string");
    }
    const raw_query = query_val.string;
    const is_explain = startsWithWordIgnoreCase(raw_query, "EXPLAIN");
    const effective_cypher = if (!is_explain and !startsWithWordIgnoreCase(raw_query, "PROFILE"))
        try std.fmt.allocPrint(allocator, "PROFILE {s}", .{raw_query})
    else
        raw_query;

    const inner_cypher = stripExplainOrProfilePrefix(raw_query);
    const will_write = !is_explain and cypherStatementWrites(allocator, inner_cypher);
    if (state.read_only and will_write) {
        return jsonError(allocator, 403, "Forbidden", "Mutating Cypher queries cannot be profiled in --read-only mode");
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

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;

    const start_ns = compat.nanoTimestamp();
    var detailed = (if (param_map.count() > 0)
        db.queryWithParamsDetailed(effective_cypher, &param_map)
    else
        db.queryDetailed(effective_cypher)) catch |err| {
        return jsonError(allocator, 400, "Bad Request", @errorName(err));
    };
    defer detailed.deinit();
    const wall_elapsed_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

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
            const RawOpRow = struct {
                raw_label: []const u8,
                clean_op: []const u8,
                branch: ?[]const u8,
                details: []const u8,
                depth: usize,
                parent_idx: ?usize,
                rows: u64,
                elapsed_us: u64,
                children_elapsed_us: u64 = 0,
            };

            const count = result.rows.len;
            const op_rows = try allocator.alloc(RawOpRow, count);
            var depth_last_idx = std.AutoHashMap(usize, usize).init(allocator);
            var max_op_elapsed_us: u64 = 0;

            for (result.rows, 0..) |row, idx| {
                const raw_label = if (row.values.len > 0 and row.values[0] == .string_val) row.values[0].string_val else "Operator";
                const details = if (row.values.len > 1 and row.values[1] == .string_val) row.values[1].string_val else "";
                const rows_val: u64 = if (row.values.len > 2 and row.values[2] == .int_val and row.values[2].int_val > 0)
                    @intCast(row.values[2].int_val)
                else
                    0;
                const elapsed_val: u64 = if (row.values.len > 3 and row.values[3] == .int_val and row.values[3].int_val > 0)
                    @intCast(row.values[3].int_val)
                else
                    0;

                var lead_spaces: usize = 0;
                while (lead_spaces < raw_label.len and raw_label[lead_spaces] == ' ') : (lead_spaces += 1) {}
                const depth = lead_spaces / 2;
                const after_indent = raw_label[lead_spaces..];

                var branch: ?[]const u8 = null;
                var clean_op = after_indent;
                const prefixes = [_][]const u8{ "outer: ", "inner: ", "body: ", "subquery: ", "branch: " };
                for (prefixes) |pfx| {
                    if (std.mem.startsWith(u8, after_indent, pfx)) {
                        branch = pfx[0 .. pfx.len - 2];
                        clean_op = after_indent[pfx.len..];
                        break;
                    }
                }

                const parent_idx: ?usize = if (depth > 0) depth_last_idx.get(depth - 1) else null;
                try depth_last_idx.put(depth, idx);

                if (elapsed_val > max_op_elapsed_us) max_op_elapsed_us = elapsed_val;
                op_rows[idx] = .{
                    .raw_label = raw_label,
                    .clean_op = clean_op,
                    .branch = branch,
                    .details = details,
                    .depth = depth,
                    .parent_idx = parent_idx,
                    .rows = rows_val,
                    .elapsed_us = elapsed_val,
                };
            }

            for (op_rows) |r| {
                if (r.parent_idx) |pidx| {
                    op_rows[pidx].children_elapsed_us +|= r.elapsed_us;
                }
            }

            const total_elapsed_us: u64 = if (max_op_elapsed_us > 0) max_op_elapsed_us else wall_elapsed_us;
            const denom_f: f64 = if (total_elapsed_us > 0) @floatFromInt(total_elapsed_us) else 1.0;

            var out = mcp.JsonBuf.init(allocator);
            const w = &out;
            try w.print(
                "{{\"mode\":\"{s}\",\"total_elapsed_us\":{d},\"wall_elapsed_us\":{d},\"mutated\":{},\"operator_count\":{d},\"query\":",
                .{ if (is_explain) "explain" else "profile", total_elapsed_us, wall_elapsed_us, will_write, count },
            );
            try mcp.writeJsonString(w, inner_cypher);
            try w.writeAll(",\"operators\":[");

            for (op_rows, 0..) |r, idx| {
                if (idx > 0) try w.writeByte(',');
                const self_us: u64 = if (r.elapsed_us > r.children_elapsed_us) r.elapsed_us - r.children_elapsed_us else 0;
                const pct: f64 = if (total_elapsed_us > 0)
                    @min(100.0, (@as(f64, @floatFromInt(r.elapsed_us)) / denom_f) * 100.0)
                else if (idx == 0 and !is_explain)
                    100.0
                else
                    0.0;
                const self_pct: f64 = if (total_elapsed_us > 0)
                    @min(100.0, (@as(f64, @floatFromInt(self_us)) / denom_f) * 100.0)
                else
                    0.0;

                try w.print("{{\"index\":{d},\"parent_index\":", .{idx});
                if (r.parent_idx) |pidx| {
                    try w.print("{d}", .{pidx});
                } else {
                    try w.writeAll("null");
                }
                try w.print(",\"depth\":{d},\"branch\":", .{r.depth});
                if (r.branch) |b| {
                    try mcp.writeJsonString(w, b);
                } else {
                    try w.writeAll("null");
                }
                try w.writeAll(",\"operator\":");
                try mcp.writeJsonString(w, r.clean_op);
                try w.writeAll(",\"operator_raw\":");
                try mcp.writeJsonString(w, r.raw_label);
                try w.writeAll(",\"details\":");
                try mcp.writeJsonString(w, r.details);
                try w.print(
                    ",\"rows\":{d},\"elapsed_us\":{d},\"self_elapsed_us\":{d},\"pct_of_total\":{d:.2},\"self_pct_of_total\":{d:.2},\"badges\":[",
                    .{ r.rows, r.elapsed_us, self_us, pct, self_pct },
                );

                var badge_count: usize = 0;
                const emitBadge = struct {
                    fn add(writer: *mcp.JsonBuf, cnt: *usize, label: []const u8) !void {
                        if (cnt.* > 0) try writer.writeByte(',');
                        try mcp.writeJsonString(writer, label);
                        cnt.* += 1;
                    }
                }.add;

                if (std.mem.indexOf(u8, r.details, "SQ8") != null or std.mem.indexOf(u8, r.details, "sq8_eval=") != null) {
                    try emitBadge(w, &badge_count, "VSQ8 -> f32");
                }
                if (std.mem.indexOf(u8, r.details, "HNSW label pushdown") != null) {
                    try emitBadge(w, &badge_count, "HNSW Pushdown");
                } else if (std.mem.indexOf(u8, r.clean_op, "VectorSearch") != null) {
                    try emitBadge(w, &badge_count, "HNSW");
                }
                if (std.mem.indexOf(u8, r.clean_op, "Fts") != null) {
                    try emitBadge(w, &badge_count, "BM25");
                }
                if (std.mem.indexOf(u8, r.clean_op, "Index") != null and std.mem.indexOf(u8, r.clean_op, "Fts") == null) {
                    try emitBadge(w, &badge_count, "B+Tree Index");
                } else if (std.mem.eql(u8, r.clean_op, "OrderedCutoff")) {
                    try emitBadge(w, &badge_count, "Ordered Cutoff");
                }
                if (std.mem.indexOf(u8, r.clean_op, "TemporalAsOf") != null or std.mem.indexOf(u8, r.details, "AS OF") != null) {
                    try emitBadge(w, &badge_count, "AS OF");
                }

                try w.writeAll("]}");
            }

            try w.writeAll("]}");
            return .{ .body = try out.toOwnedSlice() };
        },
    }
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
    const as_of_ms: ?i64 = if (obj.get("as_of_ms")) |av| switch (av) {
        .string => |s| filter_ops.parseIso8601Ms(s) orelse (std.fmt.parseInt(i64, s, 10) catch null),
        else => jsonToI64(av),
    } else null;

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
    const will_write = !is_explain_only and cypherStatementWrites(allocator, stripExplainOrProfilePrefix(raw_cypher));

    if (will_write) state.lockExclusive() else state.lockShared();
    defer if (will_write) state.unlockExclusive() else state.unlockShared();

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;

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

    const start_ns = compat.nanoTimestamp();
    var detailed = (if (param_map.count() > 0)
        db.queryWithParamsDetailed(effective_cypher, &param_map)
    else
        db.queryDetailed(effective_cypher)) catch |err| {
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
                        try mcp.writeResultValueJson(w, db, null, row.values[c_idx], include_vectors);
                        try collectResultGraphEntities(allocator, db, row.values[c_idx], &node_set, &node_list, &edge_set, &edge_list);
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
                        try mcp.writeResultValueJson(w, db, null, row.values[c_idx], include_vectors);
                    } else {
                        try w.writeAll("null");
                    }
                }
                try w.writeByte(']');
            }

            // Include induced connecting edges among returned nodes for rich canvas projection
            for (node_list.items) |nid| {
                if (edge_list.items.len >= 600) break;
                const out_edges = db.getOutgoingEdgesInTxn(null, nid, 48) catch continue;
                defer db.freeEdgeInfos(out_edges);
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
                _ = try writeHydratedNodeJsonWithAsOf(w, db, nid, false, as_of_ms);
            }
            try w.writeAll("],\"edges\":[");
            for (edge_list.items, 0..) |eid, i| {
                if (i > 0) try w.writeByte(',');
                _ = try writeHydratedEdgeJsonWithAsOf(w, db, eid, false, as_of_ms);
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
        .as_of_ms = if (obj.get("as_of_ms")) |v| switch (v) {
            .string => |s| filter_ops.parseIso8601Ms(s) orelse (std.fmt.parseInt(i64, s, 10) catch null),
            else => jsonToI64(v),
        } else null,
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

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;

    const start_ns = compat.nanoTimestamp();
    var ctx_res = db.retrieveContext(allocator, opts) catch |err| {
        return jsonError(allocator, 400, "Bad Request", @errorName(err));
    };
    defer ctx_res.deinit();
    const duration_us: u64 = @intCast(@max(@as(i128, 0), @divTrunc(compat.nanoTimestamp() - start_ns, 1000)));

    var out = mcp.JsonBuf.init(allocator);
    const w = &out;
    try w.print(
        "{{\"duration_us\":{d},\"estimated_tokens\":{d},\"truncated\":{},\"as_of_ms\":",
        .{ duration_us, ctx_res.estimated_tokens, ctx_res.truncated },
    );
    if (opts.as_of_ms) |ts| {
        try w.print("{d}", .{ts});
    } else {
        try w.writeAll("null");
    }
    try w.writeAll(",\"rendered_text\":");
    try mcp.writeJsonString(w, ctx_res.rendered_text);
    try w.writeAll(",\"nodes\":[");
    for (ctx_res.nodes, 0..) |pn, i| {
        if (i > 0) try w.writeByte(',');
        try w.print("{{\"score\":{d:.6},\"hop\":{d},\"is_seed\":{},\"node\":", .{ pn.score, pn.hop, pn.is_seed });
        _ = try writeHydratedNodeJsonWithAsOf(w, db, pn.node_id, false, opts.as_of_ms);
        try w.writeByte('}');
    }
    try w.writeAll("],\"edges\":[");
    for (ctx_res.edges, 0..) |e, i| {
        if (i > 0) try w.writeByte(',');
        _ = try writeHydratedEdgeJsonWithAsOf(w, db, e.id, false, opts.as_of_ms);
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

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;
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

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;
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
    state.lockExclusive();
    defer state.unlockExclusive();

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    if (state.read_only) {
        return jsonError(allocator, 403, "Forbidden", "Node mutations are disabled in --read-only mode");
    }

    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;
    const action = optNonEmptyString(obj, "action") orelse "create";

    const db = state.db.?;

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
    state.lockExclusive();
    defer state.unlockExclusive();

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    if (state.read_only) {
        return jsonError(allocator, 403, "Forbidden", "Relationship mutations are disabled in --read-only mode");
    }

    const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch {
        return jsonError(allocator, 400, "Bad Request", "Invalid JSON body");
    };
    if (parsed.value != .object) return jsonError(allocator, 400, "Bad Request", "Body must be a JSON object");
    const obj = parsed.value.object;
    const action = optNonEmptyString(obj, "action") orelse "create";

    const db = state.db.?;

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
    state.lockExclusive();
    defer state.unlockExclusive();

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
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

    const db = state.db.?;

    if (std.mem.eql(u8, action, "create")) {
        if (std.mem.eql(u8, kind, "property")) {
            db.createNodePropertyIndex(label, property) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        } else if (std.mem.eql(u8, kind, "fts")) {
            const preset = optNonEmptyString(obj, "preset");
            const is_code = if (preset) |p| std.mem.eql(u8, p, "code") else false;
            const trigrams = if (obj.get("trigrams")) |v| (v == .bool and v.bool) else is_code;
            const stemming = if (obj.get("stemming")) |v| (if (v == .bool) v.bool else true) else true;
            const split_ids = if (obj.get("split_identifiers")) |v| (if (v == .bool) v.bool else true) else true;
            db.createNodeFtsIndexWithOptions(label, property, .{
                .use_stemming = stemming,
                .split_identifiers = split_ids,
                .trigrams = trigrams,
            }) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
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
        if (state.locked or state.db == null) return jsonLockedError(allocator, state);
        state.db.?.clearQueryCache();
        return .{ .body = "{\"ok\":true,\"action\":\"clear_cache\"}" };
    }

    state.lockExclusive();
    defer state.unlockExclusive();

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    if (state.read_only) {
        return jsonError(allocator, 403, "Forbidden", "Storage maintenance operations require writable mode");
    }
    const db = state.db.?;

    if (std.mem.eql(u8, action, "checkpoint")) {
        const stats_opt = db.checkpoint(.truncate) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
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
        const removed = db.trimChangefeed() catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
        var out = mcp.JsonBuf.init(allocator);
        try out.print("{{\"ok\":true,\"removed\":{d}}}", .{removed});
        return .{ .body = try out.toOwnedSlice() };
    }

    if (std.mem.eql(u8, action, "backup")) {
        const dest = optNonEmptyString(obj, "path") orelse return jsonError(allocator, 400, "Bad Request", "Missing backup destination path");
        const stats = db.backup(dest) catch |err| return jsonError(allocator, 400, "Bad Request", @errorName(err));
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

    if (state.locked or state.db == null) return jsonLockedError(allocator, state);
    const db = state.db.?;

    if (std.mem.eql(u8, action, "reset")) {
        db.resetMetrics();
        return .{ .body = "{\"ok\":true,\"action\":\"reset\"}" };
    }
    if (std.mem.eql(u8, action, "clear_slow_queries")) {
        db.clearSlowQueries();
        return .{ .body = "{\"ok\":true,\"action\":\"clear_slow_queries\"}" };
    }
    if (std.mem.eql(u8, action, "set_slow_threshold_us")) {
        const val = obj.get("threshold_us") orelse return jsonError(allocator, 400, "Bad Request", "Missing threshold_us");
        const raw_i64 = jsonToI64(val) orelse return jsonError(allocator, 400, "Bad Request", "threshold_us must be a non-negative integer");
        if (raw_i64 < 0) return jsonError(allocator, 400, "Bad Request", "threshold_us must not be negative");
        const threshold_us: u64 = @intCast(raw_i64);
        db.setSlowQueryThresholdUs(threshold_us);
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

fn parseQueryTimestampMs(allocator: Allocator, query: []const u8, key: []const u8) ?i64 {
    const val = (parseQueryString(allocator, query, key) catch null) orelse return null;
    const trimmed = std.mem.trim(u8, val, " \t\r\n");
    if (trimmed.len == 0) return null;
    return std.fmt.parseInt(i64, trimmed, 10) catch filter_ops.parseIso8601Ms(trimmed);
}

fn parseQueryBool(allocator: Allocator, query: []const u8, key: []const u8) ?bool {
    const val = (parseQueryString(allocator, query, key) catch null) orelse return null;
    const trimmed = std.mem.trim(u8, val, " \t\r\n");
    if (std.mem.eql(u8, trimmed, "1") or std.ascii.eqlIgnoreCase(trimmed, "true")) return true;
    if (std.mem.eql(u8, trimmed, "0") or std.ascii.eqlIgnoreCase(trimmed, "false")) return false;
    return null;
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

test "studio 2.0: graph analytics endpoints (leiden, louvain, pagerank, wcc, degree)" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    var state = StudioState.init(allocator, db, ":memory:", false);

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Build two dense 3-node cliques connected by a weak bridge, with hub citations into node 1
    var id: usize = 1;
    while (id <= 6) : (id += 1) {
        const body = try std.fmt.allocPrint(
            a,
            "{{\"action\":\"create\",\"labels\":[\"Paper\"],\"properties\":{{\"title\":\"P{d}\"}}}}",
            .{id},
        );
        const r = try handleHttpRequest(a, &state, "POST", "/api/node", body);
        try std.testing.expectEqual(@as(u16, 200), r.status_code);
    }

    const edges = [_][2]u64{
        // Clique A (1, 2, 3) symmetric K3
        .{ 1, 2 }, .{ 2, 1 }, .{ 2, 3 }, .{ 3, 2 }, .{ 1, 3 }, .{ 3, 1 },
        // Clique B (4, 5, 6) symmetric K3
        .{ 4, 5 }, .{ 5, 4 }, .{ 5, 6 }, .{ 6, 5 }, .{ 4, 6 }, .{ 6, 4 },
        // Single directed bridge from Clique B into authority hub node 1
        .{ 4, 1 },
    };
    for (edges) |pair| {
        const body = try std.fmt.allocPrint(
            a,
            "{{\"action\":\"create\",\"source_id\":{d},\"target_id\":{d},\"type\":\"CITES\"}}",
            .{ pair[0], pair[1] },
        );
        const r = try handleHttpRequest(a, &state, "POST", "/api/edge", body);
        try std.testing.expectEqual(@as(u16, 200), r.status_code);
    }

    // 1. Leiden communities
    const leiden_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/analytics",
        "{\"algorithm\":\"leiden\",\"resolution\":1.0}",
    );
    try std.testing.expectEqual(@as(u16, 200), leiden_resp.status_code);
    const leiden_json = try std.json.parseFromSlice(std.json.Value, a, leiden_resp.body, .{});
    const leiden_obj = leiden_json.value.object;
    try std.testing.expectEqualStrings("leiden", leiden_obj.get("algorithm").?.string);
    try std.testing.expect(leiden_obj.get("community_count").?.integer >= 2);
    try std.testing.expect(jsonToF64(leiden_obj.get("modularity").?).? > 0.0);
    try std.testing.expectEqual(@as(usize, 6), leiden_obj.get("assignments").?.array.items.len);
    const first_assign = leiden_obj.get("assignments").?.array.items[0].object;
    try std.testing.expect(first_assign.get("node_id") != null);
    try std.testing.expect(first_assign.get("community_id") != null);
    try std.testing.expect(first_assign.get("community_size").?.integer >= 2);

    // 2. Louvain communities
    const louvain_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/analytics",
        "{\"algorithm\":\"louvain\",\"resolution\":1.0}",
    );
    try std.testing.expectEqual(@as(u16, 200), louvain_resp.status_code);
    const louvain_json = try std.json.parseFromSlice(std.json.Value, a, louvain_resp.body, .{});
    try std.testing.expect(louvain_json.value.object.get("community_count").?.integer >= 2);

    // 3. PageRank scores & ranking
    const pr_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/analytics",
        "{\"algorithm\":\"pagerank\",\"damping\":0.85}",
    );
    try std.testing.expectEqual(@as(u16, 200), pr_resp.status_code);
    const pr_json = try std.json.parseFromSlice(std.json.Value, a, pr_resp.body, .{});
    const pr_scores = pr_json.value.object.get("scores").?.array.items;
    try std.testing.expectEqual(@as(usize, 6), pr_scores.len);
    try std.testing.expectEqual(@as(i64, 1), pr_scores[0].object.get("rank").?.integer);
    try std.testing.expectEqual(@as(i64, 1), pr_scores[0].object.get("node_id").?.integer);
    try std.testing.expect(jsonToF64(pr_scores[0].object.get("score").?).? > jsonToF64(pr_scores[5].object.get("score").?).?);

    // 4. Weakly connected components (WCC) & Degree centrality
    const wcc_resp = try handleHttpRequest(a, &state, "POST", "/api/analytics", "{\"algorithm\":\"wcc\"}");
    try std.testing.expectEqual(@as(u16, 200), wcc_resp.status_code);
    const wcc_json = try std.json.parseFromSlice(std.json.Value, a, wcc_resp.body, .{});
    try std.testing.expectEqual(@as(i64, 1), wcc_json.value.object.get("component_count").?.integer);

    const deg_resp = try handleHttpRequest(a, &state, "POST", "/api/analytics", "{\"algorithm\":\"degree\"}");
    try std.testing.expectEqual(@as(u16, 200), deg_resp.status_code);
    const deg_json = try std.json.parseFromSlice(std.json.Value, a, deg_resp.body, .{});
    try std.testing.expectEqual(@as(usize, 6), deg_json.value.object.get("scores").?.array.items.len);

    // 5. Unknown algorithm returns 400
    const bad_resp = try handleHttpRequest(a, &state, "POST", "/api/analytics", "{\"algorithm\":\"unknown\"}");
    try std.testing.expectEqual(@as(u16, 400), bad_resp.status_code);
}

test "studio 2.0: temporal timeline scan and AS OF graph annotations" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    var state = StudioState.init(allocator, db, ":memory:", false);

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Empty graph reports has_temporal_data: false
    const empty_tl = try handleHttpRequest(a, &state, "GET", "/api/timeline", "");
    try std.testing.expectEqual(@as(u16, 200), empty_tl.status_code);
    try std.testing.expect(std.mem.indexOf(u8, empty_tl.body, "\"has_temporal_data\":false") != null);

    // Populate bitemporal employment history:
    // Alice (valid_from: 1000) -> WORKS_AT -> Acme (1000..2000, superseded)
    // Alice (valid_from: 1000) -> WORKS_AT -> BetaCorp (2000..open, active)
    _ = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/node",
        "{\"action\":\"create\",\"labels\":[\"Person\"],\"properties\":{\"name\":\"Alice\",\"valid_from\":1000}}",
    );
    _ = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/node",
        "{\"action\":\"create\",\"labels\":[\"Company\"],\"properties\":{\"name\":\"Acme\",\"valid_from\":1000}}",
    );
    _ = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/node",
        "{\"action\":\"create\",\"labels\":[\"Company\"],\"properties\":{\"name\":\"BetaCorp\",\"valid_from\":2000}}",
    );
    _ = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/edge",
        "{\"action\":\"create\",\"source_id\":1,\"target_id\":2,\"type\":\"WORKS_AT\",\"properties\":{\"valid_from\":1000,\"valid_to\":2000}}",
    );
    _ = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/edge",
        "{\"action\":\"create\",\"source_id\":1,\"target_id\":3,\"type\":\"WORKS_AT\",\"properties\":{\"valid_from\":2000}}",
    );

    const tl_resp = try handleHttpRequest(a, &state, "GET", "/api/timeline", "");
    try std.testing.expectEqual(@as(u16, 200), tl_resp.status_code);
    const tl_json = try std.json.parseFromSlice(std.json.Value, a, tl_resp.body, .{});
    const tl_obj = tl_json.value.object;
    try std.testing.expectEqual(true, tl_obj.get("has_temporal_data").?.bool);
    try std.testing.expectEqual(@as(i64, 1000), tl_obj.get("min_ms").?.integer);
    try std.testing.expectEqual(@as(i64, 2000), tl_obj.get("max_ms").?.integer);
    try std.testing.expectEqual(@as(i64, 1), tl_obj.get("active_edges").?.integer);
    try std.testing.expectEqual(@as(i64, 1), tl_obj.get("historical_edges").?.integer);
    try std.testing.expect(tl_obj.get("distinct_points").?.array.items.len >= 2);
    try std.testing.expect(tl_obj.get("buckets").?.array.items.len >= 1);

    // Subgraph at t = 1500: edge 1->2 is active, edge 1->3 is future
    const g1500_resp = try handleHttpRequest(a, &state, "GET", "/api/graph?as_of_ms=1500", "");
    try std.testing.expectEqual(@as(u16, 200), g1500_resp.status_code);
    const g1500 = (try std.json.parseFromSlice(std.json.Value, a, g1500_resp.body, .{})).value.object;
    try std.testing.expectEqual(@as(i64, 1500), g1500.get("as_of_ms").?.integer);
    var saw_active_12 = false;
    var saw_future_13 = false;
    for (g1500.get("edges").?.array.items) |ev| {
        const eo = ev.object;
        if (eo.get("target").?.integer == 2) {
            try std.testing.expectEqual(true, eo.get("temporal_active").?.bool);
            try std.testing.expectEqual(false, eo.get("temporal_superseded").?.bool);
            saw_active_12 = true;
        } else if (eo.get("target").?.integer == 3) {
            try std.testing.expectEqual(false, eo.get("temporal_active").?.bool);
            try std.testing.expectEqualStrings("future", eo.get("temporal_state").?.string);
            saw_future_13 = true;
        }
    }
    try std.testing.expect(saw_active_12 and saw_future_13);

    // Subgraph at t = 2500: edge 1->2 is superseded (ghosted), edge 1->3 is active
    const g2500_resp = try handleHttpRequest(a, &state, "GET", "/api/subgraph?as_of_ms=2500", "");
    try std.testing.expectEqual(@as(u16, 200), g2500_resp.status_code);
    const g2500 = (try std.json.parseFromSlice(std.json.Value, a, g2500_resp.body, .{})).value.object;
    var saw_superseded_12 = false;
    var saw_active_13 = false;
    for (g2500.get("edges").?.array.items) |ev| {
        const eo = ev.object;
        if (eo.get("target").?.integer == 2) {
            try std.testing.expectEqual(false, eo.get("temporal_active").?.bool);
            try std.testing.expectEqual(true, eo.get("temporal_superseded").?.bool);
            try std.testing.expectEqualStrings("superseded", eo.get("temporal_state").?.string);
            saw_superseded_12 = true;
        } else if (eo.get("target").?.integer == 3) {
            try std.testing.expectEqual(true, eo.get("temporal_active").?.bool);
            try std.testing.expectEqual(false, eo.get("temporal_superseded").?.bool);
            saw_active_13 = true;
        }
    }
    try std.testing.expect(saw_superseded_12 and saw_active_13);

    // Subgraph with active_only=true filters out superseded edges
    const active_only_resp = try handleHttpRequest(a, &state, "GET", "/api/graph?as_of_ms=2500&active_only=true", "");
    try std.testing.expectEqual(@as(u16, 200), active_only_resp.status_code);
    const ao_edges = (try std.json.parseFromSlice(std.json.Value, a, active_only_resp.body, .{})).value.object.get("edges").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), ao_edges.len);
    try std.testing.expectEqual(@as(i64, 3), ao_edges[0].object.get("target").?.integer);
}

test "studio 2.0: visual PROFILE waterfall endpoint returns structured operator timings" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    var state = StudioState.init(allocator, db, ":memory:", false);

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    _ = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/node",
        "{\"action\":\"create\",\"labels\":[\"Doc\"],\"properties\":{\"title\":\"Alpha\",\"body\":\"Quantized HNSW vector search\"}}",
    );
    _ = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/node",
        "{\"action\":\"create\",\"labels\":[\"Doc\"],\"properties\":{\"title\":\"Beta\",\"body\":\"Leiden community modularity\"}}",
    );
    _ = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/index",
        "{\"action\":\"create\",\"kind\":\"fts\",\"label\":\"Doc\",\"property\":\"body\"}",
    );

    const prof_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/profile",
        "{\"query\":\"MATCH (d:Doc) WHERE d.title = $title RETURN d.title\",\"params\":{\"title\":\"Alpha\"}}",
    );
    try std.testing.expectEqual(@as(u16, 200), prof_resp.status_code);
    const prof_json = try std.json.parseFromSlice(std.json.Value, a, prof_resp.body, .{});
    const prof_obj = prof_json.value.object;
    try std.testing.expect(prof_obj.get("total_elapsed_us").?.integer >= 0);
    const ops = prof_obj.get("operators").?.array.items;
    try std.testing.expect(ops.len >= 2);
    for (ops) |op_val| {
        const op = op_val.object;
        try std.testing.expect(op.get("operator").?.string.len > 0);
        try std.testing.expect(op.get("rows").?.integer >= 0);
        try std.testing.expect(op.get("elapsed_us").?.integer >= 0);
        try std.testing.expect(jsonToF64(op.get("pct_of_total").?).? >= 0.0);
    }

    // Read-only guard rejects mutating PROFILE execution
    var ro_state = StudioState.init(allocator, db, ":memory:", true);
    const ro_prof = try handleHttpRequest(
        a,
        &ro_state,
        "POST",
        "/api/profile",
        "{\"query\":\"CREATE (x:Blocked) RETURN x\"}",
    );
    try std.testing.expectEqual(@as(u16, 403), ro_prof.status_code);
}

test "studio 2.0: encrypted LENC vault returns 423 when locked, 401 on bad key, and unlocks live via POST /api/unlock" {
    const allocator = std.testing.allocator;
    var mem_vfs = lattice.storage.memory_vfs.MemoryVfs.init(allocator);
    defer mem_vfs.deinit();

    // 1. Provision an XChaCha20-Poly1305 encrypted LENC vault file inside MemoryVfs
    {
        const setup_db = try Database.openWithVfs(
            allocator,
            "vault.ltdb",
            .{ .create = true, .encryption_key = "correct-horse-battery-staple" },
            mem_vfs.vfs(),
        );
        defer setup_db.close();

        var qr = try setup_db.query("CREATE (v:VaultSecret {code: 'omega-42'}) RETURN v");
        qr.deinit();
    }

    // 2. Boot StudioState in locked vault mode backed by MemoryVfs
    var state = StudioState.initLockedWithVfs(allocator, "vault.ltdb", false, mem_vfs.vfs());
    defer state.deinit();
    try std.testing.expect(state.is_encrypted);
    try std.testing.expect(state.locked);

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // UI shell and /api/status + /api/meta remain accessible while locked
    const ui_resp = try handleHttpRequest(a, &state, "GET", "/", "");
    try std.testing.expectEqual(@as(u16, 200), ui_resp.status_code);

    const status_resp = try handleHttpRequest(a, &state, "GET", "/api/meta", "");
    try std.testing.expectEqual(@as(u16, 200), status_resp.status_code);
    const status_obj = (try std.json.parseFromSlice(std.json.Value, a, status_resp.body, .{})).value.object;
    try std.testing.expectEqual(true, status_obj.get("encrypted").?.bool);
    try std.testing.expectEqual(true, status_obj.get("locked").?.bool);
    try std.testing.expectEqualStrings("XChaCha20-Poly1305", status_obj.get("cipher").?.string);

    // Data endpoints cleanly return 423 Locked instead of crashing
    const locked_targets = [_]struct { method: []const u8, path: []const u8, body: []const u8 }{
        .{ .method = "GET", .path = "/api/info", .body = "" },
        .{ .method = "GET", .path = "/api/subgraph", .body = "" },
        .{ .method = "GET", .path = "/api/timeline", .body = "" },
        .{ .method = "POST", .path = "/api/query", .body = "{\"cypher\":\"MATCH (n) RETURN n\"}" },
        .{ .method = "POST", .path = "/api/analytics", .body = "{\"algorithm\":\"pagerank\"}" },
        .{ .method = "POST", .path = "/api/profile", .body = "{\"query\":\"MATCH (n) RETURN n\"}" },
    };
    for (locked_targets) |req| {
        const resp = try handleHttpRequest(a, &state, req.method, req.path, req.body);
        try std.testing.expectEqual(@as(u16, 423), resp.status_code);
        try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"locked\":true") != null);
    }

    // 3. Wrong passphrase fails AEAD authentication with 401 Unauthorized and stays locked
    const bad_unlock = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/unlock",
        "{\"encryption_key\":\"wrong-passphrase\"}",
    );
    try std.testing.expectEqual(@as(u16, 401), bad_unlock.status_code);
    try std.testing.expect(state.locked);
    try std.testing.expect(state.db == null);

    // 4. Correct passphrase unlocks vault live and exposes decrypted graph data
    const ok_unlock = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/unlock",
        "{\"encryption_key\":\"correct-horse-battery-staple\"}",
    );
    try std.testing.expectEqual(@as(u16, 200), ok_unlock.status_code);
    try std.testing.expect(!state.locked);
    try std.testing.expect(state.db != null);

    const info_resp = try handleHttpRequest(a, &state, "GET", "/api/overview", "");
    try std.testing.expectEqual(@as(u16, 200), info_resp.status_code);
    const info_obj = (try std.json.parseFromSlice(std.json.Value, a, info_resp.body, .{})).value.object;
    try std.testing.expectEqual(true, info_obj.get("encrypted").?.bool);
    try std.testing.expectEqual(false, info_obj.get("locked").?.bool);
    try std.testing.expectEqual(@as(i64, 1), info_obj.get("node_count").?.integer);

    const q_resp = try handleHttpRequest(
        a,
        &state,
        "POST",
        "/api/query",
        "{\"cypher\":\"MATCH (v:VaultSecret) RETURN v.code\"}",
    );
    try std.testing.expectEqual(@as(u16, 200), q_resp.status_code);
    try std.testing.expect(std.mem.indexOf(u8, q_resp.body, "omega-42") != null);
}
