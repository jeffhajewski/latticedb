//! Interactive REPL for LatticeDB.
//!
//! Provides a read-eval-print loop for executing Cypher queries
//! and database management commands.

const std = @import("std");
const lattice = @import("lattice");
const output = @import("output.zig");
const args_mod = @import("args.zig");
const history_mod = @import("history.zig");
const key_mod = @import("key.zig");
const term = @import("term.zig");

const Database = lattice.storage.database.Database;
const QueryResult = lattice.storage.database.QueryResult;
const ResultValue = lattice.storage.database.ResultValue;
const OutputFormat = args_mod.OutputFormat;
const History = history_mod.History;

/// Managed array list for allocator tracking
fn ManagedArrayList(comptime T: type) type {
    return std.array_list.Managed(T);
}

const LineReadAction = enum {
    line,
    canceled,
    eof,
};

/// One byte from standard input, whatever the platform calls that.
fn readByteStdin() !?u8 {
    var source = term.Source{};
    return source.readByte();
}

/// Where the character before `cursor` starts.
///
/// Continuation bytes have their top two bits set to 10, so walking back over
/// them lands on the byte that begins the character. Stepping back one byte
/// instead would leave the cursor inside a character and corrupt it on the next
/// edit.
fn prevCharBoundary(line: []const u8, cursor: usize) usize {
    if (cursor == 0) return 0;
    var i = cursor - 1;
    while (i > 0 and line[i] & 0xc0 == 0x80) i -= 1;
    return i;
}

/// Where the character at `cursor` ends.
fn nextCharBoundary(line: []const u8, cursor: usize) usize {
    if (cursor >= line.len) return line.len;
    const len = std.unicode.utf8ByteSequenceLength(line[cursor]) catch 1;
    return @min(cursor + len, line.len);
}

/// How many terminal columns `slice` occupies.
///
/// Counted as characters rather than bytes, because that is what the terminal
/// moves the cursor by. Characters that draw two columns wide — CJK, some
/// emoji — still count as one here, so the cursor can sit a column out on those;
/// correcting it needs a width table, which is a larger piece of work than this.
fn columnCount(slice: []const u8) usize {
    var n: usize = 0;
    for (slice) |b| {
        if (b & 0xc0 != 0x80) n += 1;
    }
    return n;
}

fn readLineFromStdin(line_buf: *ManagedArrayList(u8), max_len: usize) !void {
    while (line_buf.items.len < max_len) {
        const byte = (try readByteStdin()) orelse {
            if (line_buf.items.len == 0) return error.EndOfStream;
            return;
        };
        if (byte == '\n') return;
        try line_buf.append(byte);
    }
    return error.StreamTooLong;
}

/// Drop `line[from..to]`, which is one character's worth of bytes.
fn removeRange(line_buf: *ManagedArrayList(u8), from: usize, to: usize) void {
    var i = from;
    while (i < to) : (i += 1) _ = line_buf.orderedRemove(from);
}

fn setLineBuffer(line_buf: *ManagedArrayList(u8), value: []const u8) !void {
    line_buf.items.len = 0;
    try line_buf.appendSlice(value);
}

fn refreshInputLine(stdout: anytype, prompt: []const u8, line: []const u8, cursor: usize) !void {
    try stdout.writeAll("\r");
    try stdout.writeAll(prompt);
    try stdout.writeAll(line);
    try stdout.writeAll("\x1b[K");

    if (cursor <= line.len) {
        // In columns, not bytes: a multi-byte character is one column.
        const move_left = columnCount(line[cursor..]);
        if (move_left > 0) {
            try stdout.print("\x1b[{d}D", .{move_left});
        }
    }
}

fn moveCursorLeft(stdout: anytype, count: usize) !void {
    if (count == 0) return;
    try stdout.print("\x1b[{d}D", .{count});
}

fn moveCursorRight(stdout: anytype, count: usize) !void {
    if (count == 0) return;
    try stdout.print("\x1b[{d}C", .{count});
}

/// REPL state and configuration
pub const Repl = struct {
    allocator: std.mem.Allocator,
    db: *Database,
    format: OutputFormat,
    show_timing: bool,
    running: bool,
    history: History,
    multiline_enabled: bool,

    const Self = @This();

    pub fn init(allocator: std.mem.Allocator, db: *Database, initial_format: OutputFormat) Self {
        // Try to load history from default path
        const history = if (History.getDefaultPath(allocator)) |path| blk: {
            defer allocator.free(path);
            break :blk History.initWithFile(allocator, path);
        } else History.init(allocator);

        return Self{
            .allocator = allocator,
            .db = db,
            .format = initial_format,
            .show_timing = false,
            .running = true,
            .history = history,
            .multiline_enabled = true,
        };
    }

    pub fn deinit(self: *Self) void {
        self.history.save() catch {};
        self.history.deinit();
    }

    /// Run the REPL loop
    pub fn run(self: *Self, stdout: anytype, stderr: anytype) !void {
        defer self.deinit();

        // Print welcome message
        try stdout.print("LatticeDB v{s}\n", .{lattice.VERSION});
        try stdout.print("Connected to: {s}\n", .{self.db.getPath()});
        try stdout.writeAll("Type .help for help, .exit to quit\n\n");

        var line_buf = ManagedArrayList(u8).init(self.allocator);
        defer line_buf.deinit();

        var query_buf = ManagedArrayList(u8).init(self.allocator);
        defer query_buf.deinit();

        var in_multiline = false;

        while (self.running) {
            // Both writers are buffered by the caller and a buffer only drains
            // when it fills or the process exits, so whatever the last command
            // printed has to be pushed out before waiting for the next one.
            // Standard output goes first so an error lands after the results it
            // interrupted, and the prompt after both.
            try stdout.flush();
            try stderr.flush();

            const action = try self.readLine(in_multiline, &line_buf, stdout);
            switch (action) {
                .eof => {
                    try stdout.writeAll("\nGoodbye!\n");
                    break;
                },
                .canceled => {
                    // Ctrl-G cancels the current in-progress input/query.
                    query_buf.items.len = 0;
                    in_multiline = false;
                    continue;
                },
                .line => {},
            }

            const line = std.mem.trim(u8, line_buf.items, " \t\r\n");

            // Empty line in multiline mode continues, otherwise skip
            if (line.len == 0) {
                if (in_multiline) {
                    // Empty line in multiline - execute what we have
                    if (query_buf.items.len > 0) {
                        const query = std.mem.trim(u8, query_buf.items, " \t\r\n");
                        if (query.len > 0) {
                            self.history.add(query) catch {};
                            self.executeQuery(query, stdout, stderr);
                        }
                        query_buf.items.len = 0;
                    }
                    in_multiline = false;
                }
                continue;
            }

            // Handle dot commands (only at start of input, not in multiline)
            if (!in_multiline and line[0] == '.') {
                self.handleDotCommand(line, stdout, stderr) catch |err| {
                    output.printError(stderr, "Command failed: {s}", .{@errorName(err)});
                };
                continue;
            }

            // Accumulate query
            if (in_multiline and query_buf.items.len > 0) {
                try query_buf.append(' ');
            }
            try query_buf.appendSlice(line);

            // Check if query is complete
            if (self.multiline_enabled and !isQueryComplete(query_buf.items)) {
                in_multiline = true;
                continue;
            }

            // Execute complete query
            const query = std.mem.trim(u8, query_buf.items, " \t\r\n");
            if (query.len > 0) {
                self.history.add(query) catch {};
                self.executeQuery(query, stdout, stderr);
            }

            query_buf.items.len = 0;
            in_multiline = false;
        }
    }

    fn promptFor(in_multiline: bool) []const u8 {
        return if (in_multiline) "     ...> " else "lattice> ";
    }

    fn readLine(self: *Self, in_multiline: bool, line_buf: *ManagedArrayList(u8), stdout: anytype) !LineReadAction {
        const prompt = promptFor(in_multiline);
        line_buf.items.len = 0;

        if (!term.stdinIsTty()) {
            try stdout.writeAll(prompt);
            try stdout.flush();
            readLineFromStdin(line_buf, 65536) catch |err| {
                if (err == error.EndOfStream) return .eof;
                return err;
            };
            return .line;
        }

        return self.readLineInteractive(prompt, line_buf, stdout);
    }

    fn readLineInteractive(self: *Self, prompt: []const u8, line_buf: *ManagedArrayList(u8), stdout: anytype) !LineReadAction {
        var raw_mode = try term.RawMode.enableIfTty();
        defer raw_mode.restore();

        try stdout.writeAll(prompt);

        self.history.resetPosition();
        var cursor: usize = 0;
        var history_scratch: ?[]u8 = null;
        var browsing_history = false;
        defer if (history_scratch) |scratch| self.allocator.free(scratch);

        // Bytes come from the platform; keys come from the decoder. Everything
        // below deals in keys, so a Windows byte source drops in underneath
        // without touching any of it.
        var source = term.Source{};
        var keys = key_mod.Reader(term.Source).init(&source);

        while (true) {
            // The prompt, the echo of the last key, or the redraw it caused.
            try stdout.flush();
            switch (try keys.readKey()) {
                .eof => return .eof,
                .enter => {
                    try stdout.writeAll("\r\n");
                    return .line;
                },
                .ctrl => |c| switch (c) {
                    'g' => { // Ctrl-G: cancel current line
                        line_buf.items.len = 0;
                        try refreshInputLine(stdout, prompt, line_buf.items, 0);
                        try stdout.writeAll("\r\n");
                        return .canceled;
                    },
                    'd' => { // Ctrl-D: EOF on empty input, else delete under cursor
                        if (line_buf.items.len == 0) return .eof;
                        if (cursor < line_buf.items.len) {
                            removeRange(line_buf, cursor, nextCharBoundary(line_buf.items, cursor));
                            try refreshInputLine(stdout, prompt, line_buf.items, cursor);
                        }
                    },
                    'a' => { // Ctrl-A: start of line
                        if (cursor > 0) {
                            try moveCursorLeft(stdout, columnCount(line_buf.items[0..cursor]));
                            cursor = 0;
                        }
                    },
                    'e' => { // Ctrl-E: end of line
                        if (cursor < line_buf.items.len) {
                            try moveCursorRight(stdout, columnCount(line_buf.items[cursor..]));
                            cursor = line_buf.items.len;
                        }
                    },
                    else => {},
                },
                .backspace => {
                    if (cursor > 0) {
                        const start_of_char = prevCharBoundary(line_buf.items, cursor);
                        removeRange(line_buf, start_of_char, cursor);
                        cursor = start_of_char;
                        try refreshInputLine(stdout, prompt, line_buf.items, cursor);
                    }
                },
                .delete => {
                    if (cursor < line_buf.items.len) {
                        removeRange(line_buf, cursor, nextCharBoundary(line_buf.items, cursor));
                        try refreshInputLine(stdout, prompt, line_buf.items, cursor);
                    }
                },
                .left => {
                    if (cursor > 0) {
                        cursor = prevCharBoundary(line_buf.items, cursor);
                        try moveCursorLeft(stdout, 1);
                    }
                },
                .right => {
                    if (cursor < line_buf.items.len) {
                        cursor = nextCharBoundary(line_buf.items, cursor);
                        try moveCursorRight(stdout, 1);
                    }
                },
                .home => {
                    if (cursor > 0) {
                        try moveCursorLeft(stdout, columnCount(line_buf.items[0..cursor]));
                        cursor = 0;
                    }
                },
                .end => {
                    if (cursor < line_buf.items.len) {
                        try moveCursorRight(stdout, columnCount(line_buf.items[cursor..]));
                        cursor = line_buf.items.len;
                    }
                },
                .up => { // previous history entry
                    if (!browsing_history) {
                        if (history_scratch) |old| self.allocator.free(old);
                        history_scratch = try self.allocator.dupe(u8, line_buf.items);
                        browsing_history = true;
                    }
                    if (self.history.previous()) |entry| {
                        try setLineBuffer(line_buf, entry);
                        cursor = line_buf.items.len;
                        try refreshInputLine(stdout, prompt, line_buf.items, cursor);
                    }
                },
                .down => { // next history entry
                    if (browsing_history) {
                        if (self.history.next()) |entry| {
                            try setLineBuffer(line_buf, entry);
                        } else if (history_scratch) |scratch| {
                            try setLineBuffer(line_buf, scratch);
                            self.allocator.free(scratch);
                            history_scratch = null;
                            browsing_history = false;
                        } else {
                            line_buf.items.len = 0;
                            browsing_history = false;
                        }
                        cursor = line_buf.items.len;
                        try refreshInputLine(stdout, prompt, line_buf.items, cursor);
                    }
                },
                .char => |cp| {
                    var utf8: [4]u8 = undefined;
                    const n = std.unicode.utf8Encode(cp, &utf8) catch continue;
                    if (cursor == line_buf.items.len) {
                        try line_buf.appendSlice(utf8[0..n]);
                        cursor += n;
                        try stdout.writeAll(utf8[0..n]);
                    } else {
                        for (utf8[0..n], 0..) |b, i| {
                            try line_buf.insert(cursor + i, b);
                        }
                        cursor += n;
                        try refreshInputLine(stdout, prompt, line_buf.items, cursor);
                    }
                },
                // Nothing is bound to these yet. They are named rather than left
                // to a catch-all so that adding a binding is a compile error
                // away, not a silent omission.
                .tab, .escape, .page_up, .page_down, .unknown => {},
            }
        }
    }

    /// Check if a query is complete (ends with semicolon and balanced brackets)
    fn isQueryComplete(query: []const u8) bool {
        const trimmed = std.mem.trim(u8, query, " \t\r\n");
        if (trimmed.len == 0) return true;

        // Check for balanced brackets and closed string literals
        var paren_count: i32 = 0;
        var bracket_count: i32 = 0;
        var brace_count: i32 = 0;
        var string_delim: ?u8 = null;
        var escape_next = false;

        for (trimmed) |c| {
            if (escape_next) {
                escape_next = false;
                continue;
            }

            if (string_delim) |delim| {
                if (c == '\\') {
                    escape_next = true;
                } else if (c == delim) {
                    string_delim = null;
                }
                continue;
            }

            if (c == '"' or c == '\'') {
                string_delim = c;
                continue;
            }

            switch (c) {
                '(' => paren_count += 1,
                ')' => paren_count -= 1,
                '[' => bracket_count += 1,
                ']' => bracket_count -= 1,
                '{' => brace_count += 1,
                '}' => brace_count -= 1,
                else => {},
            }
        }

        // Unclosed string or unbalanced brackets means incomplete
        if (string_delim != null or paren_count != 0 or bracket_count != 0 or brace_count != 0) {
            return false;
        }

        // Query ending with semicolon is complete
        if (trimmed[trimmed.len - 1] == ';') {
            return true;
        }

        // Queries without semicolon are also accepted (single line), unless
        // they end on a standalone keyword that expects a continuation.
        const incomplete_endings = [_][]const u8{
            "WHERE",
            "AND",
            "OR",
            "SET",
            "WITH",
            "ORDER BY",
            "RETURN",
            "MATCH",
            "CREATE",
            "MERGE",
            "DELETE",
            "REMOVE",
        };

        for (incomplete_endings) |ending| {
            if (trimmed.len >= ending.len and
                std.ascii.eqlIgnoreCase(trimmed[trimmed.len - ending.len ..], ending))
            {
                const prefix_len = trimmed.len - ending.len;
                if (prefix_len == 0) return false;
                const prev = trimmed[prefix_len - 1];
                if (!std.ascii.isAlphanumeric(prev) and prev != '_' and prev != '.') {
                    return false;
                }
            }
        }

        return true;
    }

    /// Handle dot commands
    fn handleDotCommand(self: *Self, cmd: []const u8, stdout: anytype, stderr: anytype) !void {
        // Parse command and arguments
        var parts = std.mem.splitScalar(u8, cmd, ' ');
        const command = parts.next() orelse return;

        if (std.mem.eql(u8, command, ".help") or std.mem.eql(u8, command, ".h")) {
            try self.printReplHelp(stdout);
        } else if (std.mem.eql(u8, command, ".exit") or std.mem.eql(u8, command, ".quit") or std.mem.eql(u8, command, ".q")) {
            try stdout.writeAll("Goodbye!\n");
            self.running = false;
        } else if (std.mem.eql(u8, command, ".format")) {
            const format_arg = parts.next();
            if (format_arg) |fmt| {
                if (OutputFormat.fromString(fmt)) |new_format| {
                    self.format = new_format;
                    try stdout.print("Output format: {s}\n", .{fmt});
                } else {
                    output.printError(stderr, "Invalid format. Use: table, json, csv", .{});
                }
            } else {
                try stdout.print("Current format: {s}\n", .{@tagName(self.format)});
            }
        } else if (std.mem.eql(u8, command, ".timing")) {
            const arg = parts.next();
            if (arg) |a| {
                if (std.mem.eql(u8, a, "on")) {
                    self.show_timing = true;
                    try stdout.writeAll("Timing enabled\n");
                } else if (std.mem.eql(u8, a, "off")) {
                    self.show_timing = false;
                    try stdout.writeAll("Timing disabled\n");
                } else {
                    output.printError(stderr, "Usage: .timing on|off", .{});
                }
            } else {
                try stdout.print("Timing: {s}\n", .{if (self.show_timing) "on" else "off"});
            }
        } else if (std.mem.eql(u8, command, ".tables") or std.mem.eql(u8, command, ".labels")) {
            try self.showLabels(stdout, stderr);
        } else if (std.mem.eql(u8, command, ".types")) {
            try self.showEdgeTypes(stdout, stderr);
        } else if (std.mem.eql(u8, command, ".schema")) {
            try self.showSchema(stdout, stderr);
        } else if (std.mem.eql(u8, command, ".count")) {
            try self.showCounts(stdout);
        } else if (std.mem.eql(u8, command, ".clear")) {
            // Clear screen (ANSI escape)
            try stdout.writeAll("\x1b[2J\x1b[H");
        } else if (std.mem.eql(u8, command, ".history")) {
            try self.showHistory(stdout, parts.next());
        } else if (std.mem.eql(u8, command, ".multiline")) {
            const arg = parts.next();
            if (arg) |a| {
                if (std.mem.eql(u8, a, "on")) {
                    self.multiline_enabled = true;
                    try stdout.writeAll("Multi-line input enabled\n");
                } else if (std.mem.eql(u8, a, "off")) {
                    self.multiline_enabled = false;
                    try stdout.writeAll("Multi-line input disabled\n");
                } else {
                    output.printError(stderr, "Usage: .multiline on|off", .{});
                }
            } else {
                try stdout.print("Multi-line: {s}\n", .{if (self.multiline_enabled) "on" else "off"});
            }
        } else {
            output.printError(stderr, "Unknown command: {s}. Type .help for help.", .{command});
        }
    }

    fn showHistory(self: *Self, stdout: anytype, count_arg: ?[]const u8) !void {
        const max_show: usize = if (count_arg) |arg|
            std.fmt.parseInt(usize, arg, 10) catch 20
        else
            20;

        const total = self.history.count();
        if (total == 0) {
            try stdout.writeAll("No history\n");
            return;
        }

        const start = if (total > max_show) total - max_show else 0;
        for (self.history.entries.items[start..], start..) |entry, i| {
            try stdout.print("{d:>4}  {s}\n", .{ i + 1, entry });
        }
        try stdout.print("({d} entries total)\n", .{total});
    }

    /// Execute a Cypher query and display results
    fn executeQuery(self: *Self, query_str: []const u8, stdout: anytype, stderr: anytype) void {
        const start_time = @import("compat").nanoTimestamp();

        var detailed = self.db.queryDetailed(query_str) catch |err| {
            const err_msg = switch (err) {
                error.OutOfMemory => "Out of memory",
                error.ParseError => "Parse error: invalid Cypher syntax",
                error.SemanticError => "Semantic error: invalid query structure",
                error.PlanError => "Plan error: could not create execution plan",
                error.ExecutionError => "Execution error: query failed",
            };
            output.printError(stderr, "{s}", .{err_msg});
            return;
        };
        if (detailed == .failure) {
            output.printQueryFailure(stderr, query_str, detailed.failure);
            detailed.failure.deinit();
            return;
        }
        defer detailed.success.deinit();

        const end_time = @import("compat").nanoTimestamp();
        const elapsed_ns = @as(u64, @intCast(end_time - start_time));
        const elapsed_ms = @as(f64, @floatFromInt(elapsed_ns)) / 1_000_000.0;

        // Display results based on format
        self.displayResult(&detailed.success, stdout, elapsed_ms) catch |err| {
            output.printError(stderr, "Failed to display results: {s}", .{@errorName(err)});
        };
    }

    /// Display query result in the selected format
    pub fn displayResult(self: *Self, result: *QueryResult, stdout: anytype, elapsed_ms: f64) !void {
        switch (self.format) {
            .table => try self.displayResultTable(result, stdout, elapsed_ms),
            .json => try self.displayResultJson(result, stdout),
            .csv => try self.displayResultCsv(result, stdout),
        }
    }

    /// Display result as a table
    fn displayResultTable(self: *Self, result: *QueryResult, stdout: anytype, elapsed_ms: f64) !void {
        if (result.columns.len == 0) {
            if (self.show_timing) {
                try stdout.print("Query executed ({d:.2} ms)\n", .{elapsed_ms});
            } else {
                try stdout.writeAll("Query executed\n");
            }
            return;
        }

        // Calculate column widths
        var col_widths = try self.allocator.alloc(usize, result.columns.len);
        defer self.allocator.free(col_widths);

        for (result.columns, 0..) |col, i| {
            col_widths[i] = col.len;
        }

        // Check row values for width
        for (result.rows) |row| {
            for (row.values, 0..) |val, i| {
                if (i < col_widths.len) {
                    const val_len = self.valueDisplayLen(val);
                    if (val_len > col_widths[i]) {
                        col_widths[i] = val_len;
                    }
                }
            }
        }

        // Render table
        try self.renderTableBorder(stdout, col_widths, .top);

        // Header row
        try stdout.writeAll("│");
        for (result.columns, 0..) |col, i| {
            try stdout.writeByte(' ');
            try stdout.writeAll(col);
            const padding = col_widths[i] -| col.len;
            for (0..padding) |_| try stdout.writeByte(' ');
            try stdout.writeAll(" │");
        }
        try stdout.writeByte('\n');

        try self.renderTableBorder(stdout, col_widths, .middle);

        // Data rows
        for (result.rows) |row| {
            try stdout.writeAll("│");
            for (row.values, 0..) |val, i| {
                if (i < col_widths.len) {
                    try stdout.writeByte(' ');
                    const written = try self.writeValue(stdout, val);
                    const padding = col_widths[i] -| written;
                    for (0..padding) |_| try stdout.writeByte(' ');
                    try stdout.writeAll(" │");
                }
            }
            try stdout.writeByte('\n');
        }

        try self.renderTableBorder(stdout, col_widths, .bottom);

        // Row count and timing
        if (self.show_timing) {
            try stdout.print("{d} row{s} ({d:.2} ms)\n", .{
                result.rows.len,
                if (result.rows.len == 1) "" else "s",
                elapsed_ms,
            });
        } else {
            try stdout.print("{d} row{s}\n", .{
                result.rows.len,
                if (result.rows.len == 1) "" else "s",
            });
        }
    }

    const BorderType = enum { top, middle, bottom };

    fn renderTableBorder(self: *Self, stdout: anytype, col_widths: []const usize, border_type: BorderType) !void {
        _ = self;
        const chars = switch (border_type) {
            .top => .{ "┌", "┬", "┐", "─" },
            .middle => .{ "├", "┼", "┤", "─" },
            .bottom => .{ "└", "┴", "┘", "─" },
        };

        try stdout.writeAll(chars[0]);
        for (col_widths, 0..) |w, i| {
            for (0..w + 2) |_| try stdout.writeAll(chars[3]);
            if (i < col_widths.len - 1) {
                try stdout.writeAll(chars[1]);
            }
        }
        try stdout.writeAll(chars[2]);
        try stdout.writeByte('\n');
    }

    fn valueDisplayLen(self: *Self, val: ResultValue) usize {
        return switch (val) {
            .null_val => 4, // "null"
            .bool_val => |b| if (b) 4 else 5, // "true" or "false"
            .int_val => |i| blk: {
                if (i == 0) break :blk 1;
                var n: u64 = @abs(i);
                var len: usize = if (i < 0) 1 else 0;
                while (n > 0) : (n /= 10) len += 1;
                break :blk len;
            },
            // Measured the way it is written. A guess narrower than the
            // text made the padding that follows it underflow.
            .float_val => |f| blk: {
                var buf: [FLOAT_DISPLAY_MAX]u8 = undefined;
                break :blk formatTableFloat(&buf, f).len;
            },
            .string_val => |s| s.len + 2, // Include quotes
            .node_id => |id| 6 + countDigits(id), // "Node(N)"
            .edge_id => |id| 6 + countDigits(id), // "Edge(N)"
            .bytes_val => |b| 10 + countDigits(b.len), // "<bytes:N>"
            .vector_val => |v| 10 + countDigits(v.len), // "<vector:N>"
            .span_val => |sp| 9 + countDigits(sp.blob_id) + countDigits(sp.offset) + countDigits(sp.length), // "<span:B:O+L>"
            .list_val => |list| blk: {
                if (list.len == 0) break :blk 2; // "[]"
                var len: usize = 2; // brackets
                for (list, 0..) |item, i| {
                    if (i > 0) len += 2; // ", "
                    len += self.valueDisplayLen(item);
                }
                break :blk len;
            },
            .map_val => |map| blk: {
                if (map.len == 0) break :blk 2; // "{}"
                var len: usize = 2; // braces
                for (map, 0..) |entry, i| {
                    if (i > 0) len += 2; // ", "
                    len += entry.key.len + 2; // "key: "
                    len += self.valueDisplayLen(entry.value);
                }
                break :blk len;
            },
        };
    }

    fn writeValue(self: *Self, writer: anytype, val: ResultValue) !usize {
        switch (val) {
            .null_val => {
                try writer.writeAll("null");
                return 4;
            },
            .bool_val => |b| {
                if (b) {
                    try writer.writeAll("true");
                    return 4;
                } else {
                    try writer.writeAll("false");
                    return 5;
                }
            },
            .int_val => |i| {
                var buf: [32]u8 = undefined;
                const slice = std.fmt.bufPrint(&buf, "{d}", .{i}) catch return 0;
                try writer.writeAll(slice);
                return slice.len;
            },
            .float_val => |f| {
                var buf: [FLOAT_DISPLAY_MAX]u8 = undefined;
                const slice = formatTableFloat(&buf, f);
                try writer.writeAll(slice);
                return slice.len;
            },
            .string_val => |s| {
                try writer.writeByte('"');
                try writer.writeAll(s);
                try writer.writeByte('"');
                return s.len + 2;
            },
            .node_id => |id| {
                var buf: [32]u8 = undefined;
                const slice = std.fmt.bufPrint(&buf, "Node({d})", .{id}) catch return 0;
                try writer.writeAll(slice);
                return slice.len;
            },
            .edge_id => |id| {
                var buf: [32]u8 = undefined;
                const slice = std.fmt.bufPrint(&buf, "Edge({d})", .{id}) catch return 0;
                try writer.writeAll(slice);
                return slice.len;
            },
            .bytes_val => |b| {
                var buf: [32]u8 = undefined;
                const slice = std.fmt.bufPrint(&buf, "<bytes:{d}>", .{b.len}) catch return 0;
                try writer.writeAll(slice);
                return slice.len;
            },
            .vector_val => |v| {
                var buf: [32]u8 = undefined;
                const slice = std.fmt.bufPrint(&buf, "<vector:{d}>", .{v.len}) catch return 0;
                try writer.writeAll(slice);
                return slice.len;
            },
            .list_val => |list| {
                var total: usize = 0;
                try writer.writeByte('[');
                total += 1;
                for (list, 0..) |item, i| {
                    if (i > 0) {
                        try writer.writeAll(", ");
                        total += 2;
                    }
                    total += try self.writeValue(writer, item);
                }
                try writer.writeByte(']');
                total += 1;
                return total;
            },
            .map_val => |map| {
                var total: usize = 0;
                try writer.writeByte('{');
                total += 1;
                for (map, 0..) |entry, i| {
                    if (i > 0) {
                        try writer.writeAll(", ");
                        total += 2;
                    }
                    try writer.writeAll(entry.key);
                    try writer.writeAll(": ");
                    total += entry.key.len + 2;
                    total += try self.writeValue(writer, entry.value);
                }
                try writer.writeByte('}');
                total += 1;
                return total;
            },
            .span_val => |sp| {
                var buf: [64]u8 = undefined;
                const slice = std.fmt.bufPrint(&buf, "<span:{d}:{d}+{d}>", .{ sp.blob_id, sp.offset, sp.length }) catch return 0;
                try writer.writeAll(slice);
                return slice.len;
            },
        }
    }

    /// Display result as JSON
    fn displayResultJson(self: *Self, result: *QueryResult, stdout: anytype) !void {
        _ = self;
        try writeResultJson(stdout, result);
    }

    /// Display result as CSV
    fn displayResultCsv(self: *Self, result: *QueryResult, stdout: anytype) !void {
        try writeResultCsv(self.allocator, stdout, result);
    }

    fn showLabels(self: *Self, stdout: anytype, stderr: anytype) !void {
        const labels = self.db.getAllLabels() catch |err| {
            output.printError(stderr, "Failed to get labels: {s}", .{@errorName(err)});
            return;
        };
        defer self.db.freeLabelInfos(labels);

        if (labels.len == 0) {
            try stdout.writeAll("No labels found\n");
            return;
        }

        try stdout.writeAll("Labels:\n");
        for (labels) |info| {
            try stdout.print("  {s} ({d} node{s})\n", .{
                info.name,
                info.count,
                if (info.count == 1) "" else "s",
            });
        }
        try stdout.print("{d} label{s} total\n", .{
            labels.len,
            if (labels.len == 1) "" else "s",
        });
    }

    fn showEdgeTypes(self: *Self, stdout: anytype, stderr: anytype) !void {
        const types = self.db.getAllEdgeTypes() catch |err| {
            output.printError(stderr, "Failed to get edge types: {s}", .{@errorName(err)});
            return;
        };
        defer self.db.freeEdgeTypeInfos(types);

        if (types.len == 0) {
            try stdout.writeAll("No edge types found\n");
            return;
        }

        try stdout.writeAll("Edge Types:\n");
        for (types) |info| {
            try stdout.print("  {s} ({d} edge{s})\n", .{
                info.name,
                info.count,
                if (info.count == 1) "" else "s",
            });
        }
        try stdout.print("{d} edge type{s} total\n", .{
            types.len,
            if (types.len == 1) "" else "s",
        });
    }

    fn showSchema(self: *Self, stdout: anytype, stderr: anytype) !void {
        const labels = self.db.getAllLabels() catch |err| {
            output.printError(stderr, "Failed to get labels: {s}", .{@errorName(err)});
            return;
        };
        defer self.db.freeLabelInfos(labels);

        const edge_types = self.db.getAllEdgeTypes() catch |err| {
            output.printError(stderr, "Failed to get edge types: {s}", .{@errorName(err)});
            return;
        };
        defer self.db.freeEdgeTypeInfos(edge_types);

        try stdout.writeAll("Schema\n");
        try stdout.writeAll("══════\n\n");

        if (labels.len == 0) {
            try stdout.writeAll("No node labels defined\n\n");
        } else {
            try stdout.writeAll("Node Labels:\n");
            for (labels) |info| {
                try stdout.print("  (:{s}) - {d} node(s)\n", .{ info.name, info.count });
            }
            try stdout.writeAll("\n");
        }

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
    }

    fn showCounts(self: *Self, stdout: anytype) !void {
        const node_count = self.db.nodeCount();
        const edge_count = self.db.edgeCount();

        const labels = self.db.getAllLabels() catch &[_]Database.LabelInfo{};
        defer if (labels.len > 0) self.db.freeLabelInfos(@constCast(labels));

        const edge_types = self.db.getAllEdgeTypes() catch &[_]Database.EdgeTypeInfo{};
        defer if (edge_types.len > 0) self.db.freeEdgeTypeInfos(@constCast(edge_types));

        try stdout.print("Nodes:      {d}\n", .{node_count});
        try stdout.print("Edges:      {d}\n", .{edge_count});
        try stdout.print("Labels:     {d}\n", .{labels.len});
        try stdout.print("Edge Types: {d}\n", .{edge_types.len});
    }

    fn printReplHelp(self: *Self, stdout: anytype) !void {
        _ = self;
        try stdout.writeAll(
            \\REPL Commands:
            \\  .help, .h           Show this help message
            \\  .exit, .quit, .q    Exit the REPL
            \\  .format <fmt>       Set output format (table, json, csv)
            \\  .timing on|off      Toggle query timing display
            \\  .multiline on|off   Toggle multi-line input mode
            \\  .history [n]        Show last n commands (default: 20)
            \\  .labels, .tables    List all node labels
            \\  .types              List all edge types
            \\  .schema             Show inferred schema
            \\  .count              Show node/edge counts
            \\  .clear              Clear the screen
            \\
            \\Multi-line Input:
            \\  Queries with unclosed brackets continue on the next line.
            \\  Enter an empty line to execute a multi-line query.
            \\  Ctrl-G cancels the current input line.
            \\
            \\Line Editing:
            \\  Up/Down arrows      Browse command history
            \\  Left/Right arrows   Move cursor within the current line
            \\  Backspace/Delete    Remove characters
            \\  Ctrl-A / Ctrl-E     Jump to start/end of line
            \\
            \\Cypher Examples:
            \\  CREATE (n:Person {name: "Alice"})
            \\  MATCH (n:Person) RETURN n.name
            \\  MATCH (a)-[r]->(b) RETURN a, r, b LIMIT 10
            \\
        );
    }
};

/// Room for any float `formatTableFloat` writes.
const FLOAT_DISPLAY_MAX = 64;

/// A float as a table cell shows it: six decimals at ordinary magnitudes,
/// and the shortest scientific form that reads back as the same number
/// where six decimals would run to hundreds of digits (1e300) or show a
/// non-zero number as 0.000000 (1e-300). JSON and CSV output are not
/// affected; they print every float in full.
fn formatTableFloat(buf: *[FLOAT_DISPLAY_MAX]u8, f: f64) []const u8 {
    if (nonFiniteName(f)) |name| return name;
    const magnitude = @abs(f);
    const scientific = std.math.isFinite(f) and f != 0 and (magnitude >= 1e16 or magnitude < 1e-6);
    const written = if (scientific)
        std.fmt.bufPrint(buf, "{e}", .{f})
    else
        std.fmt.bufPrint(buf, "{d:.6}", .{f});
    return written catch unreachable; // 1e16 has 17 digits before the point
}

/// What NaN and the infinities are written as in every output format: the
/// spellings `toFloat` reads and a JSON export's `$float` carries, so a value
/// printed here can be given back. Null for an ordinary number.
fn nonFiniteName(f: f64) ?[]const u8 {
    if (std.math.isNan(f)) return "NaN";
    if (std.math.isInf(f)) return if (f > 0) "Infinity" else "-Infinity";
    return null;
}

/// Count decimal digits in a number
fn countDigits(n: u64) usize {
    if (n == 0) return 1;
    var count: usize = 0;
    var val = n;
    while (val > 0) : (val /= 10) count += 1;
    return count;
}

/// Write a value as JSON
fn writeJsonValue(writer: anytype, val: ResultValue) !void {
    switch (val) {
        .null_val => try writer.writeAll("null"),
        .bool_val => |b| try writer.writeAll(if (b) "true" else "false"),
        .int_val => |i| try writer.print("{d}", .{i}),
        // JSON has no number for NaN or an infinity, and a bare `nan` or
        // `inf` makes the whole document unreadable. A string keeps which
        // of the three it was; null would read as a value that is absent.
        .float_val => |f| if (nonFiniteName(f)) |name| {
            try writer.print("\"{s}\"", .{name});
        } else {
            try writer.print("{d}", .{f});
        },
        .string_val => |s| try writeJsonString(writer, s),
        .node_id => |id| try writer.print("{d}", .{id}),
        .edge_id => |id| try writer.print("{d}", .{id}),
        .bytes_val => |b| {
            // Output as base64-encoded string in JSON
            try writer.print("\"<bytes:{d}>\"", .{b.len});
        },
        .vector_val => |v| {
            try writer.writeByte('[');
            for (v, 0..) |f, i| {
                if (i > 0) try writer.writeByte(',');
                try writer.print("{d}", .{f});
            }
            try writer.writeByte(']');
        },
        .list_val => |list| {
            try writer.writeByte('[');
            for (list, 0..) |item, i| {
                if (i > 0) try writer.writeByte(',');
                try writeJsonValue(writer, item);
            }
            try writer.writeByte(']');
        },
        .map_val => |map| {
            try writer.writeByte('{');
            for (map, 0..) |entry, i| {
                if (i > 0) try writer.writeByte(',');
                try writeJsonString(writer, entry.key);
                try writer.writeByte(':');
                try writeJsonValue(writer, entry.value);
            }
            try writer.writeByte('}');
        },
        .span_val => |sp| try writer.print(
            "{{\"$span\":{{\"blob_id\":{d},\"offset\":{d},\"length\":{d}}}}}",
            .{ sp.blob_id, sp.offset, sp.length },
        ),
    }
}

/// Write a result as JSON: the column names, then each row as an object
/// keyed by them, then the row count.
fn writeResultJson(writer: anytype, result: *const QueryResult) !void {
    try writer.writeAll("{\"columns\":[");

    for (result.columns, 0..) |col, i| {
        if (i > 0) try writer.writeByte(',');
        try writeJsonString(writer, col);
    }

    try writer.writeAll("],\"rows\":[");

    for (result.rows, 0..) |row, row_idx| {
        if (row_idx > 0) try writer.writeByte(',');
        try writer.writeByte('{');

        for (row.values, 0..) |val, i| {
            if (i > 0) try writer.writeByte(',');
            try writeJsonString(writer, if (i < result.columns.len) result.columns[i] else "");
            try writer.writeByte(':');
            try writeJsonValue(writer, val);
        }

        try writer.writeByte('}');
    }

    try writer.print("],\"count\":{d}}}\n", .{result.rows.len});
}

/// A JSON string: quotes, backslashes and control characters escaped.
fn writeJsonString(writer: anytype, s: []const u8) !void {
    try writer.writeByte('"');
    for (s) |c| {
        switch (c) {
            '"' => try writer.writeAll("\\\""),
            '\\' => try writer.writeAll("\\\\"),
            '\n' => try writer.writeAll("\\n"),
            '\r' => try writer.writeAll("\\r"),
            '\t' => try writer.writeAll("\\t"),
            else => if (c < 0x20)
                try writer.print("\\u{x:0>4}", .{c})
            else
                try writer.writeByte(c),
        }
    }
    try writer.writeByte('"');
}

/// Write a result as CSV, as RFC 4180 has it: a header of the column
/// names, then a line per row, with any field that holds a comma, a quote
/// or a line break quoted and each quote in it doubled. A query that
/// returns nothing, such as a bare CREATE, writes nothing, not even a
/// header.
fn writeResultCsv(allocator: std.mem.Allocator, writer: anytype, result: *const QueryResult) !void {
    if (result.columns.len == 0) return;
    for (result.columns, 0..) |col, i| {
        if (i > 0) try writer.writeByte(',');
        try writeCsvField(writer, col);
    }
    try writer.writeByte('\n');

    for (result.rows) |row| {
        for (row.values, 0..) |val, i| {
            if (i > 0) try writer.writeByte(',');
            try writeCsvValue(allocator, writer, val);
        }
        try writer.writeByte('\n');
    }
}

/// A CSV field, quoted when it has to be.
fn writeCsvField(writer: anytype, s: []const u8) !void {
    for (s) |c| {
        if (c == ',' or c == '"' or c == '\n' or c == '\r') return writeCsvQuoted(writer, s);
    }
    try writer.writeAll(s);
}

/// A CSV field in quotes, with each quote in it doubled.
fn writeCsvQuoted(writer: anytype, s: []const u8) !void {
    try writer.writeByte('"');
    for (s) |c| {
        if (c == '"') try writer.writeByte('"');
        try writer.writeByte(c);
    }
    try writer.writeByte('"');
}

/// Write a value as CSV
fn writeCsvValue(allocator: std.mem.Allocator, writer: anytype, val: ResultValue) !void {
    switch (val) {
        .null_val => {},
        .bool_val => |b| try writer.writeAll(if (b) "true" else "false"),
        .int_val => |i| try writer.print("{d}", .{i}),
        .float_val => |f| if (nonFiniteName(f)) |name| {
            try writer.writeAll(name);
        } else {
            try writer.print("{d}", .{f});
        },
        .string_val => |s| try writeCsvField(writer, s),
        .node_id => |id| try writer.print("{d}", .{id}),
        .edge_id => |id| try writer.print("{d}", .{id}),
        .bytes_val => |b| try writer.print("<bytes:{d}>", .{b.len}),
        .vector_val => |v| try writer.print("<vector:{d}>", .{v.len}),
        .span_val => |sp| try writer.print("<span:{d}:{d}+{d}>", .{ sp.blob_id, sp.offset, sp.length }),
        .list_val, .map_val => {
            // As JSON, whose quotes are doubled like any other: written
            // between quotes as they were, `{"k":"v"}` ended the field at
            // the first quote inside it.
            var json: std.Io.Writer.Allocating = .init(allocator);
            defer json.deinit();
            try writeJsonValue(&json.writer, val);
            try writeCsvQuoted(writer, json.written());
        },
    }
}

test "repl initialization" {
    // Basic smoke test - just verify the struct can be created
    const allocator = std.testing.allocator;
    _ = allocator;
    // Can't easily test full REPL without a database, but struct creation works
}

test "results in CSV quote what RFC 4180 says to, inside lists and maps too" {
    const a = std.testing.allocator;
    var columns = [_][]const u8{ "a,b", "say \"x\"", "m", "l" };
    const entries = [_]ResultValue.MapEntry{
        .{ .key = "k", .value = .{ .string_val = "say \"hi\"" } },
        .{ .key = "odd\"key", .value = .{ .int_val = 1 } },
    };
    const list = [_]ResultValue{ .{ .string_val = "q" }, .{ .int_val = 1 } };
    var values = [_]ResultValue{
        .{ .string_val = "x,y" },
        .{ .string_val = "plain" },
        .{ .map_val = &entries },
        .{ .list_val = &list },
    };
    var rows = [_]lattice.storage.database.ResultRow{.{ .values = &values }};
    const result: QueryResult = .{ .columns = &columns, .rows = &rows, .allocator = a };

    var out: std.Io.Writer.Allocating = .init(a);
    defer out.deinit();
    // A map was written between quotes with its own quotes as they were,
    // "{"k":...}", which ends the field at the second character.
    try writeResultCsv(a, &out.writer, &result);
    try std.testing.expectEqualStrings("\"a,b\",\"say \"\"x\"\"\",m,l\n\"x,y\",plain,\"{\"\"k\"\":\"\"say \\\"\"hi\\\"\"\"\",\"\"odd\\\"\"key\"\":1}\",\"[\"\"q\"\",1]\"\n", out.written());

    // The JSON escapes column names and map keys as it does strings.
    out.clearRetainingCapacity();
    try writeResultJson(&out.writer, &result);
    try std.testing.expectEqualStrings("{\"columns\":[\"a,b\",\"say \\\"x\\\"\",\"m\",\"l\"],\"rows\":[{\"a,b\":\"x,y\",\"say \\\"x\\\"\":\"plain\",\"m\":{\"k\":\"say \\\"hi\\\"\",\"odd\\\"key\":1},\"l\":[\"q\",1]}],\"count\":1}\n", out.written());
    out.clearRetainingCapacity();
    try writeJsonValue(&out.writer, .{ .string_val = "tab\there\x01" });
    try std.testing.expectEqualStrings("\"tab\\there\\u0001\"", out.written());

    // A query that returns nothing writes nothing.
    var no_columns = [_][]const u8{};
    var no_rows = [_]lattice.storage.database.ResultRow{};
    out.clearRetainingCapacity();
    try writeResultCsv(a, &out.writer, &.{ .columns = &no_columns, .rows = &no_rows, .allocator = a });
    try std.testing.expectEqualStrings("", out.written());
}

test "table cells write huge and tiny floats in scientific form" {
    var buf: [FLOAT_DISPLAY_MAX]u8 = undefined;
    try std.testing.expectEqualStrings("0.100000", formatTableFloat(&buf, 0.1));
    try std.testing.expectEqualStrings("0.000000", formatTableFloat(&buf, 0));
    try std.testing.expectEqualStrings("-12345.500000", formatTableFloat(&buf, -12345.5));
    try std.testing.expectEqualStrings("9999999999999998.000000", formatTableFloat(&buf, 9999999999999998.0));
    // Six decimals wrote 1e300 as 301 digits and 1e-300 as 0.000000.
    try std.testing.expectEqualStrings("1e300", formatTableFloat(&buf, 1e300));
    try std.testing.expectEqualStrings("-1.5e-300", formatTableFloat(&buf, -1.5e-300));
    try std.testing.expectEqualStrings("1.7976931348623157e308", formatTableFloat(&buf, std.math.floatMax(f64)));
    try std.testing.expectEqualStrings("Infinity", formatTableFloat(&buf, std.math.inf(f64)));
    try std.testing.expectEqualStrings("-Infinity", formatTableFloat(&buf, -std.math.inf(f64)));
    try std.testing.expectEqualStrings("NaN", formatTableFloat(&buf, std.math.nan(f64)));
}

test "NaN and the infinities are written so that JSON output stays JSON" {
    const a = std.testing.allocator;
    var columns = [_][]const u8{ "nan", "up", "down", "plain", "l", "m" };
    const list = [_]ResultValue{ .{ .float_val = std.math.nan(f64) }, .{ .float_val = 2.5 } };
    const entries = [_]ResultValue.MapEntry{.{ .key = "k", .value = .{ .float_val = -std.math.inf(f64) } }};
    var values = [_]ResultValue{
        .{ .float_val = std.math.nan(f64) },
        .{ .float_val = std.math.inf(f64) },
        .{ .float_val = -std.math.inf(f64) },
        .{ .float_val = 1.5 },
        .{ .list_val = &list },
        .{ .map_val = &entries },
    };
    var rows = [_]lattice.storage.database.ResultRow{.{ .values = &values }};
    const result: QueryResult = .{ .columns = &columns, .rows = &rows, .allocator = a };

    var out: std.Io.Writer.Allocating = .init(a);
    defer out.deinit();
    // These were written as nan, inf and -inf, which no JSON parser accepts.
    try writeResultJson(&out.writer, &result);
    try std.testing.expectEqualStrings("{\"columns\":[\"nan\",\"up\",\"down\",\"plain\",\"l\",\"m\"],\"rows\":[{\"nan\":\"NaN\",\"up\":\"Infinity\",\"down\":\"-Infinity\",\"plain\":1.5,\"l\":[\"NaN\",2.5],\"m\":{\"k\":\"-Infinity\"}}],\"count\":1}\n", out.written());
    const parsed = try std.json.parseFromSlice(std.json.Value, a, out.written(), .{});
    parsed.deinit();

    // CSV and the table use the same three words.
    out.clearRetainingCapacity();
    try writeResultCsv(a, &out.writer, &result);
    try std.testing.expectEqualStrings("nan,up,down,plain,l,m\nNaN,Infinity,-Infinity,1.5,\"[\"\"NaN\"\",2.5]\",\"{\"\"k\"\":\"\"-Infinity\"\"}\"\n", out.written());
}

test "isQueryComplete handles nested quotes and identifiers ending in keyword suffixes" {
    // Identifiers whose names end in OR, AND, SET, etc. are complete queries, not incomplete keywords.
    try std.testing.expect(Repl.isQueryComplete("MATCH (n) RETURN n.author"));
    try std.testing.expect(Repl.isQueryComplete("MATCH (n) RETURN n.command"));
    try std.testing.expect(Repl.isQueryComplete("MATCH (n) RETURN n.offset"));
    try std.testing.expect(Repl.isQueryComplete("MATCH (n) RETURN n.set"));

    // Actual trailing keywords remain incomplete until continued or terminated with ';'.
    try std.testing.expect(!Repl.isQueryComplete("MATCH (n) WHERE"));
    try std.testing.expect(!Repl.isQueryComplete("MATCH (n) WHERE n.a = 1 AND"));
    try std.testing.expect(!Repl.isQueryComplete("MATCH (n) RETURN"));

    // Apostrophe inside double quotes (or vice versa) keeps bracket tracking accurate.
    try std.testing.expect(Repl.isQueryComplete("CREATE (n:Doc {title: \" Alice's (draft) \"}) RETURN n"));
    try std.testing.expect(!Repl.isQueryComplete("CREATE (n:Doc {title: \"unclosed}) RETURN n"));
}
