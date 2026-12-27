//! Filter operator for query execution.
//!
//! Filters rows from an input operator based on a predicate expression.
//! Only passes through rows where the predicate evaluates to true.

const std = @import("std");
const Allocator = std.mem.Allocator;

const executor = @import("../executor.zig");
const Operator = executor.Operator;
const OperatorError = executor.OperatorError;
const Row = executor.Row;
const SlotValue = executor.SlotValue;
const ExecutionContext = executor.ExecutionContext;

const expression = @import("../expression.zig");
const ExpressionEvaluator = expression.ExpressionEvaluator;
const EvalError = expression.EvalError;

const ast = @import("../ast.zig");

const symbols = @import("../../graph/symbols.zig");
const SymbolId = symbols.SymbolId;

const core_types = @import("../../core/types.zig");
const NodeId = core_types.NodeId;
const EdgeId = core_types.EdgeId;
const PropertyValue = core_types.PropertyValue;
const Database = @import("../../storage/database.zig").Database;

// ============================================================================
// Filter Operator
// ============================================================================

/// Filter operator that passes through only rows matching a predicate.
pub const Filter = struct {
    /// Input operator
    input: Operator,
    /// Predicate expression to evaluate
    predicate: *const ast.Expression,
    /// Per-operator scratch arena periodically reset so temporary strings,
    /// lists, and vectors decoded during predicate evaluation do not grow
    /// O(N) over large scans.
    eval_arena: std.heap.ArenaAllocator,
    /// Expression evaluator backed by `eval_arena`
    evaluator: ExpressionEvaluator,
    /// Number of input rows evaluated since the last `eval_arena` reset
    rows_since_reset: u32,
    /// Whether the input has been opened
    opened: bool,

    const Self = @This();
    const SCRATCH_RESET_INTERVAL: u32 = 64;

    /// Create a new Filter operator
    pub fn init(allocator: Allocator, input: Operator, predicate: *const ast.Expression) !*Self {
        const self = try allocator.create(Self);
        self.input = input;
        self.predicate = predicate;
        self.eval_arena = std.heap.ArenaAllocator.init(allocator);
        self.evaluator = ExpressionEvaluator.init(self.eval_arena.allocator());
        self.rows_since_reset = 0;
        self.opened = false;
        return self;
    }

    /// Get the Operator interface
    pub fn operator(self: *Self) Operator {
        return Operator{
            .vtable = &vtable,
            .ptr = self,
        };
    }

    pub const vtable = Operator.VTable{
        .open = open,
        .next = next,
        .close = close,
        .deinit = deinit,
    };

    fn open(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        // Open the input operator
        try self.input.open(ctx);
        self.opened = true;
    }

    fn next(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!?*Row {
        const self: *Self = @ptrCast(@alignCast(ptr));

        if (!self.opened) return OperatorError.NotInitialized;

        // Pull rows from input until we find one that matches the predicate
        while (true) {
            if (self.rows_since_reset >= SCRATCH_RESET_INTERVAL) {
                self.evaluator.clearRecordCaches();
                _ = self.eval_arena.reset(.retain_capacity);
                self.rows_since_reset = 0;
            }

            const row = try self.input.next(ctx) orelse return null;
            self.rows_since_reset += 1;

            // Evaluate the predicate
            const result = self.evaluator.evaluate(self.predicate, row, ctx) catch |err| {
                return mapEvalError(err);
            };

            // Check if predicate is true
            if (result.isTruthy()) {
                return row;
            }
            // Otherwise, continue to next row
        }
    }

    fn close(ptr: *anyopaque, ctx: *ExecutionContext) void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        self.evaluator.clearRecordCaches();
        _ = self.eval_arena.reset(.retain_capacity);
        self.rows_since_reset = 0;

        if (self.opened) {
            self.input.close(ctx);
            self.opened = false;
        }
    }

    fn deinit(ptr: *anyopaque, allocator: Allocator) void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        self.eval_arena.deinit();

        // Also deinit the input operator
        self.input.deinit(allocator);

        allocator.destroy(self);
    }
};

/// Map EvalError to OperatorError
pub fn mapEvalError(err: EvalError) OperatorError {
    return switch (err) {
        EvalError.OutOfMemory => OperatorError.OutOfMemory,
        EvalError.TypeError => OperatorError.TypeError,
        EvalError.UnboundVariable => OperatorError.UnboundVariable,
        EvalError.PropertyNotFound => OperatorError.PropertyNotFound,
        EvalError.StorageError => OperatorError.StorageError,
        else => OperatorError.EvaluationError,
    };
}

fn isLeapYear(year: i64) bool {
    return (@mod(year, 4) == 0 and @mod(year, 100) != 0) or (@mod(year, 400) == 0);
}

fn daysInMonth(year: i64, month: u8) u8 {
    return switch (month) {
        1, 3, 5, 7, 8, 10, 12 => 31,
        4, 6, 9, 11 => 30,
        2 => if (isLeapYear(year)) 29 else 28,
        else => 0,
    };
}

fn daysFromCivil(year: i64, month: i64, day: i64) i64 {
    const y_adj: i64 = year - @as(i64, if (month <= 2) 1 else 0);
    const era: i64 = @divFloor(y_adj, 400);
    const yoe: i64 = y_adj - era * 400;
    const m_adj: i64 = month + @as(i64, if (month > 2) -3 else 9);
    const doy: i64 = @divFloor(153 * m_adj + 2, 5) + day - 1;
    const doe: i64 = yoe * 365 + @divFloor(yoe, 4) - @divFloor(yoe, 100) + doy;
    return era * 146097 + doe - 719468;
}

fn parseFixedUint(slice: []const u8) ?u32 {
    if (slice.len == 0) return null;
    var acc: u32 = 0;
    for (slice) |c| {
        if (!std.ascii.isDigit(c)) return null;
        acc = std.math.mul(u32, acc, 10) catch return null;
        acc = std.math.add(u32, acc, c - '0') catch return null;
    }
    return acc;
}

/// Parse an ISO-8601 date or datetime string (e.g. `"2026-01-15"`,
/// `"2026-01-15T12:30:45Z"`, `"2026-01-15T12:30:45.123+02:00"`) into Unix epoch
/// milliseconds UTC.
pub fn parseIso8601Ms(raw: []const u8) ?i64 {
    const s = std.mem.trim(u8, raw, " \t\r\n");
    if (s.len < 10) return null;

    var pos: usize = 0;
    var year_sign: i64 = 1;
    if (s[pos] == '+' or s[pos] == '-') {
        if (s[pos] == '-') year_sign = -1;
        pos += 1;
    }
    const year_start = pos;
    while (pos < s.len and std.ascii.isDigit(s[pos])) : (pos += 1) {}
    if (pos - year_start < 4) return null;
    const year_mag = std.fmt.parseInt(i64, s[year_start..pos], 10) catch return null;
    const year = year_sign * year_mag;

    if (pos >= s.len or s[pos] != '-') return null;
    pos += 1;
    if (pos + 2 > s.len) return null;
    const month_u = parseFixedUint(s[pos .. pos + 2]) orelse return null;
    if (month_u < 1 or month_u > 12) return null;
    const month: u8 = @intCast(month_u);
    pos += 2;

    if (pos >= s.len or s[pos] != '-') return null;
    pos += 1;
    if (pos + 2 > s.len) return null;
    const day_u = parseFixedUint(s[pos .. pos + 2]) orelse return null;
    const max_day = daysInMonth(year, month);
    if (day_u < 1 or day_u > max_day) return null;
    pos += 2;

    const days = daysFromCivil(year, @intCast(month), @intCast(day_u));
    const day_ms = std.math.mul(i64, days, 86_400_000) catch return null;
    if (pos == s.len) return day_ms;

    if (s[pos] != 'T' and s[pos] != 't' and s[pos] != ' ') return null;
    pos += 1;
    if (pos + 5 > s.len) return null;
    const hour = parseFixedUint(s[pos .. pos + 2]) orelse return null;
    if (hour > 23) return null;
    pos += 2;
    if (s[pos] != ':') return null;
    pos += 1;
    const minute = parseFixedUint(s[pos .. pos + 2]) orelse return null;
    if (minute > 59) return null;
    pos += 2;

    var second: u32 = 0;
    var millis: u32 = 0;
    if (pos < s.len and s[pos] == ':') {
        pos += 1;
        if (pos + 2 > s.len) return null;
        second = parseFixedUint(s[pos .. pos + 2]) orelse return null;
        if (second > 60) return null;
        pos += 2;

        if (pos < s.len and (s[pos] == '.' or s[pos] == ',')) {
            pos += 1;
            const frac_start = pos;
            while (pos < s.len and std.ascii.isDigit(s[pos])) : (pos += 1) {}
            const frac_len = pos - frac_start;
            if (frac_len == 0) return null;
            var d0: u32 = 0;
            var d1: u32 = 0;
            var d2: u32 = 0;
            d0 = s[frac_start] - '0';
            if (frac_len >= 2) d1 = s[frac_start + 1] - '0';
            if (frac_len >= 3) d2 = s[frac_start + 2] - '0';
            millis = d0 * 100 + d1 * 10 + d2;
        }
    }

    var tz_offset_ms: i64 = 0;
    if (pos < s.len) {
        if (s[pos] == 'Z' or s[pos] == 'z') {
            pos += 1;
        } else if (s[pos] == '+' or s[pos] == '-') {
            const tz_sign: i64 = if (s[pos] == '-') -1 else 1;
            pos += 1;
            if (pos + 2 > s.len) return null;
            const tz_h = parseFixedUint(s[pos .. pos + 2]) orelse return null;
            if (tz_h > 23) return null;
            pos += 2;
            var tz_m: u32 = 0;
            if (pos < s.len) {
                if (s[pos] == ':') pos += 1;
                if (pos + 2 > s.len) return null;
                tz_m = parseFixedUint(s[pos .. pos + 2]) orelse return null;
                if (tz_m > 59) return null;
                pos += 2;
            }
            tz_offset_ms = tz_sign * (@as(i64, tz_h) * 3_600_000 + @as(i64, tz_m) * 60_000);
        } else {
            return null;
        }
    }
    if (pos != s.len) return null;

    const tod_ms: i64 = @as(i64, hour) * 3_600_000 +
        @as(i64, minute) * 60_000 +
        @as(i64, second) * 1_000 +
        @as(i64, millis);
    const local_ms = std.math.add(i64, day_ms, tod_ms) catch return null;
    return std.math.sub(i64, local_ms, tz_offset_ms) catch return null;
}

pub fn propertyToTimestampMs(prop: PropertyValue) ?i64 {
    return switch (prop) {
        .int_val => |i| i,
        .float_val => |f| if (std.math.isFinite(f) and
            f >= @as(f64, @floatFromInt(std.math.minInt(i64))) and
            f < 9223372036854775808.0)
            @intFromFloat(f)
        else
            null,
        .string_val => |s| parseIso8601Ms(s),
        else => null,
    };
}

pub fn evaluateTemporalAsOfMs(
    evaluator: *ExpressionEvaluator,
    expr: *const ast.Expression,
    row: *const Row,
    ctx: *ExecutionContext,
) OperatorError!?i64 {
    const result = evaluator.evaluate(expr, row, ctx) catch |err| {
        return mapEvalError(err);
    };
    return switch (result) {
        .null_val => null,
        .int_val => |i| i,
        .float_val => |f| if (std.math.isFinite(f) and
            f >= @as(f64, @floatFromInt(std.math.minInt(i64))) and
            f < 9223372036854775808.0)
            @intFromFloat(f)
        else
            return ctx.fail(OperatorError.TypeError, expr.getLocation(), "AS OF timestamp float must be finite and fit in 64-bit integer milliseconds", .{}),
        .string_val => |s| parseIso8601Ms(s) orelse
            return ctx.fail(OperatorError.TypeError, expr.getLocation(), "AS OF string '{s}' is not a valid ISO-8601 date or timestamp", .{s}),
        else => return ctx.fail(OperatorError.TypeError, expr.getLocation(), "AS OF expects an integer/float epoch ms timestamp or an ISO-8601 string", .{}),
    };
}

pub const TemporalKeys = struct {
    valid_from: ?SymbolId = null,
    valid_to: ?SymbolId = null,

    pub fn resolve(database: *Database, ctx: *ExecutionContext) OperatorError!TemporalKeys {
        const vf = database.symbol_table.lookup("valid_from") catch |err| switch (err) {
            symbols.SymbolError.NotFound => null,
            else => return ctx.storageFailure(err, "resolving property 'valid_from'", .{}),
        };
        const vt = database.symbol_table.lookup("valid_to") catch |err| switch (err) {
            symbols.SymbolError.NotFound => null,
            else => return ctx.storageFailure(err, "resolving property 'valid_to'", .{}),
        };
        return .{ .valid_from = vf, .valid_to = vt };
    }

    pub fn nodeValid(
        self: TemporalKeys,
        database: *Database,
        ctx: *ExecutionContext,
        scratch: Allocator,
        node_id: NodeId,
        as_of_ms: i64,
    ) OperatorError!bool {
        if (self.valid_from) |vf_key| {
            const prop_opt = database.getNodePropertyByKeyInTxn(ctx.txn, node_id, vf_key, scratch, null) catch |err|
                return ctx.storageFailure(err, "reading 'valid_from' of node {d}", .{node_id});
            if (prop_opt) |prop| {
                if (propertyToTimestampMs(prop)) |vf_ms| {
                    if (vf_ms > as_of_ms) return false;
                }
            }
        }
        if (self.valid_to) |vt_key| {
            const prop_opt = database.getNodePropertyByKeyInTxn(ctx.txn, node_id, vt_key, scratch, null) catch |err|
                return ctx.storageFailure(err, "reading 'valid_to' of node {d}", .{node_id});
            if (prop_opt) |prop| {
                if (propertyToTimestampMs(prop)) |vt_ms| {
                    if (vt_ms <= as_of_ms) return false;
                }
            }
        }
        return true;
    }

    pub fn edgeValid(
        self: TemporalKeys,
        database: *Database,
        ctx: *ExecutionContext,
        scratch: Allocator,
        edge_id: EdgeId,
        as_of_ms: i64,
    ) OperatorError!bool {
        if (self.valid_from) |vf_key| {
            const prop_opt = database.getEdgePropertyByKeyInTxn(ctx.txn, edge_id, vf_key, scratch, null) catch |err|
                return ctx.storageFailure(err, "reading 'valid_from' of relationship {d}", .{edge_id});
            if (prop_opt) |prop| {
                if (propertyToTimestampMs(prop)) |vf_ms| {
                    if (vf_ms > as_of_ms) return false;
                }
            }
        }
        if (self.valid_to) |vt_key| {
            const prop_opt = database.getEdgePropertyByKeyInTxn(ctx.txn, edge_id, vt_key, scratch, null) catch |err|
                return ctx.storageFailure(err, "reading 'valid_to' of relationship {d}", .{edge_id});
            if (prop_opt) |prop| {
                if (propertyToTimestampMs(prop)) |vt_ms| {
                    if (vt_ms <= as_of_ms) return false;
                }
            }
        }
        return true;
    }
};

/// Operator enforcing half-open `[valid_from, valid_to)` temporal validity
/// (`MATCH ... AS OF <expr>`) across all matched node slots and single-hop
/// relationship slots of a `MATCH` / `OPTIONAL MATCH` clause.
pub const TemporalAsOfFilter = struct {
    input: Operator,
    as_of_expr: *const ast.Expression,
    node_slots: []const u8,
    edge_slots: []const u8,
    keys: TemporalKeys = .{},
    eval_arena: std.heap.ArenaAllocator,
    evaluator: ExpressionEvaluator,
    rows_since_reset: u32 = 0,
    opened: bool = false,

    const Self = @This();
    const SCRATCH_RESET_INTERVAL: u32 = 64;

    pub fn init(
        allocator: Allocator,
        input: Operator,
        as_of_expr: *const ast.Expression,
        node_slots: []const u8,
        edge_slots: []const u8,
    ) !*Self {
        const self = try allocator.create(Self);
        self.input = input;
        self.as_of_expr = as_of_expr;
        self.node_slots = node_slots;
        self.edge_slots = edge_slots;
        self.keys = .{};
        self.eval_arena = std.heap.ArenaAllocator.init(allocator);
        self.evaluator = ExpressionEvaluator.init(self.eval_arena.allocator());
        self.rows_since_reset = 0;
        self.opened = false;
        return self;
    }

    pub fn operator(self: *Self) Operator {
        return .{
            .vtable = &vtable,
            .ptr = self,
        };
    }

    pub const vtable = Operator.VTable{
        .open = open,
        .next = next,
        .close = close,
        .deinit = deinit,
    };

    fn open(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        const database = ctx.database orelse return OperatorError.StorageError;
        try self.input.open(ctx);
        errdefer self.input.close(ctx);
        self.keys = try TemporalKeys.resolve(database, ctx);
        self.opened = true;
    }

    fn next(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!?*Row {
        const self: *Self = @ptrCast(@alignCast(ptr));
        if (!self.opened) return OperatorError.NotInitialized;
        const database = ctx.database orelse return OperatorError.StorageError;

        while (true) {
            if (self.rows_since_reset >= SCRATCH_RESET_INTERVAL) {
                self.evaluator.clearRecordCaches();
                _ = self.eval_arena.reset(.retain_capacity);
                self.rows_since_reset = 0;
            }

            const row = try self.input.next(ctx) orelse return null;
            self.rows_since_reset += 1;

            const as_of_ms = (try evaluateTemporalAsOfMs(&self.evaluator, self.as_of_expr, row, ctx)) orelse continue;
            const scratch = self.eval_arena.allocator();

            var all_valid = true;
            for (self.node_slots) |slot| {
                const slot_val = row.getSlot(slot) orelse {
                    all_valid = false;
                    break;
                };
                const node_id = slot_val.asNodeId() orelse {
                    all_valid = false;
                    break;
                };
                if (!try self.keys.nodeValid(database, ctx, scratch, node_id, as_of_ms)) {
                    all_valid = false;
                    break;
                }
            }
            if (!all_valid) continue;

            for (self.edge_slots) |slot| {
                const slot_val = row.getSlot(slot) orelse {
                    all_valid = false;
                    break;
                };
                const edge_id = slot_val.asEdgeId() orelse {
                    all_valid = false;
                    break;
                };
                if (!try self.keys.edgeValid(database, ctx, scratch, edge_id, as_of_ms)) {
                    all_valid = false;
                    break;
                }
            }
            if (all_valid) return row;
        }
    }

    fn close(ptr: *anyopaque, ctx: *ExecutionContext) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.evaluator.clearRecordCaches();
        _ = self.eval_arena.reset(.retain_capacity);
        self.rows_since_reset = 0;
        if (self.opened) {
            self.input.close(ctx);
            self.opened = false;
        }
    }

    fn deinit(ptr: *anyopaque, allocator: Allocator) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.eval_arena.deinit();
        self.input.deinit(allocator);
        allocator.destroy(self);
    }
};

// ============================================================================
// Tests
// ============================================================================

test "Filter basic structure" {
    // Verify vtable is properly structured
    const vtable = Filter.vtable;
    try std.testing.expect(@TypeOf(vtable.open) != void);
    try std.testing.expect(@TypeOf(vtable.next) != void);
    try std.testing.expect(@TypeOf(vtable.close) != void);
    try std.testing.expect(@TypeOf(vtable.deinit) != void);
}

test "Filter resets scratch arena across many string evaluations without leaking" {
    const allocator = std.testing.allocator;

    const MockInput = struct {
        count: usize = 0,
        max: usize = 200,
        row: Row = Row.init(),

        const mvtable = Operator.VTable{
            .open = mopen,
            .next = mnext,
            .close = mclose,
            .deinit = mdeinit,
        };
        fn mopen(_: *anyopaque, _: *ExecutionContext) OperatorError!void {}
        fn mnext(ptr: *anyopaque, _: *ExecutionContext) OperatorError!?*Row {
            const s: *@This() = @ptrCast(@alignCast(ptr));
            if (s.count >= s.max) return null;
            const idx = s.count;
            s.count += 1;
            s.row.clear();
            s.row.setSlot(0, .{ .property = .{ .string_val = if (idx % 50 == 0) "MATCH_ME" else "IGNORE_THIS_ROW_VALUE" } });
            return &s.row;
        }
        fn mclose(_: *anyopaque, _: *ExecutionContext) void {}
        fn mdeinit(ptr: *anyopaque, alloc: Allocator) void {
            const s: *@This() = @ptrCast(@alignCast(ptr));
            alloc.destroy(s);
        }
    };

    const mock = try allocator.create(MockInput);
    mock.* = .{};
    const mock_op = Operator{ .vtable = &MockInput.mvtable, .ptr = mock };

    const loc = ast.SourceLocation{ .line = 1, .column = 1 };
    var var_expr = ast.Expression{ .variable = .{ .name = "s", .location = loc } };
    var call_args = [_]*ast.Expression{&var_expr};
    var to_lower_call = ast.FunctionCall{ .name = "toLower", .arguments = &call_args, .location = loc };
    var left_expr = ast.Expression{ .function_call = &to_lower_call };
    var right_expr = ast.Expression{ .literal = .{ .value = .{ .string = "match_me" }, .location = loc } };
    var eq_bin = ast.BinaryExpr{ .left = &left_expr, .operator = .eq, .right = &right_expr, .location = loc };
    const pred = ast.Expression{ .binary = &eq_bin };

    const filter = try Filter.init(allocator, mock_op, &pred);
    const op = filter.operator();
    defer op.deinit(allocator);

    var ctx = ExecutionContext.init(allocator);
    defer ctx.deinit();
    try ctx.registerVariable("s", 0);

    try op.open(&ctx);
    defer op.close(&ctx);

    var matched: usize = 0;
    while (try op.next(&ctx)) |_| {
        matched += 1;
    }
    try std.testing.expectEqual(@as(usize, 4), matched);
}

// ============================================================================
// Label Filter Operator
// ============================================================================

/// LabelFilter operator that passes through only rows where a node has a specific label.
/// Used for filtering target nodes in edge pattern queries.
pub const LabelFilter = struct {
    /// Input operator
    input: Operator,
    /// Slot containing the node to check
    node_slot: u8,
    /// Required label ID (from symbol table)
    label_id: SymbolId,
    /// Optional label name so a label first interned earlier in the same query resolves at runtime.
    label_name: ?[]const u8 = null,
    /// Whether the input has been opened
    opened: bool,
    /// Allocator for temporary operations
    allocator: Allocator,

    const Self = @This();

    /// Create a new LabelFilter operator
    pub fn init(allocator: Allocator, input: Operator, node_slot: u8, label_id: SymbolId) !*Self {
        const self = try allocator.create(Self);
        self.* = Self{
            .input = input,
            .node_slot = node_slot,
            .label_id = label_id,
            .opened = false,
            .allocator = allocator,
        };
        return self;
    }

    /// Get the Operator interface
    pub fn operator(self: *Self) Operator {
        return Operator{
            .vtable = &vtable,
            .ptr = self,
        };
    }

    pub const vtable = Operator.VTable{
        .open = open,
        .next = next,
        .close = close,
        .deinit = deinit,
    };

    fn open(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        try self.input.open(ctx);
        self.opened = true;
    }

    fn next(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!?*Row {
        const self: *Self = @ptrCast(@alignCast(ptr));

        if (!self.opened) return OperatorError.NotInitialized;

        const database = ctx.database orelse return OperatorError.StorageError;
        if (self.label_id == symbols.NULL_SYMBOL) {
            if (self.label_name) |name| {
                self.label_id = database.symbol_table.lookup(name) catch |err| switch (err) {
                    symbols.SymbolError.NotFound => symbols.NULL_SYMBOL,
                    else => return ctx.storageFailure(err, "resolving label '{s}'", .{name}),
                };
            }
        }

        // Pull rows from input until we find one where the node has the required label
        while (true) {
            const row = try self.input.next(ctx) orelse return null;

            // Get the node ID from the slot
            const slot_value = row.getSlot(self.node_slot) orelse continue;
            const node_id = slot_value.asNodeId() orelse continue;

            // The label index answers this without reading the node; a node
            // that no longer exists has no labels. A storage error is an
            // error: skipping the row hid it as a missing match.
            const has_label = database.nodeHasLabelInTxn(ctx.txn, node_id, self.label_id) catch |err|
                return ctx.storageFailure(err, "reading the labels of node {d}", .{node_id});
            if (has_label) return row;
            // Label doesn't match, continue to next row
        }
    }

    fn close(ptr: *anyopaque, ctx: *ExecutionContext) void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        if (self.opened) {
            self.input.close(ctx);
            self.opened = false;
        }
    }

    fn deinit(ptr: *anyopaque, allocator: Allocator) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.input.deinit(allocator);
        allocator.destroy(self);
    }
};

test "LabelFilter basic structure" {
    const vtable = LabelFilter.vtable;
    try std.testing.expect(@TypeOf(vtable.open) != void);
    try std.testing.expect(@TypeOf(vtable.next) != void);
    try std.testing.expect(@TypeOf(vtable.close) != void);
    try std.testing.expect(@TypeOf(vtable.deinit) != void);
}
