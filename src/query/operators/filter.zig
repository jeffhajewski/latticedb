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
fn mapEvalError(err: EvalError) OperatorError {
    return switch (err) {
        EvalError.OutOfMemory => OperatorError.OutOfMemory,
        EvalError.TypeError => OperatorError.TypeError,
        EvalError.UnboundVariable => OperatorError.UnboundVariable,
        EvalError.PropertyNotFound => OperatorError.PropertyNotFound,
        EvalError.StorageError => OperatorError.StorageError,
        else => OperatorError.EvaluationError,
    };
}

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
