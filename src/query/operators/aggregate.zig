//! Aggregate operator for query execution.
//!
//! Computes aggregate functions (count, sum, avg, collect, min, max) over input rows.
//! Supports grouping via GROUP BY semantics (implicit from non-aggregate expressions).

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
const EvalResult = expression.EvalResult;
const EvalError = expression.EvalError;
const key_encoding = @import("key_encoding.zig");
const orderValues = @import("limit.zig").orderValues;

const ast = @import("../ast.zig");

// ============================================================================
// Aggregate Function Types
// ============================================================================

/// Types of aggregate functions
pub const AggregateFunc = enum {
    count,
    count_star, // COUNT(*) - counts all rows
    sum,
    avg,
    min,
    max,
    collect,
};

/// An aggregate computation specification
pub const AggregateItem = struct {
    /// The aggregate function to apply
    func: AggregateFunc,
    /// Expression to aggregate (null for COUNT(*))
    expr: ?*const ast.Expression,
    /// Output slot for the result
    output_slot: u8,
    /// Whether DISTINCT is specified
    distinct: bool = false,
};

/// A grouping key specification
pub const GroupKey = struct {
    /// Expression for the grouping key
    expr: *const ast.Expression,
    /// Output slot for the group value
    output_slot: u8,
};

// ============================================================================
// Accumulator for tracking aggregate state
// ============================================================================

const Accumulator = struct {
    func: AggregateFunc,
    count: u64 = 0,
    /// Integer values summed exactly; sum() fails if this leaves i64.
    int_sum: i128 = 0,
    /// Float values summed. Any float makes sum() a float.
    float_sum: f64 = 0,
    saw_float: bool = false,
    min_val: ?EvalResult = null,
    max_val: ?EvalResult = null,
    collected: std.ArrayList(EvalResult),
    allocator: Allocator,
    distinct: bool = false,
    seen_values: std.StringHashMap(void),

    fn init(allocator: Allocator, func: AggregateFunc, distinct: bool) Accumulator {
        return .{
            .func = func,
            .collected = .empty,
            .allocator = allocator,
            .distinct = distinct,
            .seen_values = std.StringHashMap(void).init(allocator),
        };
    }

    fn deinit(self: *Accumulator) void {
        self.collected.deinit(self.allocator);
        // Free seen_values keys
        var it = self.seen_values.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
        }
        self.seen_values.deinit();
    }

    const Error = error{ OutOfMemory, TypeError };

    /// Add one value. Every aggregate but count(*) ignores null, as Cypher
    /// does: avg of [10, null, 30] is 20 and collect leaves nulls out.
    fn accumulate(self: *Accumulator, value: EvalResult) Error!void {
        if (self.func != .count_star and value.isNull()) return;

        // If DISTINCT, check for duplicate values
        if (self.distinct and !value.isNull()) {
            var key_buf: std.ArrayList(u8) = .empty;
            defer key_buf.deinit(self.allocator);
            try key_encoding.appendEvalResultKey(&key_buf, self.allocator, value);

            const key_copy = self.allocator.dupe(u8, key_buf.items) catch return error.OutOfMemory;
            const gop = self.seen_values.getOrPut(key_copy) catch {
                self.allocator.free(key_copy);
                return error.OutOfMemory;
            };

            if (gop.found_existing) {
                // Already seen this value - free the key copy and skip
                self.allocator.free(key_copy);
                return;
            }
        }

        switch (self.func) {
            .count_star => {
                self.count += 1;
            },
            .count => {
                if (!value.isNull()) {
                    self.count += 1;
                }
            },
            .sum, .avg => {
                switch (value) {
                    // An i128 holds the sum of 2^64 i64 values, far more
                    // rows than a query can produce.
                    .int_val => |i| self.int_sum += i,
                    .float_val => |f| {
                        self.float_sum += f;
                        self.saw_float = true;
                    },
                    else => return error.TypeError,
                }
                self.count += 1;
            },
            .min => {
                if (!value.isNull()) {
                    if (self.min_val) |current| {
                        if (compareValues(value, current) == .lt) {
                            self.min_val = value;
                        }
                    } else {
                        self.min_val = value;
                    }
                }
            },
            .max => {
                if (!value.isNull()) {
                    if (self.max_val) |current| {
                        if (compareValues(value, current) == .gt) {
                            self.max_val = value;
                        }
                    } else {
                        self.max_val = value;
                    }
                }
            },
            .collect => {
                try self.collected.append(self.allocator, value);
            },
        }
    }

    /// The aggregate's value. sum() of integers is an integer, and fails
    /// when it does not fit in one.
    fn result(self: *const Accumulator) error{IntegerOverflow}!EvalResult {
        return switch (self.func) {
            .count_star, .count => .{ .int_val = @intCast(self.count) },
            .sum => if (self.saw_float)
                .{ .float_val = self.float_sum + @as(f64, @floatFromInt(self.int_sum)) }
            else
                .{ .int_val = std.math.cast(i64, self.int_sum) orelse return error.IntegerOverflow },
            .avg => blk: {
                if (self.count == 0) break :blk .{ .null_val = {} };
                const total = self.float_sum + @as(f64, @floatFromInt(self.int_sum));
                break :blk .{ .float_val = total / @as(f64, @floatFromInt(self.count)) };
            },
            .min => self.min_val orelse .{ .null_val = {} },
            .max => self.max_val orelse .{ .null_val = {} },
            .collect => .{ .list_val = self.collected.items },
        };
    }
};

/// The order min and max choose by: the one ORDER BY sorts by.
///
/// Values of different types have a fixed order there, and integers and
/// floats compare by value exactly. Comparing them here as equal made the
/// answer over mixed types whichever value came first, and going through
/// f64 confused integers that differ only beyond 2^53.
fn compareValues(a: EvalResult, b: EvalResult) std.math.Order {
    return orderValues(a, b);
}

// ============================================================================
// Group state
// ============================================================================

const GroupState = struct {
    /// Group key values (for output)
    key_values: []EvalResult,
    /// Accumulators for each aggregate
    accumulators: []Accumulator,
    allocator: Allocator,

    fn init(allocator: Allocator, num_keys: usize, agg_items: []const AggregateItem) !GroupState {
        const key_values = try allocator.alloc(EvalResult, num_keys);
        @memset(key_values, .{ .null_val = {} });

        const accumulators = try allocator.alloc(Accumulator, agg_items.len);
        for (accumulators, agg_items) |*acc, item| {
            acc.* = Accumulator.init(allocator, item.func, item.distinct);
        }

        return .{
            .key_values = key_values,
            .accumulators = accumulators,
            .allocator = allocator,
        };
    }

    fn deinit(self: *GroupState) void {
        self.allocator.free(self.key_values);
        for (self.accumulators) |*acc| {
            acc.deinit();
        }
        self.allocator.free(self.accumulators);
    }
};

// ============================================================================
// Aggregate Operator
// ============================================================================

/// Aggregate operator that computes aggregate functions over groups.
pub const Aggregate = struct {
    /// Input operator
    input: Operator,
    /// Grouping keys (empty for global aggregation)
    group_keys: []const GroupKey,
    /// Aggregate items to compute
    agg_items: []const AggregateItem,
    /// Expression evaluator
    evaluator: ExpressionEvaluator,
    /// Allocator
    allocator: Allocator,
    /// Group states (key hash -> state)
    groups: std.StringHashMap(GroupState),
    /// Iterator over groups for output
    group_iterator: ?std.StringHashMap(GroupState).Iterator,
    /// Whether the input has been consumed
    consumed: bool,
    /// Global group for queries without GROUP BY
    global_group: ?GroupState,

    const Self = @This();

    /// Create a new Aggregate operator
    pub fn init(
        allocator: Allocator,
        input: Operator,
        group_keys: []const GroupKey,
        agg_items: []const AggregateItem,
    ) !*Self {
        const self = try allocator.create(Self);
        self.* = Self{
            .input = input,
            .group_keys = group_keys,
            .agg_items = agg_items,
            .evaluator = ExpressionEvaluator.init(allocator),
            .allocator = allocator,
            .groups = std.StringHashMap(GroupState).init(allocator),
            .group_iterator = null,
            .consumed = false,
            .global_group = null,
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
        .deinit = deinitOp,
    };

    fn open(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        // A plan run once per row of another (CALL { ... }) opens this
        // again; each run groups its own rows.
        if (self.consumed) self.resetGroups();

        // Open input. If draining it fails, close it here: the caller never
        // closes an operator whose open failed.
        try self.input.open(ctx);
        errdefer self.input.close(ctx);

        // Consume all input rows and accumulate
        while (true) {
            const row = try self.input.next(ctx) orelse break;
            try self.accumulateRow(row, ctx);
        }

        self.consumed = true;

        // If no groups created (empty input), create empty global group for COUNT(*)
        if (self.group_keys.len == 0 and self.global_group == null) {
            self.global_group = GroupState.init(self.allocator, 0, self.agg_items) catch {
                return OperatorError.OutOfMemory;
            };
        }
    }

    fn accumulateRow(self: *Self, row: *const Row, ctx: *const ExecutionContext) OperatorError!void {
        if (self.group_keys.len == 0) {
            // Global aggregation (no GROUP BY)
            if (self.global_group == null) {
                self.global_group = GroupState.init(self.allocator, 0, self.agg_items) catch {
                    return OperatorError.OutOfMemory;
                };
            }

            // Accumulate values for each aggregate
            for (self.agg_items, 0..) |item, i| {
                const value = if (item.expr) |e|
                    self.evaluator.evaluate(e, row, ctx) catch |err| return mapEvalError(err)
                else
                    EvalResult{ .null_val = {} }; // COUNT(*)

                self.global_group.?.accumulators[i].accumulate(value) catch |err| return accumulateFailure(ctx, item, err, value);
            }
        } else {
            // Grouped aggregation - compute group key
            var key_buf: std.ArrayList(u8) = .empty;
            defer key_buf.deinit(self.allocator);
            var key_values = self.allocator.alloc(EvalResult, self.group_keys.len) catch {
                return OperatorError.OutOfMemory;
            };
            defer self.allocator.free(key_values);

            for (self.group_keys, 0..) |gk, i| {
                const val = self.evaluator.evaluate(gk.expr, row, ctx) catch |err| {
                    return mapEvalError(err);
                };
                key_values[i] = val;
                key_encoding.appendEvalResultKey(&key_buf, self.allocator, val) catch return OperatorError.OutOfMemory;
            }

            const key_copy = self.allocator.dupe(u8, key_buf.items) catch return OperatorError.OutOfMemory;

            // Get or create group
            const gop = self.groups.getOrPut(key_copy) catch {
                self.allocator.free(key_copy);
                return OperatorError.OutOfMemory;
            };

            if (!gop.found_existing) {
                gop.value_ptr.* = GroupState.init(self.allocator, self.group_keys.len, self.agg_items) catch {
                    return OperatorError.OutOfMemory;
                };
                // Copy key values
                for (key_values, 0..) |kv, i| {
                    gop.value_ptr.key_values[i] = kv;
                }
            } else {
                self.allocator.free(key_copy);
            }

            // Accumulate values
            for (self.agg_items, 0..) |item, i| {
                const value = if (item.expr) |e|
                    self.evaluator.evaluate(e, row, ctx) catch |err| return mapEvalError(err)
                else
                    EvalResult{ .null_val = {} };

                gop.value_ptr.accumulators[i].accumulate(value) catch |err| return accumulateFailure(ctx, item, err, value);
            }
        }
    }

    fn next(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!?*Row {
        const self: *Self = @ptrCast(@alignCast(ptr));

        if (!self.consumed) return OperatorError.NotInitialized;

        if (self.group_keys.len == 0) {
            // Global aggregation - return single row
            if (self.global_group) |*group| {
                const output_row = ctx.allocRow() catch return OperatorError.OutOfMemory;
                output_row.clear();

                // Output aggregate results
                for (self.agg_items, 0..) |item, i| {
                    const result = group.accumulators[i].result() catch
                        return ctx.fail(OperatorError.EvaluationError, if (item.expr) |e| e.getLocation() else null, "Integer overflow: {s}() of these integers does not fit in a 64-bit integer", .{@tagName(item.func)});
                    output_row.setSlot(item.output_slot, resultToSlotValue(result, self.allocator) catch return OperatorError.OutOfMemory);
                }

                // Clear global group so we don't return it again
                group.deinit();
                self.global_group = null;

                return output_row;
            }
            return null;
        } else {
            // Grouped aggregation - iterate groups
            if (self.group_iterator == null) {
                self.group_iterator = self.groups.iterator();
            }

            if (self.group_iterator.?.next()) |entry| {
                const output_row = ctx.allocRow() catch return OperatorError.OutOfMemory;
                output_row.clear();

                // Output group key values
                for (self.group_keys, 0..) |gk, i| {
                    output_row.setSlot(gk.output_slot, resultToSlotValue(entry.value_ptr.key_values[i], self.allocator) catch return OperatorError.OutOfMemory);
                }

                // Output aggregate results
                for (self.agg_items, 0..) |item, i| {
                    const result = entry.value_ptr.accumulators[i].result() catch
                        return ctx.fail(OperatorError.EvaluationError, if (item.expr) |e| e.getLocation() else null, "Integer overflow: {s}() of these integers does not fit in a 64-bit integer", .{@tagName(item.func)});
                    output_row.setSlot(item.output_slot, resultToSlotValue(result, self.allocator) catch return OperatorError.OutOfMemory);
                }

                return output_row;
            }

            return null;
        }
    }

    fn close(ptr: *anyopaque, ctx: *ExecutionContext) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.input.close(ctx);
    }

    fn resetGroups(self: *Self) void {
        var it = self.groups.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit();
        }
        self.groups.clearRetainingCapacity();
        self.group_iterator = null;
        if (self.global_group) |*group| group.deinit();
        self.global_group = null;
        self.consumed = false;
    }

    fn deinitOp(ptr: *anyopaque, allocator: Allocator) void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        // Clean up groups
        var it = self.groups.iterator();
        while (it.next()) |entry| {
            allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit();
        }
        self.groups.deinit();

        if (self.global_group) |*g| {
            g.deinit();
        }

        // Clean up input
        self.input.deinit(allocator);

        // Free arrays
        allocator.free(self.group_keys);
        allocator.free(self.agg_items);

        allocator.destroy(self);
    }
};

/// Convert an EvalResult to a SlotValue
fn resultToSlotValue(result: EvalResult, allocator: Allocator) Allocator.Error!SlotValue {
    return switch (result) {
        .null_val => .{ .property = .{ .null_val = {} } },
        .node_ref => |id| .{ .node_ref = id },
        .edge_ref => |id| .{ .edge_ref = id },
        .bool_val => |b| .{ .property = .{ .bool_val = b } },
        .int_val => |i| .{ .property = .{ .int_val = i } },
        .float_val => |f| .{ .property = .{ .float_val = f } },
        .string_val => |s| .{ .property = .{ .string_val = s } },
        .bytes_val => |b| .{ .property = .{ .bytes_val = b } },
        .vector_val => |v| .{ .property = .{ .vector_val = v } },
        .span_val => |sp| .{ .property = .{ .span_val = sp } },
        .list_val, .map_val => try result.containerToSlotValue(allocator),
        .path_val => |p| .{ .path = p },
    };
}

/// An aggregate that could not take a value, described.
fn accumulateFailure(ctx: *const ExecutionContext, item: AggregateItem, err: Accumulator.Error, value: EvalResult) OperatorError {
    @branchHint(.cold);
    if (err == error.TypeError) {
        return ctx.fail(OperatorError.TypeError, if (item.expr) |e| e.getLocation() else null, "Type error: {s}() takes numbers, but was given a {s}", .{ @tagName(item.func), expression.typeName(value) });
    }
    return mapAccumulateError(err);
}

fn mapAccumulateError(err: Accumulator.Error) OperatorError {
    return switch (err) {
        error.OutOfMemory => OperatorError.OutOfMemory,
        error.TypeError => OperatorError.TypeError,
    };
}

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
// Helper to detect if an expression contains aggregate functions
// ============================================================================

/// Check if an expression contains any aggregate function calls
pub fn containsAggregate(expr: *const ast.Expression) bool {
    return switch (expr.*) {
        .function_call => |f| isAggregateFunction(f.name) or blk: {
            for (f.arguments) |arg| {
                if (containsAggregate(arg)) break :blk true;
            }
            break :blk false;
        },
        .binary => |b| containsAggregate(b.left) or containsAggregate(b.right),
        .unary => |u| containsAggregate(u.operand),
        .property_access => |p| containsAggregate(p.object),
        .label_test => |t| containsAggregate(t.subject),
        .list => |l| for (l.elements) |e| {
            if (containsAggregate(e)) break true;
        } else false,
        .map => |m| for (m.entries) |e| {
            if (containsAggregate(e.value)) break true;
        } else false,
        .index => |i| containsAggregate(i.object) or containsAggregate(i.index),
        .slice => |s| containsAggregate(s.object) or
            (if (s.from) |f| containsAggregate(f) else false) or
            (if (s.to) |t| containsAggregate(t) else false),
        .case_expr => |c| blk: {
            if (c.subject) |subject| {
                if (containsAggregate(subject)) break :blk true;
            }
            for (c.branches) |branch| {
                if (containsAggregate(branch.when) or containsAggregate(branch.then)) break :blk true;
            }
            if (c.else_expr) |e| break :blk containsAggregate(e);
            break :blk false;
        },
        .comprehension => |c| containsAggregate(c.list) or
            (if (c.where) |w| containsAggregate(w) else false) or
            (if (c.map) |m| containsAggregate(m) else false),
        .reduce => |r| containsAggregate(r.initial) or containsAggregate(r.list) or containsAggregate(r.expression),
        .map_projection => |m| for (m.entries) |e| {
            if (e.value) |v| if (containsAggregate(v)) break true;
        } else false,
        // Its WHERE and value belong to its own matches, not to the rows
        // being grouped.
        .subquery => false,
        else => false,
    };
}

/// Check if a function name is an aggregate function
pub fn isAggregateFunction(name: []const u8) bool {
    const agg_names = [_][]const u8{ "count", "sum", "avg", "min", "max", "collect" };
    for (agg_names) |agg| {
        if (std.ascii.eqlIgnoreCase(name, agg)) return true;
    }
    return false;
}

/// Parse aggregate function name to enum
pub fn parseAggregateFunc(name: []const u8) ?AggregateFunc {
    if (std.ascii.eqlIgnoreCase(name, "count")) return .count;
    if (std.ascii.eqlIgnoreCase(name, "sum")) return .sum;
    if (std.ascii.eqlIgnoreCase(name, "avg")) return .avg;
    if (std.ascii.eqlIgnoreCase(name, "min")) return .min;
    if (std.ascii.eqlIgnoreCase(name, "max")) return .max;
    if (std.ascii.eqlIgnoreCase(name, "collect")) return .collect;
    return null;
}

// ============================================================================
// Tests
// ============================================================================

test "Aggregate basic structure" {
    const vtable = Aggregate.vtable;
    try std.testing.expect(@TypeOf(vtable.open) != void);
    try std.testing.expect(@TypeOf(vtable.next) != void);
    try std.testing.expect(@TypeOf(vtable.close) != void);
    try std.testing.expect(@TypeOf(vtable.deinit) != void);
}

test "isAggregateFunction" {
    try std.testing.expect(isAggregateFunction("count"));
    try std.testing.expect(isAggregateFunction("COUNT"));
    try std.testing.expect(isAggregateFunction("Sum"));
    try std.testing.expect(isAggregateFunction("avg"));
    try std.testing.expect(isAggregateFunction("min"));
    try std.testing.expect(isAggregateFunction("max"));
    try std.testing.expect(isAggregateFunction("collect"));
    try std.testing.expect(!isAggregateFunction("id"));
    try std.testing.expect(!isAggregateFunction("coalesce"));
}

test "parseAggregateFunc" {
    try std.testing.expectEqual(AggregateFunc.count, parseAggregateFunc("count").?);
    try std.testing.expectEqual(AggregateFunc.sum, parseAggregateFunc("SUM").?);
    try std.testing.expectEqual(AggregateFunc.avg, parseAggregateFunc("Avg").?);
    try std.testing.expect(parseAggregateFunc("unknown") == null);
}

test "Accumulator count" {
    const allocator = std.testing.allocator;
    var acc = Accumulator.init(allocator, .count, false);
    defer acc.deinit();

    try acc.accumulate(.{ .int_val = 1 });
    try acc.accumulate(.{ .int_val = 2 });
    try acc.accumulate(.{ .null_val = {} });
    try acc.accumulate(.{ .int_val = 3 });

    const result = try acc.result();
    try std.testing.expectEqual(@as(i64, 3), result.int_val);
}

test "Accumulator sum" {
    const allocator = std.testing.allocator;
    var acc = Accumulator.init(allocator, .sum, false);
    defer acc.deinit();

    try acc.accumulate(.{ .int_val = 10 });
    try acc.accumulate(.{ .int_val = 20 });
    try acc.accumulate(.{ .float_val = 5.5 });

    const result = try acc.result();
    try std.testing.expectApproxEqAbs(@as(f64, 35.5), result.float_val, 0.001);
}

test "Accumulator sum of integers is an exact integer" {
    const allocator = std.testing.allocator;
    var acc = Accumulator.init(allocator, .sum, false);
    defer acc.deinit();

    try acc.accumulate(.{ .int_val = 9007199254740993 }); // 2^53 + 1
    try acc.accumulate(.{ .int_val = 10 });
    try acc.accumulate(.{ .null_val = {} });
    try std.testing.expectEqual(@as(i64, 9007199254741003), (try acc.result()).int_val);

    try acc.accumulate(.{ .int_val = std.math.maxInt(i64) });
    try std.testing.expectError(error.IntegerOverflow, acc.result());
    try std.testing.expectError(error.TypeError, acc.accumulate(.{ .string_val = "x" }));
}

test "Accumulator skips nulls" {
    const allocator = std.testing.allocator;
    var avg = Accumulator.init(allocator, .avg, false);
    defer avg.deinit();
    try avg.accumulate(.{ .int_val = 10 });
    try avg.accumulate(.{ .null_val = {} });
    try avg.accumulate(.{ .int_val = 30 });
    try std.testing.expectApproxEqAbs(@as(f64, 20.0), (try avg.result()).float_val, 0.001);

    var collect = Accumulator.init(allocator, .collect, false);
    defer collect.deinit();
    try collect.accumulate(.{ .null_val = {} });
    try collect.accumulate(.{ .int_val = 1 });
    try std.testing.expectEqual(@as(usize, 1), (try collect.result()).list_val.len);

    var empty_avg = Accumulator.init(allocator, .avg, false);
    defer empty_avg.deinit();
    try empty_avg.accumulate(.{ .null_val = {} });
    try std.testing.expect((try empty_avg.result()) == .null_val);

    var empty_sum = Accumulator.init(allocator, .sum, false);
    defer empty_sum.deinit();
    try std.testing.expectEqual(@as(i64, 0), (try empty_sum.result()).int_val);
}

test "Accumulator avg" {
    const allocator = std.testing.allocator;
    var acc = Accumulator.init(allocator, .avg, false);
    defer acc.deinit();

    try acc.accumulate(.{ .int_val = 10 });
    try acc.accumulate(.{ .int_val = 20 });
    try acc.accumulate(.{ .int_val = 30 });

    const result = try acc.result();
    try std.testing.expectApproxEqAbs(@as(f64, 20.0), result.float_val, 0.001);
}

test "Accumulator min/max" {
    const allocator = std.testing.allocator;

    var min_acc = Accumulator.init(allocator, .min, false);
    defer min_acc.deinit();

    var max_acc = Accumulator.init(allocator, .max, false);
    defer max_acc.deinit();

    try min_acc.accumulate(.{ .int_val = 30 });
    try min_acc.accumulate(.{ .int_val = 10 });
    try min_acc.accumulate(.{ .int_val = 20 });

    try max_acc.accumulate(.{ .int_val = 30 });
    try max_acc.accumulate(.{ .int_val = 10 });
    try max_acc.accumulate(.{ .int_val = 20 });

    try std.testing.expectEqual(@as(i64, 10), (try min_acc.result()).int_val);
    try std.testing.expectEqual(@as(i64, 30), (try max_acc.result()).int_val);
}

test "Accumulator collect" {
    const allocator = std.testing.allocator;
    var acc = Accumulator.init(allocator, .collect, false);
    defer acc.deinit();

    try acc.accumulate(.{ .int_val = 1 });
    try acc.accumulate(.{ .int_val = 2 });
    try acc.accumulate(.{ .int_val = 3 });

    const result = try acc.result();
    try std.testing.expectEqual(@as(usize, 3), result.list_val.len);
}

test "Accumulator collect preserves values" {
    const allocator = std.testing.allocator;
    var acc = Accumulator.init(allocator, .collect, false);
    defer acc.deinit();

    try acc.accumulate(.{ .int_val = 10 });
    try acc.accumulate(.{ .string_val = "hello" });
    try acc.accumulate(.{ .bool_val = true });
    try acc.accumulate(.{ .float_val = 2.5 });

    const result = try acc.result();
    try std.testing.expectEqual(@as(usize, 4), result.list_val.len);
    try std.testing.expectEqual(@as(i64, 10), result.list_val[0].int_val);
    try std.testing.expectEqualStrings("hello", result.list_val[1].string_val);
    try std.testing.expectEqual(true, result.list_val[2].bool_val);
    try std.testing.expectApproxEqAbs(@as(f64, 2.5), result.list_val[3].float_val, 0.001);
}

test "Accumulator DISTINCT keeps long shared-prefix strings distinct" {
    const allocator = std.testing.allocator;
    var acc = Accumulator.init(allocator, .count, true);
    defer acc.deinit();

    const prefix_len: usize = 1300;
    var s1 = try allocator.alloc(u8, prefix_len + 1);
    defer allocator.free(s1);
    var s2 = try allocator.alloc(u8, prefix_len + 1);
    defer allocator.free(s2);
    @memset(s1[0..prefix_len], 'a');
    @memset(s2[0..prefix_len], 'a');
    s1[prefix_len] = 'x';
    s2[prefix_len] = 'y';

    try acc.accumulate(.{ .string_val = s1 });
    try acc.accumulate(.{ .string_val = s2 });

    const result = try acc.result();
    try std.testing.expectEqual(@as(i64, 2), result.int_val);
}

test "resultToSlotValue converts list" {
    const allocator = std.testing.allocator;

    const items = [_]EvalResult{
        .{ .int_val = 100 },
        .{ .string_val = "test" },
    };
    const list_result = EvalResult{ .list_val = &items };

    const slot = try resultToSlotValue(list_result, allocator);
    defer allocator.free(slot.asProperty().?.list_val);

    const prop = slot.asProperty().?;
    try std.testing.expectEqual(@as(usize, 2), prop.list_val.len);
    try std.testing.expectEqual(@as(i64, 100), prop.list_val[0].int_val);
    try std.testing.expectEqualStrings("test", prop.list_val[1].string_val);
}

test "resultToSlotValue converts vector" {
    const vec = [_]f32{ 0.1, 0.2, 0.3, 0.4 };
    const vec_result = EvalResult{ .vector_val = &vec };

    const slot = try resultToSlotValue(vec_result, std.testing.allocator);

    const prop = slot.asProperty().?;
    try std.testing.expectEqual(@as(usize, 4), prop.vector_val.len);
    try std.testing.expectApproxEqAbs(@as(f32, 0.1), prop.vector_val[0], 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 0.4), prop.vector_val[3], 0.001);
}

test "resultToSlotValue converts map" {
    const allocator = std.testing.allocator;

    const entries = [_]EvalResult.MapEntry{
        .{ .key = "key1", .value = .{ .int_val = 1 } },
    };
    const map_result = EvalResult{ .map_val = &entries };

    const slot = try resultToSlotValue(map_result, allocator);
    defer allocator.free(slot.asProperty().?.map_val);

    const prop = slot.asProperty().?;
    try std.testing.expectEqual(@as(usize, 1), prop.map_val.len);
    try std.testing.expectEqualStrings("key1", prop.map_val[0].key);
    try std.testing.expectEqual(@as(i64, 1), prop.map_val[0].value.int_val);
}
