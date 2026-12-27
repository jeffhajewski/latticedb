//! Variable-length expand operator for multi-hop edge traversal.
//!
//! Traverses edges from input nodes with variable path lengths.
//! Supports patterns like (a)-[*1..3]->(b) for 1 to 3 hops.

const std = @import("std");
const Allocator = std.mem.Allocator;

const executor = @import("../executor.zig");
const Operator = executor.Operator;
const OperatorError = executor.OperatorError;
const Row = executor.Row;
const ExecutionContext = executor.ExecutionContext;

const core_types = @import("../../core/types.zig");
const types = core_types;
const NodeId = core_types.NodeId;
const EdgeId = core_types.EdgeId;

const edge_mod = @import("../../graph/edge.zig");
const ast = @import("../ast.zig");
const expression = @import("../expression.zig");
const EvalResult = expression.EvalResult;
const ExpressionEvaluator = expression.ExpressionEvaluator;
const filter_ops = @import("filter.zig");

const symbols = @import("../../graph/symbols.zig");
const SymbolId = symbols.SymbolId;

const database_mod = @import("../../storage/database.zig");
const Database = database_mod.Database;

const expand_ops = @import("expand.zig");
const ExpandDirection = expand_ops.ExpandDirection;
const EdgeConstraints = expand_ops.EdgeConstraints;
const fetchEdgeRefs = expand_ops.fetchEdgeRefs;

// ============================================================================
// Path Frame for DFS traversal
// ============================================================================

/// One node on the path being walked, with the edges still to try from it.
const PathFrame = struct {
    /// Node at this position in the path
    node_id: NodeId,
    /// Hops from the source to this node
    depth: u32,
    /// The edge that led here, null for the source
    via_edge: ?EdgeId,
    /// Edges leaving the node, when the direction reads them
    outgoing_edges: ?[]edge_mod.EdgeRef = null,
    /// Edges entering the node, when the direction reads them
    incoming_edges: ?[]edge_mod.EdgeRef = null,
    outgoing_index: usize = 0,
    incoming_index: usize = 0,

    fn deinit(self: *PathFrame, edge_allocator: Allocator) void {
        if (self.outgoing_edges) |edges| {
            edge_allocator.free(edges);
            self.outgoing_edges = null;
        }
        if (self.incoming_edges) |edges| {
            edge_allocator.free(edges);
            self.incoming_edges = null;
        }
    }
};

/// Queue entry for O(V + E) BFS distinct reachability mode.
const BfsEntry = struct {
    node_id: NodeId,
    depth: u32,
};

// ============================================================================
// Variable-Length Expand Operator
// ============================================================================

/// Expand operator for variable-length path traversal.
///
/// Matches Cypher's semantics: every path from the source whose length lies
/// within the hop bounds, using each relationship at most once per path.
/// Nodes may repeat, so a path can come back through a node it has visited,
/// including the source. Each path is one result, so a node reachable by two
/// paths is returned twice.
///
/// There is no hop cap. An unbounded pattern ends because a path cannot use
/// more relationships than exist, but the number of paths can grow
/// exponentially with the size of a dense graph, so unbounded patterns over
/// large, highly connected graphs can be slow.
pub const VariableLengthExpand = struct {
    /// Input operator providing source nodes
    input: Operator,
    /// Slot containing the source node ID
    source_slot: u8,
    /// Slot to output the target node ID
    target_slot: u8,
    /// Types, uniqueness and expand-into rules for the pattern
    constraints: EdgeConstraints,
    /// Direction to traverse
    direction: ExpandDirection,
    /// Database reference for txn-aware traversal
    database: *Database,
    /// Minimum hops (inclusive)
    min_hops: u32,
    /// Maximum hops (inclusive), null means unbounded
    max_hops: ?u32,
    /// Where to put the ids of the path's edges, as a list, when a later
    /// relationship of the same MATCH must not reuse them. Null otherwise,
    /// which keeps the list's allocation off every other pattern.
    path_slot: ?u8 = null,

    /// Current input row being processed
    current_input: ?*Row,
    /// The far end the path must reach, when the target slot is bound
    bound_target: ?NodeId,
    /// The path being walked, source first
    path_stack: std.ArrayList(PathFrame),
    /// Edges on the current path
    used_edges: std.AutoHashMapUnmanaged(EdgeId, void),
    /// Output row
    output_row: ?*Row,
    /// A zero-hop match of the source waiting to be returned
    pending_result: ?NodeId,
    /// Whether opened
    opened: bool,
    /// Allocator
    allocator: Allocator,
    /// Where to put the walk that reached each result, as a path from the
    /// source to the target, for a named path. Null when nothing needs it.
    walk_slot: ?u8 = null,
    /// Where to put the relationships of the path, as a list, for the
    /// relationship's variable (`-[r*1..3]->`). Null when it has none.
    rels_slot: ?u8 = null,
    /// True when the planner traverses a variable-length pattern right-to-left
    /// so `rels_slot` and `walk_slot` emit relationships and nodes in the
    /// left-to-right AST orientation.
    reverse_walk_output: bool = false,
    /// True when downstream `RETURN DISTINCT` / `WITH DISTINCT` only depends
    /// on distinct reachable `target_slot` values per input row, enabling
    /// O(V + E) BFS reachability instead of exponential DFS walk enumeration.
    unique_targets_per_input: bool = false,
    /// BFS frontier queue used when `unique_targets_per_input` is true.
    bfs_queue: std.ArrayList(BfsEntry) = .empty,
    /// Next entry in `bfs_queue` whose incident edges need expansion.
    bfs_expand_head: usize = 0,
    /// Next entry in `bfs_queue` to check for emission.
    bfs_emit_head: usize = 0,
    /// Source node ID of the active BFS for the current input row.
    bfs_source_id: NodeId = 0,
    /// Visited target nodes for the current input row in BFS mode.
    visited_nodes: std.AutoHashMapUnmanaged(NodeId, void) = .{},
    /// Optional point-in-time `AS OF` expression pruning expired edges and
    /// intermediate nodes inline during variable-length traversal.
    as_of_expr: ?*const ast.Expression = null,
    temporal_keys: filter_ops.TemporalKeys = .{},
    active_as_of_ms: ?i64 = null,
    eval_arena: std.heap.ArenaAllocator,

    const Self = @This();

    /// Create a new VariableLengthExpand operator
    pub fn init(
        allocator: Allocator,
        input: Operator,
        source_slot: u8,
        target_slot: u8,
        constraints: EdgeConstraints,
        direction: ExpandDirection,
        database: *Database,
        min_hops: u32,
        max_hops: ?u32,
    ) !*Self {
        const self = try allocator.create(Self);
        self.* = Self{
            .input = input,
            .source_slot = source_slot,
            .target_slot = target_slot,
            .constraints = constraints,
            .direction = direction,
            .database = database,
            .min_hops = min_hops,
            .max_hops = max_hops,
            .current_input = null,
            .bound_target = null,
            .path_stack = .empty,
            .used_edges = .{},
            .output_row = null,
            .pending_result = null,
            .opened = false,
            .allocator = allocator,
            .eval_arena = std.heap.ArenaAllocator.init(allocator),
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

        // Allocate output row
        self.output_row = ctx.allocRow() catch return OperatorError.OutOfMemory;

        // Open input operator
        try self.input.open(ctx);
        errdefer self.input.close(ctx);
        try self.constraints.resolvePending(self.database, ctx);
        if (self.as_of_expr != null) {
            self.temporal_keys = try filter_ops.TemporalKeys.resolve(self.database, ctx);
        }
        self.opened = true;
    }

    fn next(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!?*Row {
        const self: *Self = @ptrCast(@alignCast(ptr));

        if (!self.opened) return OperatorError.NotInitialized;

        if (self.unique_targets_per_input) {
            while (true) {
                if (try self.nextBfsTarget(ctx)) |target_id| {
                    return self.emitResult(ctx, target_id);
                }
                self.resetTraversal();
                self.current_input = try self.input.next(ctx) orelse return null;
                try self.startTraversal(ctx);
            }
        }

        while (true) {
            if (self.pending_result) |target_id| {
                self.pending_result = null;
                return self.emitResult(ctx, target_id);
            }

            if (self.path_stack.items.len == 0) {
                // Need a new input row
                self.resetTraversal();
                self.current_input = try self.input.next(ctx) orelse return null;
                try self.startTraversal(ctx);
                continue;
            }

            if (try self.step(ctx)) |target_id| {
                return self.emitResult(ctx, target_id);
            }
        }
    }

    /// Advance O(V + E) BFS reachability until the next distinct matching
    /// target node is ready, or return null when the current input row's
    /// frontier is exhausted.
    fn nextBfsTarget(self: *Self, ctx: *ExecutionContext) OperatorError!?NodeId {
        while (true) {
            while (self.bfs_emit_head < self.bfs_queue.items.len) {
                const entry = self.bfs_queue.items[self.bfs_emit_head];
                self.bfs_emit_head += 1;
                if (entry.depth >= self.min_hops and self.reachesTarget(entry.node_id)) {
                    if (self.bound_target != null) {
                        self.bfs_emit_head = self.bfs_queue.items.len;
                        self.bfs_expand_head = self.bfs_queue.items.len;
                    }
                    return entry.node_id;
                }
            }

            if (self.bfs_expand_head >= self.bfs_queue.items.len) return null;

            const curr = self.bfs_queue.items[self.bfs_expand_head];
            self.bfs_expand_head += 1;

            // If `bfs_source_id` was re-discovered via a directed cycle at
            // depth >= 1 (when `min_hops == 1`), its outgoing/incoming edges
            // were already expanded at depth 0.
            if (curr.depth > 0 and curr.node_id == self.bfs_source_id) continue;

            const can_extend = if (self.max_hops) |max| curr.depth < max else true;
            if (!can_extend) continue;

            const incoming = switch (self.direction) {
                .outgoing => false,
                .incoming => true,
                .both => unreachable,
            };
            const edges = try fetchEdgeRefs(self.database, ctx, curr.node_id, self.constraints.types, incoming);
            defer self.database.allocator.free(edges);

            const next_depth = curr.depth + 1;
            const scratch = self.eval_arena.allocator();
            for (edges) |edge| {
                if (!self.constraints.acceptsType(edge.edge_type)) continue;
                const neighbor = if (incoming) edge.source else edge.target;
                if (self.active_as_of_ms) |as_of_ms| {
                    if (!try self.temporal_keys.edgeValid(self.database, ctx, scratch, edge.id, as_of_ms)) continue;
                    if (!try self.temporal_keys.nodeValid(self.database, ctx, scratch, neighbor, as_of_ms)) continue;
                }
                const gop = self.visited_nodes.getOrPut(self.allocator, neighbor) catch return OperatorError.OutOfMemory;
                if (gop.found_existing) continue;
                self.bfs_queue.append(self.allocator, .{
                    .node_id = neighbor,
                    .depth = next_depth,
                }) catch {
                    _ = self.visited_nodes.remove(neighbor);
                    return OperatorError.OutOfMemory;
                };
            }
        }
    }

    /// Advance the walk by one edge, or retreat one node when the deepest
    /// one has nothing left to try. Returns a node to emit, if the step
    /// reached one that matches.
    fn step(self: *Self, ctx: *ExecutionContext) OperatorError!?NodeId {
        const top = &self.path_stack.items[self.path_stack.items.len - 1];
        const input_row = self.current_input orelse return OperatorError.NotInitialized;

        const can_extend = if (self.max_hops) |max| top.depth < max else true;
        if (can_extend) {
            if (top.outgoing_edges == null and top.incoming_edges == null) {
                try self.loadEdges(ctx, top);
            }
            if (try self.nextCandidate(ctx, top, input_row)) |candidate| {
                const new_depth = top.depth + 1;
                self.used_edges.put(self.allocator, candidate.edge_id, {}) catch return OperatorError.OutOfMemory;
                self.path_stack.append(self.allocator, .{
                    .node_id = candidate.node_id,
                    .depth = new_depth,
                    .via_edge = candidate.edge_id,
                }) catch {
                    _ = self.used_edges.remove(candidate.edge_id);
                    return OperatorError.OutOfMemory;
                };
                if (new_depth >= self.min_hops and self.reachesTarget(candidate.node_id)) {
                    return candidate.node_id;
                }
                return null;
            }
        }

        // Nothing more from this node: step back.
        var frame = self.path_stack.pop().?;
        if (frame.via_edge) |edge_id| _ = self.used_edges.remove(edge_id);
        frame.deinit(self.database.allocator);
        return null;
    }

    const Candidate = struct { edge_id: EdgeId, node_id: NodeId };

    /// The next edge from `frame` the path may take.
    fn nextCandidate(self: *Self, ctx: *ExecutionContext, frame: *PathFrame, input_row: *const Row) OperatorError!?Candidate {
        const scratch = self.eval_arena.allocator();
        if (frame.outgoing_edges) |edges| {
            while (frame.outgoing_index < edges.len) {
                const edge = edges[frame.outgoing_index];
                frame.outgoing_index += 1;
                if (!self.usable(edge, input_row)) continue;
                if (self.active_as_of_ms) |as_of_ms| {
                    if (!try self.temporal_keys.edgeValid(self.database, ctx, scratch, edge.id, as_of_ms)) continue;
                    if (!try self.temporal_keys.nodeValid(self.database, ctx, scratch, edge.target, as_of_ms)) continue;
                }
                return .{ .edge_id = edge.id, .node_id = edge.target };
            }
        }
        if (frame.incoming_edges) |edges| {
            while (frame.incoming_index < edges.len) {
                const edge = edges[frame.incoming_index];
                frame.incoming_index += 1;
                if (!self.usable(edge, input_row)) continue;
                // An undirected walk sees a self-loop from both ends; it is
                // one relationship, taken once, from the outgoing side.
                if (self.direction == .both and edge.source == edge.target) continue;
                if (self.active_as_of_ms) |as_of_ms| {
                    if (!try self.temporal_keys.edgeValid(self.database, ctx, scratch, edge.id, as_of_ms)) continue;
                    if (!try self.temporal_keys.nodeValid(self.database, ctx, scratch, edge.source, as_of_ms)) continue;
                }
                return .{ .edge_id = edge.id, .node_id = edge.source };
            }
        }
        return null;
    }

    fn usable(self: *Self, edge: edge_mod.EdgeRef, input_row: *const Row) bool {
        if (!self.constraints.acceptsType(edge.edge_type)) return false;
        if (self.used_edges.contains(edge.id)) return false;
        if (self.constraints.usedEarlier(input_row, edge.id)) return false;
        return true;
    }

    fn reachesTarget(self: *const Self, node_id: NodeId) bool {
        const want = self.bound_target orelse return true;
        return want == node_id;
    }

    fn loadEdges(self: *Self, ctx: *ExecutionContext, frame: *PathFrame) OperatorError!void {
        const t = self.constraints.types;
        switch (self.direction) {
            .outgoing => frame.outgoing_edges = try fetchEdgeRefs(self.database, ctx, frame.node_id, t, false),
            .incoming => frame.incoming_edges = try fetchEdgeRefs(self.database, ctx, frame.node_id, t, true),
            .both => {
                frame.outgoing_edges = try fetchEdgeRefs(self.database, ctx, frame.node_id, t, false);
                frame.incoming_edges = try fetchEdgeRefs(self.database, ctx, frame.node_id, t, true);
            },
        }
    }

    fn emitResult(self: *Self, ctx: *ExecutionContext, target_id: NodeId) OperatorError!?*Row {
        const output_row = self.output_row orelse return null;
        const input_row = self.current_input orelse return null;

        // Copy ALL populated slots from input (preserves multi-hop chain)
        output_row.clear();
        output_row.copyFrom(input_row);

        // Set target node
        output_row.setSlot(self.target_slot, .{ .node_ref = target_id });

        if (self.path_slot) |slot| {
            // The row may be kept (sorted, collected), so the list lives in
            // the row arena, for the rest of the query. The source frame has
            // no edge; every frame after it arrived by one.
            const frames = self.path_stack.items;
            const hops = if (frames.len > 0) frames.len - 1 else 0;
            const ids = ctx.row_arena.allocator().alloc(types.PropertyValue, hops) catch return OperatorError.OutOfMemory;
            for (frames[frames.len - hops ..], ids) |frame, *id| {
                id.* = .{ .int_val = @bitCast(frame.via_edge.?) };
            }
            output_row.setSlot(slot, .{ .property = .{ .list_val = ids } });
        }

        if (self.rels_slot) |slot| {
            // Kept with the row, like the path's edge ids above.
            const frames = self.path_stack.items;
            const hops = if (frames.len > 0) frames.len - 1 else 0;
            const arena = ctx.row_arena.allocator();
            const rels = arena.alloc(EvalResult, hops) catch return OperatorError.OutOfMemory;
            if (self.reverse_walk_output) {
                for (0..hops) |idx| {
                    rels[idx] = .{ .edge_ref = frames[frames.len - 1 - idx].via_edge.? };
                }
            } else {
                for (frames[frames.len - hops ..], rels) |frame, *rel| {
                    rel.* = .{ .edge_ref = frame.via_edge.? };
                }
            }
            const list = arena.create(EvalResult) catch return OperatorError.OutOfMemory;
            list.* = .{ .list_val = rels };
            output_row.setSlot(slot, .{ .value = list });
        }

        if (self.walk_slot) |slot| {
            const walk = self.currentWalk() catch return OperatorError.OutOfMemory;
            output_row.setSlot(slot, .{ .path = walk });
        }

        return output_row;
    }

    /// The walk on the stack, from the source to the deepest node.
    fn currentWalk(self: *Self) error{OutOfMemory}!*const executor.Path {
        const frames = self.path_stack.items;
        const nodes = try self.allocator.alloc(NodeId, frames.len);
        const edges = try self.allocator.alloc(EdgeId, frames.len -| 1);
        if (self.reverse_walk_output) {
            for (0..frames.len) |i| {
                nodes[i] = frames[frames.len - 1 - i].node_id;
            }
            for (0..edges.len) |i| {
                edges[i] = frames[frames.len - 1 - i].via_edge.?;
            }
        } else {
            for (frames, 0..) |frame, i| {
                nodes[i] = frame.node_id;
                if (i > 0) edges[i - 1] = frame.via_edge.?;
            }
        }
        const path = try self.allocator.create(executor.Path);
        path.* = .{ .nodes = nodes, .edges = edges };
        return path;
    }

    fn startTraversal(self: *Self, ctx: *ExecutionContext) OperatorError!void {
        const input_row = self.current_input orelse return;
        const source_val = input_row.getSlot(self.source_slot) orelse return OperatorError.UnboundVariable;
        // A null end, as an OPTIONAL MATCH that found nothing leaves, matches
        // no path: the walk is not started and the next input row is taken.
        if (source_val.isNull() or self.constraints.targetIsNull(input_row, self.target_slot)) return;
        const source_id = source_val.asNodeId() orelse return OperatorError.TypeError;
        self.bound_target = try self.constraints.boundTarget(input_row, self.target_slot);

        if (self.as_of_expr) |expr| {
            const scratch = self.eval_arena.allocator();
            var evaluator = ExpressionEvaluator.init(scratch);
            const ts = (try filter_ops.evaluateTemporalAsOfMs(&evaluator, expr, input_row, ctx)) orelse return;
            if (!try self.temporal_keys.nodeValid(self.database, ctx, scratch, source_id, ts)) return;
            if (self.bound_target) |bt| {
                if (!try self.temporal_keys.nodeValid(self.database, ctx, scratch, bt, ts)) return;
            }
            self.active_as_of_ms = ts;
        }

        if (self.unique_targets_per_input) {
            self.bfs_source_id = source_id;
            self.bfs_queue.append(self.allocator, .{
                .node_id = source_id,
                .depth = 0,
            }) catch return OperatorError.OutOfMemory;
            self.bfs_expand_head = 0;
            if (self.min_hops == 0) {
                self.visited_nodes.put(self.allocator, source_id, {}) catch return OperatorError.OutOfMemory;
                self.bfs_emit_head = 0;
            } else {
                // Leave `source_id` unvisited at depth 0 so a directed cycle
                // of length >= 1 can still reach and emit `source_id` once.
                self.bfs_emit_head = 1;
            }
            return;
        }

        // Zero-hop quantifiers include the source node itself.
        if (self.min_hops == 0 and self.reachesTarget(source_id)) {
            self.pending_result = source_id;
        }

        self.path_stack.append(self.allocator, .{
            .node_id = source_id,
            .depth = 0,
            .via_edge = null,
        }) catch return OperatorError.OutOfMemory;
    }

    fn resetTraversal(self: *Self) void {
        for (self.path_stack.items) |*frame| {
            frame.deinit(self.database.allocator);
        }
        self.path_stack.clearRetainingCapacity();
        self.used_edges.clearRetainingCapacity();
        self.bfs_queue.clearRetainingCapacity();
        self.bfs_expand_head = 0;
        self.bfs_emit_head = 0;
        self.visited_nodes.clearRetainingCapacity();
        self.pending_result = null;
        self.bound_target = null;
        self.active_as_of_ms = null;
        _ = self.eval_arena.reset(.retain_capacity);
    }

    fn close(ptr: *anyopaque, ctx: *ExecutionContext) void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        self.resetTraversal();

        if (self.opened) {
            self.input.close(ctx);
            self.opened = false;
        }
    }

    fn deinitOp(ptr: *anyopaque, allocator: Allocator) void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        for (self.path_stack.items) |*frame| {
            frame.deinit(self.database.allocator);
        }
        self.path_stack.deinit(self.allocator);
        self.used_edges.deinit(self.allocator);
        self.bfs_queue.deinit(self.allocator);
        self.visited_nodes.deinit(self.allocator);
        self.eval_arena.deinit();

        // Deinit input operator
        self.input.deinit(allocator);

        allocator.destroy(self);
    }
};

// ============================================================================
// Tests
// ============================================================================

test "VariableLengthExpand basic structure" {
    // Verify vtable is properly structured
    const vtable = VariableLengthExpand.vtable;
    try std.testing.expect(@TypeOf(vtable.open) != void);
    try std.testing.expect(@TypeOf(vtable.next) != void);
    try std.testing.expect(@TypeOf(vtable.close) != void);
    try std.testing.expect(@TypeOf(vtable.deinit) != void);
}
