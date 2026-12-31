//! Built-in procedures for `CALL name(...) [YIELD ...]`:
//!
//! Catalog & Observability:
//! - `db.labels()` -> `label`
//! - `db.relationshipTypes()` -> `relationshipType`
//! - `db.propertyKeys()` -> `propertyKey`
//! - `db.indexes()` -> `type`, `entityType`, `labelOrType`, `property`, `encoding`
//! - `db.metrics()` -> `name`, `category`, `value`
//!
//! Graph Algorithms & GraphRAG Context Retrieval:
//! - `algo.ppr(seeds[, options])` -> `node`, `nodeId`, `score`, `hop`, `isSeed`
//! - `algo.shortestPath(source, target[, options])` -> `step`, `node`, `nodeId`, `edge`, `edgeId`, `relationshipType`
//! - `algo.pageRank([options])` -> `node`, `nodeId`, `score`, `rank`
//! - `algo.louvain([options])` -> `node`, `nodeId`, `communityId`, `communitySize`, `modularity`
//! - `algo.leiden([options])` -> `node`, `nodeId`, `communityId`, `communitySize`, `modularity`
//! - `algo.wcc([options])` -> `node`, `nodeId`, `componentId`, `componentSize`
//! - `algo.degree([options])` -> `node`, `nodeId`, `inDegree`, `outDegree`, `degree`
//! - `algo.hierarchy.refresh([options])` -> `levelsBuilt`, `communitiesCreated`, `communitiesUpdated`, `communitiesUnchanged`, `communitiesRemoved`, `modularity`
//! - `algo.hierarchy.dirty([options])` -> `node`, `nodeId`, `communityKey`, `level`, `memberCount`, `summary`
//! - `db.retrieveContext(queryText[, options])` -> `rank`, `node`, `nodeId`, `score`, `hop`, `isSeed`, `renderedText`, `estimatedTokens`

const std = @import("std");
const Allocator = std.mem.Allocator;

const ast = @import("../ast.zig");
const executor = @import("../executor.zig");
const Operator = executor.Operator;
const OperatorError = executor.OperatorError;
const Row = executor.Row;
const SlotValue = executor.SlotValue;
const ExecutionContext = executor.ExecutionContext;

const expression_mod = @import("../expression.zig");
const ExpressionEvaluator = expression_mod.ExpressionEvaluator;
const EvalResult = expression_mod.EvalResult;
const EvalError = expression_mod.EvalError;

const core_types = @import("../../core/types.zig");
const NodeId = core_types.NodeId;
const EdgeId = core_types.EdgeId;

const database_mod = @import("../../storage/database.zig");
const Database = database_mod.Database;
const property_index_mod = @import("../../graph/property_index.zig");
const fts_catalog_mod = @import("../../fts/catalog.zig");
const symbols = @import("../../graph/symbols.zig");
const context_mod = @import("../../graph/context.zig");
const search_mod = @import("../../graph/search.zig");
const analytics_mod = @import("../../graph/analytics.zig");
const community_hierarchy_mod = @import("../../graph/community_hierarchy.zig");
const expand_ops = @import("expand.zig");

/// The procedures a query can CALL, their names and columns.
pub const Procedure = @import("../procedures.zig").Procedure;

const AnswerRows = std.ArrayList([]const SlotValue);

/// Calls a procedure for each input row and passes on the input row once per
/// row of the procedure's answer, with the columns asked for in their slots.
/// Zero-argument catalog/metrics procedures compute once and reuse their rows;
/// parameterized graph/GraphRAG procedures evaluate arguments per input row.
pub const ProcedureCall = struct {
    input: Operator,
    procedure: Procedure,
    arguments: []const *ast.Expression,
    /// For each column of the procedure, the slot it goes to, or null when
    /// it was not asked for.
    column_slots: []const ?u8,
    database: *Database,
    allocator: Allocator,
    evaluator: ExpressionEvaluator,

    static_answer: ?[]const []const SlotValue = null,
    row_answer: []const []const SlotValue = &.{},
    current: ?*Row = null,
    index: usize = 0,
    output_row: ?*Row = null,

    const Self = @This();

    pub fn init(
        allocator: Allocator,
        input: Operator,
        procedure: Procedure,
        arguments: []const *ast.Expression,
        column_slots: []const ?u8,
        database: *Database,
    ) !*Self {
        const self = try allocator.create(Self);
        self.* = .{
            .input = input,
            .procedure = procedure,
            .arguments = arguments,
            .column_slots = column_slots,
            .database = database,
            .allocator = allocator,
            .evaluator = ExpressionEvaluator.init(allocator),
        };
        return self;
    }

    pub fn operator(self: *Self) Operator {
        return .{ .vtable = &vtable, .ptr = self };
    }

    pub const vtable = Operator.VTable{
        .open = open,
        .next = next,
        .close = close,
        .deinit = deinitOp,
    };

    fn open(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.output_row = ctx.allocRow() catch return OperatorError.OutOfMemory;
        self.current = null;
        self.static_answer = null;
        self.row_answer = &.{};
        self.index = 0;
        try self.input.open(ctx);
    }

    fn next(ptr: *anyopaque, ctx: *ExecutionContext) OperatorError!?*Row {
        const self: *Self = @ptrCast(@alignCast(ptr));
        const out = self.output_row orelse return OperatorError.NotInitialized;

        while (true) {
            const input_row = self.current orelse blk: {
                const row = try self.input.next(ctx) orelse return null;
                self.current = row;
                self.index = 0;
                if (self.arguments.len == 0) {
                    if (self.static_answer == null) {
                        self.static_answer = try self.computeForRow(row, ctx);
                    }
                    self.row_answer = self.static_answer.?;
                } else {
                    self.row_answer = try self.computeForRow(row, ctx);
                }
                break :blk row;
            };

            if (self.index >= self.row_answer.len) {
                self.current = null;
                continue;
            }
            const values = self.row_answer[self.index];
            self.index += 1;
            out.* = input_row.*;
            for (self.column_slots, values) |slot, value| {
                const s = slot orelse continue;
                out.setSlot(s, value);
            }
            return out;
        }
    }

    fn evalArg(self: *Self, idx: usize, row: *const Row, ctx: *ExecutionContext) OperatorError!EvalResult {
        return self.evaluator.evaluate(self.arguments[idx], row, ctx) catch |err| switch (err) {
            EvalError.OutOfMemory => OperatorError.OutOfMemory,
            EvalError.StorageError => OperatorError.StorageError,
            EvalError.TypeError => OperatorError.TypeError,
            EvalError.UnboundVariable => OperatorError.UnboundVariable,
            EvalError.PropertyNotFound => OperatorError.PropertyNotFound,
            else => OperatorError.EvaluationError,
        };
    }

    fn computeForRow(self: *Self, row: *const Row, ctx: *ExecutionContext) OperatorError![]const []const SlotValue {
        var rows: AnswerRows = .empty;
        switch (self.procedure) {
            .labels => {
                const labels = self.database.getAllLabels() catch |err| return ctx.storageFailure(err, "listing the labels for db.labels()", .{});
                defer self.database.freeLabelInfos(labels);
                for (labels) |info| try self.addStringRow(&rows, &.{info.name});
                const items = rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
                std.mem.sort([]const SlotValue, items, {}, stringRowLessThan);
                return items;
            },
            .relationship_types => {
                const types = self.database.getAllEdgeTypes() catch |err| return ctx.storageFailure(err, "listing the relationship types for db.relationshipTypes()", .{});
                defer self.database.freeEdgeTypeInfos(types);
                for (types) |info| try self.addStringRow(&rows, &.{info.name});
                const items = rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
                std.mem.sort([]const SlotValue, items, {}, stringRowLessThan);
                return items;
            },
            .property_keys => {
                try self.propertyKeys(ctx, &rows);
                const items = rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
                std.mem.sort([]const SlotValue, items, {}, stringRowLessThan);
                return items;
            },
            .indexes => {
                try self.indexes(ctx, &rows);
                const items = rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
                std.mem.sort([]const SlotValue, items, {}, stringRowLessThan);
                return items;
            },
            .metrics => {
                try self.computeMetrics(ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .ppr => {
                try self.computePpr(row, ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .shortest_path => {
                try self.computeShortestPath(row, ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .retrieve_context => {
                try self.computeRetrieveContext(row, ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .search => {
                try self.computeSearch(row, ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .page_rank => {
                try self.computePageRank(row, ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .louvain => {
                try self.computeCommunity(row, ctx, &rows, false);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .leiden => {
                try self.computeCommunity(row, ctx, &rows, true);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .wcc => {
                try self.computeWcc(row, ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .degree => {
                try self.computeDegree(row, ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .hierarchy_refresh => {
                try self.computeHierarchyRefresh(row, ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
            .hierarchy_dirty => {
                try self.computeHierarchyDirty(row, ctx, &rows);
                return rows.toOwnedSlice(self.allocator) catch return OperatorError.OutOfMemory;
            },
        }
    }

    fn stringRowLessThan(_: void, a: []const SlotValue, b: []const SlotValue) bool {
        for (a, b) |x, y| {
            const sx = if (x == .property and x.property == .string_val) x.property.string_val else "";
            const sy = if (y == .property and y.property == .string_val) y.property.string_val else "";
            switch (std.mem.order(u8, sx, sy)) {
                .lt => return true,
                .gt => return false,
                .eq => {},
            }
        }
        return false;
    }

    fn addSlotRow(self: *Self, rows: *AnswerRows, values: []const SlotValue) OperatorError!void {
        const duped = self.allocator.dupe(SlotValue, values) catch return OperatorError.OutOfMemory;
        rows.append(self.allocator, duped) catch return OperatorError.OutOfMemory;
    }

    fn addStringRow(self: *Self, rows: *AnswerRows, values: []const []const u8) OperatorError!void {
        const row = self.allocator.alloc(SlotValue, values.len) catch return OperatorError.OutOfMemory;
        for (values, row) |v, *r| {
            const copy = self.allocator.dupe(u8, v) catch return OperatorError.OutOfMemory;
            r.* = .{ .property = .{ .string_val = copy } };
        }
        rows.append(self.allocator, row) catch return OperatorError.OutOfMemory;
    }

    fn addSymbolRow(self: *Self, ctx: *ExecutionContext, rows: *AnswerRows, prefix: []const []const u8, ids: []const symbols.SymbolId) OperatorError!void {
        var values: [5][]const u8 = undefined;
        for (prefix, 0..) |p, i| values[i] = p;
        var resolved: [5]?[]const u8 = .{ null, null, null, null, null };
        defer for (resolved) |r| if (r) |s| self.database.symbol_table.freeString(s);
        for (ids, prefix.len..) |id, i| {
            const s = self.database.symbol_table.resolve(id) catch |err| return ctx.storageFailure(err, "reading the name of symbol {d}", .{id});
            resolved[i] = s;
            values[i] = s;
        }
        try self.addStringRow(rows, values[0 .. prefix.len + ids.len]);
    }

    /// Every key some node or relationship has, from reading them all.
    fn propertyKeys(self: *Self, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        const db = self.database;
        var seen = std.AutoHashMap(symbols.SymbolId, void).init(self.allocator);
        defer seen.deinit();
        const node_ids = db.getAllNodeIdsInTxn(ctx.txn) catch |err| return ctx.storageFailure(err, "listing the nodes for db.propertyKeys()", .{});
        defer db.allocator.free(node_ids);
        for (node_ids) |node_id| {
            if (db.getNodeInTxn(ctx.txn, node_id) catch |err| return ctx.storageFailure(err, "reading node {d} for db.propertyKeys()", .{node_id})) |found| {
                var node = found;
                defer node.deinit(db.allocator);
                for (node.properties) |prop| seen.put(prop.key_id, {}) catch return OperatorError.OutOfMemory;
            }
            const edges = try expand_ops.fetchEdgeRefs(db, ctx, node_id, &.{}, false);
            defer db.allocator.free(edges);
            for (edges) |edge_ref| {
                var edge = (db.getEdgeInTxn(ctx.txn, edge_ref.id) catch |err| return ctx.storageFailure(err, "reading relationship {d} for db.propertyKeys()", .{edge_ref.id})) orelse continue;
                defer edge.deinit(db.allocator);
                for (edge.properties) |prop| seen.put(prop.key_id, {}) catch return OperatorError.OutOfMemory;
            }
        }
        var it = seen.keyIterator();
        while (it.next()) |id| try self.addSymbolRow(ctx, rows, &.{}, &.{id.*});
    }

    /// Every declared property, full-text, and vector index.
    fn indexes(self: *Self, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        const db = self.database;
        if (db.property_index) |*index| {
            inline for (.{ property_index_mod.EntityKind.node, property_index_mod.EntityKind.edge }) |kind| {
                var iter: property_index_mod.PropertyIndex.DefinitionIterator = undefined;
                index.iterateDefinitions(kind, &iter) catch |err| return ctx.storageFailure(err, "listing the property indexes for db.indexes()", .{});
                defer iter.deinit();
                while (iter.next() catch |err| return ctx.storageFailure(err, "listing the indexes for db.indexes()", .{})) |d| {
                    try self.addIndexRow(ctx, rows, "property", kind == .node, d.scope_id, d.property_id, d.encoding.name());
                }
            }
        }
        if (db.property_index_catalog_tree) |*tree| {
            var catalog = fts_catalog_mod.FtsCatalog.init(tree);
            inline for (.{ fts_catalog_mod.FtsEntityKind.node, fts_catalog_mod.FtsEntityKind.edge }) |kind| {
                var iter: fts_catalog_mod.FtsCatalog.DefinitionIterator = undefined;
                catalog.iterate(kind, &iter) catch |err| return ctx.storageFailure(err, "listing the full-text indexes for db.indexes()", .{});
                defer iter.deinit();
                while (iter.next() catch |err| return ctx.storageFailure(err, "listing the indexes for db.indexes()", .{})) |d| {
                    try self.addIndexRow(ctx, rows, "fulltext", kind == .node, d.scope_id, d.property_id, "fulltext");
                }
            }
        }
        if (db.vector_storage) |*vs| {
            const encoding: []const u8 = if (vs.hasSq8()) "hnsw_sq8_f32" else "hnsw_f32";
            try self.addStringRow(rows, &.{ "vector", "NODE", "*", "embedding", encoding });
        }
        for (db.scoped_vector_indexes.items) |inst| {
            const encoding: []const u8 = if (inst.vector_storage.hasSq8()) "hnsw_sq8_f32" else "hnsw_f32";
            try self.addIndexRow(ctx, rows, "vector", true, inst.definition.scope_id, inst.definition.property_id, encoding);
        }
    }

    fn addIndexRow(
        self: *Self,
        ctx: *ExecutionContext,
        rows: *AnswerRows,
        index_type: []const u8,
        node: bool,
        scope_id: symbols.SymbolId,
        property_id: symbols.SymbolId,
        encoding: []const u8,
    ) OperatorError!void {
        const db = self.database;
        const scope = db.symbol_table.resolve(scope_id) catch |err| return ctx.storageFailure(err, "reading the name of symbol {d}", .{scope_id});
        defer db.symbol_table.freeString(scope);
        const property = db.symbol_table.resolve(property_id) catch |err| return ctx.storageFailure(err, "reading the name of symbol {d}", .{property_id});
        defer db.symbol_table.freeString(property);
        try self.addStringRow(rows, &.{ index_type, entityName(node), scope, property, encoding });
    }

    fn entityName(node: bool) []const u8 {
        return if (node) "NODE" else "RELATIONSHIP";
    }

    // ========================================================================
    // CALL db.metrics()
    // ========================================================================

    fn addMetricInt(self: *Self, rows: *AnswerRows, name_str: []const u8, cat_str: []const u8, val: u64) OperatorError!void {
        const n_copy = self.allocator.dupe(u8, name_str) catch return OperatorError.OutOfMemory;
        const c_copy = self.allocator.dupe(u8, cat_str) catch return OperatorError.OutOfMemory;
        const signed: i64 = if (val > std.math.maxInt(i64)) std.math.maxInt(i64) else @intCast(val);
        try self.addSlotRow(rows, &.{
            .{ .property = .{ .string_val = n_copy } },
            .{ .property = .{ .string_val = c_copy } },
            .{ .property = .{ .int_val = signed } },
        });
    }

    fn addMetricFloat(self: *Self, rows: *AnswerRows, name_str: []const u8, cat_str: []const u8, val: f64) OperatorError!void {
        const n_copy = self.allocator.dupe(u8, name_str) catch return OperatorError.OutOfMemory;
        const c_copy = self.allocator.dupe(u8, cat_str) catch return OperatorError.OutOfMemory;
        try self.addSlotRow(rows, &.{
            .{ .property = .{ .string_val = n_copy } },
            .{ .property = .{ .string_val = c_copy } },
            .{ .property = .{ .float_val = val } },
        });
    }

    fn computeMetrics(self: *Self, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        const db = self.database;
        const bp = db.buffer_pool.metricsSnapshot();
        const qc = db.queryCacheStats();
        const page_size: u64 = db.page_manager.getPageSize();
        const pages_total: u64 = db.page_manager.pageCount();
        const file_bytes: u64 = db.page_manager.file.size() catch (pages_total * page_size);
        const cf = db.changefeedStatus() catch Database.ChangefeedStatus{
            .retention = db.changefeed_retention,
            .oldest_sequence = null,
            .last_sequence = 0,
        };

        // Graph
        try self.addMetricInt(rows, "nodes", "graph", db.nodeCount());
        try self.addMetricInt(rows, "edges", "graph", db.edgeCount());

        // Storage
        try self.addMetricInt(rows, "page_size_bytes", "storage", page_size);
        try self.addMetricInt(rows, "pages_total", "storage", pages_total);
        try self.addMetricInt(rows, "file_size_bytes", "storage", file_bytes);
        try self.addMetricInt(rows, "disk_reads_total", "storage", db.page_manager.disk_reads.load(.monotonic));
        try self.addMetricInt(rows, "disk_writes_total", "storage", db.page_manager.disk_writes.load(.monotonic));
        try self.addMetricInt(rows, "disk_syncs_total", "storage", db.page_manager.disk_syncs.load(.monotonic));
        try self.addMetricInt(rows, "pages_allocated_total", "storage", db.page_manager.pages_allocated.load(.monotonic));
        try self.addMetricInt(rows, "pages_freed_total", "storage", db.page_manager.pages_freed.load(.monotonic));

        // Buffer Pool
        try self.addMetricInt(rows, "capacity_frames", "buffer_pool", bp.capacity_frames);
        try self.addMetricInt(rows, "resident_frames", "buffer_pool", bp.resident_frames);
        try self.addMetricInt(rows, "pinned_frames", "buffer_pool", bp.pinned_frames);
        try self.addMetricInt(rows, "dirty_frames", "buffer_pool", bp.dirty_frames);
        try self.addMetricInt(rows, "overflow_frames", "buffer_pool", bp.overflow_frames);
        try self.addMetricInt(rows, "hits_total", "buffer_pool", bp.hits_total);
        try self.addMetricInt(rows, "misses_total", "buffer_pool", bp.misses_total);
        try self.addMetricFloat(rows, "hit_ratio", "buffer_pool", bp.hit_ratio);
        try self.addMetricInt(rows, "evictions_total", "buffer_pool", bp.evictions_total);
        try self.addMetricInt(rows, "cold_recycles_total", "buffer_pool", bp.cold_recycles_total);
        try self.addMetricInt(rows, "flushes_total", "buffer_pool", bp.flushes_total);
        try self.addMetricInt(rows, "pages_flushed_total", "buffer_pool", bp.pages_flushed_total);

        // WAL & Durability
        try self.addMetricInt(rows, "wal_enabled", "wal", @intFromBool(db.wal != null));
        try self.addMetricInt(rows, "wal_frames", "wal", if (db.wal) |*w| w.header.frame_count else 0);
        try self.addMetricInt(rows, "wal_current_lsn", "wal", if (db.wal) |*w| w.getCurrentLsn() else 0);
        try self.addMetricInt(rows, "wal_records_appended_total", "wal", if (db.wal) |*w| w.records_appended.load(.monotonic) else 0);
        try self.addMetricInt(rows, "wal_syncs_total", "wal", if (db.wal) |*w| w.syncs.load(.monotonic) else 0);
        try self.addMetricInt(rows, "checkpoints_total", "wal", db.metrics.checkpoints_total.load(.monotonic));
        try self.addMetricInt(rows, "backups_total", "wal", db.metrics.backups_total.load(.monotonic));
        try self.addMetricInt(rows, "forks_total", "wal", db.metrics.forks_total.load(.monotonic));

        // Transactions
        try self.addMetricInt(rows, "active_readers", "transactions", db.metrics.active_readers.load(.monotonic));
        try self.addMetricInt(rows, "active_writer", "transactions", db.metrics.active_writers.load(.monotonic));
        try self.addMetricInt(rows, "committed_total", "transactions", db.metrics.txns_committed_total.load(.monotonic));
        try self.addMetricInt(rows, "aborted_total", "transactions", db.metrics.txns_aborted_total.load(.monotonic));
        try self.addMetricInt(rows, "conflicted_total", "transactions", db.metrics.txns_conflicted_total.load(.monotonic));

        // Queries & Retrieval
        try self.addMetricInt(rows, "queries_total", "queries", db.metrics.queries_total.load(.monotonic));
        try self.addMetricInt(rows, "queries_read_total", "queries", db.metrics.queries_read_total.load(.monotonic));
        try self.addMetricInt(rows, "queries_write_total", "queries", db.metrics.queries_write_total.load(.monotonic));
        try self.addMetricInt(rows, "queries_failed_total", "queries", db.metrics.queries_failed_total.load(.monotonic));
        try self.addMetricInt(rows, "queries_slow_total", "queries", db.metrics.slow_queries.total_recorded.load(.monotonic));
        try self.addMetricInt(rows, "cache_entries", "queries", qc.entries);
        try self.addMetricInt(rows, "cache_hits_total", "queries", qc.hits);
        try self.addMetricInt(rows, "cache_misses_total", "queries", qc.misses);
        try self.addMetricInt(rows, "vector_searches_total", "queries", db.metrics.vector_searches_total.load(.monotonic));
        try self.addMetricInt(rows, "fts_searches_total", "queries", db.metrics.fts_searches_total.load(.monotonic));
        try self.addMetricInt(rows, "ppr_runs_total", "queries", db.metrics.ppr_runs_total.load(.monotonic));
        try self.addMetricInt(rows, "context_retrievals_total", "queries", db.metrics.context_retrievals_total.load(.monotonic));

        // Latencies
        const q_snap = db.metrics.query_latency.snapshot();
        try self.addMetricFloat(rows, "query_p50_us", "latency_us", q_snap.p50_us);
        try self.addMetricFloat(rows, "query_p95_us", "latency_us", q_snap.p95_us);
        try self.addMetricFloat(rows, "query_p99_us", "latency_us", q_snap.p99_us);
        try self.addMetricFloat(rows, "query_max_us", "latency_us", q_snap.max_us);

        // Streams
        try self.addMetricInt(rows, "changefeed_last_sequence", "streams", cf.last_sequence);
        try self.addMetricInt(rows, "changefeed_oldest_sequence", "streams", cf.oldest_sequence orelse 0);

        const lags = db.collectConsumerLag(self.allocator) catch |err| return ctx.storageFailure(err, "scanning consumer offsets for db.metrics()", .{});
        defer Database.freeConsumerLag(self.allocator, lags);
        for (lags) |lag_entry| {
            const metric_name = std.fmt.allocPrint(self.allocator, "consumer_lag:{s}:{s}", .{ lag_entry.stream, lag_entry.consumer }) catch return OperatorError.OutOfMemory;
            try self.addMetricInt(rows, metric_name, "streams", lag_entry.lag);
        }
    }

    // ========================================================================
    // Option & Seed Parsing Helpers
    // ========================================================================

    fn mapLookup(entries: []const EvalResult.MapEntry, key_a: []const u8, key_b: []const u8) ?EvalResult {
        for (entries) |entry| {
            if (std.ascii.eqlIgnoreCase(entry.key, key_a) or (key_b.len > 0 and std.ascii.eqlIgnoreCase(entry.key, key_b))) {
                return entry.value;
            }
        }
        return null;
    }

    fn extractNodeId(val: EvalResult, ctx: *ExecutionContext, loc: ast.SourceLocation, what: []const u8) OperatorError!?NodeId {
        return switch (val) {
            .null_val => null,
            .node_ref => |nid| nid,
            .int_val => |id| {
                if (id < 0) return ctx.fail(OperatorError.TypeError, loc, "{s} requires a non-negative node id, got {d}", .{ what, id });
                return @intCast(id);
            },
            else => ctx.fail(OperatorError.TypeError, loc, "{s} expects a node or integer node id", .{what}),
        };
    }

    fn extractFloat(val: EvalResult) ?f64 {
        return switch (val) {
            .float_val => |f| f,
            .int_val => |i| @floatFromInt(i),
            else => null,
        };
    }

    fn extractInt(val: EvalResult) ?i64 {
        return switch (val) {
            .int_val => |i| i,
            .float_val => |f| expression_mod.floatToInt(f),
            else => null,
        };
    }

    // ========================================================================
    // CALL algo.ppr(seeds[, options])
    // ========================================================================

    fn appendPprSeedFromVal(
        self: *Self,
        seeds: *std.ArrayList(context_mod.PprSeed),
        val: EvalResult,
        ctx: *ExecutionContext,
        loc: ast.SourceLocation,
    ) OperatorError!void {
        switch (val) {
            .null_val => {},
            .node_ref => |nid| seeds.append(self.allocator, .{ .node_id = nid, .weight = 1.0 }) catch return OperatorError.OutOfMemory,
            .int_val => |id| {
                if (id < 0) return ctx.fail(OperatorError.TypeError, loc, "algo.ppr() seed node id must be non-negative, got {d}", .{id});
                seeds.append(self.allocator, .{ .node_id = @intCast(id), .weight = 1.0 }) catch return OperatorError.OutOfMemory;
            },
            .map_val => |entries| {
                const n_val = mapLookup(entries, "node", "node_id") orelse mapLookup(entries, "nodeId", "id") orelse {
                    return ctx.fail(OperatorError.TypeError, loc, "algo.ppr() seed map requires a `node` or `nodeId` key", .{});
                };
                const nid = (try extractNodeId(n_val, ctx, loc, "algo.ppr() seed")) orelse return;
                var weight: f64 = 1.0;
                if (mapLookup(entries, "weight", "")) |w_val| {
                    weight = extractFloat(w_val) orelse return ctx.fail(OperatorError.TypeError, loc, "algo.ppr() seed `weight` must be a number", .{});
                }
                seeds.append(self.allocator, .{ .node_id = nid, .weight = weight }) catch return OperatorError.OutOfMemory;
            },
            else => return ctx.fail(OperatorError.TypeError, loc, "algo.ppr() seeds must be a node, integer id, seed map, or list of seeds", .{}),
        }
    }

    fn computePpr(self: *Self, row: *const Row, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        const seeds_val = try self.evalArg(0, row, ctx);
        const seeds_loc = self.arguments[0].getLocation();

        var seeds: std.ArrayList(context_mod.PprSeed) = .empty;
        switch (seeds_val) {
            .null_val => return,
            .list_val => |items| {
                for (items) |item| try self.appendPprSeedFromVal(&seeds, item, ctx, seeds_loc);
            },
            else => try self.appendPprSeedFromVal(&seeds, seeds_val, ctx, seeds_loc),
        }
        if (seeds.items.len == 0) return;

        var opts = context_mod.PprOptions{};
        if (self.arguments.len >= 2) {
            const opts_val = try self.evalArg(1, row, ctx);
            if (opts_val != .null_val) {
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, self.arguments[1].getLocation(), "algo.ppr() options must be a map", .{});
                }
                const entries = opts_val.map_val;
                if (mapLookup(entries, "damping", "")) |v| {
                    if (extractFloat(v)) |f| opts.damping = f;
                }
                if (mapLookup(entries, "epsilon", "")) |v| {
                    if (extractFloat(v)) |f| opts.epsilon = f;
                }
                if (mapLookup(entries, "max_hops", "maxHops")) |v| {
                    if (extractInt(v)) |i| opts.max_hops = @intCast(std.math.clamp(i, 0, std.math.maxInt(u16)));
                }
                if (mapLookup(entries, "max_results", "maxResults") orelse mapLookup(entries, "limit", "")) |v| {
                    if (extractInt(v)) |i| opts.max_results = @intCast(std.math.clamp(i, 0, 100_000));
                }
                if (mapLookup(entries, "max_pushes", "maxPushes")) |v| {
                    if (extractInt(v)) |i| opts.max_pushes = @intCast(std.math.clamp(i, 1, 10_000_000));
                }
                if (mapLookup(entries, "penalize_hubs", "penalizeHubs")) |v| {
                    if (v == .bool_val) opts.penalize_hubs = v.bool_val;
                }
                if (mapLookup(entries, "active_only", "activeOnly")) |v| {
                    if (v == .bool_val) opts.active_only = v.bool_val;
                }
                if (mapLookup(entries, "as_of_ms", "asOfMs")) |v| {
                    if (extractInt(v)) |i| opts.as_of_ms = i;
                }
            }
        }

        const ranked = self.database.personalizedPageRankInTxn(self.allocator, ctx.txn, seeds.items, opts) catch |err| {
            return ctx.storageFailure(err, "running algo.ppr()", .{});
        };
        defer self.allocator.free(ranked);

        for (ranked) |item| {
            try self.addSlotRow(rows, &.{
                .{ .node_ref = item.node_id },
                .{ .property = .{ .int_val = @intCast(item.node_id) } },
                .{ .property = .{ .float_val = item.score } },
                .{ .property = .{ .int_val = item.hop } },
                .{ .property = .{ .bool_val = item.is_seed } },
            });
        }
    }

    // ========================================================================
    // CALL algo.shortestPath(source, target[, options])
    // ========================================================================

    const PathDir = enum { outgoing, incoming, both };

    fn computeShortestPath(self: *Self, row: *const Row, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        const src_val = try self.evalArg(0, row, ctx);
        const dst_val = try self.evalArg(1, row, ctx);

        const source_id = (try extractNodeId(src_val, ctx, self.arguments[0].getLocation(), "algo.shortestPath() source")) orelse return;
        const target_id = (try extractNodeId(dst_val, ctx, self.arguments[1].getLocation(), "algo.shortestPath() target")) orelse return;

        var max_hops: usize = 16;
        var dir: PathDir = .outgoing;
        var filter_types = false;
        var allowed_types: std.ArrayList(symbols.SymbolId) = .empty;

        if (self.arguments.len >= 3) {
            const opts_val = try self.evalArg(2, row, ctx);
            if (opts_val != .null_val) {
                const loc = self.arguments[2].getLocation();
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, loc, "algo.shortestPath() options must be a map", .{});
                }
                const entries = opts_val.map_val;
                if (mapLookup(entries, "max_hops", "maxHops")) |v| {
                    if (extractInt(v)) |i| max_hops = @intCast(std.math.clamp(i, 0, 256));
                }
                if (mapLookup(entries, "direction", "")) |v| {
                    if (v == .string_val) {
                        if (std.ascii.eqlIgnoreCase(v.string_val, "outgoing") or std.ascii.eqlIgnoreCase(v.string_val, "out")) {
                            dir = .outgoing;
                        } else if (std.ascii.eqlIgnoreCase(v.string_val, "incoming") or std.ascii.eqlIgnoreCase(v.string_val, "in")) {
                            dir = .incoming;
                        } else if (std.ascii.eqlIgnoreCase(v.string_val, "both") or std.ascii.eqlIgnoreCase(v.string_val, "undirected")) {
                            dir = .both;
                        } else {
                            return ctx.fail(OperatorError.TypeError, loc, "algo.shortestPath() direction must be 'outgoing', 'incoming', or 'both'", .{});
                        }
                    }
                }
                if (mapLookup(entries, "relationship_types", "relationshipTypes") orelse mapLookup(entries, "types", "type")) |v| {
                    switch (v) {
                        .null_val => {},
                        .string_val => |s| {
                            filter_types = true;
                            if (self.database.symbol_table.lookup(s) catch null) |sid| {
                                allowed_types.append(self.allocator, sid) catch return OperatorError.OutOfMemory;
                            }
                        },
                        .list_val => |list| {
                            filter_types = true;
                            for (list) |elem| {
                                if (elem == .string_val) {
                                    if (self.database.symbol_table.lookup(elem.string_val) catch null) |sid| {
                                        allowed_types.append(self.allocator, sid) catch return OperatorError.OutOfMemory;
                                    }
                                }
                            }
                        },
                        else => return ctx.fail(OperatorError.TypeError, loc, "algo.shortestPath() relationship_types must be a string or list of strings", .{}),
                    }
                }
            }
        }

        const db = self.database;
        const src_visible = db.nodeVisibleInTxn(ctx.txn, source_id) catch |err| return ctx.storageFailure(err, "checking source node in algo.shortestPath()", .{});
        if (!src_visible) return;
        const dst_visible = db.nodeVisibleInTxn(ctx.txn, target_id) catch |err| return ctx.storageFailure(err, "checking target node in algo.shortestPath()", .{});
        if (!dst_visible) return;

        if (source_id == target_id) {
            try self.addSlotRow(rows, &.{
                .{ .property = .{ .int_val = 0 } },
                .{ .node_ref = source_id },
                .{ .property = .{ .int_val = @intCast(source_id) } },
                .{ .property = .{ .null_val = {} } },
                .{ .property = .{ .null_val = {} } },
                .{ .property = .{ .null_val = {} } },
            });
            return;
        }

        if (max_hops == 0 or (filter_types and allowed_types.items.len == 0)) return;

        const StepParent = struct {
            prev_node: NodeId,
            edge_id: EdgeId,
            edge_type: symbols.SymbolId,
            depth: usize,
        };

        var parents = std.AutoHashMap(NodeId, StepParent).init(self.allocator);
        defer parents.deinit();
        var visited = std.AutoHashMap(NodeId, void).init(self.allocator);
        defer visited.deinit();
        visited.put(source_id, {}) catch return OperatorError.OutOfMemory;

        var queue: std.ArrayList(NodeId) = .empty;
        queue.append(self.allocator, source_id) catch return OperatorError.OutOfMemory;
        var q_head: usize = 0;
        var found = false;

        const typeAllowed = struct {
            fn ok(do_filter: bool, allowed: []const symbols.SymbolId, candidate: symbols.SymbolId) bool {
                if (!do_filter) return true;
                for (allowed) |s| if (s == candidate) return true;
                return false;
            }
        }.ok;

        bfs: while (q_head < queue.items.len) : (q_head += 1) {
            const cur = queue.items[q_head];
            const cur_depth: usize = if (cur == source_id) 0 else parents.get(cur).?.depth;
            if (cur_depth >= max_hops) continue;

            if (dir == .outgoing or dir == .both) {
                const out_refs = db.getOutgoingEdgeRefsInTxn(ctx.txn, cur) catch |err| return ctx.storageFailure(err, "expanding outgoing edges in algo.shortestPath()", .{});
                defer db.allocator.free(out_refs);
                for (out_refs) |ref| {
                    if (!typeAllowed(filter_types, allowed_types.items, ref.edge_type)) continue;
                    const nb = ref.target;
                    if (visited.contains(nb)) continue;
                    if (!(db.nodeVisibleInTxn(ctx.txn, nb) catch false)) continue;
                    visited.put(nb, {}) catch return OperatorError.OutOfMemory;
                    parents.put(nb, .{
                        .prev_node = cur,
                        .edge_id = ref.id,
                        .edge_type = ref.edge_type,
                        .depth = cur_depth + 1,
                    }) catch return OperatorError.OutOfMemory;
                    if (nb == target_id) {
                        found = true;
                        break :bfs;
                    }
                    queue.append(self.allocator, nb) catch return OperatorError.OutOfMemory;
                }
            }

            if (dir == .incoming or dir == .both) {
                const in_refs = db.getIncomingEdgeRefsInTxn(ctx.txn, cur) catch |err| return ctx.storageFailure(err, "expanding incoming edges in algo.shortestPath()", .{});
                defer db.allocator.free(in_refs);
                for (in_refs) |ref| {
                    if (!typeAllowed(filter_types, allowed_types.items, ref.edge_type)) continue;
                    const nb = ref.source;
                    if (visited.contains(nb)) continue;
                    if (!(db.nodeVisibleInTxn(ctx.txn, nb) catch false)) continue;
                    visited.put(nb, {}) catch return OperatorError.OutOfMemory;
                    parents.put(nb, .{
                        .prev_node = cur,
                        .edge_id = ref.id,
                        .edge_type = ref.edge_type,
                        .depth = cur_depth + 1,
                    }) catch return OperatorError.OutOfMemory;
                    if (nb == target_id) {
                        found = true;
                        break :bfs;
                    }
                    queue.append(self.allocator, nb) catch return OperatorError.OutOfMemory;
                }
            }
        }

        if (!found) return;

        const total_steps = parents.get(target_id).?.depth;
        var chain_nodes = self.allocator.alloc(NodeId, total_steps + 1) catch return OperatorError.OutOfMemory;
        var chain_edges = self.allocator.alloc(EdgeId, total_steps + 1) catch return OperatorError.OutOfMemory;
        var chain_types = self.allocator.alloc(symbols.SymbolId, total_steps + 1) catch return OperatorError.OutOfMemory;

        var walk = target_id;
        var pos = total_steps;
        while (pos > 0) : (pos -= 1) {
            const p = parents.get(walk).?;
            chain_nodes[pos] = walk;
            chain_edges[pos] = p.edge_id;
            chain_types[pos] = p.edge_type;
            walk = p.prev_node;
        }
        chain_nodes[0] = source_id;

        try self.addSlotRow(rows, &.{
            .{ .property = .{ .int_val = 0 } },
            .{ .node_ref = source_id },
            .{ .property = .{ .int_val = @intCast(source_id) } },
            .{ .property = .{ .null_val = {} } },
            .{ .property = .{ .null_val = {} } },
            .{ .property = .{ .null_val = {} } },
        });

        var step_idx: usize = 1;
        while (step_idx <= total_steps) : (step_idx += 1) {
            const resolved = db.symbol_table.resolve(chain_types[step_idx]) catch |err| return ctx.storageFailure(err, "resolving edge type in algo.shortestPath()", .{});
            defer db.symbol_table.freeString(resolved);
            const type_copy = self.allocator.dupe(u8, resolved) catch return OperatorError.OutOfMemory;

            try self.addSlotRow(rows, &.{
                .{ .property = .{ .int_val = @intCast(step_idx) } },
                .{ .node_ref = chain_nodes[step_idx] },
                .{ .property = .{ .int_val = @intCast(chain_nodes[step_idx]) } },
                .{ .edge_ref = chain_edges[step_idx] },
                .{ .property = .{ .int_val = @intCast(chain_edges[step_idx]) } },
                .{ .property = .{ .string_val = type_copy } },
            });
        }
    }

    // ========================================================================
    // CALL db.retrieveContext(queryText[, options])
    // ========================================================================

    fn computeRetrieveContext(self: *Self, row: *const Row, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        const q_val = try self.evalArg(0, row, ctx);
        var opts = context_mod.ContextOptions{};
        switch (q_val) {
            .null_val => opts.query_text = null,
            .string_val => |s| opts.query_text = s,
            else => return ctx.fail(OperatorError.TypeError, self.arguments[0].getLocation(), "db.retrieveContext() queryText must be a string or null", .{}),
        }

        var seed_ids: std.ArrayList(NodeId) = .empty;
        var vec_buf: std.ArrayList(f32) = .empty;

        if (self.arguments.len >= 2) {
            const opts_val = try self.evalArg(1, row, ctx);
            if (opts_val != .null_val) {
                const loc = self.arguments[1].getLocation();
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, loc, "db.retrieveContext() options must be a map", .{});
                }
                const entries = opts_val.map_val;
                if (mapLookup(entries, "max_nodes", "maxNodes")) |v| {
                    if (extractInt(v)) |i| opts.max_nodes = @intCast(std.math.clamp(i, 1, 10_000));
                }
                if (mapLookup(entries, "max_tokens", "maxTokens")) |v| {
                    if (extractInt(v)) |i| opts.max_tokens = @intCast(std.math.clamp(i, 1, 1_000_000));
                }
                if (mapLookup(entries, "max_hops", "maxHops")) |v| {
                    if (extractInt(v)) |i| opts.max_hops = @intCast(std.math.clamp(i, 0, std.math.maxInt(u16)));
                }
                if (mapLookup(entries, "damping", "")) |v| {
                    if (extractFloat(v)) |f| opts.damping = f;
                }
                if (mapLookup(entries, "epsilon", "")) |v| {
                    if (extractFloat(v)) |f| opts.epsilon = f;
                }
                if (mapLookup(entries, "penalize_hubs", "penalizeHubs")) |v| {
                    if (v == .bool_val) opts.penalize_hubs = v.bool_val;
                }
                if (mapLookup(entries, "use_hash_embed", "useHashEmbed")) |v| {
                    if (v == .bool_val) opts.use_hash_embed = v.bool_val;
                }
                if (mapLookup(entries, "use_local_embed", "useLocalEmbed")) |v| {
                    if (v == .bool_val) opts.use_local_embed = v.bool_val;
                }
                if (mapLookup(entries, "embed_model", "embedModel")) |v| {
                    if (v == .string_val and v.string_val.len > 0) {
                        opts.embed_model = v.string_val;
                        opts.use_local_embed = true;
                    }
                }
                if (mapLookup(entries, "use_local_rerank", "useLocalRerank") orelse mapLookup(entries, "rerank", "")) |v| {
                    if (v == .bool_val) opts.use_local_rerank = v.bool_val;
                }
                if (mapLookup(entries, "rerank_model", "rerankModel")) |v| {
                    if (v == .string_val and v.string_val.len > 0) {
                        opts.rerank_model = v.string_val;
                        opts.use_local_rerank = true;
                    }
                }
                if (mapLookup(entries, "rerank_property", "rerankProperty")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.rerank_property = v.string_val;
                }
                if (mapLookup(entries, "active_only", "activeOnly")) |v| {
                    if (v == .bool_val) opts.active_only = v.bool_val;
                }
                if (mapLookup(entries, "as_of_ms", "asOfMs")) |v| {
                    if (extractInt(v)) |i| opts.as_of_ms = i;
                }
                if (mapLookup(entries, "recency_half_life_ms", "recencyHalfLifeMs")) |v| {
                    if (extractInt(v)) |i| {
                        if (i > 0) opts.recency_half_life_ms = @intCast(i);
                    }
                }
                if (mapLookup(entries, "reference_time_ms", "referenceTimeMs")) |v| {
                    if (extractInt(v)) |i| opts.reference_time_ms = i;
                }
                if (mapLookup(entries, "recency_property", "recencyProperty")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.recency_property = v.string_val;
                }
                if (mapLookup(entries, "importance_property", "importanceProperty")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.importance_property = v.string_val;
                }
                if (mapLookup(entries, "importance_weight", "importanceWeight")) |v| {
                    if (extractFloat(v)) |f| opts.importance_weight = f;
                }
                if (mapLookup(entries, "window_start_ms", "windowStartMs")) |v| {
                    if (extractInt(v)) |i| opts.window_start_ms = i;
                }
                if (mapLookup(entries, "window_end_ms", "windowEndMs")) |v| {
                    if (extractInt(v)) |i| opts.window_end_ms = i;
                }
                if (mapLookup(entries, "window_strict", "windowStrict")) |v| {
                    if (v == .bool_val) opts.window_strict = v.bool_val;
                }
                if (mapLookup(entries, "filter_property", "filterProperty")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.filter_property = v.string_val;
                }
                if (mapLookup(entries, "filter_value", "filterValue")) |v| {
                    opts.filter_value = v.toPropertyValue(ctx.row_arena.allocator()) catch return OperatorError.OutOfMemory;
                }
                if (mapLookup(entries, "include_communities", "includeCommunities")) |v| {
                    if (v == .bool_val) opts.include_communities = v.bool_val;
                }
                if (mapLookup(entries, "global_community_limit", "globalCommunityLimit")) |v| {
                    if (extractInt(v)) |i| opts.global_community_limit = @intCast(std.math.clamp(i, 0, 100));
                }
                if (mapLookup(entries, "fts_label", "ftsLabel")) |v| {
                    if (v == .string_val) opts.fts_label = v.string_val;
                }
                if (mapLookup(entries, "fts_property", "ftsProperty")) |v| {
                    if (v == .string_val) opts.fts_property = v.string_val;
                }
                if (mapLookup(entries, "vector_label", "vectorLabel")) |v| {
                    if (v == .string_val) opts.vector_label = v.string_val;
                }
                if (mapLookup(entries, "vector_property", "vectorProperty")) |v| {
                    if (v == .string_val) opts.vector_property = v.string_val;
                }
                if (mapLookup(entries, "query_vector", "queryVector")) |v| {
                    switch (v) {
                        .vector_val => |vec| opts.query_vector = vec,
                        .list_val => |list| {
                            for (list) |elem| {
                                const f = extractFloat(elem) orelse return ctx.fail(OperatorError.TypeError, loc, "db.retrieveContext() query_vector elements must be numbers", .{});
                                vec_buf.append(self.allocator, @floatCast(f)) catch return OperatorError.OutOfMemory;
                            }
                            opts.query_vector = vec_buf.items;
                        },
                        .null_val => {},
                        else => return ctx.fail(OperatorError.TypeError, loc, "db.retrieveContext() query_vector must be a list of numbers", .{}),
                    }
                }
                if (mapLookup(entries, "seed_node_ids", "seedNodeIds") orelse mapLookup(entries, "seeds", "")) |v| {
                    switch (v) {
                        .null_val => {},
                        .list_val => |list| {
                            for (list) |elem| {
                                if (try extractNodeId(elem, ctx, loc, "db.retrieveContext() seeds")) |nid| {
                                    seed_ids.append(self.allocator, nid) catch return OperatorError.OutOfMemory;
                                }
                            }
                        },
                        else => {
                            if (try extractNodeId(v, ctx, loc, "db.retrieveContext() seeds")) |nid| {
                                seed_ids.append(self.allocator, nid) catch return OperatorError.OutOfMemory;
                            }
                        },
                    }
                }
            }
        }
        opts.seed_node_ids = seed_ids.items;

        var res = self.database.retrieveContextInTxn(self.allocator, ctx.txn, opts) catch |err| {
            return ctx.storageFailure(err, "running db.retrieveContext()", .{});
        };
        defer res.deinit();

        const rendered_copy = self.allocator.dupe(u8, res.rendered_text) catch return OperatorError.OutOfMemory;
        const est_tokens: i64 = @intCast(res.estimated_tokens);

        for (res.nodes, 0..) |item, idx| {
            try self.addSlotRow(rows, &.{
                .{ .property = .{ .int_val = @intCast(idx + 1) } },
                .{ .node_ref = item.node_id },
                .{ .property = .{ .int_val = @intCast(item.node_id) } },
                .{ .property = .{ .float_val = item.score } },
                .{ .property = .{ .int_val = item.hop } },
                .{ .property = .{ .bool_val = item.is_seed } },
                .{ .property = .{ .string_val = rendered_copy } },
                .{ .property = .{ .int_val = est_tokens } },
            });
        }
    }

    fn computeSearch(self: *Self, row: *const Row, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        const arg0_loc = self.arguments[0].getLocation();
        const q_val = try self.evalArg(0, row, ctx);
        const query_text: []const u8 = switch (q_val) {
            .string_val => |s| s,
            .null_val => "",
            else => return ctx.fail(OperatorError.TypeError, arg0_loc, "db.search() queryText must be a string", .{}),
        };

        var opts = search_mod.SearchOptions{};
        var field_weights_buf: std.ArrayList(search_mod.FieldWeight) = .empty;
        defer field_weights_buf.deinit(self.allocator);
        var vec_buf: std.ArrayList(f32) = .empty;
        defer vec_buf.deinit(self.allocator);
        var filter_in_buf: std.ArrayList(core_types.PropertyValue) = .empty;
        defer filter_in_buf.deinit(self.allocator);

        if (self.arguments.len >= 2) {
            const loc = self.arguments[1].getLocation();
            const opts_val = try self.evalArg(1, row, ctx);
            if (opts_val != .null_val) {
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, loc, "db.search() options must be a map", .{});
                }
                const entries = opts_val.map_val;

                if (mapLookup(entries, "label", "")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.label = v.string_val;
                }
                if (mapLookup(entries, "limit", "maxResults") orelse mapLookup(entries, "max_results", "")) |v| {
                    const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, loc, "db.search() `limit` must be an integer", .{});
                    opts.limit = @intCast(std.math.clamp(i, 0, 10_000));
                }
                if (mapLookup(entries, "fields", "")) |v| {
                    switch (v) {
                        .map_val => |fmap| {
                            for (fmap) |fe| {
                                const w = extractFloat(fe.value) orelse return ctx.fail(OperatorError.TypeError, loc, "db.search() `fields` map values must be numeric weights", .{});
                                field_weights_buf.append(self.allocator, .{
                                    .property = fe.key,
                                    .weight = @floatCast(@max(0.0, w)),
                                }) catch return OperatorError.OutOfMemory;
                            }
                        },
                        .list_val => |flist| {
                            for (flist) |fe| {
                                if (fe != .string_val) return ctx.fail(OperatorError.TypeError, loc, "db.search() `fields` list elements must be strings", .{});
                                field_weights_buf.append(self.allocator, .{
                                    .property = fe.string_val,
                                    .weight = 1.0,
                                }) catch return OperatorError.OutOfMemory;
                            }
                        },
                        .null_val => {},
                        else => return ctx.fail(OperatorError.TypeError, loc, "db.search() `fields` must be a map of {{property: weight}} or list of properties", .{}),
                    }
                }
                if (mapLookup(entries, "auto_field_weights", "autoFieldWeights")) |v| {
                    if (v == .bool_val) opts.auto_field_weights = v.bool_val;
                }
                if (mapLookup(entries, "enable_lexical", "enableLexical")) |v| {
                    if (v == .bool_val) opts.enable_lexical = v.bool_val;
                }
                if (mapLookup(entries, "enable_bm25f", "enableBm25f")) |v| {
                    if (v == .bool_val) opts.enable_bm25f = v.bool_val;
                }
                if (mapLookup(entries, "proximity_boost", "proximityBoost")) |v| {
                    if (extractFloat(v)) |f| opts.proximity_boost = @floatCast(@max(0.0, f));
                }
                if (mapLookup(entries, "proximity_window", "proximityWindow")) |v| {
                    if (extractInt(v)) |i| opts.proximity_window = @intCast(std.math.clamp(i, 1, 512));
                }
                if (mapLookup(entries, "min_should_match", "minShouldMatch")) |v| {
                    if (extractFloat(v)) |f| opts.min_should_match = @floatCast(std.math.clamp(f, 0.01, 1.0));
                }
                if (mapLookup(entries, "quorum_min_terms", "quorumMinTerms")) |v| {
                    if (extractInt(v)) |i| opts.quorum_min_terms = @intCast(std.math.clamp(i, 1, 64));
                }
                if (mapLookup(entries, "fuzzy_fallback", "fuzzyFallback")) |v| {
                    if (v == .bool_val) opts.fuzzy_fallback = v.bool_val;
                }
                if (mapLookup(entries, "prefix_last_token", "prefixLastToken")) |v| {
                    if (v == .bool_val) opts.prefix_last_token = v.bool_val;
                }
                if (mapLookup(entries, "enable_vector", "enableVector")) |v| {
                    if (v == .bool_val) opts.enable_vector = v.bool_val;
                }
                if (mapLookup(entries, "vector_property", "vectorProperty")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.vector_property = v.string_val;
                }
                if (mapLookup(entries, "query_vector", "queryVector")) |v| {
                    switch (v) {
                        .vector_val => |vec| opts.query_vector = vec,
                        .list_val => |list| {
                            for (list) |elem| {
                                const f = extractFloat(elem) orelse return ctx.fail(OperatorError.TypeError, loc, "db.search() `query_vector` elements must be numbers", .{});
                                vec_buf.append(self.allocator, @floatCast(f)) catch return OperatorError.OutOfMemory;
                            }
                            opts.query_vector = vec_buf.items;
                        },
                        .null_val => {},
                        else => return ctx.fail(OperatorError.TypeError, loc, "db.search() `query_vector` must be a list of numbers", .{}),
                    }
                }
                if (mapLookup(entries, "use_local_embed", "useLocalEmbed")) |v| {
                    if (v == .bool_val) opts.use_local_embed = v.bool_val;
                }
                if (mapLookup(entries, "embed_model", "embedModel")) |v| {
                    if (v == .string_val and v.string_val.len > 0) {
                        opts.embed_model = v.string_val;
                        opts.use_local_embed = true;
                    }
                }
                if (mapLookup(entries, "use_hash_embed", "useHashEmbed")) |v| {
                    if (v == .bool_val) opts.use_hash_embed = v.bool_val;
                }
                if (mapLookup(entries, "rrf_k", "rrfK")) |v| {
                    if (extractFloat(v)) |f| opts.rrf_k = @max(1.0, f);
                }
                if (mapLookup(entries, "lexical_weight", "lexicalWeight")) |v| {
                    if (extractFloat(v)) |f| opts.lexical_weight = @max(0.0, f);
                }
                if (mapLookup(entries, "vector_weight", "vectorWeight")) |v| {
                    if (extractFloat(v)) |f| opts.vector_weight = @max(0.0, f);
                }
                if (mapLookup(entries, "score_calibration_weight", "scoreCalibrationWeight")) |v| {
                    if (extractFloat(v)) |f| opts.score_calibration_weight = std.math.clamp(f, 0.0, 1.0);
                }
                if (mapLookup(entries, "use_local_rerank", "useLocalRerank") orelse mapLookup(entries, "rerank", "")) |v| {
                    if (v == .bool_val) opts.use_local_rerank = v.bool_val;
                }
                if (mapLookup(entries, "rerank_model", "rerankModel")) |v| {
                    if (v == .string_val and v.string_val.len > 0) {
                        opts.rerank_model = v.string_val;
                        opts.use_local_rerank = true;
                    }
                }
                if (mapLookup(entries, "rerank_property", "rerankProperty")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.rerank_property = v.string_val;
                }
                if (mapLookup(entries, "authority_weight", "authorityWeight")) |v| {
                    if (extractFloat(v)) |f| opts.authority_weight = @floatCast(@max(0.0, f));
                }
                if (mapLookup(entries, "authority_edge", "authorityEdge") orelse mapLookup(entries, "authority_edge_type", "authorityEdgeType")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.authority_edge_type = v.string_val;
                }
                if (mapLookup(entries, "parent_edge", "parentEdge") orelse mapLookup(entries, "parent_edge_type", "parentEdgeType")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.parent_edge_type = v.string_val;
                }
                if (mapLookup(entries, "parent_incoming", "parentIncoming")) |v| {
                    if (v == .bool_val) opts.parent_incoming = v.bool_val;
                }
                if (mapLookup(entries, "max_per_parent", "maxPerParent")) |v| {
                    if (extractInt(v)) |i| opts.max_per_parent = @intCast(std.math.clamp(i, 0, 1_000));
                }
                if (mapLookup(entries, "mmr_lambda", "mmrLambda")) |v| {
                    if (extractFloat(v)) |f| opts.mmr_lambda = @floatCast(std.math.clamp(f, 0.0, 1.0));
                }
                if (mapLookup(entries, "filter_property", "filterProperty")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.filter_property = v.string_val;
                }
                if (mapLookup(entries, "filter_value", "filterValue")) |v| {
                    if (v != .null_val) {
                        opts.filter_value = v.toPropertyValue(ctx.row_arena.allocator()) catch return OperatorError.OutOfMemory;
                    }
                }
                if (mapLookup(entries, "filter_min", "filterMin")) |v| {
                    if (v != .null_val) {
                        opts.filter_min = v.toPropertyValue(ctx.row_arena.allocator()) catch return OperatorError.OutOfMemory;
                    }
                }
                if (mapLookup(entries, "filter_max", "filterMax")) |v| {
                    if (v != .null_val) {
                        opts.filter_max = v.toPropertyValue(ctx.row_arena.allocator()) catch return OperatorError.OutOfMemory;
                    }
                }
                if (mapLookup(entries, "filter_min_inclusive", "filterMinInclusive")) |v| {
                    if (v == .bool_val) opts.filter_min_inclusive = v.bool_val;
                }
                if (mapLookup(entries, "filter_max_inclusive", "filterMaxInclusive")) |v| {
                    if (v == .bool_val) opts.filter_max_inclusive = v.bool_val;
                }
                if (mapLookup(entries, "filter_in", "filterIn")) |v| {
                    switch (v) {
                        .list_val => |lst| {
                            for (lst) |elem| {
                                const pv = elem.toPropertyValue(ctx.row_arena.allocator()) catch return OperatorError.OutOfMemory;
                                filter_in_buf.append(self.allocator, pv) catch return OperatorError.OutOfMemory;
                            }
                            opts.filter_in = filter_in_buf.items;
                        },
                        .null_val => {},
                        else => return ctx.fail(OperatorError.TypeError, loc, "db.search() `filter_in` must be a list", .{}),
                    }
                }
                if (mapLookup(entries, "highlight_property", "highlightProperty") orelse mapLookup(entries, "highlight_field", "highlightField")) |v| {
                    if (v == .string_val and v.string_val.len > 0) opts.highlight_property = v.string_val;
                }
            }
        }
        opts.fields = field_weights_buf.items;

        var res = self.database.searchInTxn(self.allocator, ctx.txn, query_text, opts) catch |err| {
            return ctx.storageFailure(err, "running db.search()", .{});
        };
        defer res.deinit();

        for (res.hits, 0..) |item, idx| {
            const snippet_copy = if (item.snippet.len > 0)
                (ctx.row_arena.allocator().dupe(u8, item.snippet) catch return OperatorError.OutOfMemory)
            else
                "";
            const vec_dist_val: core_types.PropertyValue = if (item.vector_distance >= 0.0)
                .{ .float_val = @as(f64, item.vector_distance) }
            else
                .null_val;

            try self.addSlotRow(rows, &.{
                .{ .property = .{ .int_val = @intCast(idx + 1) } },
                .{ .node_ref = item.node_id },
                .{ .property = .{ .int_val = @intCast(item.node_id) } },
                .{ .property = .{ .float_val = item.score } },
                .{ .property = .{ .float_val = @as(f64, item.lexical_score) } },
                .{ .property = vec_dist_val },
                .{ .property = .{ .string_val = snippet_copy } },
            });
        }
    }

    // ========================================================================
    // CSR Graph Analytics Procedures (`algo.pageRank`, `algo.louvain`,
    // `algo.leiden`, `algo.wcc`, `algo.degree`)
    // ========================================================================

    fn extractOptionalString(
        val: EvalResult,
        ctx: *ExecutionContext,
        loc: ast.SourceLocation,
        proc_name: []const u8,
        opt_name: []const u8,
    ) OperatorError!?[]const u8 {
        return switch (val) {
            .null_val => null,
            .string_val => |s| s,
            else => ctx.fail(OperatorError.TypeError, loc, "{s}() `{s}` must be a string", .{ proc_name, opt_name }),
        };
    }

    fn computePageRank(self: *Self, row: *const Row, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        var opts = analytics_mod.PageRankOptions{};
        var opt_loc = ast.SourceLocation{ .line = 1, .column = 1 };

        if (self.arguments.len >= 1) {
            opt_loc = self.arguments[0].getLocation();
            const opts_val = try self.evalArg(0, row, ctx);
            if (opts_val != .null_val) {
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, opt_loc, "algo.pageRank() options must be a map", .{});
                }
                const entries = opts_val.map_val;
                if (mapLookup(entries, "damping", "")) |v| {
                    const f = extractFloat(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.pageRank() `damping` must be a number", .{});
                    if (!std.math.isFinite(f) or f <= 0.0 or f >= 1.0) {
                        return ctx.fail(OperatorError.TypeError, opt_loc, "algo.pageRank() `damping` must be in (0.0, 1.0)", .{});
                    }
                    opts.damping = f;
                }
                if (mapLookup(entries, "max_iterations", "maxIterations")) |v| {
                    const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.pageRank() `maxIterations` must be an integer", .{});
                    opts.max_iterations = @intCast(std.math.clamp(i, 0, 10_000));
                }
                if (mapLookup(entries, "tolerance", "")) |v| {
                    const f = extractFloat(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.pageRank() `tolerance` must be a number", .{});
                    if (!std.math.isFinite(f) or f <= 0.0) {
                        return ctx.fail(OperatorError.TypeError, opt_loc, "algo.pageRank() `tolerance` must be positive", .{});
                    }
                    opts.tolerance = f;
                }
                if (mapLookup(entries, "max_results", "maxResults") orelse mapLookup(entries, "limit", "")) |v| {
                    const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.pageRank() `maxResults` must be an integer", .{});
                    opts.max_results = @intCast(std.math.clamp(i, 0, 1_000_000));
                }
                if (mapLookup(entries, "label", "")) |v| {
                    opts.label = try extractOptionalString(v, ctx, opt_loc, "algo.pageRank", "label");
                }
                if (mapLookup(entries, "relationship_type", "relationshipType") orelse mapLookup(entries, "type", "")) |v| {
                    opts.relationship_type = try extractOptionalString(v, ctx, opt_loc, "algo.pageRank", "relationshipType");
                }
            }
        }

        const ranked = self.database.pageRankInTxn(self.allocator, ctx.txn, opts) catch |err| switch (err) {
            database_mod.DatabaseError.InvalidArgument => return ctx.fail(OperatorError.TypeError, opt_loc, "invalid options for algo.pageRank()", .{}),
            else => return ctx.storageFailure(err, "running algo.pageRank()", .{}),
        };
        defer self.allocator.free(ranked);

        for (ranked) |item| {
            try self.addSlotRow(rows, &.{
                .{ .node_ref = item.node_id },
                .{ .property = .{ .int_val = @intCast(item.node_id) } },
                .{ .property = .{ .float_val = item.score } },
                .{ .property = .{ .int_val = item.rank } },
            });
        }
    }

    fn computeCommunity(
        self: *Self,
        row: *const Row,
        ctx: *ExecutionContext,
        rows: *AnswerRows,
        is_leiden: bool,
    ) OperatorError!void {
        const proc_name = if (is_leiden) "algo.leiden" else "algo.louvain";
        var opts = analytics_mod.CommunityOptions{};
        var opt_loc = ast.SourceLocation{ .line = 1, .column = 1 };

        if (self.arguments.len >= 1) {
            opt_loc = self.arguments[0].getLocation();
            const opts_val = try self.evalArg(0, row, ctx);
            if (opts_val != .null_val) {
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, opt_loc, "{s}() options must be a map", .{proc_name});
                }
                const entries = opts_val.map_val;
                if (mapLookup(entries, "resolution", "")) |v| {
                    const f = extractFloat(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "{s}() `resolution` must be a number", .{proc_name});
                    if (!std.math.isFinite(f) or f <= 0.0) {
                        return ctx.fail(OperatorError.TypeError, opt_loc, "{s}() `resolution` must be positive", .{proc_name});
                    }
                    opts.resolution = f;
                }
                if (mapLookup(entries, "max_iterations", "maxIterations")) |v| {
                    const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "{s}() `maxIterations` must be an integer", .{proc_name});
                    opts.max_iterations = @intCast(std.math.clamp(i, 0, 10_000));
                }
                if (mapLookup(entries, "max_levels", "maxLevels")) |v| {
                    const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "{s}() `maxLevels` must be an integer", .{proc_name});
                    opts.max_levels = @intCast(std.math.clamp(i, 1, 64));
                }
                if (mapLookup(entries, "label", "")) |v| {
                    opts.label = try extractOptionalString(v, ctx, opt_loc, proc_name, "label");
                }
                if (mapLookup(entries, "relationship_type", "relationshipType") orelse mapLookup(entries, "type", "")) |v| {
                    opts.relationship_type = try extractOptionalString(v, ctx, opt_loc, proc_name, "relationshipType");
                }
            }
        }

        var res = (if (is_leiden)
            self.database.leidenInTxn(self.allocator, ctx.txn, opts)
        else
            self.database.louvainInTxn(self.allocator, ctx.txn, opts)) catch |err| switch (err) {
            database_mod.DatabaseError.InvalidArgument => return ctx.fail(OperatorError.TypeError, opt_loc, "invalid options for {s}()", .{proc_name}),
            else => return ctx.storageFailure(err, "running {s}()", .{proc_name}),
        };
        defer res.deinit();

        for (res.entries) |item| {
            try self.addSlotRow(rows, &.{
                .{ .node_ref = item.node_id },
                .{ .property = .{ .int_val = @intCast(item.node_id) } },
                .{ .property = .{ .int_val = @intCast(item.community_id) } },
                .{ .property = .{ .int_val = @intCast(item.community_size) } },
                .{ .property = .{ .float_val = item.modularity } },
            });
        }
    }

    fn computeWcc(self: *Self, row: *const Row, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        var opts = analytics_mod.WccOptions{};
        if (self.arguments.len >= 1) {
            const opt_loc = self.arguments[0].getLocation();
            const opts_val = try self.evalArg(0, row, ctx);
            if (opts_val != .null_val) {
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, opt_loc, "algo.wcc() options must be a map", .{});
                }
                const entries = opts_val.map_val;
                if (mapLookup(entries, "label", "")) |v| {
                    opts.label = try extractOptionalString(v, ctx, opt_loc, "algo.wcc", "label");
                }
                if (mapLookup(entries, "relationship_type", "relationshipType") orelse mapLookup(entries, "type", "")) |v| {
                    opts.relationship_type = try extractOptionalString(v, ctx, opt_loc, "algo.wcc", "relationshipType");
                }
            }
        }

        const comps = self.database.wccInTxn(self.allocator, ctx.txn, opts) catch |err| {
            return ctx.storageFailure(err, "running algo.wcc()", .{});
        };
        defer self.allocator.free(comps);

        for (comps) |item| {
            try self.addSlotRow(rows, &.{
                .{ .node_ref = item.node_id },
                .{ .property = .{ .int_val = @intCast(item.node_id) } },
                .{ .property = .{ .int_val = @intCast(item.component_id) } },
                .{ .property = .{ .int_val = @intCast(item.component_size) } },
            });
        }
    }

    fn computeDegree(self: *Self, row: *const Row, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        var opts = analytics_mod.DegreeOptions{};
        if (self.arguments.len >= 1) {
            const opt_loc = self.arguments[0].getLocation();
            const opts_val = try self.evalArg(0, row, ctx);
            if (opts_val != .null_val) {
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, opt_loc, "algo.degree() options must be a map", .{});
                }
                const entries = opts_val.map_val;
                if (mapLookup(entries, "max_results", "maxResults") orelse mapLookup(entries, "limit", "")) |v| {
                    const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.degree() `maxResults` must be an integer", .{});
                    opts.max_results = @intCast(std.math.clamp(i, 0, 1_000_000));
                }
                if (mapLookup(entries, "direction", "")) |v| {
                    switch (v) {
                        .null_val => {},
                        .string_val => |s| {
                            if (std.ascii.eqlIgnoreCase(s, "outgoing") or std.ascii.eqlIgnoreCase(s, "out")) {
                                opts.direction = .outgoing;
                            } else if (std.ascii.eqlIgnoreCase(s, "incoming") or std.ascii.eqlIgnoreCase(s, "in")) {
                                opts.direction = .incoming;
                            } else if (std.ascii.eqlIgnoreCase(s, "both") or std.ascii.eqlIgnoreCase(s, "undirected") or std.ascii.eqlIgnoreCase(s, "all")) {
                                opts.direction = .both;
                            } else {
                                return ctx.fail(OperatorError.TypeError, opt_loc, "algo.degree() direction must be 'outgoing', 'incoming', or 'both'", .{});
                            }
                        },
                        else => return ctx.fail(OperatorError.TypeError, opt_loc, "algo.degree() direction must be 'outgoing', 'incoming', or 'both'", .{}),
                    }
                }
                if (mapLookup(entries, "label", "")) |v| {
                    opts.label = try extractOptionalString(v, ctx, opt_loc, "algo.degree", "label");
                }
                if (mapLookup(entries, "relationship_type", "relationshipType") orelse mapLookup(entries, "type", "")) |v| {
                    opts.relationship_type = try extractOptionalString(v, ctx, opt_loc, "algo.degree", "relationshipType");
                }
            }
        }

        const degs = self.database.degreeInTxn(self.allocator, ctx.txn, opts) catch |err| {
            return ctx.storageFailure(err, "running algo.degree()", .{});
        };
        defer self.allocator.free(degs);

        for (degs) |item| {
            try self.addSlotRow(rows, &.{
                .{ .node_ref = item.node_id },
                .{ .property = .{ .int_val = @intCast(item.node_id) } },
                .{ .property = .{ .int_val = @intCast(item.in_degree) } },
                .{ .property = .{ .int_val = @intCast(item.out_degree) } },
                .{ .property = .{ .int_val = @intCast(item.degree) } },
            });
        }
    }

    // ========================================================================
    // Incremental Multi-Level Leiden Hierarchy Procedures
    // (`algo.hierarchy.refresh`, `algo.hierarchy.dirty`)
    // ========================================================================

    fn computeHierarchyRefresh(self: *Self, row: *const Row, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        var opts = community_hierarchy_mod.HierarchyOptions{};
        var opt_loc = ast.SourceLocation{ .line = 1, .column = 1 };

        if (self.arguments.len >= 1) {
            opt_loc = self.arguments[0].getLocation();
            const opts_val = try self.evalArg(0, row, ctx);
            if (opts_val != .null_val) {
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() options must be a map", .{});
                }
                const entries = opts_val.map_val;
                if (mapLookup(entries, "levels", "")) |v| {
                    const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() `levels` must be an integer", .{});
                    if (i < 1 or i > 4) {
                        return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() `levels` must be in 1..4", .{});
                    }
                    opts.levels = @intCast(i);
                }
                if (mapLookup(entries, "base_resolution", "baseResolution") orelse mapLookup(entries, "resolution", "")) |v| {
                    const f = extractFloat(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() `baseResolution` must be a number", .{});
                    if (!std.math.isFinite(f) or f <= 0.0) {
                        return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() `baseResolution` must be positive", .{});
                    }
                    opts.base_resolution = f;
                }
                if (mapLookup(entries, "resolution_scale", "resolutionScale")) |v| {
                    const f = extractFloat(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() `resolutionScale` must be a number", .{});
                    if (!std.math.isFinite(f) or f <= 0.0) {
                        return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() `resolutionScale` must be positive", .{});
                    }
                    opts.resolution_scale = f;
                }
                if (mapLookup(entries, "label", "")) |v| {
                    opts.label = try extractOptionalString(v, ctx, opt_loc, "algo.hierarchy.refresh", "label");
                    if (opts.label) |lbl| {
                        if (std.mem.eql(u8, lbl, community_hierarchy_mod.COMMUNITY_LABEL)) {
                            return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() `label` cannot target reserved `:Community` nodes", .{});
                        }
                    }
                }
                if (mapLookup(entries, "relationship_type", "relationshipType") orelse mapLookup(entries, "type", "")) |v| {
                    opts.relationship_type = try extractOptionalString(v, ctx, opt_loc, "algo.hierarchy.refresh", "relationshipType");
                }
                if (mapLookup(entries, "incremental", "")) |v| {
                    switch (v) {
                        .null_val => {},
                        .bool_val => |b| opts.incremental = b,
                        else => return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() `incremental` must be a boolean", .{}),
                    }
                }
                if (mapLookup(entries, "summary_max_entities", "summaryMaxEntities")) |v| {
                    const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.refresh() `summaryMaxEntities` must be an integer", .{});
                    opts.summary_max_entities = @intCast(std.math.clamp(i, 1, 256));
                }
            }
        }

        const stats = (if (ctx.txn) |t|
            community_hierarchy_mod.refreshHierarchyInTxn(self.allocator, self.database, t, opts)
        else
            community_hierarchy_mod.refreshHierarchy(self.allocator, self.database, opts)) catch |err| switch (err) {
            database_mod.DatabaseError.InvalidArgument => return ctx.fail(OperatorError.TypeError, opt_loc, "invalid options for algo.hierarchy.refresh()", .{}),
            else => return ctx.storageFailure(err, "running algo.hierarchy.refresh()", .{}),
        };

        try self.addSlotRow(rows, &.{
            .{ .property = .{ .int_val = @intCast(stats.levels_built) } },
            .{ .property = .{ .int_val = @intCast(stats.communities_created) } },
            .{ .property = .{ .int_val = @intCast(stats.communities_updated) } },
            .{ .property = .{ .int_val = @intCast(stats.communities_unchanged) } },
            .{ .property = .{ .int_val = @intCast(stats.communities_removed) } },
            .{ .property = .{ .float_val = stats.modularity } },
        });
    }

    fn computeHierarchyDirty(self: *Self, row: *const Row, ctx: *ExecutionContext, rows: *AnswerRows) OperatorError!void {
        var level_opt: ?u8 = null;
        var limit: usize = std.math.maxInt(usize);

        if (self.arguments.len >= 1) {
            const opt_loc = self.arguments[0].getLocation();
            const opts_val = try self.evalArg(0, row, ctx);
            if (opts_val != .null_val) {
                if (opts_val != .map_val) {
                    return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.dirty() options must be a map", .{});
                }
                const entries = opts_val.map_val;
                if (mapLookup(entries, "level", "")) |v| {
                    if (v != .null_val) {
                        const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.dirty() `level` must be an integer", .{});
                        if (i < 0 or i > 255) {
                            return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.dirty() `level` must be in 0..255", .{});
                        }
                        level_opt = @intCast(i);
                    }
                }
                if (mapLookup(entries, "max_results", "maxResults") orelse mapLookup(entries, "limit", "")) |v| {
                    if (v != .null_val) {
                        const i = extractInt(v) orelse return ctx.fail(OperatorError.TypeError, opt_loc, "algo.hierarchy.dirty() `limit` must be an integer", .{});
                        limit = @intCast(std.math.clamp(i, 0, 1_000_000));
                    }
                }
            }
        }

        const dirty_items = community_hierarchy_mod.getDirtyCommunities(
            self.allocator,
            self.database,
            ctx.txn,
            level_opt,
        ) catch |err| {
            return ctx.storageFailure(err, "running algo.hierarchy.dirty()", .{});
        };
        defer community_hierarchy_mod.freeDirtyCommunities(self.allocator, dirty_items);

        const take = @min(dirty_items.len, limit);
        for (dirty_items[0..take]) |item| {
            const key_copy = self.allocator.dupe(u8, item.community_key) catch return OperatorError.OutOfMemory;
            const sum_copy = self.allocator.dupe(u8, item.extractive_summary) catch return OperatorError.OutOfMemory;
            try self.addSlotRow(rows, &.{
                .{ .node_ref = item.node_id },
                .{ .property = .{ .int_val = @intCast(item.node_id) } },
                .{ .property = .{ .string_val = key_copy } },
                .{ .property = .{ .int_val = @intCast(item.level) } },
                .{ .property = .{ .int_val = @intCast(item.member_count) } },
                .{ .property = .{ .string_val = sum_copy } },
            });
        }
    }

    fn close(ptr: *anyopaque, ctx: *ExecutionContext) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.input.close(ctx);
    }

    fn deinitOp(ptr: *anyopaque, allocator: Allocator) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.input.deinit(allocator);
        allocator.destroy(self);
    }
};

test "procedures are found by name in any case" {
    try std.testing.expectEqual(Procedure.labels, Procedure.find("DB.LABELS").?);
    try std.testing.expectEqual(Procedure.metrics, Procedure.find("db.metrics").?);
    try std.testing.expectEqual(Procedure.ppr, Procedure.find("ALGO.PPR").?);
    try std.testing.expectEqual(Procedure.shortest_path, Procedure.find("algo.shortestpath").?);
    try std.testing.expectEqual(Procedure.retrieve_context, Procedure.find("db.retrievecontext").?);
    try std.testing.expectEqual(Procedure.search, Procedure.find("DB.SEARCH").?);
    try std.testing.expectEqual(Procedure.page_rank, Procedure.find("ALGO.PAGERANK").?);
    try std.testing.expectEqual(Procedure.louvain, Procedure.find("algo.louvain").?);
    try std.testing.expectEqual(Procedure.leiden, Procedure.find("ALGO.LEIDEN").?);
    try std.testing.expectEqual(Procedure.wcc, Procedure.find("algo.wcc").?);
    try std.testing.expectEqual(Procedure.degree, Procedure.find("ALGO.DEGREE").?);
    try std.testing.expectEqual(Procedure.hierarchy_refresh, Procedure.find("ALGO.HIERARCHY.REFRESH").?);
    try std.testing.expectEqual(Procedure.hierarchy_dirty, Procedure.find("algo.hierarchy.dirty").?);
    try std.testing.expect(Procedure.hierarchy_refresh.writesData());
    try std.testing.expect(!Procedure.hierarchy_dirty.writesData());
    try std.testing.expect(Procedure.find("db.nope") == null);
}
