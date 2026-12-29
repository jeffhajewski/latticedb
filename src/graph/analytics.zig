//! Sub-10ms CSR Graph Analytics & Hierarchical Community Detection for Global GraphRAG.
//!
//! Builds a compact, cache-friendly Compressed Sparse Row (`CsrGraph`) snapshot
//! over a live MVCC transaction (optionally projected onto a vertex `label` and/or
//! `relationship_type`) and runs zero-dependency deterministic graph algorithms:
//!   - `pageRank`: Global power-iteration PageRank with uniform dangling-sink redistribution
//!   - `louvain`: Multi-level Blondel-Guillaume-Lambiotte-Lefebvre modularity optimization
//!   - `leiden`: Traag-Waltman-van Eck multi-level community detection with partition
//!     refinement guaranteeing internally connected communities for Global GraphRAG
//!   - `wcc`: Path-halving Union-Find Weakly Connected Components
//!   - `degree`: Directed / undirected Degree Centrality (`inDegree`, `outDegree`, `degree`)

const std = @import("std");
const lattice = @import("lattice");
const Allocator = std.mem.Allocator;

const types = lattice.core.types;
const NodeId = types.NodeId;
const database_mod = lattice.storage.database;
const Database = database_mod.Database;
const DatabaseError = database_mod.DatabaseError;
const Transaction = lattice.transaction.manager.Transaction;
const symbols_mod = lattice.graph.symbols;

const NONE: u32 = std.math.maxInt(u32);

/// Edge traversal direction for Degree Centrality.
pub const Direction = enum {
    outgoing,
    incoming,
    both,
};

pub const PageRankOptions = struct {
    damping: f64 = 0.85,
    max_iterations: u32 = 30,
    tolerance: f64 = 1e-6,
    max_results: u32 = 100,
    label: ?[]const u8 = null,
    relationship_type: ?[]const u8 = null,
};

pub const PageRankEntry = struct {
    node_id: NodeId,
    score: f64,
    rank: i64,
};

pub const CommunityOptions = struct {
    resolution: f64 = 1.0,
    max_iterations: u32 = 20,
    max_levels: u32 = 4,
    label: ?[]const u8 = null,
    relationship_type: ?[]const u8 = null,
};

pub const LouvainOptions = CommunityOptions;
pub const LeidenOptions = CommunityOptions;

pub const CommunityEntry = struct {
    node_id: NodeId,
    community_id: u64,
    community_size: u64,
    modularity: f64,
};

pub const CommunityResult = struct {
    allocator: Allocator,
    entries: []CommunityEntry,
    community_count: usize,
    modularity: f64,

    pub fn deinit(self: *CommunityResult) void {
        self.allocator.free(self.entries);
        self.* = undefined;
    }
};

pub const WccOptions = struct {
    label: ?[]const u8 = null,
    relationship_type: ?[]const u8 = null,
};

pub const WccEntry = struct {
    node_id: NodeId,
    component_id: u64,
    component_size: u64,
};

pub const DegreeOptions = struct {
    max_results: u32 = 100,
    direction: Direction = .both,
    label: ?[]const u8 = null,
    relationship_type: ?[]const u8 = null,
};

pub const DegreeEntry = struct {
    node_id: NodeId,
    in_degree: u64,
    out_degree: u64,
    degree: u64,
};

pub const CsrBuildOptions = struct {
    label: ?[]const u8 = null,
    exclude_label: ?[]const u8 = null,
    relationship_type: ?[]const u8 = null,
    exclude_relationship_types: []const []const u8 = &.{},
    exclude_tombstoned: bool = false,
};

fn csrNodeIsTombstoned(
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    deleted_sym_opt: ?symbols_mod.SymbolId,
) bool {
    const sym = deleted_sym_opt orelse return false;
    var stack_buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&stack_buf);
    if (db.getNodePropertyByKeyInTxn(txn, node_id, sym, fba.allocator(), null)) |val_opt| {
        if (val_opt) |val| {
            return val == .bool_val and val.bool_val;
        }
    } else |_| {}
    return false;
}

/// Compact, cache-friendly Compressed Sparse Row snapshot of a (sub)graph.
///
/// Maps dense `0..N` `u32` vertex indices <-> ascending `NodeId` (`u64`), storing:
///   - Directed outgoing CSR (`out_offsets`, `out_targets`)
///   - Directed incoming CSR (`in_offsets`, `in_sources`)
///   - Deduplicated symmetric undirected CSR (`undir_offsets`, `undir_targets`,
///     `undir_weights`, `self_loop_weights`) for community detection and WCC.
pub const CsrGraph = struct {
    allocator: Allocator,
    node_ids: []NodeId,
    out_offsets: []u32,
    out_targets: []u32,
    in_offsets: []u32,
    in_sources: []u32,
    undir_offsets: []u32,
    undir_targets: []u32,
    undir_weights: []f64,
    self_loop_weights: []f64,
    num_edges: usize,

    const Self = @This();

    const DirectedPair = struct {
        src: u32,
        dst: u32,
    };

    pub fn build(
        allocator: Allocator,
        db: *Database,
        txn: ?*Transaction,
        label: ?[]const u8,
        relationship_type: ?[]const u8,
    ) DatabaseError!Self {
        return buildWithOptions(allocator, db, txn, .{
            .label = label,
            .relationship_type = relationship_type,
        });
    }

    pub fn buildWithOptions(
        allocator: Allocator,
        db: *Database,
        txn: ?*Transaction,
        opts: CsrBuildOptions,
    ) DatabaseError!Self {
        const raw_nodes = if (opts.label) |lbl|
            try db.getNodesByLabelInTxn(txn, lbl)
        else
            try db.getAllNodeIdsInTxn(txn);
        defer db.allocator.free(raw_nodes);

        if (raw_nodes.len > std.math.maxInt(u32) - 1) {
            return DatabaseError.InvalidArgument;
        }

        const deleted_sym: ?symbols_mod.SymbolId = if (opts.exclude_tombstoned)
            (db.symbol_table.lookup("deleted") catch null)
        else
            null;

        const node_ids: []NodeId = blk: {
            if (opts.exclude_label == null and deleted_sym == null) {
                const copied = allocator.dupe(NodeId, raw_nodes) catch return DatabaseError.OutOfMemory;
                if (!std.sort.isSorted(NodeId, copied, {}, std.sort.asc(NodeId))) {
                    std.mem.sort(NodeId, copied, {}, std.sort.asc(NodeId));
                }
                break :blk copied;
            }

            if (!std.sort.isSorted(NodeId, raw_nodes, {}, std.sort.asc(NodeId))) {
                std.mem.sort(NodeId, raw_nodes, {}, std.sort.asc(NodeId));
            }

            const excl_nodes: []NodeId = if (opts.exclude_label) |excl_lbl|
                try db.getNodesByLabelInTxn(txn, excl_lbl)
            else
                try db.allocator.alloc(NodeId, 0);
            defer db.allocator.free(excl_nodes);

            if (!std.sort.isSorted(NodeId, excl_nodes, {}, std.sort.asc(NodeId))) {
                std.mem.sort(NodeId, excl_nodes, {}, std.sort.asc(NodeId));
            }

            var kept: std.ArrayListUnmanaged(NodeId) = .empty;
            errdefer kept.deinit(allocator);
            kept.ensureTotalCapacity(allocator, raw_nodes.len) catch return DatabaseError.OutOfMemory;

            var excl_idx: usize = 0;
            for (raw_nodes) |nid| {
                while (excl_idx < excl_nodes.len and excl_nodes[excl_idx] < nid) : (excl_idx += 1) {}
                if (excl_idx < excl_nodes.len and excl_nodes[excl_idx] == nid) continue;
                if (csrNodeIsTombstoned(db, txn, nid, deleted_sym)) continue;
                kept.appendAssumeCapacity(nid);
            }
            break :blk kept.toOwnedSlice(allocator) catch return DatabaseError.OutOfMemory;
        };
        errdefer allocator.free(node_ids);

        const n: u32 = @intCast(node_ids.len);
        if (n == 0) {
            const out_offsets = allocator.alloc(u32, 1) catch return DatabaseError.OutOfMemory;
            errdefer allocator.free(out_offsets);
            const in_offsets = allocator.alloc(u32, 1) catch return DatabaseError.OutOfMemory;
            errdefer allocator.free(in_offsets);
            const undir_offsets = allocator.alloc(u32, 1) catch return DatabaseError.OutOfMemory;
            errdefer allocator.free(undir_offsets);
            out_offsets[0] = 0;
            in_offsets[0] = 0;
            undir_offsets[0] = 0;

            const out_targets = allocator.alloc(u32, 0) catch return DatabaseError.OutOfMemory;
            errdefer allocator.free(out_targets);
            const in_sources = allocator.alloc(u32, 0) catch return DatabaseError.OutOfMemory;
            errdefer allocator.free(in_sources);
            const undir_targets = allocator.alloc(u32, 0) catch return DatabaseError.OutOfMemory;
            errdefer allocator.free(undir_targets);
            const undir_weights = allocator.alloc(f64, 0) catch return DatabaseError.OutOfMemory;
            errdefer allocator.free(undir_weights);
            const self_loop_weights = allocator.alloc(f64, 0) catch return DatabaseError.OutOfMemory;

            return .{
                .allocator = allocator,
                .node_ids = node_ids,
                .out_offsets = out_offsets,
                .out_targets = out_targets,
                .in_offsets = in_offsets,
                .in_sources = in_sources,
                .undir_offsets = undir_offsets,
                .undir_targets = undir_targets,
                .undir_weights = undir_weights,
                .self_loop_weights = self_loop_weights,
                .num_edges = 0,
            };
        }

        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const a = arena.allocator();

        // Build O(1) dense lookup table when NodeIds are compact, else pre-sized hash map.
        const max_nid = node_ids[node_ids.len - 1];
        const use_dense = max_nid <= @as(u64, n) * 4 + 4096 and max_nid <= 16_777_216;
        var dense_lookup: []u32 = &.{};
        var sparse_lookup: std.AutoHashMapUnmanaged(NodeId, u32) = .{};

        if (use_dense) {
            dense_lookup = a.alloc(u32, @intCast(max_nid + 1)) catch return DatabaseError.OutOfMemory;
            @memset(dense_lookup, NONE);
            for (node_ids, 0..) |nid, idx| {
                dense_lookup[@intCast(nid)] = @intCast(idx);
            }
        } else {
            sparse_lookup.ensureTotalCapacity(a, n) catch return DatabaseError.OutOfMemory;
            for (node_ids, 0..) |nid, idx| {
                sparse_lookup.putAssumeCapacity(nid, @intCast(idx));
            }
        }

        const mapNode = struct {
            fn find(
                is_dense: bool,
                dense: []const u32,
                sparse: *const std.AutoHashMapUnmanaged(NodeId, u32),
                nid: NodeId,
            ) ?u32 {
                if (is_dense) {
                    if (nid >= dense.len) return null;
                    const v = dense[@intCast(nid)];
                    return if (v == NONE) null else v;
                }
                return sparse.get(nid);
            }
        }.find;

        // Resolve optional relationship_type symbol up-front. If it does not exist,
        // the graph still contains all N vertices with 0 edges.
        var rt_sym: ?symbols_mod.SymbolId = null;
        var missing_rel_type = false;
        if (opts.relationship_type) |rt| {
            rt_sym = db.symbol_table.lookup(rt) catch |err| switch (err) {
                symbols_mod.SymbolError.NotFound => blk: {
                    missing_rel_type = true;
                    break :blk null;
                },
                else => return DatabaseError.IoError,
            };
        }

        var excl_rt_syms: std.ArrayListUnmanaged(symbols_mod.SymbolId) = .empty;
        for (opts.exclude_relationship_types) |ert| {
            if (ert.len == 0) continue;
            const sid = db.symbol_table.lookup(ert) catch |err| switch (err) {
                symbols_mod.SymbolError.NotFound => continue,
                else => return DatabaseError.IoError,
            };
            excl_rt_syms.append(a, sid) catch return DatabaseError.OutOfMemory;
        }

        var pairs: std.ArrayListUnmanaged(DirectedPair) = .empty;
        if (!missing_rel_type) {
            const total_db_edges = db.edgeCount();
            if ((opts.label != null or opts.exclude_label != null) and @as(u64, n) * 8 < total_db_edges) {
                // Small label-projected induced subgraph: expand outgoing edges only for V.
                for (node_ids, 0..) |src_nid, u_usize| {
                    const u: u32 = @intCast(u_usize);
                    const refs = if (rt_sym) |sid|
                        try db.getOutgoingEdgeRefsByTypeInTxn(txn, src_nid, sid)
                    else
                        try db.getOutgoingEdgeRefsInTxn(txn, src_nid);
                    defer db.allocator.free(refs);

                    for (refs) |ref| {
                        if (excl_rt_syms.items.len > 0 and
                            std.mem.indexOfScalar(symbols_mod.SymbolId, excl_rt_syms.items, ref.edge_type) != null)
                        {
                            continue;
                        }
                        const v = mapNode(use_dense, dense_lookup, &sparse_lookup, ref.target) orelse continue;
                        pairs.append(a, .{ .src = u, .dst = v }) catch return DatabaseError.OutOfMemory;
                    }
                }
            } else {
                // Single linear scan across the edge ID B+Tree + MVCC overlay.
                const refs = try db.scanEdgeRefsInTxn(txn, opts.relationship_type);
                defer db.allocator.free(refs);
                pairs.ensureTotalCapacity(a, @min(refs.len, std.math.maxInt(u32))) catch return DatabaseError.OutOfMemory;

                for (refs) |ref| {
                    if (excl_rt_syms.items.len > 0 and
                        std.mem.indexOfScalar(symbols_mod.SymbolId, excl_rt_syms.items, ref.edge_type) != null)
                    {
                        continue;
                    }
                    const u = mapNode(use_dense, dense_lookup, &sparse_lookup, ref.source) orelse continue;
                    const v = mapNode(use_dense, dense_lookup, &sparse_lookup, ref.target) orelse continue;
                    pairs.append(a, .{ .src = u, .dst = v }) catch return DatabaseError.OutOfMemory;
                }
            }
        }

        if (pairs.items.len > std.math.maxInt(u32)) {
            return DatabaseError.InvalidArgument;
        }
        const m = pairs.items.len;

        // Allocate CSR buffers owned by `self.allocator`.
        const out_offsets = allocator.alloc(u32, @as(usize, n) + 1) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(out_offsets);
        const out_targets = allocator.alloc(u32, m) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(out_targets);
        const in_offsets = allocator.alloc(u32, @as(usize, n) + 1) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(in_offsets);
        const in_sources = allocator.alloc(u32, m) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(in_sources);
        const undir_offsets = allocator.alloc(u32, @as(usize, n) + 1) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(undir_offsets);
        const self_loop_weights = allocator.alloc(f64, n) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(self_loop_weights);
        @memset(self_loop_weights, 0.0);

        // Gustavson two-pass CSR transpose so BOTH `out_targets[u]` and `in_sources[v]`
        // are sorted ascending in strictly O(N + M) time regardless of storage scan order.
        @memset(out_offsets, 0);
        @memset(in_offsets, 0);
        for (pairs.items) |e| {
            out_offsets[@as(usize, e.src) + 1] += 1;
            in_offsets[@as(usize, e.dst) + 1] += 1;
        }
        for (0..n) |i| {
            out_offsets[i + 1] += out_offsets[i];
            in_offsets[i + 1] += in_offsets[i];
        }

        // 1. Bucket pairs by `dst` into temporary `tmp_by_dst`.
        const tmp_by_dst = a.alloc(u32, m) catch return DatabaseError.OutOfMemory;
        const cursor = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
        @memcpy(cursor, in_offsets[0..n]);
        for (pairs.items) |e| {
            const pos = cursor[e.dst];
            tmp_by_dst[pos] = e.src;
            cursor[e.dst] = pos + 1;
        }

        // 2. Sweep `v = 0..n` in ascending order -> fills `out_targets[u]` sorted ascending!
        @memcpy(cursor, out_offsets[0..n]);
        for (0..n) |v_usize| {
            const v: u32 = @intCast(v_usize);
            for (tmp_by_dst[in_offsets[v_usize]..in_offsets[v_usize + 1]]) |u| {
                const pos = cursor[u];
                out_targets[pos] = v;
                cursor[u] = pos + 1;
            }
        }

        // 3. Sweep `u = 0..n` in ascending order -> fills `in_sources[v]` sorted ascending!
        @memcpy(cursor, in_offsets[0..n]);
        for (0..n) |u_usize| {
            const u: u32 = @intCast(u_usize);
            for (out_targets[out_offsets[u_usize]..out_offsets[u_usize + 1]]) |v| {
                const pos = cursor[v];
                in_sources[pos] = u;
                cursor[v] = pos + 1;
            }
        }

        // 4. Build deduplicated, sorted symmetric undirected CSR by merge-zipping each
        // vertex's sorted `out_targets[u]` and sorted `in_sources[u]` in O(N + M).
        undir_offsets[0] = 0;
        for (0..n) |u_usize| {
            const u: u32 = @intCast(u_usize);
            const outs = out_targets[out_offsets[u_usize]..out_offsets[u_usize + 1]];
            const ins = in_sources[in_offsets[u_usize]..in_offsets[u_usize + 1]];

            var i: usize = 0;
            var j: usize = 0;
            var uniq_deg: u32 = 0;
            var last_nb: u32 = NONE;
            var loops: usize = 0;

            for (outs) |v| {
                if (v == u) loops += 1;
            }
            self_loop_weights[u_usize] = @as(f64, @floatFromInt(loops)) * 2.0;

            while (i < outs.len or j < ins.len) {
                if (i < outs.len and outs[i] == u) {
                    i += 1;
                    continue;
                }
                if (j < ins.len and ins[j] == u) {
                    j += 1;
                    continue;
                }
                var cand: u32 = undefined;
                if (i < outs.len and (j >= ins.len or outs[i] <= ins[j])) {
                    cand = outs[i];
                    i += 1;
                } else {
                    cand = ins[j];
                    j += 1;
                }
                if (cand != last_nb) {
                    last_nb = cand;
                    uniq_deg += 1;
                }
            }
            undir_offsets[u_usize + 1] = undir_offsets[u_usize] + uniq_deg;
        }

        const total_undir = undir_offsets[n];
        const undir_targets = allocator.alloc(u32, total_undir) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(undir_targets);
        const undir_weights = allocator.alloc(f64, total_undir) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(undir_weights);

        for (0..n) |u_usize| {
            const u: u32 = @intCast(u_usize);
            const outs = out_targets[out_offsets[u_usize]..out_offsets[u_usize + 1]];
            const ins = in_sources[in_offsets[u_usize]..in_offsets[u_usize + 1]];

            var i: usize = 0;
            var j: usize = 0;
            var write_idx: usize = undir_offsets[u_usize];
            var last_nb: u32 = NONE;

            while (i < outs.len or j < ins.len) {
                if (i < outs.len and outs[i] == u) {
                    i += 1;
                    continue;
                }
                if (j < ins.len and ins[j] == u) {
                    j += 1;
                    continue;
                }
                var cand: u32 = undefined;
                if (i < outs.len and (j >= ins.len or outs[i] <= ins[j])) {
                    cand = outs[i];
                    i += 1;
                } else {
                    cand = ins[j];
                    j += 1;
                }
                if (cand != last_nb) {
                    last_nb = cand;
                    undir_targets[write_idx] = cand;
                    undir_weights[write_idx] = 1.0;
                    write_idx += 1;
                } else {
                    undir_weights[write_idx - 1] += 1.0;
                }
            }
            std.debug.assert(write_idx == undir_offsets[u_usize + 1]);
        }

        return .{
            .allocator = allocator,
            .node_ids = node_ids,
            .out_offsets = out_offsets,
            .out_targets = out_targets,
            .in_offsets = in_offsets,
            .in_sources = in_sources,
            .undir_offsets = undir_offsets,
            .undir_targets = undir_targets,
            .undir_weights = undir_weights,
            .self_loop_weights = self_loop_weights,
            .num_edges = m,
        };
    }

    pub fn deinit(self: *Self) void {
        self.allocator.free(self.node_ids);
        self.allocator.free(self.out_offsets);
        self.allocator.free(self.out_targets);
        self.allocator.free(self.in_offsets);
        self.allocator.free(self.in_sources);
        self.allocator.free(self.undir_offsets);
        self.allocator.free(self.undir_targets);
        self.allocator.free(self.undir_weights);
        self.allocator.free(self.self_loop_weights);
        self.* = undefined;
    }

    pub fn nodeCount(self: *const Self) u32 {
        return @intCast(self.node_ids.len);
    }

    pub fn edgeCount(self: *const Self) usize {
        return self.num_edges;
    }

    pub fn nodeId(self: *const Self, idx: u32) NodeId {
        return self.node_ids[idx];
    }

    pub fn vertexIndex(self: *const Self, nid: NodeId) ?u32 {
        const orderFn = struct {
            fn cmp(target: NodeId, item: NodeId) std.math.Order {
                return std.math.order(target, item);
            }
        }.cmp;
        if (std.sort.binarySearch(NodeId, self.node_ids, nid, orderFn)) |pos| {
            return @intCast(pos);
        }
        return null;
    }

    pub fn outNeighbors(self: *const Self, u: u32) []const u32 {
        return self.out_targets[self.out_offsets[u]..self.out_offsets[@as(usize, u) + 1]];
    }

    pub fn inNeighbors(self: *const Self, u: u32) []const u32 {
        return self.in_sources[self.in_offsets[u]..self.in_offsets[@as(usize, u) + 1]];
    }

    pub fn undirNeighbors(self: *const Self, u: u32) []const u32 {
        return self.undir_targets[self.undir_offsets[u]..self.undir_offsets[@as(usize, u) + 1]];
    }
};

// ============================================================================
// 1. Global PageRank
// ============================================================================

/// Computes global PageRank scores indexed directly by CSR vertex `0..csr.nodeCount()`.
/// Caller owns the returned slice (`allocator.free(scores)`).
pub fn pageRankScoresOnCsr(
    allocator: Allocator,
    csr: *const CsrGraph,
    damping: f64,
    max_iterations: u32,
    tolerance: f64,
) DatabaseError![]f64 {
    if (!std.math.isFinite(damping) or damping <= 0.0 or damping >= 1.0) {
        return DatabaseError.InvalidArgument;
    }
    if (!std.math.isFinite(tolerance) or tolerance <= 0.0) {
        return DatabaseError.InvalidArgument;
    }

    const n = csr.nodeCount();
    if (n == 0) {
        return allocator.alloc(f64, 0) catch return DatabaseError.OutOfMemory;
    }

    var pr = allocator.alloc(f64, n) catch return DatabaseError.OutOfMemory;
    errdefer allocator.free(pr);

    var next_pr = allocator.alloc(f64, n) catch return DatabaseError.OutOfMemory;
    defer allocator.free(next_pr);
    const contrib = allocator.alloc(f64, n) catch return DatabaseError.OutOfMemory;
    defer allocator.free(contrib);

    const n_f: f64 = @floatFromInt(n);
    const inv_n: f64 = 1.0 / n_f;
    @memset(pr, inv_n);

    var iter: u32 = 0;
    while (iter < max_iterations) : (iter += 1) {
        var dangling_sum: f64 = 0.0;
        for (0..n) |u| {
            const out_deg = csr.out_offsets[u + 1] - csr.out_offsets[u];
            if (out_deg == 0) {
                dangling_sum += pr[u];
                contrib[u] = 0.0;
            } else {
                contrib[u] = pr[u] / @as(f64, @floatFromInt(out_deg));
            }
        }

        const base: f64 = (1.0 - damping) * inv_n + damping * dangling_sum * inv_n;
        var l1_diff: f64 = 0.0;

        for (0..n) |v| {
            var incoming_sum: f64 = 0.0;
            for (csr.in_sources[csr.in_offsets[v]..csr.in_offsets[v + 1]]) |u| {
                incoming_sum += contrib[u];
            }
            const updated = base + damping * incoming_sum;
            next_pr[v] = updated;
            l1_diff += @abs(updated - pr[v]);
        }

        std.mem.swap([]f64, &pr, &next_pr);
        if (l1_diff < tolerance) break;
    }

    var total_mass: f64 = 0.0;
    for (pr) |s| total_mass += s;
    if (total_mass > 0.0) {
        const inv_mass = 1.0 / total_mass;
        for (pr) |*s| s.* *= inv_mass;
    }
    return pr;
}

pub fn pageRankOnCsr(
    allocator: Allocator,
    csr: *const CsrGraph,
    options: PageRankOptions,
) DatabaseError![]PageRankEntry {
    if (!std.math.isFinite(options.damping) or options.damping <= 0.0 or options.damping >= 1.0) {
        return DatabaseError.InvalidArgument;
    }
    if (!std.math.isFinite(options.tolerance) or options.tolerance <= 0.0) {
        return DatabaseError.InvalidArgument;
    }

    const n = csr.nodeCount();
    if (n == 0 or options.max_results == 0) {
        return allocator.alloc(PageRankEntry, 0) catch return DatabaseError.OutOfMemory;
    }

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const pr = try pageRankScoresOnCsr(a, csr, options.damping, options.max_iterations, options.tolerance);

    const order = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |i| order[i] = @intCast(i);

    const SortCtx = struct {
        scores: []const f64,
        fn lessThan(ctx: @This(), lhs: u32, rhs: u32) bool {
            const sl = ctx.scores[lhs];
            const sr = ctx.scores[rhs];
            if (sl != sr) return sl > sr;
            // `csr.node_ids` is strictly ascending, so smaller dense index == smaller NodeId.
            return lhs < rhs;
        }
    };
    std.mem.sort(u32, order, SortCtx{ .scores = pr }, SortCtx.lessThan);

    const take = @min(@as(usize, n), @as(usize, options.max_results));
    const out = allocator.alloc(PageRankEntry, take) catch return DatabaseError.OutOfMemory;
    for (0..take) |i| {
        const v = order[i];
        out[i] = .{
            .node_id = csr.node_ids[v],
            .score = pr[v],
            .rank = @intCast(i + 1),
        };
    }
    return out;
}

pub fn pageRankInTxn(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    options: PageRankOptions,
) DatabaseError![]PageRankEntry {
    var csr = try CsrGraph.build(allocator, db, txn, options.label, options.relationship_type);
    defer csr.deinit();
    return pageRankOnCsr(allocator, &csr, options);
}

pub fn pageRank(
    allocator: Allocator,
    db: *Database,
    options: PageRankOptions,
) DatabaseError![]PageRankEntry {
    return pageRankInTxn(allocator, db, null, options);
}

// ============================================================================
// Partition Canonicalization & Modularity Helpers (Shared by WCC/Louvain/Leiden)
// ============================================================================

const CanonicalPartition = struct {
    group_of_vertex: []u32,
    group_sizes: []u32,
    group_count: usize,
};

/// Canonicalizes arbitrary vertex group labels (`raw_group[u] < n`) into deterministic
/// `0, 1, 2, ...` IDs ordered by descending group size, ties broken by smallest `NodeId`.
fn canonicalizePartition(
    arena: Allocator,
    csr: *const CsrGraph,
    raw_group: []const u32,
) DatabaseError!CanonicalPartition {
    const n = csr.nodeCount();
    if (n == 0) {
        return .{ .group_of_vertex = &.{}, .group_sizes = &.{}, .group_count = 0 };
    }

    const raw_to_dense = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    @memset(raw_to_dense, NONE);

    const min_nid = arena.alloc(NodeId, n) catch return DatabaseError.OutOfMemory;
    const sizes = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    var num_groups: u32 = 0;

    // `u` iterates `0..n` in ascending `NodeId` order, so the first encounter of
    // each raw group automatically records that group's minimum `NodeId`.
    for (0..n) |u| {
        const rg = raw_group[u];
        var d = raw_to_dense[rg];
        if (d == NONE) {
            d = num_groups;
            num_groups += 1;
            raw_to_dense[rg] = d;
            min_nid[d] = csr.node_ids[u];
            sizes[d] = 1;
        } else {
            sizes[d] += 1;
        }
    }

    const GroupMeta = struct {
        dense_id: u32,
        size: u32,
        first_node_id: NodeId,
    };

    const metas = arena.alloc(GroupMeta, num_groups) catch return DatabaseError.OutOfMemory;
    for (0..num_groups) |d| {
        metas[d] = .{
            .dense_id = @intCast(d),
            .size = sizes[d],
            .first_node_id = min_nid[d],
        };
    }

    std.mem.sort(GroupMeta, metas, {}, struct {
        fn lessThan(_: void, lhs: GroupMeta, rhs: GroupMeta) bool {
            if (lhs.size != rhs.size) return lhs.size > rhs.size;
            return lhs.first_node_id < rhs.first_node_id;
        }
    }.lessThan);

    const dense_to_canon = arena.alloc(u32, num_groups) catch return DatabaseError.OutOfMemory;
    const canon_sizes = arena.alloc(u32, num_groups) catch return DatabaseError.OutOfMemory;
    for (metas, 0..) |m, canon_idx| {
        dense_to_canon[m.dense_id] = @intCast(canon_idx);
        canon_sizes[canon_idx] = m.size;
    }

    const vertex_canon = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| {
        vertex_canon[u] = dense_to_canon[raw_to_dense[raw_group[u]]];
    }

    return .{
        .group_of_vertex = vertex_canon,
        .group_sizes = canon_sizes,
        .group_count = num_groups,
    };
}

/// Computes Newman-Girvan / Reichardt-Bornholdt modularity `Q` over `csr` for a
/// dense partition `comm[0..N]` (`0..num_comms`).
pub fn computeModularity(
    arena: Allocator,
    csr: *const CsrGraph,
    comm: []const u32,
    num_comms: usize,
    resolution: f64,
) DatabaseError!f64 {
    const n = csr.nodeCount();
    if (n == 0 or num_comms == 0) return 0.0;

    const sigma_in = arena.alloc(f64, num_comms) catch return DatabaseError.OutOfMemory;
    const sigma_tot = arena.alloc(f64, num_comms) catch return DatabaseError.OutOfMemory;
    @memset(sigma_in, 0.0);
    @memset(sigma_tot, 0.0);

    var two_m: f64 = 0.0;
    for (0..n) |u| {
        const cu = comm[u];
        const loop_w = csr.self_loop_weights[u];
        var deg_u: f64 = loop_w;
        sigma_in[cu] += loop_w;

        for (csr.undir_offsets[u]..csr.undir_offsets[u + 1]) |e_idx| {
            const v = csr.undir_targets[e_idx];
            const w = csr.undir_weights[e_idx];
            deg_u += w;
            if (comm[v] == cu) {
                sigma_in[cu] += w;
            }
        }
        sigma_tot[cu] += deg_u;
        two_m += deg_u;
    }

    if (two_m <= 0.0) return 0.0;

    var q_sum: f64 = 0.0;
    for (0..num_comms) |c| {
        q_sum += sigma_in[c] - resolution * (sigma_tot[c] * sigma_tot[c]) / two_m;
    }
    return q_sum / two_m;
}

// ============================================================================
// Multi-Level Weighted Coarsened Graph (Shared by Louvain & Leiden)
// ============================================================================

const WeightedGraph = struct {
    num_nodes: u32,
    offsets: []const u32,
    targets: []const u32,
    weights: []const f64,
    self_loops: []const f64,
    degrees: []const f64,
    total_weight_2m: f64,

    fn fromCsr(arena: Allocator, csr: *const CsrGraph) DatabaseError!WeightedGraph {
        const n = csr.nodeCount();
        const degrees = arena.alloc(f64, n) catch return DatabaseError.OutOfMemory;
        var two_m: f64 = 0.0;
        for (0..n) |u| {
            var deg: f64 = csr.self_loop_weights[u];
            for (csr.undir_weights[csr.undir_offsets[u]..csr.undir_offsets[u + 1]]) |w| {
                deg += w;
            }
            degrees[u] = deg;
            two_m += deg;
        }
        return .{
            .num_nodes = n,
            .offsets = csr.undir_offsets,
            .targets = csr.undir_targets,
            .weights = csr.undir_weights,
            .self_loops = csr.self_loop_weights,
            .degrees = degrees,
            .total_weight_2m = two_m,
        };
    }

    /// Coarsens `self` according to dense mapping `node_to_super[0..num_nodes]` (`0..num_super`).
    fn aggregate(
        self: *const WeightedGraph,
        arena: Allocator,
        node_to_super: []const u32,
        num_super: u32,
    ) DatabaseError!WeightedGraph {
        const n = self.num_nodes;
        const member_offsets = arena.alloc(u32, @as(usize, num_super) + 1) catch return DatabaseError.OutOfMemory;
        @memset(member_offsets, 0);
        for (0..n) |u| {
            member_offsets[@as(usize, node_to_super[u]) + 1] += 1;
        }
        for (0..num_super) |s| {
            member_offsets[s + 1] += member_offsets[s];
        }

        const members = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;
        const cursor = arena.alloc(u32, num_super) catch return DatabaseError.OutOfMemory;
        @memcpy(cursor, member_offsets[0..num_super]);
        for (0..n) |u| {
            const s = node_to_super[u];
            const pos = cursor[s];
            members[pos] = @intCast(u);
            cursor[s] = pos + 1;
        }

        const next_offsets = arena.alloc(u32, @as(usize, num_super) + 1) catch return DatabaseError.OutOfMemory;
        const next_self_loops = arena.alloc(f64, num_super) catch return DatabaseError.OutOfMemory;
        const next_degrees = arena.alloc(f64, num_super) catch return DatabaseError.OutOfMemory;

        var next_targets: std.ArrayListUnmanaged(u32) = .empty;
        var next_weights: std.ArrayListUnmanaged(f64) = .empty;
        next_targets.ensureTotalCapacity(arena, self.targets.len) catch return DatabaseError.OutOfMemory;
        next_weights.ensureTotalCapacity(arena, self.weights.len) catch return DatabaseError.OutOfMemory;

        const acc_weight = arena.alloc(f64, num_super) catch return DatabaseError.OutOfMemory;
        @memset(acc_weight, 0.0);
        const seen = arena.alloc(bool, num_super) catch return DatabaseError.OutOfMemory;
        @memset(seen, false);
        const touched = arena.alloc(u32, num_super) catch return DatabaseError.OutOfMemory;

        for (0..num_super) |a_usize| {
            const super_a: u32 = @intCast(a_usize);
            next_offsets[a_usize] = @intCast(next_targets.items.len);

            var loop_w: f64 = 0.0;
            var touched_len: usize = 0;

            for (members[member_offsets[a_usize]..member_offsets[a_usize + 1]]) |u| {
                loop_w += self.self_loops[u];
                for (self.offsets[u]..self.offsets[@as(usize, u) + 1]) |e_idx| {
                    const v = self.targets[e_idx];
                    const w = self.weights[e_idx];
                    const super_b = node_to_super[v];
                    if (super_b == super_a) {
                        loop_w += w;
                    } else if (!seen[super_b]) {
                        seen[super_b] = true;
                        acc_weight[super_b] = w;
                        touched[touched_len] = super_b;
                        touched_len += 1;
                    } else {
                        acc_weight[super_b] += w;
                    }
                }
            }

            std.mem.sort(u32, touched[0..touched_len], {}, std.sort.asc(u32));

            var deg_a: f64 = loop_w;
            for (touched[0..touched_len]) |super_b| {
                const w = acc_weight[super_b];
                next_targets.append(arena, super_b) catch return DatabaseError.OutOfMemory;
                next_weights.append(arena, w) catch return DatabaseError.OutOfMemory;
                deg_a += w;
                acc_weight[super_b] = 0.0;
                seen[super_b] = false;
            }

            next_self_loops[a_usize] = loop_w;
            next_degrees[a_usize] = deg_a;
        }
        next_offsets[num_super] = @intCast(next_targets.items.len);

        return .{
            .num_nodes = num_super,
            .offsets = next_offsets,
            .targets = next_targets.items,
            .weights = next_weights.items,
            .self_loops = next_self_loops,
            .degrees = next_degrees,
            .total_weight_2m = self.total_weight_2m,
        };
    }
};

/// Fast local modularity moving phase.
///
/// - When `use_fast_queue == false` (Louvain): sweeps vertices deterministically
///   `0..N` up to `max_iterations` passes until a pass performs zero moves.
/// - When `use_fast_queue == true` (Leiden `MoveNodesFast`): maintains an active
///   vertex queue initialized with `0..N` and re-queues only out-of-community
///   neighbors of moved vertices (bounded by `max_iterations * N` pops).
fn moveNodesModularity(
    arena: Allocator,
    g: *const WeightedGraph,
    comm: []u32,
    resolution: f64,
    max_iterations: u32,
    use_fast_queue: bool,
) DatabaseError!bool {
    const n = g.num_nodes;
    if (n <= 1 or g.total_weight_2m <= 0.0 or max_iterations == 0) return false;

    const two_m = g.total_weight_2m;
    const comm_tot = arena.alloc(f64, n) catch return DatabaseError.OutOfMemory;
    const comm_size = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    @memset(comm_tot, 0.0);
    @memset(comm_size, 0);

    for (0..n) |u| {
        const c = comm[u];
        comm_tot[c] += g.degrees[u];
        comm_size[c] += 1;
    }

    // Stack of currently empty community IDs in `0..n` (`comm_size[c] == 0`).
    const free_comms = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    var free_top: usize = 0;
    {
        var c_rev: usize = n;
        while (c_rev > 0) {
            c_rev -= 1;
            if (comm_size[c_rev] == 0) {
                free_comms[free_top] = @intCast(c_rev);
                free_top += 1;
            }
        }
    }

    const comm_weight = arena.alloc(f64, n) catch return DatabaseError.OutOfMemory;
    @memset(comm_weight, 0.0);
    const comm_seen = arena.alloc(bool, n) catch return DatabaseError.OutOfMemory;
    @memset(comm_seen, false);
    const neighbor_comms = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;

    const tryMoveVertex = struct {
        fn step(
            graph: *const WeightedGraph,
            u: u32,
            c_arr: []u32,
            c_tot: []f64,
            c_size: []u32,
            free_stack: []u32,
            free_sp: *usize,
            c_weight: []f64,
            c_seen: []bool,
            nb_comms: []u32,
            gamma: f64,
            m2: f64,
        ) bool {
            const old_c = c_arr[u];
            const k_u = graph.degrees[u];

            c_tot[old_c] = @max(0.0, c_tot[old_c] - k_u);
            c_size[old_c] -= 1;

            var nb_len: usize = 0;
            for (graph.offsets[u]..graph.offsets[@as(usize, u) + 1]) |e_idx| {
                const v = graph.targets[e_idx];
                const cv = c_arr[v];
                if (!c_seen[cv]) {
                    c_seen[cv] = true;
                    c_weight[cv] = graph.weights[e_idx];
                    nb_comms[nb_len] = cv;
                    nb_len += 1;
                } else {
                    c_weight[cv] += graph.weights[e_idx];
                }
            }

            const stay_gain: f64 = if (c_size[old_c] == 0)
                0.0
            else blk: {
                const k_u_old = if (c_seen[old_c]) c_weight[old_c] else 0.0;
                break :blk k_u_old - gamma * k_u * c_tot[old_c] / m2;
            };

            var best_c: u32 = old_c;
            var best_gain: f64 = stay_gain;

            // Candidate: split `u` into an empty singleton community (if not already alone).
            if (c_size[old_c] > 0 and 0.0 > best_gain + 1e-12) {
                best_gain = 0.0;
                best_c = NONE;
            }

            for (nb_comms[0..nb_len]) |cand_c| {
                if (cand_c == old_c) continue;
                const gain = c_weight[cand_c] - gamma * k_u * c_tot[cand_c] / m2;
                if (gain > best_gain + 1e-12 or
                    (@abs(gain - best_gain) <= 1e-12 and best_c != old_c and best_c != NONE and cand_c < best_c))
                {
                    best_gain = gain;
                    best_c = cand_c;
                }
            }

            for (nb_comms[0..nb_len]) |cand_c| {
                c_seen[cand_c] = false;
                c_weight[cand_c] = 0.0;
            }

            var target_c: u32 = old_c;
            if (best_c == NONE) {
                std.debug.assert(free_sp.* > 0);
                free_sp.* -= 1;
                target_c = free_stack[free_sp.*];
            } else {
                target_c = best_c;
            }

            if (target_c != old_c and c_size[old_c] == 0) {
                free_stack[free_sp.*] = old_c;
                free_sp.* += 1;
            }

            c_arr[u] = target_c;
            c_tot[target_c] += k_u;
            c_size[target_c] += 1;

            return target_c != old_c;
        }
    }.step;

    var any_moved = false;

    if (!use_fast_queue) {
        var pass: u32 = 0;
        while (pass < max_iterations) : (pass += 1) {
            var pass_moved = false;
            for (0..n) |u_usize| {
                const u: u32 = @intCast(u_usize);
                if (tryMoveVertex(
                    g,
                    u,
                    comm,
                    comm_tot,
                    comm_size,
                    free_comms,
                    &free_top,
                    comm_weight,
                    comm_seen,
                    neighbor_comms,
                    resolution,
                    two_m,
                )) {
                    pass_moved = true;
                    any_moved = true;
                }
            }
            if (!pass_moved) break;
        }
    } else {
        const max_pops: usize = @as(usize, max_iterations) * @as(usize, n);
        var queue: std.ArrayListUnmanaged(u32) = .empty;
        queue.ensureTotalCapacity(arena, @min(max_pops, @as(usize, n) * 4)) catch return DatabaseError.OutOfMemory;
        const in_queue = arena.alloc(bool, n) catch return DatabaseError.OutOfMemory;
        @memset(in_queue, true);
        for (0..n) |u| {
            queue.appendAssumeCapacity(@intCast(u));
        }

        var q_head: usize = 0;
        var pops: usize = 0;
        while (q_head < queue.items.len and pops < max_pops) {
            const u = queue.items[q_head];
            q_head += 1;
            in_queue[u] = false;
            pops += 1;

            if (tryMoveVertex(
                g,
                u,
                comm,
                comm_tot,
                comm_size,
                free_comms,
                &free_top,
                comm_weight,
                comm_seen,
                neighbor_comms,
                resolution,
                two_m,
            )) {
                any_moved = true;
                const new_c = comm[u];
                for (g.offsets[u]..g.offsets[@as(usize, u) + 1]) |e_idx| {
                    const v = g.targets[e_idx];
                    if (comm[v] != new_c and !in_queue[v]) {
                        in_queue[v] = true;
                        queue.append(arena, v) catch return DatabaseError.OutOfMemory;
                    }
                }
            }
        }
    }

    return any_moved;
}

/// Compacts arbitrary community IDs `comm[0..n]` (`< n`) into dense `0..K`, returning `K`.
fn compactPartitionInPlace(arena: Allocator, comm: []u32) DatabaseError!u32 {
    const n = comm.len;
    const remap = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    @memset(remap, NONE);
    var next_id: u32 = 0;
    for (comm) |*c| {
        if (remap[c.*] == NONE) {
            remap[c.*] = next_id;
            next_id += 1;
        }
        c.* = remap[c.*];
    }
    return next_id;
}

fn buildCommunityResult(
    allocator: Allocator,
    arena: Allocator,
    csr: *const CsrGraph,
    raw_comm: []const u32,
    resolution: f64,
) DatabaseError!CommunityResult {
    const n = csr.nodeCount();
    if (n == 0) {
        const empty = allocator.alloc(CommunityEntry, 0) catch return DatabaseError.OutOfMemory;
        return .{
            .allocator = allocator,
            .entries = empty,
            .community_count = 0,
            .modularity = 0.0,
        };
    }

    const canon = try canonicalizePartition(arena, csr, raw_comm);
    const modularity = try computeModularity(arena, csr, canon.group_of_vertex, canon.group_count, resolution);

    const entries = allocator.alloc(CommunityEntry, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| {
        const cid = canon.group_of_vertex[u];
        entries[u] = .{
            .node_id = csr.node_ids[u],
            .community_id = cid,
            .community_size = canon.group_sizes[cid],
            .modularity = modularity,
        };
    }

    // Order rows deterministically by canonical `communityId` ASC (largest communities first),
    // ties by `nodeId` ASC.
    std.mem.sort(CommunityEntry, entries, {}, struct {
        fn lessThan(_: void, lhs: CommunityEntry, rhs: CommunityEntry) bool {
            if (lhs.community_id != rhs.community_id) return lhs.community_id < rhs.community_id;
            return lhs.node_id < rhs.node_id;
        }
    }.lessThan);

    return .{
        .allocator = allocator,
        .entries = entries,
        .community_count = canon.group_count,
        .modularity = modularity,
    };
}

// ============================================================================
// 2. Louvain Modularity Community Detection
// ============================================================================

pub fn louvainOnCsr(
    allocator: Allocator,
    csr: *const CsrGraph,
    options: LouvainOptions,
) DatabaseError!CommunityResult {
    if (!std.math.isFinite(options.resolution) or options.resolution <= 0.0) {
        return DatabaseError.InvalidArgument;
    }

    const n = csr.nodeCount();
    if (n == 0) {
        const empty = allocator.alloc(CommunityEntry, 0) catch return DatabaseError.OutOfMemory;
        return .{
            .allocator = allocator,
            .entries = empty,
            .community_count = 0,
            .modularity = 0.0,
        };
    }

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Maps each original CSR vertex `0..n` -> its current super-node at level `l`.
    const orig_to_current = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| orig_to_current[u] = @intCast(u);

    var current_graph = try WeightedGraph.fromCsr(a, csr);
    const max_levels: u32 = @max(@as(u32, 1), options.max_levels);

    var level: u32 = 0;
    while (level < max_levels) : (level += 1) {
        const nl = current_graph.num_nodes;
        const level_comm = a.alloc(u32, nl) catch return DatabaseError.OutOfMemory;
        for (0..nl) |u| level_comm[u] = @intCast(u);

        const moved = try moveNodesModularity(
            a,
            &current_graph,
            level_comm,
            options.resolution,
            options.max_iterations,
            false,
        );
        const num_comms = try compactPartitionInPlace(a, level_comm);

        for (0..n) |orig_u| {
            orig_to_current[orig_u] = level_comm[orig_to_current[orig_u]];
        }

        if (!moved or num_comms == nl or num_comms <= 1 or level + 1 >= max_levels) {
            break;
        }

        current_graph = try current_graph.aggregate(a, level_comm, num_comms);
    }

    return buildCommunityResult(allocator, a, csr, orig_to_current, options.resolution);
}

pub fn louvainInTxn(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    options: LouvainOptions,
) DatabaseError!CommunityResult {
    var csr = try CsrGraph.build(allocator, db, txn, options.label, options.relationship_type);
    defer csr.deinit();
    return louvainOnCsr(allocator, &csr, options);
}

pub fn louvain(
    allocator: Allocator,
    db: *Database,
    options: LouvainOptions,
) DatabaseError!CommunityResult {
    return louvainInTxn(allocator, db, null, options);
}

// ============================================================================
// 3. Leiden Community Detection (with Partition Refinement Phase)
// ============================================================================

const RefinementResult = struct {
    node_to_refined: []u32,
    num_refined: u32,
    refined_to_parent_comm: []u32,
};

/// Traag-Waltman-van Eck (2019) Leiden `RefinePartition`:
/// Starts from singleton sub-communities inside each community `S` of `parent_comm`
/// and merges well-connected singletons only into well-connected sub-communities
/// `R <= S` where `k_{u, R} > 0` and `Delta Q >= 0`, splitting poorly connected or
/// disconnected subgraphs before graph aggregation.
fn refineLeidenPartition(
    arena: Allocator,
    g: *const WeightedGraph,
    parent_comm: []const u32,
    num_parents: u32,
    resolution: f64,
) DatabaseError!RefinementResult {
    const nl = g.num_nodes;
    const two_m = g.total_weight_2m;

    const parent_offsets = arena.alloc(u32, @as(usize, num_parents) + 1) catch return DatabaseError.OutOfMemory;
    @memset(parent_offsets, 0);
    const parent_tot = arena.alloc(f64, num_parents) catch return DatabaseError.OutOfMemory;
    @memset(parent_tot, 0.0);

    for (0..nl) |u| {
        const s = parent_comm[u];
        parent_offsets[@as(usize, s) + 1] += 1;
        parent_tot[s] += g.degrees[u];
    }
    for (0..num_parents) |s| {
        parent_offsets[s + 1] += parent_offsets[s];
    }

    const parent_members = arena.alloc(u32, nl) catch return DatabaseError.OutOfMemory;
    const cursor = arena.alloc(u32, num_parents) catch return DatabaseError.OutOfMemory;
    @memcpy(cursor, parent_offsets[0..num_parents]);
    for (0..nl) |u| {
        const s = parent_comm[u];
        const pos = cursor[s];
        parent_members[pos] = @intCast(u);
        cursor[s] = pos + 1;
    }

    const refined_comm = arena.alloc(u32, nl) catch return DatabaseError.OutOfMemory;
    const refined_size = arena.alloc(u32, nl) catch return DatabaseError.OutOfMemory;
    const refined_tot = arena.alloc(f64, nl) catch return DatabaseError.OutOfMemory;
    const node_cut_in_s = arena.alloc(f64, nl) catch return DatabaseError.OutOfMemory;
    const refined_cut_in_s = arena.alloc(f64, nl) catch return DatabaseError.OutOfMemory;

    for (0..nl) |u| {
        refined_comm[u] = @intCast(u);
        refined_size[u] = 1;
        refined_tot[u] = g.degrees[u];

        const su = parent_comm[u];
        var w_in_s: f64 = 0.0;
        for (g.offsets[u]..g.offsets[u + 1]) |e_idx| {
            const v = g.targets[e_idx];
            if (parent_comm[v] == su) {
                w_in_s += g.weights[e_idx];
            }
        }
        node_cut_in_s[u] = w_in_s;
        refined_cut_in_s[u] = w_in_s;
    }

    if (two_m > 0.0) {
        const sub_weight = arena.alloc(f64, nl) catch return DatabaseError.OutOfMemory;
        @memset(sub_weight, 0.0);
        const sub_seen = arena.alloc(bool, nl) catch return DatabaseError.OutOfMemory;
        @memset(sub_seen, false);
        const touched_subs = arena.alloc(u32, nl) catch return DatabaseError.OutOfMemory;

        for (0..num_parents) |s_usize| {
            const s: u32 = @intCast(s_usize);
            const members = parent_members[parent_offsets[s_usize]..parent_offsets[s_usize + 1]];
            if (members.len <= 1) continue;

            const tot_s = parent_tot[s_usize];
            for (members) |u| {
                const ru = refined_comm[u];
                if (refined_size[ru] != 1) continue;

                const k_u = g.degrees[u];
                const min_cut_u = resolution * k_u * @max(0.0, tot_s - k_u) / two_m;
                if (refined_cut_in_s[ru] + 1e-12 < min_cut_u) continue;

                var touched_len: usize = 0;
                for (g.offsets[u]..g.offsets[@as(usize, u) + 1]) |e_idx| {
                    const v = g.targets[e_idx];
                    if (parent_comm[v] != s) continue;
                    const rv = refined_comm[v];
                    if (rv == ru) continue;
                    if (!sub_seen[rv]) {
                        sub_seen[rv] = true;
                        sub_weight[rv] = g.weights[e_idx];
                        touched_subs[touched_len] = rv;
                        touched_len += 1;
                    } else {
                        sub_weight[rv] += g.weights[e_idx];
                    }
                }

                var best_r: u32 = NONE;
                var best_gain: f64 = -std.math.inf(f64);

                for (touched_subs[0..touched_len]) |r| {
                    const tot_r = refined_tot[r];
                    const min_cut_r = resolution * tot_r * @max(0.0, tot_s - tot_r) / two_m;
                    if (refined_cut_in_s[r] + 1e-12 < min_cut_r) continue;

                    const gain = sub_weight[r] - resolution * k_u * tot_r / two_m;
                    if (gain >= -1e-12) {
                        if (best_r == NONE or gain > best_gain + 1e-12 or
                            (@abs(gain - best_gain) <= 1e-12 and r < best_r))
                        {
                            best_gain = gain;
                            best_r = r;
                        }
                    }
                }

                const k_u_best: f64 = if (best_r != NONE) sub_weight[best_r] else 0.0;
                for (touched_subs[0..touched_len]) |r| {
                    sub_seen[r] = false;
                    sub_weight[r] = 0.0;
                }

                if (best_r != NONE) {
                    refined_comm[u] = best_r;
                    refined_size[ru] = 0;
                    refined_size[best_r] += 1;
                    refined_tot[best_r] += k_u;
                    refined_cut_in_s[best_r] = @max(
                        0.0,
                        refined_cut_in_s[best_r] + node_cut_in_s[u] - 2.0 * k_u_best,
                    );
                }
            }
        }
    }

    const num_refined = try compactPartitionInPlace(arena, refined_comm);
    const refined_to_parent = arena.alloc(u32, num_refined) catch return DatabaseError.OutOfMemory;
    for (0..nl) |u| {
        refined_to_parent[refined_comm[u]] = parent_comm[u];
    }

    return .{
        .node_to_refined = refined_comm,
        .num_refined = num_refined,
        .refined_to_parent_comm = refined_to_parent,
    };
}

/// Splits any internally disconnected community into its connected components over
/// `csr`'s symmetric undirected adjacency lists in O(N + M) time.
fn enforceConnectedCommunities(
    arena: Allocator,
    csr: *const CsrGraph,
    comm: []u32,
) DatabaseError!void {
    const n = csr.nodeCount();
    if (n <= 1) return;

    const visited = arena.alloc(bool, n) catch return DatabaseError.OutOfMemory;
    @memset(visited, false);
    const new_comm = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    const queue = arena.alloc(u32, n) catch return DatabaseError.OutOfMemory;

    var next_label: u32 = 0;
    for (0..n) |start_usize| {
        if (visited[start_usize]) continue;
        const start_u: u32 = @intCast(start_usize);
        const target_c = comm[start_usize];

        visited[start_usize] = true;
        new_comm[start_usize] = next_label;
        queue[0] = start_u;
        var head: usize = 0;
        var tail: usize = 1;

        while (head < tail) : (head += 1) {
            const u = queue[head];
            for (csr.undirNeighbors(u)) |v| {
                if (!visited[v] and comm[v] == target_c) {
                    visited[v] = true;
                    new_comm[v] = next_label;
                    queue[tail] = v;
                    tail += 1;
                }
            }
        }
        next_label += 1;
    }

    @memcpy(comm, new_comm);
}

pub fn leidenOnCsr(
    allocator: Allocator,
    csr: *const CsrGraph,
    options: LeidenOptions,
) DatabaseError!CommunityResult {
    if (!std.math.isFinite(options.resolution) or options.resolution <= 0.0) {
        return DatabaseError.InvalidArgument;
    }

    const n = csr.nodeCount();
    if (n == 0) {
        const empty = allocator.alloc(CommunityEntry, 0) catch return DatabaseError.OutOfMemory;
        return .{
            .allocator = allocator,
            .entries = empty,
            .community_count = 0,
            .modularity = 0.0,
        };
    }

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Maps original vertex `0..n` -> current super-node in `current_graph`.
    const orig_to_super = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| orig_to_super[u] = @intCast(u);

    var current_graph = try WeightedGraph.fromCsr(a, csr);
    var level_comm = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| level_comm[u] = @intCast(u);

    const orig_final_comm = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    const max_levels: u32 = @max(@as(u32, 1), options.max_levels);

    var level: u32 = 0;
    while (level < max_levels) : (level += 1) {
        const nl = current_graph.num_nodes;

        const moved = try moveNodesModularity(
            a,
            &current_graph,
            level_comm,
            options.resolution,
            options.max_iterations,
            true,
        );
        const num_comms = try compactPartitionInPlace(a, level_comm);

        for (0..n) |orig_u| {
            orig_final_comm[orig_u] = level_comm[orig_to_super[orig_u]];
        }

        // Traag et al. termination: every community in P has size 1 (`num_comms == nl`),
        // or everything collapsed to 1 community, or we reached `max_levels`.
        if (num_comms == nl or num_comms <= 1 or level + 1 >= max_levels) {
            break;
        }

        // Phase 2: Leiden Refinement of P into well-connected sub-communities P_refined.
        const refined = try refineLeidenPartition(
            a,
            &current_graph,
            level_comm,
            num_comms,
            options.resolution,
        );

        // Guard against vacuous coarsening if neither MoveNodesFast nor RefinePartition changed anything.
        if (!moved and refined.num_refined == nl) {
            break;
        }

        // Phase 3: Aggregate G over P_refined, initializing next level's P from parent communities!
        for (0..n) |orig_u| {
            orig_to_super[orig_u] = refined.node_to_refined[orig_to_super[orig_u]];
        }
        current_graph = try current_graph.aggregate(a, refined.node_to_refined, refined.num_refined);
        level_comm = refined.refined_to_parent_comm;
    }

    // Guarantee connected communities even when `max_levels = 1` caps refinement coarsening.
    try enforceConnectedCommunities(a, csr, orig_final_comm);

    return buildCommunityResult(allocator, a, csr, orig_final_comm, options.resolution);
}

pub fn leidenInTxn(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    options: LeidenOptions,
) DatabaseError!CommunityResult {
    var csr = try CsrGraph.build(allocator, db, txn, options.label, options.relationship_type);
    defer csr.deinit();
    return leidenOnCsr(allocator, &csr, options);
}

pub fn leiden(
    allocator: Allocator,
    db: *Database,
    options: LeidenOptions,
) DatabaseError!CommunityResult {
    return leidenInTxn(allocator, db, null, options);
}

// ============================================================================
// 4. Weakly Connected Components (Path-Halving Union-Find)
// ============================================================================

pub fn wccOnCsr(
    allocator: Allocator,
    csr: *const CsrGraph,
) DatabaseError![]WccEntry {
    const n = csr.nodeCount();
    if (n == 0) {
        return allocator.alloc(WccEntry, 0) catch return DatabaseError.OutOfMemory;
    }

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const parent = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    const comp_size = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| {
        parent[u] = @intCast(u);
        comp_size[u] = 1;
    }

    const findRoot = struct {
        fn find(p: []u32, x: u32) u32 {
            var cur = x;
            while (p[cur] != cur) {
                p[cur] = p[p[cur]];
                cur = p[cur];
            }
            return cur;
        }
    }.find;

    for (0..n) |u_usize| {
        const u: u32 = @intCast(u_usize);
        for (csr.outNeighbors(u)) |v| {
            var ru = findRoot(parent, u);
            var rv = findRoot(parent, v);
            if (ru != rv) {
                if (comp_size[ru] < comp_size[rv]) {
                    std.mem.swap(u32, &ru, &rv);
                }
                parent[rv] = ru;
                comp_size[ru] += comp_size[rv];
            }
        }
    }

    const roots = a.alloc(u32, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| {
        roots[u] = findRoot(parent, @intCast(u));
    }

    const canon = try canonicalizePartition(a, csr, roots);
    const out = allocator.alloc(WccEntry, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| {
        const cid = canon.group_of_vertex[u];
        out[u] = .{
            .node_id = csr.node_ids[u],
            .component_id = cid,
            .component_size = canon.group_sizes[cid],
        };
    }

    std.mem.sort(WccEntry, out, {}, struct {
        fn lessThan(_: void, lhs: WccEntry, rhs: WccEntry) bool {
            if (lhs.component_id != rhs.component_id) return lhs.component_id < rhs.component_id;
            return lhs.node_id < rhs.node_id;
        }
    }.lessThan);

    return out;
}

pub fn wccInTxn(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    options: WccOptions,
) DatabaseError![]WccEntry {
    var csr = try CsrGraph.build(allocator, db, txn, options.label, options.relationship_type);
    defer csr.deinit();
    return wccOnCsr(allocator, &csr);
}

pub fn wcc(
    allocator: Allocator,
    db: *Database,
    options: WccOptions,
) DatabaseError![]WccEntry {
    return wccInTxn(allocator, db, null, options);
}

// ============================================================================
// 5. Degree Centrality
// ============================================================================

pub fn degreeOnCsr(
    allocator: Allocator,
    csr: *const CsrGraph,
    options: DegreeOptions,
) DatabaseError![]DegreeEntry {
    const n = csr.nodeCount();
    if (n == 0 or options.max_results == 0) {
        return allocator.alloc(DegreeEntry, 0) catch return DatabaseError.OutOfMemory;
    }

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const all = a.alloc(DegreeEntry, n) catch return DatabaseError.OutOfMemory;
    for (0..n) |u| {
        const out_deg: u64 = csr.out_offsets[u + 1] - csr.out_offsets[u];
        const in_deg: u64 = csr.in_offsets[u + 1] - csr.in_offsets[u];
        const deg: u64 = switch (options.direction) {
            .outgoing => out_deg,
            .incoming => in_deg,
            .both => in_deg + out_deg,
        };
        all[u] = .{
            .node_id = csr.node_ids[u],
            .in_degree = in_deg,
            .out_degree = out_deg,
            .degree = deg,
        };
    }

    std.mem.sort(DegreeEntry, all, {}, struct {
        fn lessThan(_: void, lhs: DegreeEntry, rhs: DegreeEntry) bool {
            if (lhs.degree != rhs.degree) return lhs.degree > rhs.degree;
            return lhs.node_id < rhs.node_id;
        }
    }.lessThan);

    const take = @min(@as(usize, n), @as(usize, options.max_results));
    const out = allocator.alloc(DegreeEntry, take) catch return DatabaseError.OutOfMemory;
    @memcpy(out, all[0..take]);
    return out;
}

pub fn degreeInTxn(
    allocator: Allocator,
    db: *Database,
    txn: ?*Transaction,
    options: DegreeOptions,
) DatabaseError![]DegreeEntry {
    var csr = try CsrGraph.build(allocator, db, txn, options.label, options.relationship_type);
    defer csr.deinit();
    return degreeOnCsr(allocator, &csr, options);
}

pub fn degree(
    allocator: Allocator,
    db: *Database,
    options: DegreeOptions,
) DatabaseError![]DegreeEntry {
    return degreeInTxn(allocator, db, null, options);
}

// ============================================================================
// Unit Tests
// ============================================================================

fn verifyCommunitiesConnected(allocator: Allocator, csr: *const CsrGraph, res: *const CommunityResult) !void {
    const n = csr.nodeCount();
    try std.testing.expectEqual(@as(usize, n), res.entries.len);
    if (n == 0) return;

    const comm_of = try allocator.alloc(u64, n);
    defer allocator.free(comm_of);
    for (res.entries) |e| {
        const idx = csr.vertexIndex(e.node_id).?;
        comm_of[idx] = e.community_id;
    }

    for (0..res.community_count) |cid| {
        var first_v: ?u32 = null;
        var expected_count: usize = 0;
        for (0..n) |u| {
            if (comm_of[u] == cid) {
                if (first_v == null) first_v = @intCast(u);
                expected_count += 1;
            }
        }
        if (expected_count <= 1) continue;

        var visited = try allocator.alloc(bool, n);
        defer allocator.free(visited);
        @memset(visited, false);

        var queue = try allocator.alloc(u32, n);
        defer allocator.free(queue);
        visited[first_v.?] = true;
        queue[0] = first_v.?;
        var head: usize = 0;
        var tail: usize = 1;

        while (head < tail) : (head += 1) {
            const u = queue[head];
            for (csr.undirNeighbors(u)) |v| {
                if (!visited[v] and comm_of[v] == cid) {
                    visited[v] = true;
                    queue[tail] = v;
                    tail += 1;
                }
            }
        }
        try std.testing.expectEqual(expected_count, tail);
    }
}

test "analytics: empty graph returns 0 rows without crash or NaN" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    var csr = try CsrGraph.build(allocator, db, null, null, null);
    defer csr.deinit();
    try std.testing.expectEqual(@as(u32, 0), csr.nodeCount());
    try std.testing.expectEqual(@as(usize, 0), csr.edgeCount());

    const pr = try pageRank(allocator, db, .{});
    defer allocator.free(pr);
    try std.testing.expectEqual(@as(usize, 0), pr.len);

    var lv = try louvain(allocator, db, .{});
    defer lv.deinit();
    try std.testing.expectEqual(@as(usize, 0), lv.entries.len);
    try std.testing.expectEqual(@as(f64, 0.0), lv.modularity);

    var ld = try leiden(allocator, db, .{});
    defer ld.deinit();
    try std.testing.expectEqual(@as(usize, 0), ld.entries.len);
    try std.testing.expectEqual(@as(f64, 0.0), ld.modularity);

    const comps = try wcc(allocator, db, .{});
    defer allocator.free(comps);
    try std.testing.expectEqual(@as(usize, 0), comps.len);

    const degs = try degree(allocator, db, .{});
    defer allocator.free(degs);
    try std.testing.expectEqual(@as(usize, 0), degs.len);
}

test "analytics: star citation graph PageRank ranks hub highest and sums to 1.0" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    const paper_labels = [_][]const u8{"Paper"};
    const hub = try db.createNode(null, &paper_labels);
    var spokes: [6]NodeId = undefined;
    for (&spokes) |*s| {
        s.* = try db.createNode(null, &paper_labels);
        try db.createEdge(null, s.*, hub, "CITES");
    }

    const ranked = try pageRank(allocator, db, .{ .damping = 0.85, .max_iterations = 50, .tolerance = 1e-9 });
    defer allocator.free(ranked);

    try std.testing.expectEqual(@as(usize, 7), ranked.len);
    try std.testing.expectEqual(hub, ranked[0].node_id);
    try std.testing.expectEqual(@as(i64, 1), ranked[0].rank);
    try std.testing.expect(ranked[0].score > ranked[1].score * 3.0);

    var sum: f64 = 0.0;
    for (ranked, 0..) |entry, i| {
        try std.testing.expectEqual(@as(i64, @intCast(i + 1)), entry.rank);
        sum += entry.score;
    }
    try std.testing.expectApproxEqAbs(@as(f64, 1.0), sum, 1e-9);
}

test "analytics: barbell two-clique graph separates under Louvain and Leiden with Q > 0.3 and connected communities" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    const entity_lbl = [_][]const u8{"Entity"};
    var clique_a: [5]NodeId = undefined;
    var clique_b: [4]NodeId = undefined;
    for (&clique_a) |*n| n.* = try db.createNode(null, &entity_lbl);
    for (&clique_b) |*n| n.* = try db.createNode(null, &entity_lbl);

    for (0..clique_a.len) |i| {
        for (i + 1..clique_a.len) |j| {
            try db.createEdge(null, clique_a[i], clique_a[j], "RELATED");
        }
    }
    for (0..clique_b.len) |i| {
        for (i + 1..clique_b.len) |j| {
            try db.createEdge(null, clique_b[i], clique_b[j], "RELATED");
        }
    }
    // Single weak bridge connecting the 5-clique and 4-clique.
    try db.createEdge(null, clique_a[0], clique_b[0], "RELATED");

    var csr = try CsrGraph.build(allocator, db, null, null, null);
    defer csr.deinit();

    var lv = try louvainOnCsr(allocator, &csr, .{});
    defer lv.deinit();
    try std.testing.expectEqual(@as(usize, 2), lv.community_count);
    try std.testing.expect(lv.modularity > 0.35 and lv.modularity <= 1.0);
    // Canonical ID 0 is the 5-node clique, canonical ID 1 is the 4-node clique.
    for (lv.entries) |e| {
        if (std.mem.indexOfScalar(NodeId, &clique_a, e.node_id) != null) {
            try std.testing.expectEqual(@as(u64, 0), e.community_id);
            try std.testing.expectEqual(@as(u64, 5), e.community_size);
        } else {
            try std.testing.expectEqual(@as(u64, 1), e.community_id);
            try std.testing.expectEqual(@as(u64, 4), e.community_size);
        }
    }

    var ld = try leidenOnCsr(allocator, &csr, .{});
    defer ld.deinit();
    try std.testing.expectEqual(@as(usize, 2), ld.community_count);
    try std.testing.expect(ld.modularity > 0.35 and ld.modularity <= 1.0);
    try verifyCommunitiesConnected(allocator, &csr, &ld);

    // Bridge-trap / ring-of-cliques topology: verify Leiden never produces disconnected communities.
    var ring_cliques: [4][4]NodeId = undefined;
    for (&ring_cliques) |*clq| {
        for (clq) |*n| n.* = try db.createNode(null, &entity_lbl);
        for (0..4) |i| {
            for (i + 1..4) |j| {
                try db.createEdge(null, clq[i], clq[j], "RELATED");
            }
        }
    }
    const bridge = try db.createNode(null, &entity_lbl);
    try db.createEdge(null, bridge, ring_cliques[0][0], "RELATED");
    try db.createEdge(null, bridge, ring_cliques[1][0], "RELATED");
    // Strong pull from bridge into clique 2 (3 edges) + ring link to clique 3.
    try db.createEdge(null, bridge, ring_cliques[2][0], "RELATED");
    try db.createEdge(null, bridge, ring_cliques[2][1], "RELATED");
    try db.createEdge(null, bridge, ring_cliques[2][2], "RELATED");
    try db.createEdge(null, ring_cliques[2][3], ring_cliques[3][0], "RELATED");

    var full_csr = try CsrGraph.build(allocator, db, null, null, null);
    defer full_csr.deinit();
    var full_leiden = try leidenOnCsr(allocator, &full_csr, .{});
    defer full_leiden.deinit();
    try std.testing.expect(full_leiden.modularity > 0.4);
    try verifyCommunitiesConnected(allocator, &full_csr, &full_leiden);
}

test "analytics: WCC and Degree centrality with label and relationship_type filtering" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    const person_lbl = [_][]const u8{"Person"};
    const tag_lbl = [_][]const u8{"Tag"};

    const p1 = try db.createNode(null, &person_lbl);
    const p2 = try db.createNode(null, &person_lbl);
    const p3 = try db.createNode(null, &person_lbl);
    const p4 = try db.createNode(null, &person_lbl);
    const p5 = try db.createNode(null, &person_lbl);
    const t1 = try db.createNode(null, &tag_lbl);

    // Component A (size 3): p1 -> p2 -> p3, plus p1 -> p3
    try db.createEdge(null, p1, p2, "KNOWS");
    try db.createEdge(null, p2, p3, "KNOWS");
    try db.createEdge(null, p1, p3, "KNOWS");
    // Component B (size 2): p4 -> p5
    try db.createEdge(null, p4, p5, "KNOWS");
    // Cross-type bridge via Tag (ignored when label='Person' or relationship_type='KNOWS')
    try db.createEdge(null, p3, t1, "TAGGED");
    try db.createEdge(null, p4, t1, "TAGGED");

    // Unfiltered WCC: all 6 nodes join 1 component via Tag t1.
    const all_wcc = try wcc(allocator, db, .{});
    defer allocator.free(all_wcc);
    try std.testing.expectEqual(@as(usize, 6), all_wcc.len);
    for (all_wcc) |e| {
        try std.testing.expectEqual(@as(u64, 0), e.component_id);
        try std.testing.expectEqual(@as(u64, 6), e.component_size);
    }

    // Filtered WCC (label='Person', relationship_type='KNOWS'): 2 components of sizes 3 and 2.
    const person_wcc = try wcc(allocator, db, .{ .label = "Person", .relationship_type = "KNOWS" });
    defer allocator.free(person_wcc);
    try std.testing.expectEqual(@as(usize, 5), person_wcc.len);
    try std.testing.expectEqual(@as(u64, 0), person_wcc[0].component_id);
    try std.testing.expectEqual(@as(u64, 3), person_wcc[0].component_size);
    try std.testing.expectEqual(@as(u64, 1), person_wcc[3].component_id);
    try std.testing.expectEqual(@as(u64, 2), person_wcc[3].component_size);

    // Degree centrality with direction and max_results
    const top_out = try degree(allocator, db, .{
        .max_results = 2,
        .direction = .outgoing,
        .label = "Person",
        .relationship_type = "KNOWS",
    });
    defer allocator.free(top_out);
    try std.testing.expectEqual(@as(usize, 2), top_out.len);
    try std.testing.expectEqual(p1, top_out[0].node_id);
    try std.testing.expectEqual(@as(u64, 2), top_out[0].out_degree);
    try std.testing.expectEqual(@as(u64, 0), top_out[0].in_degree);
    try std.testing.expectEqual(@as(u64, 2), top_out[0].degree);
}

test "analytics: CsrGraph respects MVCC transaction isolation for uncommitted nodes and edges" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    const lbl = [_][]const u8{"Doc"};
    const n1 = try db.createNode(null, &lbl);
    const n2 = try db.createNode(null, &lbl);

    var txn = try db.beginTransaction(.read_write);
    errdefer db.abortTransaction(&txn) catch {};

    const n3 = try db.createNode(&txn, &lbl);
    try db.createEdge(&txn, n1, n2, "LINKS");
    try db.createEdge(&txn, n2, n3, "LINKS");

    // Outside txn: 2 disconnected nodes, 0 edges.
    const committed_wcc = try wccInTxn(allocator, db, null, .{});
    defer allocator.free(committed_wcc);
    try std.testing.expectEqual(@as(usize, 2), committed_wcc.len);
    try std.testing.expectEqual(@as(u64, 1), committed_wcc[0].component_size);

    // Inside txn: 3 connected nodes in 1 component of size 3.
    const txn_wcc = try wccInTxn(allocator, db, &txn, .{});
    defer allocator.free(txn_wcc);
    try std.testing.expectEqual(@as(usize, 3), txn_wcc.len);
    try std.testing.expectEqual(@as(u64, 0), txn_wcc[0].component_id);
    try std.testing.expectEqual(@as(u64, 3), txn_wcc[0].component_size);

    const txn_pr = try pageRankInTxn(allocator, db, &txn, .{});
    defer allocator.free(txn_pr);
    try std.testing.expectEqual(@as(usize, 3), txn_pr.len);
    try std.testing.expectEqual(n3, txn_pr[0].node_id);

    try db.abortTransaction(&txn);
}
