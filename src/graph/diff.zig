//! Copy-on-Write Graph Branch Diff & Atomic Fork Merge (`diffFrom` / `mergeFork`).
//!
//! Compares a Copy-on-Write fork (or any candidate database) against a baseline
//! database, tracking fork-horizon ID boundaries so concurrent allocations on
//! both parent and fork never collide or misclassify post-fork parent writes as
//! fork deletions. Supports canonical JSON export (`formatDiffJson`) and single-
//! transaction atomic merge (`mergeFork`) with automatic ID remapping.

const std = @import("std");
const lattice = @import("lattice");
const Allocator = std.mem.Allocator;
const types = lattice.core.types;
const NodeId = types.NodeId;
const EdgeId = types.EdgeId;
const PropertyValue = types.PropertyValue;
const database_mod = lattice.storage.database;
const Database = database_mod.Database;
const DatabaseError = database_mod.DatabaseError;
const PropertyEntry = Database.PropertyEntry;
const EdgeRef = database_mod.EdgeRef;
const blobs_mod = lattice.storage.blobs;

pub const PropertyUpdate = struct {
    key: []const u8,
    old_value: ?PropertyValue,
    new_value: PropertyValue,
};

pub const PropertyRemoval = struct {
    key: []const u8,
    old_value: PropertyValue,
};

pub const AddedNode = struct {
    node_id: NodeId,
    labels: []const []const u8,
    properties: []const PropertyEntry,
    vector: ?[]const f32,
};

pub const DeletedNode = struct {
    node_id: NodeId,
    labels: []const []const u8,
};

pub const ModifiedNode = struct {
    node_id: NodeId,
    labels_added: []const []const u8,
    labels_removed: []const []const u8,
    properties_set: []const PropertyUpdate,
    properties_removed: []const PropertyRemoval,
    vector_changed: bool,
    new_vector: ?[]const f32,
};

pub const AddedEdge = struct {
    edge_id: EdgeId,
    source: NodeId,
    target: NodeId,
    edge_type: []const u8,
    properties: []const PropertyEntry,
};

pub const DeletedEdge = struct {
    edge_id: EdgeId,
    source: NodeId,
    target: NodeId,
    edge_type: []const u8,
};

pub const ModifiedEdge = struct {
    edge_id: EdgeId,
    source: NodeId,
    target: NodeId,
    edge_type: []const u8,
    properties_set: []const PropertyUpdate,
    properties_removed: []const PropertyRemoval,
};

pub const MergeStats = struct {
    nodes_added: u64 = 0,
    nodes_modified: u64 = 0,
    nodes_deleted: u64 = 0,
    edges_added: u64 = 0,
    edges_modified: u64 = 0,
    edges_deleted: u64 = 0,
};

/// Arena-backed structured delta between `branch_db` and `base_db`.
pub const GraphDiff = struct {
    arena: std.heap.ArenaAllocator,
    node_horizon: NodeId,
    edge_horizon: EdgeId,
    nodes_added: []const AddedNode,
    nodes_modified: []const ModifiedNode,
    nodes_deleted: []const DeletedNode,
    edges_added: []const AddedEdge,
    edges_modified: []const ModifiedEdge,
    edges_deleted: []const DeletedEdge,

    pub fn deinit(self: *GraphDiff) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn isEmpty(self: *const GraphDiff) bool {
        return self.nodes_added.len == 0 and
            self.nodes_modified.len == 0 and
            self.nodes_deleted.len == 0 and
            self.edges_added.len == 0 and
            self.edges_modified.len == 0 and
            self.edges_deleted.len == 0;
    }
};

pub fn propertyValueEql(a: PropertyValue, b: PropertyValue) bool {
    if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
    return switch (a) {
        .null_val => true,
        .bool_val => |av| av == b.bool_val,
        .int_val => |av| av == b.int_val,
        .float_val => |av| @as(u64, @bitCast(av)) == @as(u64, @bitCast(b.float_val)),
        .string_val => |av| std.mem.eql(u8, av, b.string_val),
        .bytes_val => |av| std.mem.eql(u8, av, b.bytes_val),
        .vector_val => |av| std.mem.eql(f32, av, b.vector_val),
        .list_val => |av| {
            const bv = b.list_val;
            if (av.len != bv.len) return false;
            for (av, bv) |ae, be| {
                if (!propertyValueEql(ae, be)) return false;
            }
            return true;
        },
        .map_val => |av| {
            const bv = b.map_val;
            if (av.len != bv.len) return false;
            for (av) |ae| {
                var matched = false;
                for (bv) |be| {
                    if (std.mem.eql(u8, ae.key, be.key)) {
                        if (!propertyValueEql(ae.value, be.value)) return false;
                        matched = true;
                        break;
                    }
                }
                if (!matched) return false;
            }
            return true;
        },
        .span_val => |av| av.eql(b.span_val),
    };
}

fn spansEqualAcrossDbs(
    base_db: *Database,
    a: types.Span,
    branch_db: *Database,
    b: types.Span,
    blob_horizon: ?u64,
) bool {
    if (a.offset != b.offset or a.length != b.length) return false;
    if (blob_horizon) |h| {
        if (a.blob_id < h and b.blob_id < h) {
            return a.blob_id == b.blob_id;
        }
    }
    const ma = (base_db.blob_store.getMeta(a.blob_id) catch null) orelse return false;
    const mb = (branch_db.blob_store.getMeta(b.blob_id) catch null) orelse return false;
    if (ma.isText() != mb.isText()) return false;
    if (ma.byte_length == mb.byte_length and std.mem.eql(u8, &ma.blake3_hash, &mb.blake3_hash)) {
        return true;
    }
    if (a.length == 0) return true;
    const slice_a = base_db.blob_store.materializeCommittedSpan(base_db.allocator, a, false) catch return false;
    defer base_db.allocator.free(slice_a);
    const slice_b = branch_db.blob_store.materializeCommittedSpan(branch_db.allocator, b, false) catch return false;
    defer branch_db.allocator.free(slice_b);
    return std.mem.eql(u8, slice_a, slice_b);
}

fn propertyValueEqlAcrossDbs(
    base_db: *Database,
    a: PropertyValue,
    branch_db: *Database,
    b: PropertyValue,
    blob_horizon: ?u64,
) bool {
    if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
    return switch (a) {
        .span_val => |av| spansEqualAcrossDbs(base_db, av, branch_db, b.span_val, blob_horizon),
        .list_val => |av| {
            const bv = b.list_val;
            if (av.len != bv.len) return false;
            for (av, bv) |ae, be| {
                if (!propertyValueEqlAcrossDbs(base_db, ae, branch_db, be, blob_horizon)) return false;
            }
            return true;
        },
        .map_val => |av| {
            const bv = b.map_val;
            if (av.len != bv.len) return false;
            for (av) |ae| {
                var matched = false;
                for (bv) |be| {
                    if (std.mem.eql(u8, ae.key, be.key)) {
                        if (!propertyValueEqlAcrossDbs(base_db, ae.value, branch_db, be.value, blob_horizon)) return false;
                        matched = true;
                        break;
                    }
                }
                if (!matched) return false;
            }
            return true;
        },
        else => propertyValueEql(a, b),
    };
}

fn freeDbLabels(db: *Database, labels: [][]const u8) void {
    for (labels) |lbl| db.allocator.free(lbl);
    db.allocator.free(labels);
}

fn cloneLabelsSorted(arena: Allocator, labels: []const []const u8) DatabaseError![]const []const u8 {
    const out = arena.alloc([]const u8, labels.len) catch return DatabaseError.OutOfMemory;
    for (labels, 0..) |lbl, i| {
        out[i] = arena.dupe(u8, lbl) catch return DatabaseError.OutOfMemory;
    }
    std.mem.sort([]const u8, out, {}, struct {
        fn less(_: void, lhs: []const u8, rhs: []const u8) bool {
            return std.mem.lessThan(u8, lhs, rhs);
        }
    }.less);
    return out;
}

fn clonePropsSorted(arena: Allocator, props: []const PropertyEntry) DatabaseError![]const PropertyEntry {
    const out = arena.alloc(PropertyEntry, props.len) catch return DatabaseError.OutOfMemory;
    for (props, 0..) |p, i| {
        out[i] = .{
            .key = arena.dupe(u8, p.key) catch return DatabaseError.OutOfMemory,
            .value = p.value.clone(arena) catch return DatabaseError.OutOfMemory,
        };
    }
    std.mem.sort(PropertyEntry, out, {}, struct {
        fn less(_: void, lhs: PropertyEntry, rhs: PropertyEntry) bool {
            return std.mem.lessThan(u8, lhs.key, rhs.key);
        }
    }.less);
    return out;
}

fn diffPropertySlices(
    arena: Allocator,
    base_db: *Database,
    branch_db: *Database,
    blob_horizon: ?u64,
    base_sorted: []const PropertyEntry,
    branch_sorted: []const PropertyEntry,
    set_out: *[]const PropertyUpdate,
    rem_out: *[]const PropertyRemoval,
) DatabaseError!void {
    var set_list: std.ArrayList(PropertyUpdate) = .empty;
    var rem_list: std.ArrayList(PropertyRemoval) = .empty;

    var i: usize = 0;
    var j: usize = 0;
    while (i < base_sorted.len or j < branch_sorted.len) {
        if (i < base_sorted.len and j < branch_sorted.len) {
            switch (std.mem.order(u8, base_sorted[i].key, branch_sorted[j].key)) {
                .eq => {
                    if (!propertyValueEqlAcrossDbs(base_db, base_sorted[i].value, branch_db, branch_sorted[j].value, blob_horizon)) {
                        set_list.append(arena, .{
                            .key = branch_sorted[j].key,
                            .old_value = base_sorted[i].value,
                            .new_value = branch_sorted[j].value,
                        }) catch return DatabaseError.OutOfMemory;
                    }
                    i += 1;
                    j += 1;
                },
                .lt => {
                    rem_list.append(arena, .{
                        .key = base_sorted[i].key,
                        .old_value = base_sorted[i].value,
                    }) catch return DatabaseError.OutOfMemory;
                    i += 1;
                },
                .gt => {
                    set_list.append(arena, .{
                        .key = branch_sorted[j].key,
                        .old_value = null,
                        .new_value = branch_sorted[j].value,
                    }) catch return DatabaseError.OutOfMemory;
                    j += 1;
                },
            }
        } else if (i < base_sorted.len) {
            rem_list.append(arena, .{
                .key = base_sorted[i].key,
                .old_value = base_sorted[i].value,
            }) catch return DatabaseError.OutOfMemory;
            i += 1;
        } else {
            set_list.append(arena, .{
                .key = branch_sorted[j].key,
                .old_value = null,
                .new_value = branch_sorted[j].value,
            }) catch return DatabaseError.OutOfMemory;
            j += 1;
        }
    }

    set_out.* = set_list.toOwnedSlice(arena) catch return DatabaseError.OutOfMemory;
    rem_out.* = rem_list.toOwnedSlice(arena) catch return DatabaseError.OutOfMemory;
}

fn collectSortedEdgeRefs(arena: Allocator, db: *Database) DatabaseError![]EdgeRef {
    var list: std.ArrayList(EdgeRef) = .empty;
    var iter = db.edge_store.scanRefs() catch return DatabaseError.IoError;
    defer iter.deinit();
    while (iter.next() catch return DatabaseError.IoError) |ref| {
        list.append(arena, ref) catch return DatabaseError.OutOfMemory;
    }
    const items = list.toOwnedSlice(arena) catch return DatabaseError.OutOfMemory;
    std.mem.sort(EdgeRef, items, {}, struct {
        fn less(_: void, lhs: EdgeRef, rhs: EdgeRef) bool {
            return lhs.id < rhs.id;
        }
    }.less);
    return items;
}

fn resolveEdgeTypeArena(arena: Allocator, db: *Database, sym: u16) DatabaseError![]const u8 {
    const raw = db.symbol_table.resolve(sym) catch return DatabaseError.IoError;
    defer db.symbol_table.freeString(raw);
    return arena.dupe(u8, raw) catch return DatabaseError.OutOfMemory;
}

/// Compute the delta of `branch_db` relative to `base_db`.
pub fn diffFrom(
    allocator: Allocator,
    branch_db: *Database,
    base_db: *Database,
) DatabaseError!GraphDiff {
    var arena = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    const a = arena.allocator();

    const node_horizon = branch_db.fork_horizon_node_id orelse std.math.maxInt(NodeId);
    const edge_horizon = branch_db.fork_horizon_edge_id orelse std.math.maxInt(EdgeId);
    const blob_horizon = branch_db.fork_horizon_blob_id;
    const has_node_horizon = branch_db.fork_horizon_node_id != null;
    const has_edge_horizon = branch_db.fork_horizon_edge_id != null;

    // 1. Node diff
    var nodes_added: std.ArrayList(AddedNode) = .empty;
    var nodes_modified: std.ArrayList(ModifiedNode) = .empty;
    var nodes_deleted: std.ArrayList(DeletedNode) = .empty;

    const appendAddedNode = struct {
        fn run(ar: Allocator, bdb: *Database, list: *std.ArrayList(AddedNode), nid: NodeId) DatabaseError!void {
            const raw_labels = try bdb.getNodeLabelsInTxn(null, nid);
            defer freeDbLabels(bdb, raw_labels);
            const raw_props = try bdb.getNodePropertiesInTxn(null, nid);
            defer bdb.freePropertyEntries(raw_props);
            const raw_vec = try bdb.getNodeVectorInTxn(null, nid);
            defer if (raw_vec) |v| bdb.allocator.free(v);

            const vec_copy: ?[]const f32 = if (raw_vec) |v|
                (ar.dupe(f32, v) catch return DatabaseError.OutOfMemory)
            else
                null;

            list.append(ar, .{
                .node_id = nid,
                .labels = try cloneLabelsSorted(ar, raw_labels),
                .properties = try clonePropsSorted(ar, raw_props),
                .vector = vec_copy,
            }) catch return DatabaseError.OutOfMemory;
        }
    }.run;

    const appendDeletedNode = struct {
        fn run(ar: Allocator, bdb: *Database, list: *std.ArrayList(DeletedNode), nid: NodeId) DatabaseError!void {
            const raw_labels = try bdb.getNodeLabelsInTxn(null, nid);
            defer freeDbLabels(bdb, raw_labels);
            list.append(ar, .{
                .node_id = nid,
                .labels = try cloneLabelsSorted(ar, raw_labels),
            }) catch return DatabaseError.OutOfMemory;
        }
    }.run;

    const compareCommonNode = struct {
        fn run(
            ar: Allocator,
            base: *Database,
            branch: *Database,
            b_horizon: ?u64,
            nid: NodeId,
            mod_list: *std.ArrayList(ModifiedNode),
        ) DatabaseError!void {
            const base_raw_lbl = try base.getNodeLabelsInTxn(null, nid);
            defer freeDbLabels(base, base_raw_lbl);
            const branch_raw_lbl = try branch.getNodeLabelsInTxn(null, nid);
            defer freeDbLabels(branch, branch_raw_lbl);

            const base_lbl = try cloneLabelsSorted(ar, base_raw_lbl);
            const branch_lbl = try cloneLabelsSorted(ar, branch_raw_lbl);

            var lbl_added: std.ArrayList([]const u8) = .empty;
            var lbl_removed: std.ArrayList([]const u8) = .empty;
            var li: usize = 0;
            var lj: usize = 0;
            while (li < base_lbl.len or lj < branch_lbl.len) {
                if (li < base_lbl.len and lj < branch_lbl.len) {
                    switch (std.mem.order(u8, base_lbl[li], branch_lbl[lj])) {
                        .eq => {
                            li += 1;
                            lj += 1;
                        },
                        .lt => {
                            lbl_removed.append(ar, base_lbl[li]) catch return DatabaseError.OutOfMemory;
                            li += 1;
                        },
                        .gt => {
                            lbl_added.append(ar, branch_lbl[lj]) catch return DatabaseError.OutOfMemory;
                            lj += 1;
                        },
                    }
                } else if (li < base_lbl.len) {
                    lbl_removed.append(ar, base_lbl[li]) catch return DatabaseError.OutOfMemory;
                    li += 1;
                } else {
                    lbl_added.append(ar, branch_lbl[lj]) catch return DatabaseError.OutOfMemory;
                    lj += 1;
                }
            }

            const base_raw_props = try base.getNodePropertiesInTxn(null, nid);
            defer base.freePropertyEntries(base_raw_props);
            const branch_raw_props = try branch.getNodePropertiesInTxn(null, nid);
            defer branch.freePropertyEntries(branch_raw_props);

            const base_props = try clonePropsSorted(ar, base_raw_props);
            const branch_props = try clonePropsSorted(ar, branch_raw_props);

            var p_set: []const PropertyUpdate = &.{};
            var p_rem: []const PropertyRemoval = &.{};
            try diffPropertySlices(ar, base, branch, b_horizon, base_props, branch_props, &p_set, &p_rem);

            const base_vec = try base.getNodeVectorInTxn(null, nid);
            defer if (base_vec) |v| base.allocator.free(v);
            const branch_vec = try branch.getNodeVectorInTxn(null, nid);
            defer if (branch_vec) |v| branch.allocator.free(v);

            const vec_changed = if (base_vec != null and branch_vec != null)
                !std.mem.eql(f32, base_vec.?, branch_vec.?)
            else
                (base_vec != null) != (branch_vec != null);

            if (lbl_added.items.len > 0 or lbl_removed.items.len > 0 or p_set.len > 0 or p_rem.len > 0 or vec_changed) {
                const new_vec_copy: ?[]const f32 = if (vec_changed and branch_vec != null)
                    (ar.dupe(f32, branch_vec.?) catch return DatabaseError.OutOfMemory)
                else
                    null;

                mod_list.append(ar, .{
                    .node_id = nid,
                    .labels_added = lbl_added.toOwnedSlice(ar) catch return DatabaseError.OutOfMemory,
                    .labels_removed = lbl_removed.toOwnedSlice(ar) catch return DatabaseError.OutOfMemory,
                    .properties_set = p_set,
                    .properties_removed = p_rem,
                    .vector_changed = vec_changed,
                    .new_vector = new_vec_copy,
                }) catch return DatabaseError.OutOfMemory;
            }
        }
    }.run;

    const direct_fork_fast_path = branch_db.fork_parent_instance_id != 0 and
        branch_db.fork_parent_instance_id == base_db.instance_id and
        branch_db.fork_touched_complete;

    if (direct_fork_fast_path) {
        // O(|touched|) diff: inspects ONLY the nodes & edges actually mutated on
        // `branch_db` since `fork()`, preserving concurrent post-fork edits made
        // on `base_db` to untouched pre-fork entities!
        const touched_nids = a.alloc(NodeId, branch_db.fork_touched_nodes.count()) catch return DatabaseError.OutOfMemory;
        var n_idx: usize = 0;
        var nit = branch_db.fork_touched_nodes.keyIterator();
        while (nit.next()) |nid| {
            touched_nids[n_idx] = nid.*;
            n_idx += 1;
        }
        std.mem.sort(NodeId, touched_nids, {}, std.sort.asc(NodeId));

        for (touched_nids) |nid| {
            const branch_exists = try branch_db.nodeExistsInTxn(null, nid);
            if (has_node_horizon and nid >= node_horizon) {
                if (branch_exists) {
                    try appendAddedNode(a, branch_db, &nodes_added, nid);
                }
                continue;
            }
            const base_exists = try base_db.nodeExistsInTxn(null, nid);
            if (branch_exists and !base_exists) {
                try appendAddedNode(a, branch_db, &nodes_added, nid);
            } else if (!branch_exists and base_exists) {
                try appendDeletedNode(a, base_db, &nodes_deleted, nid);
            } else if (branch_exists and base_exists) {
                try compareCommonNode(a, base_db, branch_db, blob_horizon, nid, &nodes_modified);
            }
        }
    } else {
        const base_nids = try base_db.getAllNodeIdsInTxn(null);
        defer base_db.allocator.free(base_nids);
        std.mem.sort(NodeId, base_nids, {}, std.sort.asc(NodeId));

        const branch_nids = try branch_db.getAllNodeIdsInTxn(null);
        defer branch_db.allocator.free(branch_nids);
        std.mem.sort(NodeId, branch_nids, {}, std.sort.asc(NodeId));

        var bi: usize = 0;
        var fi: usize = 0;
        while (bi < base_nids.len or fi < branch_nids.len) {
            if (has_node_horizon) {
                if (bi < base_nids.len and base_nids[bi] >= node_horizon) {
                    bi += 1;
                    continue;
                }
                if (fi < branch_nids.len and branch_nids[fi] >= node_horizon) {
                    try appendAddedNode(a, branch_db, &nodes_added, branch_nids[fi]);
                    fi += 1;
                    continue;
                }
            }

            if (bi < base_nids.len and fi < branch_nids.len) {
                const base_id = base_nids[bi];
                const branch_id = branch_nids[fi];
                if (base_id < branch_id) {
                    try appendDeletedNode(a, base_db, &nodes_deleted, base_id);
                    bi += 1;
                } else if (branch_id < base_id) {
                    if (!has_node_horizon) {
                        try appendAddedNode(a, branch_db, &nodes_added, branch_id);
                    }
                    fi += 1;
                } else {
                    try compareCommonNode(a, base_db, branch_db, blob_horizon, branch_id, &nodes_modified);
                    bi += 1;
                    fi += 1;
                }
            } else if (bi < base_nids.len) {
                try appendDeletedNode(a, base_db, &nodes_deleted, base_nids[bi]);
                bi += 1;
            } else {
                if (!has_node_horizon or branch_nids[fi] >= node_horizon) {
                    try appendAddedNode(a, branch_db, &nodes_added, branch_nids[fi]);
                }
                fi += 1;
            }
        }
    }

    // 2. Edge diff
    var edges_added: std.ArrayList(AddedEdge) = .empty;
    var edges_modified: std.ArrayList(ModifiedEdge) = .empty;
    var edges_deleted: std.ArrayList(DeletedEdge) = .empty;

    const appendAddedEdge = struct {
        fn run(ar: Allocator, bdb: *Database, list: *std.ArrayList(AddedEdge), ref: EdgeRef) DatabaseError!void {
            const et = try resolveEdgeTypeArena(ar, bdb, ref.edge_type);
            const raw_props = try bdb.getEdgePropertiesInTxn(null, ref.id);
            defer bdb.freePropertyEntries(raw_props);
            list.append(ar, .{
                .edge_id = ref.id,
                .source = ref.source,
                .target = ref.target,
                .edge_type = et,
                .properties = try clonePropsSorted(ar, raw_props),
            }) catch return DatabaseError.OutOfMemory;
        }
    }.run;

    const appendDeletedEdge = struct {
        fn run(ar: Allocator, bdb: *Database, list: *std.ArrayList(DeletedEdge), ref: EdgeRef) DatabaseError!void {
            const et = try resolveEdgeTypeArena(ar, bdb, ref.edge_type);
            list.append(ar, .{
                .edge_id = ref.id,
                .source = ref.source,
                .target = ref.target,
                .edge_type = et,
            }) catch return DatabaseError.OutOfMemory;
        }
    }.run;

    if (direct_fork_fast_path) {
        const touched_eids = a.alloc(EdgeId, branch_db.fork_touched_edges.count()) catch return DatabaseError.OutOfMemory;
        var e_idx: usize = 0;
        var eit = branch_db.fork_touched_edges.keyIterator();
        while (eit.next()) |eid| {
            touched_eids[e_idx] = eid.*;
            e_idx += 1;
        }
        std.mem.sort(EdgeId, touched_eids, {}, std.sort.asc(EdgeId));

        for (touched_eids) |eid| {
            var f_edge_opt = branch_db.edge_store.getById(eid) catch null;
            defer if (f_edge_opt) |*fe| fe.deinit(branch_db.allocator);
            const f_ref: ?EdgeRef = if (f_edge_opt) |fe|
                .{ .id = fe.id, .source = fe.source, .target = fe.target, .edge_type = fe.edge_type }
            else
                null;

            if (has_edge_horizon and eid >= edge_horizon) {
                if (f_ref) |fr| {
                    try appendAddedEdge(a, branch_db, &edges_added, fr);
                }
                continue;
            }

            var b_edge_opt = base_db.edge_store.getById(eid) catch null;
            defer if (b_edge_opt) |*be| be.deinit(base_db.allocator);
            const b_ref: ?EdgeRef = if (b_edge_opt) |be|
                .{ .id = be.id, .source = be.source, .target = be.target, .edge_type = be.edge_type }
            else
                null;

            if (f_ref != null and b_ref == null) {
                try appendAddedEdge(a, branch_db, &edges_added, f_ref.?);
            } else if (f_ref == null and b_ref != null) {
                try appendDeletedEdge(a, base_db, &edges_deleted, b_ref.?);
            } else if (f_ref != null and b_ref != null) {
                const br = b_ref.?;
                const fr = f_ref.?;
                const b_type = try resolveEdgeTypeArena(a, base_db, br.edge_type);
                const f_type = try resolveEdgeTypeArena(a, branch_db, fr.edge_type);
                if (br.source != fr.source or br.target != fr.target or !std.mem.eql(u8, b_type, f_type)) {
                    try appendDeletedEdge(a, base_db, &edges_deleted, br);
                    try appendAddedEdge(a, branch_db, &edges_added, fr);
                } else {
                    const base_raw_props = try base_db.getEdgePropertiesInTxn(null, br.id);
                    defer base_db.freePropertyEntries(base_raw_props);
                    const branch_raw_props = try branch_db.getEdgePropertiesInTxn(null, fr.id);
                    defer branch_db.freePropertyEntries(branch_raw_props);

                    const base_props = try clonePropsSorted(a, base_raw_props);
                    const branch_props = try clonePropsSorted(a, branch_raw_props);

                    var p_set: []const PropertyUpdate = &.{};
                    var p_rem: []const PropertyRemoval = &.{};
                    try diffPropertySlices(a, base_db, branch_db, blob_horizon, base_props, branch_props, &p_set, &p_rem);

                    if (p_set.len > 0 or p_rem.len > 0) {
                        edges_modified.append(a, .{
                            .edge_id = fr.id,
                            .source = fr.source,
                            .target = fr.target,
                            .edge_type = f_type,
                            .properties_set = p_set,
                            .properties_removed = p_rem,
                        }) catch return DatabaseError.OutOfMemory;
                    }
                }
            }
        }
    } else {
        const base_edges = try collectSortedEdgeRefs(a, base_db);
        const branch_edges = try collectSortedEdgeRefs(a, branch_db);

        var ebi: usize = 0;
        var efi: usize = 0;
        while (ebi < base_edges.len or efi < branch_edges.len) {
            if (has_edge_horizon) {
                if (ebi < base_edges.len and base_edges[ebi].id >= edge_horizon) {
                    ebi += 1;
                    continue;
                }
                if (efi < branch_edges.len and branch_edges[efi].id >= edge_horizon) {
                    try appendAddedEdge(a, branch_db, &edges_added, branch_edges[efi]);
                    efi += 1;
                    continue;
                }
            }

            if (ebi < base_edges.len and efi < branch_edges.len) {
                const b_ref = base_edges[ebi];
                const f_ref = branch_edges[efi];
                if (b_ref.id < f_ref.id) {
                    try appendDeletedEdge(a, base_db, &edges_deleted, b_ref);
                    ebi += 1;
                } else if (f_ref.id < b_ref.id) {
                    if (!has_edge_horizon) {
                        try appendAddedEdge(a, branch_db, &edges_added, f_ref);
                    }
                    efi += 1;
                } else {
                    const b_type = try resolveEdgeTypeArena(a, base_db, b_ref.edge_type);
                    const f_type = try resolveEdgeTypeArena(a, branch_db, f_ref.edge_type);
                    if (b_ref.source != f_ref.source or b_ref.target != f_ref.target or !std.mem.eql(u8, b_type, f_type)) {
                        try appendDeletedEdge(a, base_db, &edges_deleted, b_ref);
                        try appendAddedEdge(a, branch_db, &edges_added, f_ref);
                    } else {
                        const base_raw_props = try base_db.getEdgePropertiesInTxn(null, b_ref.id);
                        defer base_db.freePropertyEntries(base_raw_props);
                        const branch_raw_props = try branch_db.getEdgePropertiesInTxn(null, f_ref.id);
                        defer branch_db.freePropertyEntries(branch_raw_props);

                        const base_props = try clonePropsSorted(a, base_raw_props);
                        const branch_props = try clonePropsSorted(a, branch_raw_props);

                        var p_set: []const PropertyUpdate = &.{};
                        var p_rem: []const PropertyRemoval = &.{};
                        try diffPropertySlices(a, base_db, branch_db, blob_horizon, base_props, branch_props, &p_set, &p_rem);

                        if (p_set.len > 0 or p_rem.len > 0) {
                            edges_modified.append(a, .{
                                .edge_id = f_ref.id,
                                .source = f_ref.source,
                                .target = f_ref.target,
                                .edge_type = f_type,
                                .properties_set = p_set,
                                .properties_removed = p_rem,
                            }) catch return DatabaseError.OutOfMemory;
                        }
                    }
                    ebi += 1;
                    efi += 1;
                }
            } else if (ebi < base_edges.len) {
                try appendDeletedEdge(a, base_db, &edges_deleted, base_edges[ebi]);
                ebi += 1;
            } else {
                if (!has_edge_horizon or branch_edges[efi].id >= edge_horizon) {
                    try appendAddedEdge(a, branch_db, &edges_added, branch_edges[efi]);
                }
                efi += 1;
            }
        }
    }

    return .{
        .arena = arena,
        .node_horizon = node_horizon,
        .edge_horizon = edge_horizon,
        .nodes_added = nodes_added.toOwnedSlice(a) catch return DatabaseError.OutOfMemory,
        .nodes_modified = nodes_modified.toOwnedSlice(a) catch return DatabaseError.OutOfMemory,
        .nodes_deleted = nodes_deleted.toOwnedSlice(a) catch return DatabaseError.OutOfMemory,
        .edges_added = edges_added.toOwnedSlice(a) catch return DatabaseError.OutOfMemory,
        .edges_modified = edges_modified.toOwnedSlice(a) catch return DatabaseError.OutOfMemory,
        .edges_deleted = edges_deleted.toOwnedSlice(a) catch return DatabaseError.OutOfMemory,
    };
}

fn writePropertyValueJson(writer: anytype, val: PropertyValue) !void {
    switch (val) {
        .null_val => try writer.writeAll("null"),
        .bool_val => |b| try writer.writeAll(if (b) "true" else "false"),
        .int_val => |i| try writer.print("{d}", .{i}),
        .float_val => |f| {
            if (std.math.isFinite(f)) {
                try writer.print("{d}", .{f});
            } else {
                try writer.writeAll("null");
            }
        },
        .string_val => |s| try writer.print("{f}", .{std.json.fmt(s, .{})}),
        .bytes_val => |b| {
            try writer.writeByte('"');
            for (b) |byte| try writer.print("{x:0>2}", .{byte});
            try writer.writeByte('"');
        },
        .vector_val => |v| {
            try writer.writeByte('[');
            for (v, 0..) |x, i| {
                if (i > 0) try writer.writeByte(',');
                if (std.math.isFinite(x)) {
                    try writer.print("{d:.6}", .{x});
                } else {
                    try writer.writeAll("0.0");
                }
            }
            try writer.writeByte(']');
        },
        .list_val => |items| {
            try writer.writeByte('[');
            for (items, 0..) |elem, i| {
                if (i > 0) try writer.writeByte(',');
                try writePropertyValueJson(writer, elem);
            }
            try writer.writeByte(']');
        },
        .map_val => |entries| {
            try writer.writeByte('{');
            for (entries, 0..) |entry, i| {
                if (i > 0) try writer.writeByte(',');
                try writer.print("{f}:", .{std.json.fmt(entry.key, .{})});
                try writePropertyValueJson(writer, entry.value);
            }
            try writer.writeByte('}');
        },
        .span_val => |sp| try writer.print(
            "{{\"$span\":{{\"blob_id\":{d},\"offset\":{d},\"length\":{d}}}}}",
            .{ sp.blob_id, sp.offset, sp.length },
        ),
    }
}

fn writePropsMapJson(writer: anytype, props: []const PropertyEntry) !void {
    try writer.writeByte('{');
    for (props, 0..) |p, i| {
        if (i > 0) try writer.writeByte(',');
        try writer.print("{f}:", .{std.json.fmt(p.key, .{})});
        try writePropertyValueJson(writer, p.value);
    }
    try writer.writeByte('}');
}

fn writeLabelsJson(writer: anytype, labels: []const []const u8) !void {
    try writer.writeByte('[');
    for (labels, 0..) |lbl, i| {
        if (i > 0) try writer.writeByte(',');
        try writer.print("{f}", .{std.json.fmt(lbl, .{})});
    }
    try writer.writeByte(']');
}

/// Serialize `GraphDiff` into canonical JSON.
pub fn formatDiffJson(allocator: Allocator, diff: *const GraphDiff) DatabaseError![]u8 {
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();
    const w = &out.writer;

    const writeAll = struct {
        fn run(writer: anytype, d: *const GraphDiff) !void {
            try writer.print(
                "{{\"is_empty\":{},\"summary\":{{\"nodes_added\":{d},\"nodes_modified\":{d},\"nodes_deleted\":{d},\"edges_added\":{d},\"edges_modified\":{d},\"edges_deleted\":{d}}},",
                .{
                    d.isEmpty(),
                    d.nodes_added.len,
                    d.nodes_modified.len,
                    d.nodes_deleted.len,
                    d.edges_added.len,
                    d.edges_modified.len,
                    d.edges_deleted.len,
                },
            );

            try writer.writeAll("\"nodes_added\":[");
            for (d.nodes_added, 0..) |n, i| {
                if (i > 0) try writer.writeByte(',');
                try writer.print("{{\"id\":{d},\"labels\":", .{n.node_id});
                try writeLabelsJson(writer, n.labels);
                try writer.writeAll(",\"properties\":");
                try writePropsMapJson(writer, n.properties);
                try writer.print(",\"has_vector\":{}}}", .{n.vector != null});
            }
            try writer.writeAll("],");

            try writer.writeAll("\"nodes_modified\":[");
            for (d.nodes_modified, 0..) |n, i| {
                if (i > 0) try writer.writeByte(',');
                try writer.print("{{\"id\":{d},\"labels_added\":", .{n.node_id});
                try writeLabelsJson(writer, n.labels_added);
                try writer.writeAll(",\"labels_removed\":");
                try writeLabelsJson(writer, n.labels_removed);
                try writer.writeAll(",\"properties_set\":{");
                for (n.properties_set, 0..) |ps, j| {
                    if (j > 0) try writer.writeByte(',');
                    try writer.print("{f}:", .{std.json.fmt(ps.key, .{})});
                    try writePropertyValueJson(writer, ps.new_value);
                }
                try writer.writeAll("},\"properties_removed\":[");
                for (n.properties_removed, 0..) |pr, j| {
                    if (j > 0) try writer.writeByte(',');
                    try writer.print("{f}", .{std.json.fmt(pr.key, .{})});
                }
                try writer.print("],\"vector_changed\":{}}}", .{n.vector_changed});
            }
            try writer.writeAll("],");

            try writer.writeAll("\"nodes_deleted\":[");
            for (d.nodes_deleted, 0..) |n, i| {
                if (i > 0) try writer.writeByte(',');
                try writer.print("{{\"id\":{d},\"labels\":", .{n.node_id});
                try writeLabelsJson(writer, n.labels);
                try writer.writeByte('}');
            }
            try writer.writeAll("],");

            try writer.writeAll("\"edges_added\":[");
            for (d.edges_added, 0..) |e, i| {
                if (i > 0) try writer.writeByte(',');
                try writer.print("{{\"id\":{d},\"source\":{d},\"target\":{d},\"type\":{f},\"properties\":", .{
                    e.edge_id,
                    e.source,
                    e.target,
                    std.json.fmt(e.edge_type, .{}),
                });
                try writePropsMapJson(writer, e.properties);
                try writer.writeByte('}');
            }
            try writer.writeAll("],");

            try writer.writeAll("\"edges_modified\":[");
            for (d.edges_modified, 0..) |e, i| {
                if (i > 0) try writer.writeByte(',');
                try writer.print("{{\"id\":{d},\"source\":{d},\"target\":{d},\"type\":{f},\"properties_set\":{{", .{
                    e.edge_id,
                    e.source,
                    e.target,
                    std.json.fmt(e.edge_type, .{}),
                });
                for (e.properties_set, 0..) |ps, j| {
                    if (j > 0) try writer.writeByte(',');
                    try writer.print("{f}:", .{std.json.fmt(ps.key, .{})});
                    try writePropertyValueJson(writer, ps.new_value);
                }
                try writer.writeAll("},\"properties_removed\":[");
                for (e.properties_removed, 0..) |pr, j| {
                    if (j > 0) try writer.writeByte(',');
                    try writer.print("{f}", .{std.json.fmt(pr.key, .{})});
                }
                try writer.writeAll("]}");
            }
            try writer.writeAll("],");

            try writer.writeAll("\"edges_deleted\":[");
            for (d.edges_deleted, 0..) |e, i| {
                if (i > 0) try writer.writeByte(',');
                try writer.print("{{\"id\":{d},\"source\":{d},\"target\":{d},\"type\":{f}}}", .{
                    e.edge_id,
                    e.source,
                    e.target,
                    std.json.fmt(e.edge_type, .{}),
                });
            }
            try writer.writeAll("]}");
        }
    }.run;

    writeAll(w, diff) catch return DatabaseError.OutOfMemory;
    return out.toOwnedSlice() catch return DatabaseError.OutOfMemory;
}

fn mapMergeErr(err: anyerror) DatabaseError {
    return switch (err) {
        error.OutOfMemory => DatabaseError.OutOfMemory,
        error.PermissionDenied, error.ReadOnly => DatabaseError.PermissionDenied,
        error.TransactionConflict => DatabaseError.TransactionConflict,
        error.TransactionNotActive => DatabaseError.TransactionNotActive,
        error.TransactionReadOnly => DatabaseError.TransactionReadOnly,
        error.InvalidArgument => DatabaseError.InvalidArgument,
        error.ValueTooLarge => DatabaseError.ValueTooLarge,
        else => DatabaseError.IoError,
    };
}

fn remapPropertyValueForMerge(
    arena: Allocator,
    target_db: *Database,
    txn: *lattice.transaction.manager.Transaction,
    fork_db: *Database,
    blob_horizon: ?u64,
    blob_remap: *std.AutoHashMap(u64, u64),
    val: PropertyValue,
) DatabaseError!PropertyValue {
    if (!blobs_mod.valueContainsSpan(val)) return val;
    return switch (val) {
        .span_val => |sp| {
            if (blob_remap.get(sp.blob_id)) |mapped_id| {
                return .{ .span_val = .{ .blob_id = mapped_id, .offset = sp.offset, .length = sp.length } };
            }
            const fork_meta = (fork_db.blob_store.getMeta(sp.blob_id) catch return DatabaseError.IoError) orelse return DatabaseError.IoError;
            if (blob_horizon) |h| {
                if (sp.blob_id < h) {
                    if (target_db.blob_store.getMeta(sp.blob_id) catch return DatabaseError.IoError) |target_meta| {
                        if (target_meta.isText() == fork_meta.isText() and
                            target_meta.byte_length == fork_meta.byte_length and
                            std.mem.eql(u8, &target_meta.blake3_hash, &fork_meta.blake3_hash))
                        {
                            blob_remap.put(sp.blob_id, sp.blob_id) catch return DatabaseError.OutOfMemory;
                            return .{ .span_val = sp };
                        }
                    }
                }
            }
            const full_bytes = fork_db.blob_store.materializeCommittedSpan(
                fork_db.allocator,
                .{ .blob_id = sp.blob_id, .offset = 0, .length = fork_meta.byte_length },
                false,
            ) catch return DatabaseError.IoError;
            defer fork_db.allocator.free(full_bytes);

            const target_full = try target_db.putBlob(txn, full_bytes, fork_meta.isText());
            blob_remap.put(sp.blob_id, target_full.blob_id) catch return DatabaseError.OutOfMemory;
            return .{ .span_val = .{
                .blob_id = target_full.blob_id,
                .offset = sp.offset,
                .length = sp.length,
            } };
        },
        .list_val => |items| {
            const out = arena.alloc(PropertyValue, items.len) catch return DatabaseError.OutOfMemory;
            for (items, 0..) |item, i| {
                out[i] = try remapPropertyValueForMerge(arena, target_db, txn, fork_db, blob_horizon, blob_remap, item);
            }
            return .{ .list_val = out };
        },
        .map_val => |entries| {
            const out = arena.alloc(PropertyValue.MapEntry, entries.len) catch return DatabaseError.OutOfMemory;
            for (entries, 0..) |entry, i| {
                out[i] = .{
                    .key = entry.key,
                    .value = try remapPropertyValueForMerge(arena, target_db, txn, fork_db, blob_horizon, blob_remap, entry.value),
                };
            }
            return .{ .map_val = out };
        },
        else => val,
    };
}

/// Atomically apply the delta of `fork_db` relative to `target_db` onto `target_db`
/// inside a single ACID `read_write` transaction.
pub fn mergeFork(
    allocator: Allocator,
    target_db: *Database,
    fork_db: *Database,
) DatabaseError!MergeStats {
    if (target_db == fork_db) return DatabaseError.InvalidArgument;
    if (target_db.read_only) return DatabaseError.PermissionDenied;
    if (target_db.active_writer_txn_id != null or fork_db.active_writer_txn_id != null) {
        return DatabaseError.TransactionConflict;
    }

    var diff = try diffFrom(allocator, fork_db, target_db);
    defer diff.deinit();

    if (diff.isEmpty()) return .{};

    var id_map = std.AutoHashMap(NodeId, NodeId).init(allocator);
    defer id_map.deinit();

    var blob_remap = std.AutoHashMap(u64, u64).init(allocator);
    defer blob_remap.deinit();
    const merge_arena = diff.arena.allocator();
    const blob_horizon = fork_db.fork_horizon_blob_id;

    var txn = try target_db.beginTransaction(.read_write);
    var committed = false;
    errdefer if (!committed) {
        target_db.abortTransaction(&txn) catch {};
    };

    var stats = MergeStats{};

    // 1. Delete removed edges first
    for (diff.edges_deleted) |del_e| {
        if (target_db.deleteEdgeById(&txn, del_e.edge_id)) |_| {
            stats.edges_deleted += 1;
        } else |err| switch (err) {
            error.NotFound => {},
            else => return mapMergeErr(err),
        }
    }

    // 2. Detach-delete removed pre-fork nodes
    for (diff.nodes_deleted) |del_n| {
        const visible = try target_db.nodeVisibleInTxn(&txn, del_n.node_id);
        if (visible) {
            target_db.detachDeleteNode(&txn, del_n.node_id) catch |err| return mapMergeErr(err);
            stats.nodes_deleted += 1;
        }
    }

    // 3. Create newly added fork nodes (remapping IDs if parent diverged concurrently)
    for (diff.nodes_added) |add_n| {
        const new_nid = target_db.createNode(&txn, add_n.labels) catch |err| return mapMergeErr(err);
        id_map.put(add_n.node_id, new_nid) catch return DatabaseError.OutOfMemory;
        for (add_n.properties) |p| {
            const mapped_val = try remapPropertyValueForMerge(merge_arena, target_db, &txn, fork_db, blob_horizon, &blob_remap, p.value);
            target_db.setNodeProperty(&txn, new_nid, p.key, mapped_val) catch |err| return mapMergeErr(err);
        }
        if (add_n.vector) |vec| {
            if (target_db.hasPersistedVectorIndex() or target_db.hnsw_index != null) {
                target_db.setNodeVectorInTxn(&txn, new_nid, vec) catch |err| return mapMergeErr(err);
            }
        }
        stats.nodes_added += 1;
    }

    // 4. Apply modifications to pre-fork nodes
    for (diff.nodes_modified) |mod_n| {
        if (!(try target_db.nodeVisibleInTxn(&txn, mod_n.node_id))) continue;
        for (mod_n.labels_removed) |lbl| {
            target_db.removeNodeLabel(&txn, mod_n.node_id, lbl) catch |err| switch (err) {
                error.NotFound => {},
                else => return mapMergeErr(err),
            };
        }
        for (mod_n.labels_added) |lbl| {
            target_db.addNodeLabel(&txn, mod_n.node_id, lbl) catch |err| return mapMergeErr(err);
        }
        for (mod_n.properties_removed) |rem_p| {
            target_db.removeNodeProperty(&txn, mod_n.node_id, rem_p.key) catch |err| switch (err) {
                error.NotFound => {},
                else => return mapMergeErr(err),
            };
        }
        for (mod_n.properties_set) |set_p| {
            const mapped_val = try remapPropertyValueForMerge(merge_arena, target_db, &txn, fork_db, blob_horizon, &blob_remap, set_p.new_value);
            target_db.setNodeProperty(&txn, mod_n.node_id, set_p.key, mapped_val) catch |err| return mapMergeErr(err);
        }
        if (mod_n.vector_changed) {
            if (mod_n.new_vector) |vec| {
                if (target_db.hasPersistedVectorIndex() or target_db.hnsw_index != null) {
                    target_db.setNodeVectorInTxn(&txn, mod_n.node_id, vec) catch |err| return mapMergeErr(err);
                }
            } else {
                target_db.removeNodeVectorInTxn(&txn, mod_n.node_id) catch {};
            }
        }
        stats.nodes_modified += 1;
    }

    // 5. Create newly added fork edges (mapping newly created fork node IDs to target IDs)
    const has_horizon = fork_db.fork_horizon_node_id != null;
    for (diff.edges_added) |add_e| {
        const mapped_src: NodeId = if (id_map.get(add_e.source)) |m|
            m
        else if (has_horizon and add_e.source >= diff.node_horizon)
            continue
        else
            add_e.source;

        const mapped_dst: NodeId = if (id_map.get(add_e.target)) |m|
            m
        else if (has_horizon and add_e.target >= diff.node_horizon)
            continue
        else
            add_e.target;

        if (!(try target_db.nodeVisibleInTxn(&txn, mapped_src))) continue;
        if (!(try target_db.nodeVisibleInTxn(&txn, mapped_dst))) continue;

        const new_eid = target_db.createEdgeAndGetId(&txn, mapped_src, mapped_dst, add_e.edge_type) catch |err| return mapMergeErr(err);
        for (add_e.properties) |p| {
            const mapped_val = try remapPropertyValueForMerge(merge_arena, target_db, &txn, fork_db, blob_horizon, &blob_remap, p.value);
            target_db.setEdgePropertyById(&txn, new_eid, p.key, mapped_val) catch |err| return mapMergeErr(err);
        }
        stats.edges_added += 1;
    }

    // 6. Apply property modifications to existing pre-fork edges
    for (diff.edges_modified) |mod_e| {
        var existing_opt = try target_db.getEdgeInTxn(&txn, mod_e.edge_id);
        if (existing_opt) |*existing| {
            existing.deinit(target_db.allocator);
        } else {
            continue;
        }
        for (mod_e.properties_removed) |rem_p| {
            target_db.removeEdgePropertyById(&txn, mod_e.edge_id, rem_p.key) catch |err| switch (err) {
                error.NotFound => {},
                else => return mapMergeErr(err),
            };
        }
        for (mod_e.properties_set) |set_p| {
            const mapped_val = try remapPropertyValueForMerge(merge_arena, target_db, &txn, fork_db, blob_horizon, &blob_remap, set_p.new_value);
            target_db.setEdgePropertyById(&txn, mod_e.edge_id, set_p.key, mapped_val) catch |err| return mapMergeErr(err);
        }
        stats.edges_modified += 1;
    }

    try target_db.commitTransaction(&txn);
    committed = true;
    return stats;
}
