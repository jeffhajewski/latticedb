//! Language-Agnostic Temporal Integrity, Provenance Closure, and O(1) Keyed Upsert Primitives.
//!
//! Pure relational, graph, and temporal storage primitives operating atomically
//! inside a `Database` + `Transaction` with zero NLP heuristics:
//!   - `hasNodeVector`: O(1) zero-float-copy vector existence check (global or scoped `(Label, key)`).
//!   - `upsertNodeByKey`: O(1) idempotent node create-or-update backed by a required `(label, key_property)` `PropertyIndex`.
//!   - `assertTemporalEdge`: SQL:2011-style functional temporal relationship assertion & `[valid_from, valid_to)` supersession.
//!   - `forgetClosure`: Transitive provenance DAG invalidation (`HAS_CHUNK` children + incoming `EVIDENCED_BY` / `DERIVED_FROM` / `COMPILED_FROM` dependents) in `.hard_delete` or `.tombstone` mode.

const std = @import("std");
const lattice = @import("lattice");
const types = lattice.core.types;
const NodeId = types.NodeId;
const EdgeId = types.EdgeId;
const PropertyValue = types.PropertyValue;
const database_mod = lattice.storage.database;
const Database = database_mod.Database;
const DatabaseError = database_mod.DatabaseError;
const Transaction = lattice.transaction.manager.Transaction;
const symbols_mod = lattice.graph.symbols;

pub const KeyValue = struct {
    key: []const u8,
    value: PropertyValue,
};

pub const UpsertResult = struct {
    node_id: NodeId,
    created: bool,
};

pub const AssertTemporalEdgeOptions = struct {
    source_id: NodeId,
    target_id: NodeId,
    edge_type: []const u8,
    valid_from_ms: i64,
    properties: []const KeyValue = &.{},
    supersede_active: bool = true,
    coalesce_same_target: bool = true,
    valid_from_key: []const u8 = "valid_from",
    valid_to_key: []const u8 = "valid_to",
};

pub const AssertTemporalEdgeResult = struct {
    edge_id: EdgeId,
    superseded_count: u32,
};

pub const ForgetMode = enum(u8) {
    hard_delete = 0,
    tombstone = 1,
};

pub const default_child_edge_types = [_][]const u8{
    "HAS_CHUNK",
};

pub const default_provenance_edge_types = [_][]const u8{
    "EVIDENCED_BY",
    "DERIVED_FROM",
    "COMPILED_FROM",
};

pub const ForgetClosureOptions = struct {
    mode: ForgetMode = .tombstone,
    child_edge_types: []const []const u8 = &default_child_edge_types,
    provenance_edge_types: []const []const u8 = &default_provenance_edge_types,
    preserve_property: ?[]const u8 = null,
    remove_labels: []const []const u8 = &.{},
    timestamp_ms: ?i64 = null,
};

pub const ForgetClosureStats = struct {
    roots_processed: u32,
    derived_affected: u32,
};

fn mapAnyDbError(err: anyerror) DatabaseError {
    inline for (@typeInfo(DatabaseError).error_set.?) |e| {
        if (err == @field(anyerror, e.name)) return @field(DatabaseError, e.name);
    }
    return DatabaseError.IoError;
}

/// O(1) zero-float-copy existence probe checking whether `node_id` currently holds
/// a vector under `key` (global `"embedding"`/`""` or scoped `(Label, key)` index)
/// without allocating or copying the float slice.
pub fn hasNodeVector(
    db: *Database,
    txn: ?*Transaction,
    node_id: NodeId,
    key: []const u8,
) DatabaseError!bool {
    return db.hasNodeVectorByKeyInTxn(txn, node_id, key);
}

/// O(1) idempotent node create-or-update using a required declared `(label, key_property)`
/// `PropertyIndex`. Returns `DatabaseError.MissingIndex` if no equality index is declared
/// on `(label, key_property)`, refusing to silently degrade to an O(N) scan.
pub fn upsertNodeByKey(
    db: *Database,
    txn: *Transaction,
    label: []const u8,
    key_property: []const u8,
    key_value: PropertyValue,
    properties: []const KeyValue,
) DatabaseError!UpsertResult {
    if (!txn.isActive()) return DatabaseError.TransactionNotActive;
    if (txn.mode == .read_only) return DatabaseError.TransactionReadOnly;
    if (label.len == 0 or key_property.len == 0 or key_value == .null_val) {
        return DatabaseError.InvalidArgument;
    }

    for (properties) |kv| {
        if (kv.key.len == 0) return DatabaseError.InvalidArgument;
    }

    const matches = try db.findNodesByLabelProperty(txn, label, key_property, key_value, 1);
    defer db.allocator.free(matches);

    if (matches.len > 0) {
        const existing_id = matches[0];
        for (properties) |kv| {
            if (std.mem.eql(u8, kv.key, key_property) and kv.value == .null_val) {
                return DatabaseError.InvalidArgument;
            }
            db.setNodeProperty(txn, existing_id, kv.key, kv.value) catch |err| return mapAnyDbError(err);
        }
        return .{
            .node_id = existing_id,
            .created = false,
        };
    }

    const new_id = db.createNode(txn, &.{label}) catch |err| return mapAnyDbError(err);
    for (properties) |kv| {
        if (std.mem.eql(u8, kv.key, key_property)) continue;
        if (kv.value == .null_val) continue;
        db.setNodeProperty(txn, new_id, kv.key, kv.value) catch |err| return mapAnyDbError(err);
    }
    db.setNodeProperty(txn, new_id, key_property, key_value) catch |err| return mapAnyDbError(err);

    return .{
        .node_id = new_id,
        .created = true,
    };
}

fn edgeIsActiveAt(
    db: *Database,
    txn: *Transaction,
    edge_id: EdgeId,
    vt_sym_opt: ?symbols_mod.SymbolId,
    valid_from_ms: i64,
) DatabaseError!bool {
    const vt_sym = vt_sym_opt orelse return true;
    var arena = std.heap.ArenaAllocator.init(db.allocator);
    defer arena.deinit();
    const vt_val = (try db.getEdgePropertyByKeyInTxn(txn, edge_id, vt_sym, arena.allocator(), null)) orelse return true;
    return switch (vt_val) {
        .null_val => true,
        .int_val => |vt_ms| vt_ms > valid_from_ms,
        .float_val => |vt_f| std.math.isFinite(vt_f) and vt_f > @as(f64, @floatFromInt(valid_from_ms)),
        else => false,
    };
}

/// SQL:2011-style functional temporal relationship assertion and supersession.
///
/// When `opts.supersede_active` is true, inspects outgoing `opts.edge_type` edges
/// from `opts.source_id`: any active edge (`valid_to` absent/null or `> opts.valid_from_ms`)
/// has `valid_to` atomically closed to `opts.valid_from_ms` and increments `superseded_count`.
/// When `opts.coalesce_same_target` is true and an active edge to `opts.target_id` already
/// exists, updates its properties in place and returns its `edge_id` (while closing any
/// active edges to other targets).
pub fn assertTemporalEdge(
    db: *Database,
    txn: *Transaction,
    opts: AssertTemporalEdgeOptions,
) DatabaseError!AssertTemporalEdgeResult {
    if (!txn.isActive()) return DatabaseError.TransactionNotActive;
    if (txn.mode == .read_only) return DatabaseError.TransactionReadOnly;
    if (opts.edge_type.len == 0) return DatabaseError.InvalidArgument;

    const vf_key = if (opts.valid_from_key.len > 0) opts.valid_from_key else "valid_from";
    const vt_key = if (opts.valid_to_key.len > 0) opts.valid_to_key else "valid_to";

    for (opts.properties) |kv| {
        if (kv.key.len == 0) return DatabaseError.InvalidArgument;
    }

    if (!(try db.nodeExistsInTxn(txn, opts.source_id))) return DatabaseError.NotFound;
    if (opts.target_id != opts.source_id and !(try db.nodeExistsInTxn(txn, opts.target_id))) {
        return DatabaseError.NotFound;
    }

    var superseded_count: u32 = 0;
    var coalesced_edge_id: ?EdgeId = null;

    if (opts.supersede_active) {
        const edge_type_sym: ?symbols_mod.SymbolId = db.symbol_table.lookup(opts.edge_type) catch |err| switch (err) {
            symbols_mod.SymbolError.NotFound => null,
            symbols_mod.SymbolError.OutOfMemory => return DatabaseError.OutOfMemory,
            else => return DatabaseError.IoError,
        };

        if (edge_type_sym) |type_id| {
            const vt_sym_opt: ?symbols_mod.SymbolId = db.symbol_table.lookup(vt_key) catch |err| switch (err) {
                symbols_mod.SymbolError.NotFound => null,
                symbols_mod.SymbolError.OutOfMemory => return DatabaseError.OutOfMemory,
                else => return DatabaseError.IoError,
            };

            const out_refs = try db.getOutgoingEdgeRefsByTypeInTxn(txn, opts.source_id, type_id);
            defer db.allocator.free(out_refs);

            for (out_refs) |ref| {
                if (!(try edgeIsActiveAt(db, txn, ref.id, vt_sym_opt, opts.valid_from_ms))) continue;

                if (opts.coalesce_same_target and ref.target == opts.target_id and coalesced_edge_id == null) {
                    coalesced_edge_id = ref.id;
                    continue;
                }

                db.setEdgePropertyById(txn, ref.id, vt_key, .{ .int_val = opts.valid_from_ms }) catch |err| {
                    return mapAnyDbError(err);
                };
                superseded_count += 1;
            }
        }
    }

    if (coalesced_edge_id) |existing_edge_id| {
        const existing_vf = try db.getEdgePropertyByIdInTxn(txn, existing_edge_id, vf_key);
        defer if (existing_vf) |v| {
            var owned = v;
            owned.deinit(db.allocator);
        };
        if (existing_vf == null or (existing_vf.? == .int_val and existing_vf.?.int_val > opts.valid_from_ms)) {
            db.setEdgePropertyById(txn, existing_edge_id, vf_key, .{ .int_val = opts.valid_from_ms }) catch |err| {
                return mapAnyDbError(err);
            };
        }
        for (opts.properties) |kv| {
            db.setEdgePropertyById(txn, existing_edge_id, kv.key, kv.value) catch |err| {
                return mapAnyDbError(err);
            };
        }
        return .{
            .edge_id = existing_edge_id,
            .superseded_count = superseded_count,
        };
    }

    const new_edge_id = db.createEdgeAndGetId(
        txn,
        opts.source_id,
        opts.target_id,
        opts.edge_type,
    ) catch |err| return mapAnyDbError(err);

    for (opts.properties) |kv| {
        if (std.mem.eql(u8, kv.key, vf_key)) continue;
        if (kv.value == .null_val) continue;
        db.setEdgePropertyById(txn, new_edge_id, kv.key, kv.value) catch |err| return mapAnyDbError(err);
    }
    db.setEdgePropertyById(txn, new_edge_id, vf_key, .{ .int_val = opts.valid_from_ms }) catch |err| {
        return mapAnyDbError(err);
    };

    return .{
        .edge_id = new_edge_id,
        .superseded_count = superseded_count,
    };
}

/// Transitive provenance cascade invalidation across owned child edges (default: outgoing
/// `HAS_CHUNK`) and incoming provenance edges (default: incoming `EVIDENCED_BY`,
/// `DERIVED_FROM`, `COMPILED_FROM` where `derived -[:EVIDENCED_BY]-> evidence`).
///
/// - `.hard_delete`: calls `db.detachDeleteNode(txn, nid)` on every node in the closure.
/// - `.tombstone`: removes all vectors (global and scoped) and all properties except optional
///   `preserve_property` (automatically purging all FTS postings and scoped vector entries),
///   optionally removes `remove_labels`, and sets `deleted = true` (plus `deleted_at` when
///   `timestamp_ms != null`), preserving graph topology for auditability.
pub fn forgetClosure(
    db: *Database,
    txn: *Transaction,
    root_node_ids: []const NodeId,
    opts: ForgetClosureOptions,
) DatabaseError!ForgetClosureStats {
    if (!txn.isActive()) return DatabaseError.TransactionNotActive;
    if (txn.mode == .read_only) return DatabaseError.TransactionReadOnly;
    if (root_node_ids.len == 0) {
        return .{ .roots_processed = 0, .derived_affected = 0 };
    }

    var arena = std.heap.ArenaAllocator.init(db.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var visited = std.AutoHashMap(NodeId, void).init(a);
    var queue: std.ArrayList(NodeId) = .empty;

    var roots_processed: u32 = 0;
    var derived_affected: u32 = 0;

    for (root_node_ids) |root_id| {
        if (visited.contains(root_id)) continue;
        if (!(try db.nodeExistsInTxn(txn, root_id))) continue;
        visited.put(root_id, {}) catch return DatabaseError.OutOfMemory;
        queue.append(a, root_id) catch return DatabaseError.OutOfMemory;
        roots_processed += 1;
    }

    if (queue.items.len == 0) {
        return .{ .roots_processed = 0, .derived_affected = 0 };
    }

    var child_type_ids: std.ArrayList(symbols_mod.SymbolId) = .empty;
    for (opts.child_edge_types) |etype| {
        if (etype.len == 0) continue;
        const sym = db.symbol_table.lookup(etype) catch |err| switch (err) {
            symbols_mod.SymbolError.NotFound => continue,
            symbols_mod.SymbolError.OutOfMemory => return DatabaseError.OutOfMemory,
            else => return DatabaseError.IoError,
        };
        child_type_ids.append(a, sym) catch return DatabaseError.OutOfMemory;
    }

    var prov_type_ids: std.ArrayList(symbols_mod.SymbolId) = .empty;
    for (opts.provenance_edge_types) |etype| {
        if (etype.len == 0) continue;
        const sym = db.symbol_table.lookup(etype) catch |err| switch (err) {
            symbols_mod.SymbolError.NotFound => continue,
            symbols_mod.SymbolError.OutOfMemory => return DatabaseError.OutOfMemory,
            else => return DatabaseError.IoError,
        };
        prov_type_ids.append(a, sym) catch return DatabaseError.OutOfMemory;
    }

    var q_head: usize = 0;
    while (q_head < queue.items.len) : (q_head += 1) {
        const u = queue.items[q_head];

        // 1. Owned children: u -[:HAS_CHUNK]-> child
        for (child_type_ids.items) |type_id| {
            const out_refs = try db.getOutgoingEdgeRefsByTypeInTxn(txn, u, type_id);
            defer db.allocator.free(out_refs);
            for (out_refs) |ref| {
                if (visited.contains(ref.target)) continue;
                if (!(try db.nodeExistsInTxn(txn, ref.target))) continue;
                visited.put(ref.target, {}) catch return DatabaseError.OutOfMemory;
                queue.append(a, ref.target) catch return DatabaseError.OutOfMemory;
                derived_affected += 1;
            }
        }

        // 2. Dependent derived claims/summaries: derived -[:EVIDENCED_BY | :DERIVED_FROM | :COMPILED_FROM]-> u
        for (prov_type_ids.items) |type_id| {
            const in_refs = try db.getIncomingEdgeRefsByTypeInTxn(txn, u, type_id);
            defer db.allocator.free(in_refs);
            for (in_refs) |ref| {
                if (visited.contains(ref.source)) continue;
                if (!(try db.nodeExistsInTxn(txn, ref.source))) continue;
                visited.put(ref.source, {}) catch return DatabaseError.OutOfMemory;
                queue.append(a, ref.source) catch return DatabaseError.OutOfMemory;
                derived_affected += 1;
            }
        }
    }

    const preserve_key: ?[]const u8 = if (opts.preserve_property) |pk|
        (if (pk.len > 0) pk else null)
    else
        null;

    switch (opts.mode) {
        .hard_delete => {
            for (queue.items) |nid| {
                db.detachDeleteNode(txn, nid) catch |err| return mapAnyDbError(err);
            }
        },
        .tombstone => {
            for (queue.items) |nid| {
                // Remove global vector if any
                try db.removeNodeVectorInTxn(txn, nid);

                // Remove all properties (including any scoped vector properties and FTS-indexed text properties)
                // except optional non-vector `preserve_property`.
                const props = try db.getNodePropertiesInTxn(txn, nid);
                defer db.freePropertyEntries(props);

                for (props) |p| {
                    if (p.value != .vector_val) {
                        if (preserve_key) |pk| {
                            if (std.mem.eql(u8, p.key, pk)) continue;
                        }
                    }
                    db.removeNodeProperty(txn, nid, p.key) catch |err| return mapAnyDbError(err);
                }

                for (opts.remove_labels) |lbl| {
                    if (lbl.len == 0) continue;
                    db.removeNodeLabel(txn, nid, lbl) catch |err| return mapAnyDbError(err);
                }

                db.setNodeProperty(txn, nid, "deleted", .{ .bool_val = true }) catch |err| return mapAnyDbError(err);
                if (opts.timestamp_ms) |ts_ms| {
                    db.setNodeProperty(txn, nid, "deleted_at", .{ .int_val = ts_ms }) catch |err| return mapAnyDbError(err);
                }
            }
        },
    }

    return .{
        .roots_processed = roots_processed,
        .derived_affected = derived_affected,
    };
}
