//! EXPLAIN and PROFILE plan inspection and execution profiling for Cypher queries.
//!
//! - `EXPLAIN <query>` builds the physical operator tree without executing it,
//!   returning `("operator", "details")` rows indented by tree depth.
//! - `PROFILE <query>` instruments every operator in the physical plan with
//!   `executor.ProfileEntry` wrappers, executes the query normally, and returns
//!   `("operator", "details", "rows", "elapsed_us")` rows.

const std = @import("std");
const Allocator = std.mem.Allocator;

const ast = @import("ast.zig");
const executor = @import("executor.zig");
const planner_mod = @import("planner.zig");
const database_mod = @import("../storage/database.zig");
const hnsw_mod = @import("../vector/hnsw.zig");

const Operator = executor.Operator;
const ProfileEntry = executor.ProfileEntry;
const QueryPlanner = planner_mod.QueryPlanner;
const QueryResult = database_mod.QueryResult;
const ResultRow = database_mod.ResultRow;
const ResultValue = database_mod.ResultValue;

const scan_ops = @import("operators/scan.zig");
const filter_ops = @import("operators/filter.zig");
const project_ops = @import("operators/project.zig");
const expand_ops = @import("operators/expand.zig");
const var_expand_ops = @import("operators/var_expand.zig");
const limit_ops = @import("operators/limit.zig");
const vector_ops = @import("operators/vector.zig");
const fts_ops = @import("operators/fts.zig");
const range_ops = @import("operators/index_range_scan.zig");
const edge_type_scan_ops = @import("operators/edge_type_scan.zig");
const mutation_ops = @import("operators/mutation.zig");
const aggregate_ops = @import("operators/aggregate.zig");
const distinct_ops = @import("operators/distinct.zig");
const unwind_ops = @import("operators/unwind.zig");
const source_ops = @import("operators/source.zig");
const materialize_ops = @import("operators/materialize.zig");
const cross_product_ops = @import("operators/cross_product.zig");
const union_ops = @import("operators/union.zig");
const optional_ops = @import("operators/optional.zig");
const path_ops = @import("operators/path.zig");
const shortest_path_ops = @import("operators/shortest_path.zig");
const subquery_ops = @import("operators/subquery.zig");
const procedure_ops = @import("operators/procedure.zig");

pub const ExplainRow = struct {
    operator_label: []const u8,
    details: []const u8,
};

const OpDescription = struct {
    name: []const u8,
    details: []const u8,
};

fn castOp(comptime T: type, op: Operator) ?*T {
    if (op.vtable != &T.vtable) return null;
    return @ptrCast(@alignCast(op.ptr));
}

fn slotVarName(planner: *const QueryPlanner, slot: u8) ?[]const u8 {
    var iter = planner.bindings.iterator();
    while (iter.next()) |entry| {
        if (entry.value_ptr.slot == slot) {
            const name = entry.key_ptr.*;
            if (std.mem.startsWith(u8, name, "  ") or std.mem.startsWith(u8, name, "__edge_prop_")) continue;
            return name;
        }
    }
    return null;
}

fn formatSlot(arena: Allocator, planner: *const QueryPlanner, slot: u8) Allocator.Error![]const u8 {
    if (slotVarName(planner, slot)) |name| return name;
    return std.fmt.allocPrint(arena, "${d}", .{slot});
}

fn formatIndentedName(arena: Allocator, depth: usize, prefix: ?[]const u8, name: []const u8) Allocator.Error![]const u8 {
    const pad_len = depth * 2;
    const prefix_str = prefix orelse "";
    const out = try arena.alloc(u8, pad_len + prefix_str.len + name.len);
    @memset(out[0..pad_len], ' ');
    @memcpy(out[pad_len .. pad_len + prefix_str.len], prefix_str);
    @memcpy(out[pad_len + prefix_str.len ..], name);
    return out;
}

fn formatTypeNames(arena: Allocator, names: []const []const u8) Allocator.Error![]const u8 {
    if (names.len == 0) return "";
    var out: std.ArrayListUnmanaged(u8) = .empty;
    for (names, 0..) |t, i| {
        try out.append(arena, if (i == 0) ':' else '|');
        try out.appendSlice(arena, t);
    }
    return out.toOwnedSlice(arena);
}

fn describeOperator(
    arena: Allocator,
    raw_op: Operator,
    planner: *const QueryPlanner,
) Allocator.Error!OpDescription {
    const op = raw_op.unwrapped();

    if (castOp(project_ops.Project, op)) |p| {
        var cols: std.ArrayListUnmanaged(u8) = .empty;
        for (0..p.items.len) |i| {
            if (i > 0) try cols.appendSlice(arena, ", ");
            if (i < planner.output_column_names.len) {
                if (planner.output_column_names[i]) |cname| {
                    try cols.appendSlice(arena, cname);
                    continue;
                }
            }
            const slot_s = try formatSlot(arena, planner, p.items[i].output_slot);
            try cols.appendSlice(arena, slot_s);
        }
        return .{
            .name = "Project",
            .details = if (cols.items.len > 0) try cols.toOwnedSlice(arena) else "0 columns",
        };
    }

    if (castOp(distinct_ops.Distinct, op)) |_| {
        return .{ .name = "Distinct", .details = "deduplicate rows" };
    }

    if (castOp(aggregate_ops.Aggregate, op)) |agg| {
        return .{
            .name = "Aggregate",
            .details = try std.fmt.allocPrint(arena, "groups={d}, aggregates={d}", .{ agg.group_keys.len, agg.agg_items.len }),
        };
    }

    if (castOp(limit_ops.Sort, op)) |s| {
        return .{
            .name = "Sort",
            .details = try std.fmt.allocPrint(arena, "keys={d}{s}", .{
                s.sort_items.len,
                if (s.bounds.len > 0) ", top-k bounded" else "",
            }),
        };
    }

    if (castOp(range_ops.OrderedCutoff, op)) |_| {
        return .{ .name = "OrderedCutoff", .details = "early index order cutoff" };
    }

    if (castOp(limit_ops.Limit, op)) |l| {
        const detail = if (l.count_expr) |expr| switch (expr.*) {
            .literal => |lit| switch (lit.value) {
                .integer => |n| try std.fmt.allocPrint(arena, "limit={d}", .{n}),
                else => "limit=<expr>",
            },
            .parameter => |param| try std.fmt.allocPrint(arena, "limit=${s}", .{param.name}),
            else => "limit=<expr>",
        } else try std.fmt.allocPrint(arena, "limit={d}", .{l.count});
        return .{ .name = "Limit", .details = detail };
    }

    if (castOp(limit_ops.Skip, op)) |sk| {
        const detail = if (sk.count_expr) |expr| switch (expr.*) {
            .literal => |lit| switch (lit.value) {
                .integer => |n| try std.fmt.allocPrint(arena, "skip={d}", .{n}),
                else => "skip=<expr>",
            },
            .parameter => |param| try std.fmt.allocPrint(arena, "skip=${s}", .{param.name}),
            else => "skip=<expr>",
        } else try std.fmt.allocPrint(arena, "skip={d}", .{sk.count});
        return .{ .name = "Skip", .details = detail };
    }

    if (castOp(filter_ops.Filter, op)) |_| {
        return .{ .name = "Filter", .details = "predicate" };
    }

    if (castOp(filter_ops.TemporalAsOfFilter, op)) |tf| {
        return .{
            .name = "TemporalAsOfFilter",
            .details = try std.fmt.allocPrint(arena, "AS OF ({d} node{s}, {d} rel{s})", .{
                tf.node_slots.len,
                if (tf.node_slots.len == 1) "" else "s",
                tf.edge_slots.len,
                if (tf.edge_slots.len == 1) "" else "s",
            }),
        };
    }

    if (castOp(filter_ops.LabelFilter, op)) |lf| {
        const target = try formatSlot(arena, planner, lf.node_slot);
        const lname = lf.label_name orelse "?";
        return .{
            .name = "LabelFilter",
            .details = try std.fmt.allocPrint(arena, "{s}:{s}", .{ target, lname }),
        };
    }

    if (castOp(scan_ops.LabelScan, op)) |ls| {
        const target = try formatSlot(arena, planner, ls.output_slot);
        const lname = ls.label_name orelse "?";
        return .{
            .name = "LabelScan",
            .details = try std.fmt.allocPrint(arena, "({s}:{s})", .{ target, lname }),
        };
    }

    if (castOp(scan_ops.AllNodesScan, op)) |as| {
        const target = try formatSlot(arena, planner, as.output_slot);
        return .{
            .name = "AllNodesScan",
            .details = try std.fmt.allocPrint(arena, "({s})", .{target}),
        };
    }

    if (castOp(scan_ops.NodeIdSeek, op)) |ns| {
        const target = try formatSlot(arena, planner, ns.output_slot);
        return .{
            .name = "NodeIdSeek",
            .details = try std.fmt.allocPrint(arena, "id({s}) {s}", .{ target, if (ns.list) "IN [...]" else "= <id>" }),
        };
    }

    if (castOp(scan_ops.PropertyIndexScan, op)) |ps| {
        const target = try formatSlot(arena, planner, ps.output_slot);
        return .{
            .name = "PropertyIndexScan",
            .details = try std.fmt.allocPrint(arena, "({s}:{s} {{{s} = ...}})", .{ target, ps.label, ps.property }),
        };
    }

    if (castOp(range_ops.IndexRangeScan, op)) |rs| {
        if (rs.edges != null) {
            return .{
                .name = "EdgeIndexRangeScan",
                .details = try std.fmt.allocPrint(arena, "[:{s}] on .{s} ({d} bound{s})", .{
                    rs.label,
                    rs.property,
                    rs.conditions.len,
                    if (rs.conditions.len == 1) "" else "s",
                }),
            };
        }
        const target = try formatSlot(arena, planner, rs.output_slot);
        const mode = if (rs.conditions.len == 0)
            (if (rs.descending) "order desc" else "order asc")
        else
            "range";
        return .{
            .name = "IndexRangeScan",
            .details = try std.fmt.allocPrint(arena, "({s}:{s}).{s} ({s})", .{ target, rs.label, rs.property, mode }),
        };
    }

    if (castOp(edge_type_scan_ops.EdgeTypeScan, op)) |es| {
        const src = try formatSlot(arena, planner, es.start_slot);
        const dst = try formatSlot(arena, planner, es.end_slot);
        const types = try formatTypeNames(arena, es.type_names);
        const arrow_l: []const u8 = if (es.incoming) "<-[" else "-[";
        const arrow_r: []const u8 = if (es.incoming) "]-" else "]->";
        return .{
            .name = "EdgeTypeScan",
            .details = try std.fmt.allocPrint(arena, "({s}){s}{s}{s}({s})", .{ src, arrow_l, types, arrow_r, dst }),
        };
    }

    if (castOp(fts_ops.FtsIndexSeek, op)) |fs| {
        const target = try formatSlot(arena, planner, fs.output_slot);
        if (fs.candidates.len > 0 and fs.candidates[0].len > 0) {
            const s = fs.candidates[0][0];
            return .{
                .name = "FtsIndexSeek",
                .details = try std.fmt.allocPrint(arena, "({s}:{s}).{s} @@ {s}{s}", .{
                    target,
                    s.scope,
                    s.property,
                    if (s.literal_query) |q| q else (s.param_name orelse "?"),
                    if (fs.bound.limit != null) " [top-k bounded]" else "",
                }),
            };
        }
        return .{ .name = "FtsIndexSeek", .details = target };
    }

    if (castOp(fts_ops.FtsSearchWithInput, op)) |fw| {
        const target = try formatSlot(arena, planner, fw.output_slot);
        if (fw.searches.len == 1) {
            const s = fw.searches[0];
            return .{
                .name = "FtsSearch",
                .details = try std.fmt.allocPrint(arena, "{s} ({s}.{s} @@ {s})", .{
                    target,
                    s.scope,
                    s.property,
                    if (s.literal_query) |q| q else (s.param_name orelse "?"),
                }),
            };
        }
        return .{
            .name = "FtsSearch",
            .details = try std.fmt.allocPrint(arena, "{s} (OR {d} searches)", .{ target, fw.searches.len }),
        };
    }

    if (castOp(vector_ops.VectorSearch, op)) |vs| {
        const target = try formatSlot(arena, planner, vs.output_slot);
        const has_sq8 = if (planner.storage.database) |db|
            (if (db.vector_storage) |*vst| vst.hasSq8() else false)
        else
            false;
        return .{
            .name = "VectorSearch",
            .details = try std.fmt.allocPrint(arena, "{s} (k={d}{s})", .{
                target,
                vs.k,
                if (has_sq8) ", two-tier SQ8+f32" else "",
            }),
        };
    }

    if (castOp(vector_ops.VectorSearchWithInput, op)) |vw| {
        const target = try formatSlot(arena, planner, vw.output_slot);
        const over_label = if (scan_ops.LabelScan.of(vw.input)) |ls| ls.output_slot == vw.output_slot else false;
        const has_sq8 = if (vw.scoped_index) |scoped|
            scoped.vector_storage.hasSq8()
        else if (planner.storage.database) |db|
            (if (db.vector_storage) |*vst| vst.hasSq8() else false)
        else
            false;
        const bound_str: []const u8 = if (vw.bound.threshold) |t| switch (t.value) {
            .literal => |v| try std.fmt.allocPrint(arena, "{s} {d:.4}", .{ if (t.inclusive) "<=" else "<", v }),
            .parameter => |p| try std.fmt.allocPrint(arena, "{s} ${s}", .{ if (t.inclusive) "<=" else "<", p }),
        } else "top-k";
        return .{
            .name = "VectorSearch",
            .details = try std.fmt.allocPrint(arena, "{s}.{s} <=> {s} ({s}{s}{s})", .{
                target,
                vw.property_name,
                if (vw.param_name) |p| p else "[literal]",
                bound_str,
                if (over_label) ", HNSW label pushdown" else "",
                if (has_sq8) ", two-tier SQ8+f32" else "",
            }),
        };
    }

    if (castOp(expand_ops.Expand, op)) |ex| {
        const src = try formatSlot(arena, planner, ex.source_slot);
        const dst = try formatSlot(arena, planner, ex.target_slot);
        const types = try formatTypeNames(arena, ex.constraints.type_names);
        const arrow_l: []const u8 = switch (ex.direction) {
            .outgoing, .both => "-[",
            .incoming => "<-[",
        };
        const arrow_r: []const u8 = switch (ex.direction) {
            .outgoing => "]->",
            .incoming, .both => "]-",
        };
        return .{
            .name = "Expand",
            .details = try std.fmt.allocPrint(arena, "({s}){s}{s}{s}({s}){s}", .{
                src,
                arrow_l,
                types,
                arrow_r,
                dst,
                if (ex.constraints.target_bound) " [into bound]" else "",
            }),
        };
    }

    if (castOp(var_expand_ops.VariableLengthExpand, op)) |ve| {
        const src = try formatSlot(arena, planner, ve.source_slot);
        const dst = try formatSlot(arena, planner, ve.target_slot);
        const types = try formatTypeNames(arena, ve.constraints.type_names);
        const arrow_l: []const u8 = switch (ve.direction) {
            .outgoing, .both => "-[",
            .incoming => "<-[",
        };
        const arrow_r: []const u8 = switch (ve.direction) {
            .outgoing => "]->",
            .incoming, .both => "]-",
        };
        const max_str = if (ve.max_hops) |m| try std.fmt.allocPrint(arena, "{d}", .{m}) else "";
        const has_unique_bfs = if (@hasField(var_expand_ops.VariableLengthExpand, "unique_targets_per_input"))
            @field(ve, "unique_targets_per_input")
        else
            false;
        return .{
            .name = "VarLengthExpand",
            .details = try std.fmt.allocPrint(arena, "({s}){s}{s}*{d}..{s}{s}({s}){s}{s}{s}", .{
                src,
                arrow_l,
                types,
                ve.min_hops,
                max_str,
                arrow_r,
                dst,
                if (ve.reverse_walk_output) " [reversed]" else "",
                if (has_unique_bfs) " [bfs distinct]" else "",
                if (ve.as_of_expr != null) " [temporal AS OF]" else "",
            }),
        };
    }

    if (castOp(shortest_path_ops.ShortestPath, op)) |sp| {
        const src = try formatSlot(arena, planner, sp.source_slot);
        const dst = try formatSlot(arena, planner, sp.target_slot);
        return .{
            .name = if (sp.all) "AllShortestPaths" else "ShortestPath",
            .details = try std.fmt.allocPrint(arena, "({s})..({s}){s}", .{
                src,
                dst,
                if (sp.as_of_expr != null) " [temporal AS OF]" else "",
            }),
        };
    }

    if (castOp(path_ops.BindPath, op)) |bp| {
        const pvar = try formatSlot(arena, planner, bp.path_slot);
        return .{
            .name = "BindPath",
            .details = try std.fmt.allocPrint(arena, "{s} ({d} step{s})", .{
                pvar,
                bp.steps.len,
                if (bp.steps.len == 1) "" else "s",
            }),
        };
    }

    if (castOp(cross_product_ops.CrossProduct, op)) |_| {
        return .{ .name = "CrossProduct", .details = "cartesian join" };
    }

    if (castOp(union_ops.Union, op)) |u| {
        return .{
            .name = "Union",
            .details = try std.fmt.allocPrint(arena, "branches={d}", .{u.inputs.len}),
        };
    }

    if (castOp(optional_ops.Apply, op)) |ap| {
        return .{
            .name = if (ap.optional) "OptionalApply" else "Apply",
            .details = if (ap.optional) "OPTIONAL MATCH" else "nested loop apply",
        };
    }

    if (castOp(optional_ops.Foreach, op)) |_| {
        return .{ .name = "Foreach", .details = "FOREACH" };
    }

    if (castOp(optional_ops.CallSubquery, op)) |cs| {
        return .{
            .name = "CallSubquery",
            .details = try std.fmt.allocPrint(arena, "CALL {{ ... }} ({d} column{s})", .{
                cs.columns.len,
                if (cs.columns.len == 1) "" else "s",
            }),
        };
    }

    if (castOp(optional_ops.Argument, op)) |_| {
        return .{ .name = "Argument", .details = "outer row" };
    }

    if (castOp(subquery_ops.SubqueryHost, op)) |sh| {
        return .{
            .name = "SubqueryHost",
            .details = try std.fmt.allocPrint(arena, "subqueries={d}", .{sh.plans.len}),
        };
    }

    if (castOp(procedure_ops.ProcedureCall, op)) |pc| {
        return .{
            .name = "ProcedureCall",
            .details = try std.fmt.allocPrint(arena, "CALL {s}({s})", .{
                pc.procedure.name(),
                if (pc.arguments.len > 0) "..." else "",
            }),
        };
    }

    if (castOp(materialize_ops.Materialize, op)) |_| {
        return .{ .name = "Materialize", .details = "eager horizon barrier" };
    }

    if (castOp(source_ops.SingleRow, op)) |_| {
        return .{ .name = "SingleRow", .details = "1 empty row" };
    }

    if (castOp(unwind_ops.Unwind, op)) |uw| {
        const target = try formatSlot(arena, planner, uw.output_slot);
        return .{
            .name = "Unwind",
            .details = try std.fmt.allocPrint(arena, "AS {s}", .{target}),
        };
    }

    if (castOp(mutation_ops.CreateNode, op)) |cn| {
        const target = try formatSlot(arena, planner, cn.output_slot);
        const labels = try formatTypeNames(arena, cn.labels);
        return .{
            .name = "CreateNode",
            .details = try std.fmt.allocPrint(arena, "({s}{s})", .{ target, labels }),
        };
    }

    if (castOp(mutation_ops.CreateEdge, op)) |ce| {
        return .{
            .name = "CreateEdge",
            .details = try std.fmt.allocPrint(arena, "-[:{s}]->", .{ce.edge_type}),
        };
    }

    if (castOp(mutation_ops.DeleteNode, op)) |dn| {
        const target = try formatSlot(arena, planner, dn.target_slot);
        return .{
            .name = if (dn.detach) "DetachDeleteNode" else "DeleteNode",
            .details = target,
        };
    }

    if (castOp(mutation_ops.DeleteEdge, op)) |de| {
        const target = try formatSlot(arena, planner, de.edge_slot);
        return .{ .name = "DeleteEdge", .details = target };
    }

    if (castOp(mutation_ops.SetProperty, op)) |sp| {
        const target = try formatSlot(arena, planner, sp.target_slot);
        return .{
            .name = "SetProperty",
            .details = try std.fmt.allocPrint(arena, "{s}.{s}", .{ target, sp.property_name }),
        };
    }

    if (castOp(mutation_ops.SetLabels, op)) |sl| {
        const target = try formatSlot(arena, planner, sl.target_slot);
        return .{ .name = "SetLabels", .details = target };
    }

    if (castOp(mutation_ops.SetPropertiesReplace, op)) |sr| {
        const target = try formatSlot(arena, planner, sr.target_slot);
        return .{ .name = "SetProperties", .details = try std.fmt.allocPrint(arena, "{s} = {{...}}", .{target}) };
    }

    if (castOp(mutation_ops.SetPropertiesMerge, op)) |sm| {
        const target = try formatSlot(arena, planner, sm.target_slot);
        return .{ .name = "MergeProperties", .details = try std.fmt.allocPrint(arena, "{s} += {{...}}", .{target}) };
    }

    if (castOp(mutation_ops.RemoveProperty, op)) |rp| {
        const target = try formatSlot(arena, planner, rp.target_slot);
        return .{
            .name = "RemoveProperty",
            .details = try std.fmt.allocPrint(arena, "{s}.{s}", .{ target, rp.property_name }),
        };
    }

    if (castOp(mutation_ops.RemoveLabels, op)) |rl| {
        const target = try formatSlot(arena, planner, rl.target_slot);
        return .{ .name = "RemoveLabels", .details = target };
    }

    if (castOp(mutation_ops.MergeNode, op)) |mn| {
        const target = try formatSlot(arena, planner, mn.output_slot);
        const labels = try formatTypeNames(arena, mn.labels);
        return .{
            .name = "MergeNode",
            .details = try std.fmt.allocPrint(arena, "({s}{s})", .{ target, labels }),
        };
    }

    if (castOp(mutation_ops.MergeEdge, op)) |me| {
        return .{
            .name = "MergeEdge",
            .details = try std.fmt.allocPrint(arena, "-[:{s}]->", .{me.edge_type}),
        };
    }

    return .{ .name = "Operator", .details = "" };
}

fn collectExplainRows(
    arena: Allocator,
    raw_op: Operator,
    depth: usize,
    prefix: ?[]const u8,
    planner: *const QueryPlanner,
    rows: *std.ArrayListUnmanaged(ExplainRow),
) Allocator.Error!void {
    const op = raw_op.unwrapped();
    const desc = try describeOperator(arena, op, planner);
    try rows.append(arena, .{
        .operator_label = try formatIndentedName(arena, depth, prefix, desc.name),
        .details = desc.details,
    });

    const next_depth = depth + 1;
    if (castOp(project_ops.Project, op)) |p| return collectExplainRows(arena, p.input, next_depth, null, planner, rows);
    if (castOp(distinct_ops.Distinct, op)) |d| return collectExplainRows(arena, d.input, next_depth, null, planner, rows);
    if (castOp(aggregate_ops.Aggregate, op)) |a| return collectExplainRows(arena, a.input, next_depth, null, planner, rows);
    if (castOp(limit_ops.Sort, op)) |s| return collectExplainRows(arena, s.input, next_depth, null, planner, rows);
    if (castOp(range_ops.OrderedCutoff, op)) |c| return collectExplainRows(arena, c.input, next_depth, null, planner, rows);
    if (castOp(limit_ops.Limit, op)) |l| return collectExplainRows(arena, l.input, next_depth, null, planner, rows);
    if (castOp(limit_ops.Skip, op)) |s| return collectExplainRows(arena, s.input, next_depth, null, planner, rows);
    if (castOp(filter_ops.Filter, op)) |f| return collectExplainRows(arena, f.input, next_depth, null, planner, rows);
    if (castOp(filter_ops.TemporalAsOfFilter, op)) |tf| return collectExplainRows(arena, tf.input, next_depth, null, planner, rows);
    if (castOp(filter_ops.LabelFilter, op)) |lf| return collectExplainRows(arena, lf.input, next_depth, null, planner, rows);
    if (castOp(fts_ops.FtsSearchWithInput, op)) |fw| return collectExplainRows(arena, fw.input, next_depth, null, planner, rows);
    if (castOp(vector_ops.VectorSearchWithInput, op)) |vw| return collectExplainRows(arena, vw.input, next_depth, null, planner, rows);
    if (castOp(expand_ops.Expand, op)) |ex| return collectExplainRows(arena, ex.input, next_depth, null, planner, rows);
    if (castOp(var_expand_ops.VariableLengthExpand, op)) |ve| return collectExplainRows(arena, ve.input, next_depth, null, planner, rows);
    if (castOp(shortest_path_ops.ShortestPath, op)) |sp| return collectExplainRows(arena, sp.input, next_depth, null, planner, rows);
    if (castOp(path_ops.BindPath, op)) |bp| return collectExplainRows(arena, bp.input, next_depth, null, planner, rows);
    if (castOp(materialize_ops.Materialize, op)) |m| return collectExplainRows(arena, m.input, next_depth, null, planner, rows);
    if (castOp(unwind_ops.Unwind, op)) |u| return collectExplainRows(arena, u.input, next_depth, null, planner, rows);
    if (castOp(procedure_ops.ProcedureCall, op)) |pc| return collectExplainRows(arena, pc.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.CreateNode, op)) |cn| {
        if (cn.input) |inp| try collectExplainRows(arena, inp, next_depth, null, planner, rows);
        return;
    }
    if (castOp(mutation_ops.CreateEdge, op)) |ce| return collectExplainRows(arena, ce.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.DeleteNode, op)) |dn| return collectExplainRows(arena, dn.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.DeleteEdge, op)) |de| return collectExplainRows(arena, de.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.SetProperty, op)) |sp| return collectExplainRows(arena, sp.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.SetLabels, op)) |sl| return collectExplainRows(arena, sl.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.SetPropertiesReplace, op)) |sr| return collectExplainRows(arena, sr.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.SetPropertiesMerge, op)) |sm| return collectExplainRows(arena, sm.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.RemoveProperty, op)) |rp| return collectExplainRows(arena, rp.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.RemoveLabels, op)) |rl| return collectExplainRows(arena, rl.input, next_depth, null, planner, rows);
    if (castOp(mutation_ops.MergeNode, op)) |mn| {
        if (mn.input) |inp| try collectExplainRows(arena, inp, next_depth, null, planner, rows);
        return;
    }
    if (castOp(mutation_ops.MergeEdge, op)) |me| return collectExplainRows(arena, me.input, next_depth, null, planner, rows);

    if (castOp(cross_product_ops.CrossProduct, op)) |cp| {
        try collectExplainRows(arena, cp.outer, next_depth, "outer: ", planner, rows);
        try collectExplainRows(arena, cp.inner, next_depth, "inner: ", planner, rows);
        return;
    }
    if (castOp(optional_ops.Apply, op)) |ap| {
        try collectExplainRows(arena, ap.input, next_depth, "outer: ", planner, rows);
        try collectExplainRows(arena, ap.inner, next_depth, "inner: ", planner, rows);
        return;
    }
    if (castOp(optional_ops.Foreach, op)) |fe| {
        try collectExplainRows(arena, fe.input, next_depth, "outer: ", planner, rows);
        try collectExplainRows(arena, fe.inner, next_depth, "body: ", planner, rows);
        return;
    }
    if (castOp(optional_ops.CallSubquery, op)) |cs| {
        try collectExplainRows(arena, cs.input, next_depth, "outer: ", planner, rows);
        try collectExplainRows(arena, cs.inner, next_depth, "subquery: ", planner, rows);
        return;
    }
    if (castOp(union_ops.Union, op)) |u| {
        for (u.inputs) |branch| {
            try collectExplainRows(arena, branch, next_depth, "branch: ", planner, rows);
        }
        return;
    }
    if (castOp(subquery_ops.SubqueryHost, op)) |sh| {
        try collectExplainRows(arena, sh.input, next_depth, null, planner, rows);
        for (sh.plans) |sq| {
            try collectExplainRows(arena, sq.plan, next_depth, "subquery: ", planner, rows);
        }
        return;
    }
}

/// Instrument `root_op` and all descendants in-place with `ProfileEntry`
/// wrappers allocated in `arena`, appending entries in top-down pre-order.
pub fn instrumentPlan(
    arena: Allocator,
    root_op: Operator,
    planner: *const QueryPlanner,
    entries: *std.ArrayListUnmanaged(*ProfileEntry),
) Allocator.Error!Operator {
    return instrumentNode(arena, root_op, 0, null, null, planner, entries);
}

fn instrumentNode(
    arena: Allocator,
    raw_op: Operator,
    depth: usize,
    prefix: ?[]const u8,
    parent_entry: ?*ProfileEntry,
    planner: *const QueryPlanner,
    entries: *std.ArrayListUnmanaged(*ProfileEntry),
) Allocator.Error!Operator {
    const op = raw_op.unwrapped();
    const desc = try describeOperator(arena, op, planner);
    const entry = try arena.create(ProfileEntry);
    entry.* = .{
        .inner = op,
        .parent = parent_entry,
        .operator_label = try formatIndentedName(arena, depth, prefix, desc.name),
        .details = desc.details,
    };
    try entries.append(arena, entry);

    const next_depth = depth + 1;
    if (castOp(project_ops.Project, op)) |p| {
        p.input = try instrumentNode(arena, p.input, next_depth, null, entry, planner, entries);
    } else if (castOp(distinct_ops.Distinct, op)) |d| {
        d.input = try instrumentNode(arena, d.input, next_depth, null, entry, planner, entries);
    } else if (castOp(aggregate_ops.Aggregate, op)) |a| {
        a.input = try instrumentNode(arena, a.input, next_depth, null, entry, planner, entries);
    } else if (castOp(limit_ops.Sort, op)) |s| {
        s.input = try instrumentNode(arena, s.input, next_depth, null, entry, planner, entries);
    } else if (castOp(range_ops.OrderedCutoff, op)) |c| {
        c.input = try instrumentNode(arena, c.input, next_depth, null, entry, planner, entries);
    } else if (castOp(limit_ops.Limit, op)) |l| {
        l.input = try instrumentNode(arena, l.input, next_depth, null, entry, planner, entries);
    } else if (castOp(limit_ops.Skip, op)) |s| {
        s.input = try instrumentNode(arena, s.input, next_depth, null, entry, planner, entries);
    } else if (castOp(filter_ops.Filter, op)) |f| {
        f.input = try instrumentNode(arena, f.input, next_depth, null, entry, planner, entries);
    } else if (castOp(filter_ops.TemporalAsOfFilter, op)) |tf| {
        tf.input = try instrumentNode(arena, tf.input, next_depth, null, entry, planner, entries);
    } else if (castOp(filter_ops.LabelFilter, op)) |lf| {
        lf.input = try instrumentNode(arena, lf.input, next_depth, null, entry, planner, entries);
    } else if (castOp(fts_ops.FtsSearchWithInput, op)) |fw| {
        fw.input = try instrumentNode(arena, fw.input, next_depth, null, entry, planner, entries);
    } else if (castOp(vector_ops.VectorSearchWithInput, op)) |vw| {
        vw.input = try instrumentNode(arena, vw.input, next_depth, null, entry, planner, entries);
    } else if (castOp(expand_ops.Expand, op)) |ex| {
        ex.input = try instrumentNode(arena, ex.input, next_depth, null, entry, planner, entries);
    } else if (castOp(var_expand_ops.VariableLengthExpand, op)) |ve| {
        ve.input = try instrumentNode(arena, ve.input, next_depth, null, entry, planner, entries);
    } else if (castOp(shortest_path_ops.ShortestPath, op)) |sp| {
        sp.input = try instrumentNode(arena, sp.input, next_depth, null, entry, planner, entries);
    } else if (castOp(path_ops.BindPath, op)) |bp| {
        bp.input = try instrumentNode(arena, bp.input, next_depth, null, entry, planner, entries);
    } else if (castOp(materialize_ops.Materialize, op)) |m| {
        m.input = try instrumentNode(arena, m.input, next_depth, null, entry, planner, entries);
    } else if (castOp(unwind_ops.Unwind, op)) |u| {
        u.input = try instrumentNode(arena, u.input, next_depth, null, entry, planner, entries);
    } else if (castOp(procedure_ops.ProcedureCall, op)) |pc| {
        pc.input = try instrumentNode(arena, pc.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.CreateNode, op)) |cn| {
        if (cn.input) |inp| cn.input = try instrumentNode(arena, inp, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.CreateEdge, op)) |ce| {
        ce.input = try instrumentNode(arena, ce.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.DeleteNode, op)) |dn| {
        dn.input = try instrumentNode(arena, dn.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.DeleteEdge, op)) |de| {
        de.input = try instrumentNode(arena, de.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.SetProperty, op)) |sp| {
        sp.input = try instrumentNode(arena, sp.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.SetLabels, op)) |sl| {
        sl.input = try instrumentNode(arena, sl.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.SetPropertiesReplace, op)) |sr| {
        sr.input = try instrumentNode(arena, sr.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.SetPropertiesMerge, op)) |sm| {
        sm.input = try instrumentNode(arena, sm.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.RemoveProperty, op)) |rp| {
        rp.input = try instrumentNode(arena, rp.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.RemoveLabels, op)) |rl| {
        rl.input = try instrumentNode(arena, rl.input, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.MergeNode, op)) |mn| {
        if (mn.input) |inp| mn.input = try instrumentNode(arena, inp, next_depth, null, entry, planner, entries);
    } else if (castOp(mutation_ops.MergeEdge, op)) |me| {
        me.input = try instrumentNode(arena, me.input, next_depth, null, entry, planner, entries);
    } else if (castOp(cross_product_ops.CrossProduct, op)) |cp| {
        cp.outer = try instrumentNode(arena, cp.outer, next_depth, "outer: ", entry, planner, entries);
        cp.inner = try instrumentNode(arena, cp.inner, next_depth, "inner: ", entry, planner, entries);
    } else if (castOp(optional_ops.Apply, op)) |ap| {
        ap.input = try instrumentNode(arena, ap.input, next_depth, "outer: ", entry, planner, entries);
        ap.inner = try instrumentNode(arena, ap.inner, next_depth, "inner: ", entry, planner, entries);
    } else if (castOp(optional_ops.Foreach, op)) |fe| {
        fe.input = try instrumentNode(arena, fe.input, next_depth, "outer: ", entry, planner, entries);
        fe.inner = try instrumentNode(arena, fe.inner, next_depth, "body: ", entry, planner, entries);
    } else if (castOp(optional_ops.CallSubquery, op)) |cs| {
        cs.input = try instrumentNode(arena, cs.input, next_depth, "outer: ", entry, planner, entries);
        cs.inner = try instrumentNode(arena, cs.inner, next_depth, "subquery: ", entry, planner, entries);
    } else if (castOp(union_ops.Union, op)) |u| {
        for (u.inputs) |*branch| {
            branch.* = try instrumentNode(arena, branch.*, next_depth, "branch: ", entry, planner, entries);
        }
    } else if (castOp(subquery_ops.SubqueryHost, op)) |sh| {
        sh.input = try instrumentNode(arena, sh.input, next_depth, null, entry, planner, entries);
        for (sh.plans) |*sq| {
            sq.plan = try instrumentNode(arena, sq.plan, next_depth, "subquery: ", entry, planner, entries);
        }
    }

    return entry.operator();
}

fn allocColumns(allocator: Allocator, names: []const []const u8) Allocator.Error![][]const u8 {
    const columns = try allocator.alloc([]const u8, names.len);
    var built: usize = 0;
    errdefer {
        for (columns[0..built]) |c| allocator.free(c);
        allocator.free(columns);
    }
    for (names, 0..) |name, i| {
        columns[i] = try allocator.dupe(u8, name);
        built += 1;
    }
    return columns;
}

/// Build the `("operator", "details")` `QueryResult` for `EXPLAIN`.
pub fn explainPlan(
    result_allocator: Allocator,
    scratch_arena: Allocator,
    root_op: Operator,
    planner: *const QueryPlanner,
) Allocator.Error!QueryResult {
    var plan_rows: std.ArrayListUnmanaged(ExplainRow) = .empty;
    try collectExplainRows(scratch_arena, root_op, 0, null, planner, &plan_rows);

    const columns = try allocColumns(result_allocator, &.{ "operator", "details" });
    errdefer {
        for (columns) |c| result_allocator.free(c);
        result_allocator.free(columns);
    }

    const rows = try result_allocator.alloc(ResultRow, plan_rows.items.len);
    var rows_built: usize = 0;
    errdefer {
        for (rows[0..rows_built]) |*r| r.deinit(result_allocator);
        result_allocator.free(rows);
    }

    for (plan_rows.items, 0..) |item, i| {
        const values = try result_allocator.alloc(ResultValue, 2);
        errdefer result_allocator.free(values);
        const op_str = try result_allocator.dupe(u8, item.operator_label);
        errdefer result_allocator.free(op_str);
        const det_str = try result_allocator.dupe(u8, item.details);
        values[0] = .{ .string_val = op_str };
        values[1] = .{ .string_val = det_str };
        rows[i] = .{ .values = values };
        rows_built += 1;
    }

    return .{
        .columns = columns,
        .rows = rows,
        .allocator = result_allocator,
    };
}

/// Build the `("operator", "details", "rows", "elapsed_us")` `QueryResult`
/// after executing an instrumented `PROFILE` plan.
pub fn buildProfileResult(
    result_allocator: Allocator,
    entries: []const *ProfileEntry,
    database: ?*const database_mod.Database,
) Allocator.Error!QueryResult {
    const columns = try allocColumns(result_allocator, &.{ "operator", "details", "rows", "elapsed_us" });
    errdefer {
        for (columns) |c| result_allocator.free(c);
        result_allocator.free(columns);
    }

    const rows = try result_allocator.alloc(ResultRow, entries.len);
    var rows_built: usize = 0;
    errdefer {
        for (rows[0..rows_built]) |*r| r.deinit(result_allocator);
        result_allocator.free(rows);
    }

    for (entries, 0..) |entry, i| {
        const values = try result_allocator.alloc(ResultValue, 4);
        errdefer result_allocator.free(values);
        const op_str = try result_allocator.dupe(u8, entry.operator_label);
        errdefer result_allocator.free(op_str);
        const inner_op = entry.inner.unwrapped();
        const is_vec_op = castOp(vector_ops.VectorSearch, inner_op) != null or
            castOp(vector_ops.VectorSearchWithInput, inner_op) != null;
        const det_str = blk: {
            if (is_vec_op) {
                const maybe_hnsw: ?*const hnsw_mod.HnswIndex = if (castOp(vector_ops.VectorSearchWithInput, inner_op)) |vw|
                    (if (vw.scoped_index) |scoped| &scoped.hnsw_index else if (database) |db| (if (db.hnsw_index) |*h| h else null) else null)
                else if (database) |db|
                    (if (db.hnsw_index) |*h| h else null)
                else
                    null;
                if (maybe_hnsw) |hnsw| {
                    const sq8_eval = hnsw.lastSq8Evaluated();
                    if (sq8_eval > 0) {
                        break :blk try std.fmt.allocPrint(
                            result_allocator,
                            "{s} [sq8_eval={d}, f32_rescored={d}]",
                            .{ entry.details, sq8_eval, hnsw.lastF32Rescored() },
                        );
                    }
                }
            }
            break :blk try result_allocator.dupe(u8, entry.details);
        };
        const elapsed_us: i64 = @intCast(@min(
            @as(i128, std.math.maxInt(i64)),
            @max(@as(i128, 0), @divTrunc(entry.inclusive_ns, 1000)),
        ));
        values[0] = .{ .string_val = op_str };
        values[1] = .{ .string_val = det_str };
        values[2] = .{ .int_val = entry.rows };
        values[3] = .{ .int_val = elapsed_us };
        rows[i] = .{ .values = values };
        rows_built += 1;
    }

    return .{
        .columns = columns,
        .rows = rows,
        .allocator = result_allocator,
    };
}
