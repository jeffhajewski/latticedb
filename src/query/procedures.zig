//! The built-in procedures `CALL` can run, by name, with their argument
//! bounds and output column schemas. Kept apart from the operator that runs
//! them so the parser and semantic analyzer know the columns `YIELD *` and
//! `YIELD ...` bring into scope (and which columns are graph entities).

const std = @import("std");

pub const ColumnEntityKind = enum {
    scalar,
    node,
    edge,
};

pub const Procedure = enum {
    labels,
    relationship_types,
    property_keys,
    indexes,
    metrics,
    ppr,
    shortest_path,
    retrieve_context,
    search,
    page_rank,
    louvain,
    leiden,
    wcc,
    degree,
    hierarchy_refresh,
    hierarchy_dirty,

    pub const all = [_]Procedure{
        .labels,
        .relationship_types,
        .property_keys,
        .indexes,
        .metrics,
        .ppr,
        .shortest_path,
        .retrieve_context,
        .search,
        .page_rank,
        .louvain,
        .leiden,
        .wcc,
        .degree,
        .hierarchy_refresh,
        .hierarchy_dirty,
    };

    /// The dotted procedure name used in `CALL`.
    pub fn name(self: Procedure) []const u8 {
        return switch (self) {
            .labels => "db.labels",
            .relationship_types => "db.relationshipTypes",
            .property_keys => "db.propertyKeys",
            .indexes => "db.indexes",
            .metrics => "db.metrics",
            .ppr => "algo.ppr",
            .shortest_path => "algo.shortestPath",
            .retrieve_context => "db.retrieveContext",
            .search => "db.search",
            .page_rank => "algo.pageRank",
            .louvain => "algo.louvain",
            .leiden => "algo.leiden",
            .wcc => "algo.wcc",
            .degree => "algo.degree",
            .hierarchy_refresh => "algo.hierarchy.refresh",
            .hierarchy_dirty => "algo.hierarchy.dirty",
        };
    }

    pub fn writesData(self: Procedure) bool {
        return switch (self) {
            .hierarchy_refresh => true,
            else => false,
        };
    }

    pub fn minArgs(self: Procedure) usize {
        return switch (self) {
            .labels,
            .relationship_types,
            .property_keys,
            .indexes,
            .metrics,
            .page_rank,
            .louvain,
            .leiden,
            .wcc,
            .degree,
            .hierarchy_refresh,
            .hierarchy_dirty,
            => 0,
            .ppr, .retrieve_context, .search => 1,
            .shortest_path => 2,
        };
    }

    pub fn maxArgs(self: Procedure) usize {
        return switch (self) {
            .labels, .relationship_types, .property_keys, .indexes, .metrics => 0,
            .page_rank, .louvain, .leiden, .wcc, .degree, .hierarchy_refresh, .hierarchy_dirty => 1,
            .ppr, .retrieve_context, .search => 2,
            .shortest_path => 3,
        };
    }

    pub fn signature(self: Procedure) []const u8 {
        return switch (self) {
            .labels, .relationship_types, .property_keys, .indexes, .metrics => "()",
            .page_rank, .louvain, .leiden, .wcc, .degree, .hierarchy_refresh, .hierarchy_dirty => "([options])",
            .ppr => "(seeds[, options])",
            .shortest_path => "(source, target[, options])",
            .retrieve_context, .search => "(queryText[, options])",
        };
    }

    /// The columns of its rows, in order.
    pub fn columns(self: Procedure) []const []const u8 {
        return switch (self) {
            .labels => &.{"label"},
            .relationship_types => &.{"relationshipType"},
            .property_keys => &.{"propertyKey"},
            .indexes => &.{ "type", "entityType", "labelOrType", "property", "encoding" },
            .metrics => &.{ "name", "category", "value" },
            .ppr => &.{ "node", "nodeId", "score", "hop", "isSeed" },
            .shortest_path => &.{ "step", "node", "nodeId", "edge", "edgeId", "relationshipType" },
            .retrieve_context => &.{ "rank", "node", "nodeId", "score", "hop", "isSeed", "renderedText", "estimatedTokens" },
            .search => &.{ "rank", "node", "nodeId", "score", "lexicalScore", "vectorDistance", "snippet" },
            .page_rank => &.{ "node", "nodeId", "score", "rank" },
            .louvain, .leiden => &.{ "node", "nodeId", "communityId", "communitySize", "modularity" },
            .wcc => &.{ "node", "nodeId", "componentId", "componentSize" },
            .degree => &.{ "node", "nodeId", "inDegree", "outDegree", "degree" },
            .hierarchy_refresh => &.{ "levelsBuilt", "communitiesCreated", "communitiesUpdated", "communitiesUnchanged", "communitiesRemoved", "modularity" },
            .hierarchy_dirty => &.{ "node", "nodeId", "communityKey", "level", "memberCount", "summary" },
        };
    }

    /// Entity kind for column `col_name` so `YIELD node` / `YIELD edge` binds as a real graph entity.
    pub fn columnEntityKind(self: Procedure, col_name: []const u8) ColumnEntityKind {
        return switch (self) {
            .ppr,
            .retrieve_context,
            .search,
            .page_rank,
            .louvain,
            .leiden,
            .wcc,
            .degree,
            .hierarchy_dirty,
            => if (std.mem.eql(u8, col_name, "node")) .node else .scalar,
            .shortest_path => if (std.mem.eql(u8, col_name, "node"))
                .node
            else if (std.mem.eql(u8, col_name, "edge"))
                .edge
            else
                .scalar,
            else => .scalar,
        };
    }

    /// The procedure called `text`; names compare without case, as in Neo4j.
    pub fn find(text: []const u8) ?Procedure {
        for (all) |p| {
            if (std.ascii.eqlIgnoreCase(p.name(), text)) return p;
        }
        return null;
    }
};
