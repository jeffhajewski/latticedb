//! Edge Storage for Property Graph.
//!
//! Stores edges using a B+Tree with composite keys for efficient traversal.
//!
//! Traversal key format: (source_id: u64, direction: u8, type_id: u16, target_id: u64, edge_id: u64)
//!   - source_id: The node we're querying from
//!   - direction: 0 = outgoing, 1 = incoming
//!   - type_id: Edge type (interned string)
//!   - target_id: The node on the other end
//!   - edge_id: Stable, monotonic edge identity (supports parallel edges)
//!
//! Double-write rule: Each edge is keyed twice in the traversal tree, and
//! both values are empty; the key is all a traversal needs:
//!   (A, 0, TYPE, B, EID) -> empty (outgoing from A)
//!   (B, 1, TYPE, A, EID) -> empty (incoming to B)
//!
//! Edge ID index, keyed by the edge id as 8 bytes in the file's id key order
//! (`id_key.zig`):
//!   edge_id -> (source, target, type_id, properties)
//!   0       -> the next edge id to hand out (ids start at 1)
//! A format-5 file writes the id big-endian, so a walk of this index is in
//! id order and new edges append at its right edge. A file created earlier
//! writes it little-endian, which sorts by the lowest byte first: a walk is
//! in a stable order that is not id order (256 before 2).
//!
//! The payload is stored once. A property change rewrites only the record
//! under the edge id (`replaceProperties`); the traversal keys change only
//! when an edge is created or deleted.

const std = @import("std");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;

const btree = lattice.storage.btree;
const types = lattice.core.types;
const symbols = lattice.graph.symbols;
const node_mod = lattice.graph.node;

const BTree = btree.BTree;
const BTreeError = btree.BTreeError;
const NodeId = types.NodeId;
const EdgeId = types.EdgeId;
const PropertyValue = types.PropertyValue;
const SymbolId = symbols.SymbolId;
const IdKeyOrder = lattice.core.id_key.IdKeyOrder;
const Property = node_mod.Property;

/// Edge direction
pub const Direction = enum(u8) {
    outgoing = 0,
    incoming = 1,
};

/// Edge storage errors
pub const EdgeError = error{
    /// Edge not found
    NotFound,
    /// Edge already exists
    AlreadyExists,
    /// Source node does not exist
    SourceNotFound,
    /// Target node does not exist
    TargetNotFound,
    /// Serialization buffer too small
    BufferTooSmall,
    /// Invalid edge data
    InvalidData,
    /// I/O error
    IoError,
    /// Out of memory
    OutOfMemory,
    /// B+Tree error
    BTreeError,
};

/// An edge in the graph
pub const Edge = struct {
    id: EdgeId,
    source: NodeId,
    target: NodeId,
    edge_type: SymbolId,
    properties: []Property,

    /// Free all allocated memory
    pub fn deinit(self: *Edge, allocator: Allocator) void {
        for (self.properties) |*prop| {
            var val = prop.value;
            val.deinit(allocator);
        }
        allocator.free(self.properties);
    }
};

/// Lightweight edge reference containing only traversal-relevant fields.
/// No allocations - all data extracted from the traversal key.
pub const EdgeRef = struct {
    id: EdgeId,
    source: NodeId,
    target: NodeId,
    edge_type: SymbolId,
};

/// Result for a single node's edges in batch operation
pub const BatchEdgeResult = struct {
    node_id: NodeId,
    edges_start: usize, // Index into shared edge buffer
    edges_len: usize,
};

/// Full batch result with ownership. Contains edges for multiple nodes
/// collected in a single B+Tree scan, exploiting key ordering.
pub const BatchEdgeResults = struct {
    results: []BatchEdgeResult, // One per input node (in sorted order)
    edges: []EdgeRef, // All edges, contiguous
    allocator: Allocator,

    pub fn deinit(self: *BatchEdgeResults) void {
        self.allocator.free(self.results);
        self.allocator.free(self.edges);
    }

    /// Get edges for a specific result index
    pub fn getEdges(self: *const BatchEdgeResults, idx: usize) []const EdgeRef {
        const r = self.results[idx];
        return self.edges[r.edges_start..][0..r.edges_len];
    }
};

/// Edge key for B+Tree lookups
pub const EdgeKey = struct {
    source: NodeId,
    direction: Direction,
    edge_type: SymbolId,
    target: NodeId,
    edge_id: EdgeId,

    /// A traversal key's length in bytes.
    pub const SIZE = 27;

    /// Serialize key to bytes (27 bytes total)
    pub fn toBytes(self: EdgeKey) [27]u8 {
        var buf: [27]u8 = undefined;
        std.mem.writeInt(u64, buf[0..8], self.source, .big); // big-endian for lexicographic order
        buf[8] = @intFromEnum(self.direction);
        std.mem.writeInt(u16, buf[9..11], self.edge_type, .big);
        std.mem.writeInt(u64, buf[11..19], self.target, .big);
        std.mem.writeInt(u64, buf[19..27], self.edge_id, .big);
        return buf;
    }

    /// Parse key from bytes
    pub fn fromBytes(bytes: []const u8) EdgeKey {
        return EdgeKey{
            .source = std.mem.readInt(u64, bytes[0..8], .big),
            .direction = @enumFromInt(bytes[8]),
            .edge_type = std.mem.readInt(u16, bytes[9..11], .big),
            .target = std.mem.readInt(u64, bytes[11..19], .big),
            .edge_id = std.mem.readInt(u64, bytes[19..27], .big),
        };
    }
};

/// Edge storage manager
pub const EdgeStore = struct {
    allocator: Allocator,
    tree: *BTree,
    edge_id_index: *BTree,
    /// How the edge id index's keys encode edge ids; the file decides it.
    /// The traversal tree's keys are big-endian in every file.
    id_keys: IdKeyOrder,
    next_edge_id: EdgeId,

    const Self = @This();
    /// Key of the stored edge id counter: all zero bytes in either order,
    /// so the first key of the index.
    pub const EDGE_ID_META_KEY: EdgeId = 0;

    /// Initialize edge store with traversal and edge_id index B+Trees, the
    /// latter keyed in `id_keys` order.
    pub fn init(allocator: Allocator, tree: *BTree, edge_id_index: *BTree, id_keys: IdKeyOrder) Self {
        var self = Self{
            .allocator = allocator,
            .tree = tree,
            .edge_id_index = edge_id_index,
            .id_keys = id_keys,
            .next_edge_id = 1,
        };
        self.next_edge_id = self.loadNextEdgeId() catch 1;
        return self;
    }

    /// Initialize over trees that already hold a database's edges.
    ///
    /// `init` starts the counter at 1 when it cannot be read, which is right
    /// for trees that do not exist yet and wrong for ones that do: the next
    /// edge would take the id of an existing one and replace its entry in
    /// the edge-id index. Here a counter that cannot be read is an error.
    pub fn initChecked(allocator: Allocator, tree: *BTree, edge_id_index: *BTree, id_keys: IdKeyOrder) EdgeError!Self {
        var self = Self{
            .allocator = allocator,
            .tree = tree,
            .edge_id_index = edge_id_index,
            .id_keys = id_keys,
            .next_edge_id = 1,
        };
        self.next_edge_id = try self.loadNextEdgeId();
        return self;
    }

    fn edgeIdToKey(self: *const Self, edge_id: EdgeId) [8]u8 {
        return self.id_keys.encode(edge_id);
    }

    fn loadNextEdgeId(self: *Self) EdgeError!EdgeId {
        const meta_key = self.edgeIdToKey(EDGE_ID_META_KEY);
        const meta = self.edge_id_index.get(&meta_key) catch |err| {
            return mapBTreeError(err);
        };
        if (meta) |data| {
            defer self.edge_id_index.freeValue(data);
            if (data.len == 8) {
                const next = std.mem.readInt(u64, data[0..8], .little);
                return if (next == 0) 1 else next;
            }
        }

        // Fallback when metadata is missing: derive from max indexed edge_id.
        var max_id: EdgeId = 0;
        var iter = self.edge_id_index.range(null, null) catch |err| {
            return mapBTreeError(err);
        };
        defer iter.deinit();

        while (iter.next() catch |err| return mapBTreeError(err)) |entry| {
            if (entry.key.len != 8) continue;
            const edge_id = self.id_keys.decode(entry.key[0..8]);
            if (edge_id == EDGE_ID_META_KEY) continue;
            if (edge_id > max_id) max_id = edge_id;
        }

        const next = max_id + 1;
        try self.persistNextEdgeId(next);
        return next;
    }

    fn persistNextEdgeId(self: *Self, next_edge_id: EdgeId) EdgeError!void {
        const meta_key = self.edgeIdToKey(EDGE_ID_META_KEY);
        var meta_value: [8]u8 = undefined;
        std.mem.writeInt(u64, &meta_value, next_edge_id, .little);

        self.edge_id_index.put(&meta_key, &meta_value) catch |err| {
            return mapBTreeError(err);
        };
    }

    fn findMatchingEdgeId(
        self: *Self,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
    ) EdgeError!?EdgeId {
        const start_key = EdgeKey{
            .source = source,
            .direction = .outgoing,
            .edge_type = edge_type,
            .target = target,
            .edge_id = 0,
        };
        const start_bytes = start_key.toBytes();

        var iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };
        defer iter.deinit();

        while (iter.next() catch null) |entry| {
            const key = EdgeKey.fromBytes(entry.key);
            if (key.source == source and key.direction == .outgoing and key.edge_type == edge_type and key.target == target) {
                return key.edge_id;
            }
            break;
        }

        return null;
    }

    /// Create a new edge between two nodes and return its id.
    /// Writes both traversal keys (empty values) and the record under the
    /// edge id, which is where the properties live.
    pub fn createAndGetId(
        self: *Self,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
    ) EdgeError!EdgeId {
        const edge_id = self.next_edge_id;
        const next_edge_id = edge_id + 1;

        // Serialize edge record (stored once in edge_id_index tree).
        const serialized = try self.serializeEdgeAlloc(source, target, edge_type, properties);
        defer self.allocator.free(serialized);

        // Create outgoing key (source, outgoing, type, target)
        const outgoing_key = EdgeKey{
            .source = source,
            .direction = .outgoing,
            .edge_type = edge_type,
            .target = target,
            .edge_id = edge_id,
        };
        const outgoing_bytes = outgoing_key.toBytes();

        // Create incoming key (target, incoming, type, source)
        const incoming_key = EdgeKey{
            .source = target,
            .direction = .incoming,
            .edge_type = edge_type,
            .target = source,
            .edge_id = edge_id,
        };
        const incoming_bytes = incoming_key.toBytes();

        const id_key = self.edgeIdToKey(edge_id);
        if (!self.edge_id_index.canFitLeafEntry(&id_key, serialized.len)) {
            return EdgeError.BufferTooSmall;
        }

        // Insert all entries with rollback on failure
        self.tree.insert(&outgoing_bytes, &[_]u8{}) catch |err| {
            return mapBTreeError(err);
        };

        self.tree.insert(&incoming_bytes, &[_]u8{}) catch |err| {
            self.tree.delete(&outgoing_bytes) catch {};
            return mapBTreeError(err);
        };

        self.edge_id_index.insert(&id_key, serialized) catch |err| {
            self.tree.delete(&incoming_bytes) catch {};
            self.tree.delete(&outgoing_bytes) catch {};
            return mapBTreeError(err);
        };

        self.persistNextEdgeId(next_edge_id) catch |err| {
            self.edge_id_index.delete(&id_key) catch {};
            self.tree.delete(&incoming_bytes) catch {};
            self.tree.delete(&outgoing_bytes) catch {};
            return err;
        };

        self.next_edge_id = next_edge_id;
        return edge_id;
    }

    pub fn create(
        self: *Self,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
    ) EdgeError!void {
        _ = try self.createAndGetId(source, target, edge_type, properties);
    }

    /// Reserve the next stable edge id without writing any edge records yet.
    /// Used by transaction overlays that stage edge creation until commit.
    pub fn reserveNextEdgeId(self: *Self) EdgeId {
        const edge_id = self.next_edge_id;
        self.next_edge_id += 1;
        return edge_id;
    }

    /// Persist the current `next_edge_id` reservation metadata.
    pub fn syncNextEdgeId(self: *Self) EdgeError!void {
        try self.persistNextEdgeId(self.next_edge_id);
    }

    /// Create an edge with an explicit edge_id (used by recovery/undo).
    pub fn createWithId(
        self: *Self,
        edge_id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
    ) EdgeError!void {
        if (edge_id == EDGE_ID_META_KEY) return EdgeError.InvalidData;

        // Reject duplicate edge IDs
        const existing = self.getById(edge_id);
        if (existing) |edge| {
            var e = edge;
            e.deinit(self.allocator);
            return EdgeError.AlreadyExists;
        } else |err| switch (err) {
            EdgeError.NotFound => {},
            else => return err,
        }

        const serialized = try self.serializeEdgeAlloc(source, target, edge_type, properties);
        defer self.allocator.free(serialized);

        const outgoing_key = EdgeKey{
            .source = source,
            .direction = .outgoing,
            .edge_type = edge_type,
            .target = target,
            .edge_id = edge_id,
        };
        const outgoing_bytes = outgoing_key.toBytes();

        const incoming_key = EdgeKey{
            .source = target,
            .direction = .incoming,
            .edge_type = edge_type,
            .target = source,
            .edge_id = edge_id,
        };
        const incoming_bytes = incoming_key.toBytes();

        const id_key = self.edgeIdToKey(edge_id);
        if (!self.edge_id_index.canFitLeafEntry(&id_key, serialized.len)) {
            return EdgeError.BufferTooSmall;
        }

        self.tree.insert(&outgoing_bytes, &[_]u8{}) catch |err| {
            return mapBTreeError(err);
        };
        self.tree.insert(&incoming_bytes, &[_]u8{}) catch |err| {
            self.tree.delete(&outgoing_bytes) catch {};
            return mapBTreeError(err);
        };
        self.edge_id_index.insert(&id_key, serialized) catch |err| {
            self.tree.delete(&incoming_bytes) catch {};
            self.tree.delete(&outgoing_bytes) catch {};
            return mapBTreeError(err);
        };

        if (edge_id >= self.next_edge_id) {
            const new_next = edge_id + 1;
            try self.persistNextEdgeId(new_next);
            self.next_edge_id = new_next;
        }
    }

    /// An edge's two traversal keys: the one that leaves its source, then
    /// the one that enters its target.
    pub fn traversalKeys(
        edge_id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
    ) [2][EdgeKey.SIZE]u8 {
        return .{
            (EdgeKey{
                .source = source,
                .direction = .outgoing,
                .edge_type = edge_type,
                .target = target,
                .edge_id = edge_id,
            }).toBytes(),
            (EdgeKey{
                .source = target,
                .direction = .incoming,
                .edge_type = edge_type,
                .target = source,
                .edge_id = edge_id,
            }).toBytes(),
        };
    }

    /// Insert one traversal key of an edge whose record is written later by
    /// `createRecordWithId`.
    ///
    /// A commit that creates many edges inserts all their traversal keys in
    /// key order first, so that every key bound for a page arrives while the
    /// page is in memory, and writes the records afterwards. Between the two
    /// the tree holds keys of edges that have no record yet. Nothing reads
    /// such an edge: readers that began earlier were told it does not exist
    /// before the first key went in, and recovery completes it from the log
    /// (`ensureWithId`).
    pub fn insertTraversalKey(self: *Self, key: *const [EdgeKey.SIZE]u8) EdgeError!void {
        self.tree.insert(key, &[_]u8{}) catch |err| return switch (err) {
            BTreeError.DuplicateKey => EdgeError.AlreadyExists,
            else => mapBTreeError(err),
        };
    }

    pub fn insertTraversalKeyUsingCursor(cursor: *BTree.BatchInsertCursor, key: *const [EdgeKey.SIZE]u8) EdgeError!void {
        cursor.insert(key, &[_]u8{}) catch |err| return switch (err) {
            BTreeError.DuplicateKey => EdgeError.AlreadyExists,
            else => mapBTreeError(err),
        };
    }

    /// Write the record of an edge whose two traversal keys
    /// `insertTraversalKey` has put in the tree: `createWithId` without them.
    pub fn createRecordWithId(
        self: *Self,
        edge_id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
    ) EdgeError!void {
        if (edge_id == EDGE_ID_META_KEY) return EdgeError.InvalidData;

        var stack_buf: [4096]u8 = undefined;
        var heap_buf: ?[]u8 = null;
        defer if (heap_buf) |b| self.allocator.free(b);
        const serialized = try self.serializeEdgeScratch(source, target, edge_type, properties, &stack_buf, &heap_buf);

        const id_key = self.edgeIdToKey(edge_id);
        if (!self.edge_id_index.canFitLeafEntry(&id_key, serialized.len)) {
            return EdgeError.BufferTooSmall;
        }
        self.edge_id_index.insert(&id_key, serialized) catch |err| return switch (err) {
            BTreeError.DuplicateKey => EdgeError.AlreadyExists,
            else => mapBTreeError(err),
        };

        if (edge_id >= self.next_edge_id) {
            const new_next = edge_id + 1;
            try self.persistNextEdgeId(new_next);
            self.next_edge_id = new_next;
        }
    }

    /// Write the record of an edge through a pinned `BatchInsertCursor`, deferring
    /// `syncNextEdgeId()` to the caller at the end of the batch.
    pub fn createRecordWithIdUsingCursor(
        self: *Self,
        cursor: *BTree.BatchInsertCursor,
        edge_id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
    ) EdgeError!void {
        if (edge_id == EDGE_ID_META_KEY) return EdgeError.InvalidData;

        var stack_buf: [4096]u8 = undefined;
        var heap_buf: ?[]u8 = null;
        defer if (heap_buf) |b| self.allocator.free(b);
        const serialized = try self.serializeEdgeScratch(source, target, edge_type, properties, &stack_buf, &heap_buf);

        const id_key = self.edgeIdToKey(edge_id);
        if (!self.edge_id_index.canFitLeafEntry(&id_key, serialized.len)) {
            return EdgeError.BufferTooSmall;
        }
        cursor.insert(&id_key, serialized) catch |err| return switch (err) {
            BTreeError.DuplicateKey => EdgeError.AlreadyExists,
            else => mapBTreeError(err),
        };

        if (edge_id >= self.next_edge_id) {
            self.next_edge_id = edge_id + 1;
        }
    }

    /// Make the edge exist with exactly these endpoints, type and
    /// properties, whatever part of it the trees already hold. For recovery.
    ///
    /// The file a log is replayed onto can hold an edge in part. A commit
    /// that creates many edges inserts their traversal keys first and their
    /// records after, and a flush in between writes that state to the file;
    /// so can a crash while an edge is being created or deleted one entry at
    /// a time. Each entry is put in place if it is missing and left alone if
    /// it is there. A record that names other endpoints or another type has
    /// its own traversal keys taken out first.
    pub fn ensureWithId(
        self: *Self,
        edge_id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
    ) EdgeError!void {
        if (edge_id == EDGE_ID_META_KEY) return EdgeError.InvalidData;

        if (self.getRefById(edge_id)) |old| {
            if (old.source != source or old.target != target or old.edge_type != edge_type) {
                const stale = traversalKeys(edge_id, old.source, old.target, old.edge_type);
                for (&stale) |*key| {
                    self.tree.delete(key) catch |err| switch (err) {
                        BTreeError.KeyNotFound => {},
                        else => return mapBTreeError(err),
                    };
                }
            }
        } else |err| switch (err) {
            EdgeError.NotFound => {},
            else => return err,
        }

        const serialized = try self.serializeEdgeAlloc(source, target, edge_type, properties);
        defer self.allocator.free(serialized);
        const id_key = self.edgeIdToKey(edge_id);
        if (!self.edge_id_index.canFitLeafEntry(&id_key, serialized.len)) {
            return EdgeError.BufferTooSmall;
        }

        const keys = traversalKeys(edge_id, source, target, edge_type);
        for (&keys) |*key| {
            self.tree.insert(key, &[_]u8{}) catch |err| switch (err) {
                BTreeError.DuplicateKey => {},
                else => return mapBTreeError(err),
            };
        }
        self.edge_id_index.put(&id_key, serialized) catch |err| return mapBTreeError(err);

        if (edge_id >= self.next_edge_id) {
            const new_next = edge_id + 1;
            try self.persistNextEdgeId(new_next);
            self.next_edge_id = new_next;
        }
    }

    /// Replace the properties of an existing edge.
    ///
    /// The properties live only in the edge's record in the edge id index;
    /// the two traversal entries are keys with empty values and hold nothing
    /// a property change affects. So this rewrites that one record, in one
    /// descent, and leaves the traversal tree alone. `source`, `target` and
    /// `edge_type` must be the edge's own: they are written into the record
    /// but not checked against it, and changing them here would leave the
    /// traversal keys describing a different edge.
    ///
    /// NotFound when the edge does not exist; BufferTooSmall when the new
    /// record cannot be stored. Either way the old record is left in place.
    pub fn replaceProperties(
        self: *Self,
        edge_id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
    ) EdgeError!void {
        if (edge_id == EDGE_ID_META_KEY) return EdgeError.InvalidData;
        const serialized = try self.serializeEdgeAlloc(source, target, edge_type, properties);
        defer self.allocator.free(serialized);

        const id_key = self.edgeIdToKey(edge_id);
        if (!self.edge_id_index.canFitLeafEntry(&id_key, serialized.len)) {
            return EdgeError.BufferTooSmall;
        }
        self.edge_id_index.replace(&id_key, serialized) catch |err| {
            return mapBTreeError(err);
        };
    }

    /// Get an edge by source, target, and type
    pub fn get(
        self: *Self,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
    ) EdgeError!Edge {
        const edge_id = (try self.findMatchingEdgeId(source, target, edge_type)) orelse {
            return EdgeError.NotFound;
        };
        return self.getById(edge_id);
    }

    /// Get an edge by stable edge_id.
    pub fn getById(self: *Self, edge_id: EdgeId) EdgeError!Edge {
        const id_key = self.edgeIdToKey(edge_id);
        const edge_data = self.edge_id_index.getBorrowed(&id_key) catch |err| {
            return mapBTreeError(err);
        };
        var value = edge_data orelse return EdgeError.NotFound;
        defer value.release();
        if (value.bytes.len == 0) return EdgeError.NotFound;
        return deserializeEdge(self.allocator, edge_id, value.bytes) catch {
            return EdgeError.InvalidData;
        };
    }

    /// An edge's endpoints and type, without decoding its properties.
    pub fn getRefById(self: *Self, edge_id: EdgeId) EdgeError!EdgeRef {
        const id_key = self.edgeIdToKey(edge_id);
        var value = (self.edge_id_index.getBorrowed(&id_key) catch |err| return mapBTreeError(err)) orelse
            return EdgeError.NotFound;
        defer value.release();
        if (value.bytes.len == 0) return EdgeError.NotFound;
        return deserializeEdgeRef(edge_id, value.bytes) catch EdgeError.InvalidData;
    }

    /// One property of an edge, decoded into `allocator`, or null when the
    /// edge has no property `key_id`. `getById` decodes and copies every
    /// property; a query reading `r.weight` needs one.
    ///
    /// `cache`, when given, keeps the record read last, so `r.a, r.b` on one
    /// row finds `r` in the B-tree once. Its buffer comes from `allocator`,
    /// which must outlive it, and it must not be used across a write.
    pub fn getProperty(
        self: *Self,
        edge_id: EdgeId,
        key_id: SymbolId,
        allocator: Allocator,
        cache: ?*node_mod.RecordCache,
    ) EdgeError!?PropertyValue {
        if (cache) |c| {
            if (c.node_id != edge_id) {
                c.node_id = null;
                const id_key = self.edgeIdToKey(edge_id);
                var value = (self.edge_id_index.getBorrowed(&id_key) catch |err| return mapBTreeError(err)) orelse
                    return EdgeError.NotFound;
                defer value.release();
                if (value.bytes.len == 0) return EdgeError.NotFound;
                if (value.bytes.len > c.buffer.len) {
                    const new_len = @max(value.bytes.len, 2 * c.buffer.len, 256);
                    allocator.free(c.buffer);
                    c.buffer = &.{};
                    c.buffer = allocator.alloc(u8, new_len) catch return EdgeError.OutOfMemory;
                }
                @memcpy(c.buffer[0..value.bytes.len], value.bytes);
                c.len = value.bytes.len;
                c.node_id = edge_id;
            }
            return decodeEdgeProperty(allocator, c.buffer[0..c.len], key_id);
        }
        const id_key = self.edgeIdToKey(edge_id);
        var value = (self.edge_id_index.getBorrowed(&id_key) catch |err| return mapBTreeError(err)) orelse
            return EdgeError.NotFound;
        defer value.release();
        if (value.bytes.len == 0) return EdgeError.NotFound;
        return decodeEdgeProperty(allocator, value.bytes, key_id);
    }

    /// Lightweight iterator over every edge identity, each returned once
    /// rather than once per traversal direction. It walks the edge ID index
    /// in key order: ascending ids in a format-5 file, whose keys are
    /// big-endian; in a file created earlier the keys are little-endian, so
    /// the order is stable but not numeric (edge 256 comes before edge 2).
    pub const EdgeIdRefIterator = struct {
        tree_iter: btree.BTree.Iterator,
        id_keys: IdKeyOrder,
        done: bool,

        pub fn next(self: *EdgeIdRefIterator) EdgeError!?EdgeRef {
            if (self.done) return null;

            while (self.tree_iter.next() catch |err| {
                self.done = true;
                return mapBTreeError(err);
            }) |entry| {
                if (entry.key.len != 8) continue;
                const edge_id = self.id_keys.decode(entry.key[0..8]);
                if (edge_id == EDGE_ID_META_KEY) continue;
                return deserializeEdgeRef(edge_id, entry.value) catch return EdgeError.InvalidData;
            }

            self.done = true;
            return null;
        }

        pub fn deinit(self: *EdgeIdRefIterator) void {
            self.tree_iter.deinit();
        }
    };

    /// Where a chunked walk of the edge id index stands: after which key.
    pub const RefCursor = struct {
        after: ?[8]u8 = null,
        done: bool = false,
    };

    /// Read up to `out.len` edges of the edge id index from where `cursor`
    /// stands, in the index's key order (see `EdgeIdRefIterator`), and move
    /// the cursor past them. Holds no page between calls. Returns how many
    /// were read. The cursor holds the raw key, so it works in either order.
    pub fn readRefs(self: *Self, cursor: *RefCursor, out: []EdgeRef) EdgeError!usize {
        if (cursor.done) return 0;
        var start: [8]u8 = undefined;
        const from: ?[]const u8 = if (cursor.after) |after| blk: {
            start = after;
            // The least key above `after`: keys are all eight bytes.
            var i: usize = 8;
            while (i > 0) {
                i -= 1;
                if (start[i] != 0xff) {
                    start[i] += 1;
                    @memset(start[i + 1 ..], 0);
                    break :blk &start;
                }
            }
            cursor.done = true;
            return 0;
        } else null;
        var iter = self.edge_id_index.range(from, null) catch |err| return mapBTreeError(err);
        defer iter.deinit();
        var count: usize = 0;
        while (count < out.len) {
            const entry = (iter.next() catch |err| return mapBTreeError(err)) orelse {
                cursor.done = true;
                break;
            };
            if (entry.key.len != 8) continue;
            cursor.after = entry.key[0..8].*;
            const edge_id = self.id_keys.decode(entry.key[0..8]);
            if (edge_id == EDGE_ID_META_KEY) continue;
            out[count] = deserializeEdgeRef(edge_id, entry.value) catch return EdgeError.InvalidData;
            count += 1;
        }
        return count;
    }

    pub fn scanRefs(self: *Self) EdgeError!EdgeIdRefIterator {
        const iter = self.edge_id_index.range(null, null) catch |err| {
            return mapBTreeError(err);
        };
        return .{
            .tree_iter = iter,
            .id_keys = self.id_keys,
            .done = false,
        };
    }

    /// Delete an edge
    /// Uses double-delete pattern: removes both outgoing and incoming entries
    /// Atomic: if incoming delete fails, outgoing is restored
    pub fn delete(
        self: *Self,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
    ) EdgeError!void {
        const edge_id = (try self.findMatchingEdgeId(source, target, edge_type)) orelse {
            return EdgeError.NotFound;
        };
        return self.deleteById(edge_id);
    }

    /// Delete an edge by stable edge_id.
    pub fn deleteById(self: *Self, edge_id: EdgeId) EdgeError!void {
        const id_key = self.edgeIdToKey(edge_id);
        const edge_data = self.edge_id_index.get(&id_key) catch |err| {
            return mapBTreeError(err);
        };
        if (edge_data == null or edge_data.?.len == 0) {
            return EdgeError.NotFound;
        }
        defer self.edge_id_index.freeValue(edge_data.?);
        var edge = deserializeEdge(self.allocator, edge_id, edge_data.?) catch {
            return EdgeError.InvalidData;
        };
        defer edge.deinit(self.allocator);

        const outgoing_key = EdgeKey{
            .source = edge.source,
            .direction = .outgoing,
            .edge_type = edge.edge_type,
            .target = edge.target,
            .edge_id = edge_id,
        };
        const outgoing_bytes = outgoing_key.toBytes();

        // Delete outgoing entry
        self.tree.delete(&outgoing_bytes) catch |err| {
            return mapBTreeError(err);
        };

        // Build incoming key (target, incoming, type, source, edge_id)
        const incoming_key = EdgeKey{
            .source = edge.target,
            .direction = .incoming,
            .edge_type = edge.edge_type,
            .target = edge.source,
            .edge_id = edge_id,
        };
        const incoming_bytes = incoming_key.toBytes();

        // Delete incoming entry with rollback on failure
        self.tree.delete(&incoming_bytes) catch |err| {
            self.tree.insert(&outgoing_bytes, &[_]u8{}) catch {};
            return mapBTreeError(err);
        };

        // Delete edge data entry with rollback on failure
        self.edge_id_index.delete(&id_key) catch |err| {
            self.tree.insert(&outgoing_bytes, &[_]u8{}) catch {};
            self.tree.insert(&incoming_bytes, &[_]u8{}) catch {};
            self.edge_id_index.insert(&id_key, edge_data.?) catch {};
            return mapBTreeError(err);
        };
    }

    /// Check if an edge exists
    pub fn exists(
        self: *Self,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
    ) bool {
        const edge_id = self.findMatchingEdgeId(source, target, edge_type) catch return false;
        return edge_id != null;
    }

    // ========================================================================
    // Range Queries
    // ========================================================================

    /// Edge iterator for range scans
    pub const EdgeIterator = struct {
        tree_iter: btree.BTree.Iterator,
        allocator: Allocator,
        store: *Self,
        done: bool,
        // Owned copy of end_key for manual checking (null when range extends to end of tree)
        end_key_storage: ?[27]u8,

        /// Get the next edge in the range
        /// Caller owns the returned Edge and must call deinit() on it
        pub fn next(self: *EdgeIterator) EdgeError!?Edge {
            if (self.done) return null;

            const entry = self.tree_iter.next() catch |err| {
                self.done = true;
                return mapBTreeError(err);
            };

            if (entry) |e| {
                // Manual end_key check since we can't use the BTree iterator's end_key
                // (it would be a dangling pointer after the struct is returned)
                if (self.end_key_storage) |*end_key| {
                    if (std.mem.order(u8, e.key, end_key) != .lt) {
                        self.done = true;
                        return null;
                    }
                }

                const key = EdgeKey.fromBytes(e.key);
                const edge = try self.store.getById(key.edge_id);
                return edge;
            } else {
                self.done = true;
                return null;
            }
        }

        /// Clean up iterator resources
        pub fn deinit(self: *EdgeIterator) void {
            self.tree_iter.deinit();
        }
    };

    /// Lightweight iterator that returns EdgeRef without deserializing properties.
    /// Zero allocations per iteration - ideal for graph traversal (BFS/DFS).
    pub const EdgeRefIterator = struct {
        tree_iter: btree.BTree.Iterator,
        done: bool,
        /// Owned copy of end_key for manual checking (null when range extends to end of tree)
        end_key_storage: ?[27]u8,

        /// Get the next edge reference in the range.
        /// Returns EdgeRef with source, target, and edge_type_id.
        /// No allocations - caller does not need to free anything.
        pub fn next(self: *EdgeRefIterator) EdgeError!?EdgeRef {
            if (self.done) return null;

            const entry = self.tree_iter.next() catch |err| {
                self.done = true;
                return mapBTreeError(err);
            };

            if (entry) |e| {
                // Manual end_key check since we can't use the BTree iterator's end_key
                if (self.end_key_storage) |*end_key| {
                    if (std.mem.order(u8, e.key, end_key) != .lt) {
                        self.done = true;
                        return null;
                    }
                }

                const key = EdgeKey.fromBytes(e.key);
                // Reconstruct source/target based on direction
                const source = if (key.direction == .outgoing) key.source else key.target;
                const target = if (key.direction == .outgoing) key.target else key.source;

                return EdgeRef{
                    .id = key.edge_id,
                    .source = source,
                    .target = target,
                    .edge_type = key.edge_type,
                };
            } else {
                self.done = true;
                return null;
            }
        }

        /// Clean up iterator resources
        pub fn deinit(self: *EdgeRefIterator) void {
            self.tree_iter.deinit();
        }
    };

    /// Get all outgoing edges from a node
    pub fn getOutgoing(self: *Self, node_id: NodeId) EdgeError!EdgeIterator {
        // Range: (node_id, OUTGOING, 0, 0) to (node_id, INCOMING, 0, 0)
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .outgoing,
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        };
        const end_key = EdgeKey{
            .source = node_id,
            .direction = .incoming, // Stop before incoming edges
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = end_key.toBytes();

        // Pass null as end_key to BTree - we do the check ourselves in EdgeIterator.next()
        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeIterator{
            .tree_iter = tree_iter,
            .allocator = self.allocator,
            .store = self,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    fn afterNodeEndBytes(node_id: NodeId) ?[27]u8 {
        const next_node = std.math.add(NodeId, node_id, 1) catch return null;
        return (EdgeKey{
            .source = next_node,
            .direction = .outgoing,
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        }).toBytes();
    }

    fn afterNodeDirTypeEndBytes(node_id: NodeId, direction: Direction, edge_type: SymbolId) ?[27]u8 {
        if (std.math.add(SymbolId, edge_type, 1)) |next_type| {
            return (EdgeKey{
                .source = node_id,
                .direction = direction,
                .edge_type = next_type,
                .target = 0,
                .edge_id = 0,
            }).toBytes();
        } else |_| {
            return switch (direction) {
                .outgoing => (EdgeKey{
                    .source = node_id,
                    .direction = .incoming,
                    .edge_type = 0,
                    .target = 0,
                    .edge_id = 0,
                }).toBytes(),
                .incoming => afterNodeEndBytes(node_id),
            };
        }
    }

    /// Get all incoming edges to a node
    pub fn getIncoming(self: *Self, node_id: NodeId) EdgeError!EdgeIterator {
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .incoming,
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = afterNodeEndBytes(node_id);

        // Pass null as end_key to BTree - we do the check ourselves in EdgeIterator.next()
        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeIterator{
            .tree_iter = tree_iter,
            .allocator = self.allocator,
            .store = self,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    /// Get outgoing edges of a specific type
    pub fn getOutgoingByType(self: *Self, node_id: NodeId, edge_type: SymbolId) EdgeError!EdgeIterator {
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .outgoing,
            .edge_type = edge_type,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = afterNodeDirTypeEndBytes(node_id, .outgoing, edge_type);

        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeIterator{
            .tree_iter = tree_iter,
            .allocator = self.allocator,
            .store = self,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    /// Get incoming edges of a specific type
    pub fn getIncomingByType(self: *Self, node_id: NodeId, edge_type: SymbolId) EdgeError!EdgeIterator {
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .incoming,
            .edge_type = edge_type,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = afterNodeDirTypeEndBytes(node_id, .incoming, edge_type);

        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeIterator{
            .tree_iter = tree_iter,
            .allocator = self.allocator,
            .store = self,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    // ========================================================================
    // Lightweight Edge Reference Queries (No Property Deserialization)
    // ========================================================================

    /// Get lightweight iterator for outgoing edges (no property deserialization).
    /// Returns EdgeRef containing only (source, target, edge_type_id).
    /// Ideal for graph traversal (BFS/DFS) where properties are not needed.
    pub fn getOutgoingRefs(self: *Self, node_id: NodeId) EdgeError!EdgeRefIterator {
        // Range: (node_id, OUTGOING, 0, 0) to (node_id, INCOMING, 0, 0)
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .outgoing,
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        };
        const end_key = EdgeKey{
            .source = node_id,
            .direction = .incoming, // Stop before incoming edges
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = end_key.toBytes();

        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeRefIterator{
            .tree_iter = tree_iter,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    /// Lightweight iterator over every edge of a node, outgoing then incoming.
    /// Each edge is filed under both of its endpoints, so one range under the
    /// node's key prefix covers both directions; a self-loop appears twice.
    pub fn getAllRefs(self: *Self, node_id: NodeId) EdgeError!EdgeRefIterator {
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .outgoing,
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = afterNodeEndBytes(node_id);

        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeRefIterator{
            .tree_iter = tree_iter,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    /// Get lightweight iterator for incoming edges (no property deserialization).
    /// Returns EdgeRef containing only (source, target, edge_type_id).
    pub fn getIncomingRefs(self: *Self, node_id: NodeId) EdgeError!EdgeRefIterator {
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .incoming,
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = afterNodeEndBytes(node_id);

        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeRefIterator{
            .tree_iter = tree_iter,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    /// Get lightweight iterator for outgoing edges of a specific type.
    pub fn getOutgoingRefsByType(self: *Self, node_id: NodeId, edge_type: SymbolId) EdgeError!EdgeRefIterator {
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .outgoing,
            .edge_type = edge_type,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = afterNodeDirTypeEndBytes(node_id, .outgoing, edge_type);

        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeRefIterator{
            .tree_iter = tree_iter,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    /// Get lightweight iterator for incoming edges of a specific type.
    pub fn getIncomingRefsByType(self: *Self, node_id: NodeId, edge_type: SymbolId) EdgeError!EdgeRefIterator {
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .incoming,
            .edge_type = edge_type,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = afterNodeDirTypeEndBytes(node_id, .incoming, edge_type);

        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeRefIterator{
            .tree_iter = tree_iter,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    // ========================================================================
    // Batch Edge Queries (Optimized for BFS)
    // ========================================================================

    /// Get outgoing edge refs for multiple nodes in a single B+Tree scan.
    /// Exploits B+Tree key ordering: sorted node IDs produce sorted key ranges.
    /// Significantly faster than individual getOutgoingRefs calls for BFS.
    ///
    /// Returns BatchEdgeResults with edges for all input nodes. The results
    /// are ordered by sorted node_id, not the original input order.
    pub fn getOutgoingRefsBatch(
        self: *Self,
        node_ids: []const NodeId,
        alloc: Allocator,
    ) EdgeError!BatchEdgeResults {
        if (node_ids.len == 0) {
            return BatchEdgeResults{
                .results = &.{},
                .edges = &.{},
                .allocator = alloc,
            };
        }

        // 1. Sort node IDs (copy to avoid mutating input)
        const sorted_ids = alloc.dupe(NodeId, node_ids) catch {
            return EdgeError.OutOfMemory;
        };
        defer alloc.free(sorted_ids);
        std.mem.sort(NodeId, sorted_ids, {}, std.sort.asc(NodeId));

        // 2. Allocate results array (one per input node)
        var results = alloc.alloc(BatchEdgeResult, sorted_ids.len) catch {
            return EdgeError.OutOfMemory;
        };
        errdefer alloc.free(results);

        // 3. Collect edges via single scan using unmanaged list
        var edges = std.ArrayListUnmanaged(EdgeRef).empty;
        errdefer edges.deinit(alloc);

        // 4. Start scan from first node's key
        const start_edge_key = EdgeKey{
            .source = sorted_ids[0],
            .direction = .outgoing,
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        };
        const start_key = start_edge_key.toBytes();

        var tree_iter = self.tree.range(&start_key, null) catch |err| {
            return mapBTreeError(err);
        };
        defer tree_iter.deinit();

        // 5. Scan through B+Tree collecting edges for each node.
        // Use a pending_key buffer to avoid losing entries consumed from the iterator.
        var node_idx: usize = 0;
        var edges_start: usize = 0;
        var pending_key: ?[27]u8 = null; // Buffered key from lookahead
        var iter_exhausted = false;

        while (node_idx < sorted_ids.len) {
            const current_node = sorted_ids[node_idx];

            // End boundary: first incoming edge for this node
            const end_edge_key = EdgeKey{
                .source = current_node,
                .direction = .incoming,
                .edge_type = 0,
                .target = 0,
                .edge_id = 0,
            };
            const end_key = end_edge_key.toBytes();

            // Collect outgoing edges for current_node
            while (true) {
                // Get next key: from pending buffer or from iterator
                var key_bytes: [27]u8 = undefined;

                if (pending_key) |pk| {
                    key_bytes = pk;
                    pending_key = null;
                } else if (iter_exhausted) {
                    break;
                } else {
                    const entry = tree_iter.next() catch |err| {
                        return mapBTreeError(err);
                    };
                    if (entry) |e| {
                        @memcpy(&key_bytes, e.key[0..27]);
                    } else {
                        iter_exhausted = true;
                        break;
                    }
                }

                // Check if past current node's outgoing range
                if (std.mem.order(u8, &key_bytes, &end_key) != .lt) {
                    // Save for next node and stop collecting
                    pending_key = key_bytes;
                    break;
                }

                // Only collect outgoing edges from current_node
                const key = EdgeKey.fromBytes(&key_bytes);
                if (key.source == current_node and key.direction == .outgoing) {
                    edges.append(alloc, EdgeRef{
                        .id = key.edge_id,
                        .source = key.source,
                        .target = key.target,
                        .edge_type = key.edge_type,
                    }) catch {
                        return EdgeError.OutOfMemory;
                    };
                }
            }

            // Record result for this node
            results[node_idx] = .{
                .node_id = current_node,
                .edges_start = edges_start,
                .edges_len = edges.items.len - edges_start,
            };
            edges_start = edges.items.len;
            node_idx += 1;

            // Skip nodes that are before the pending key's source
            if (pending_key) |pk| {
                const pk_source = std.mem.readInt(u64, pk[0..8], .big);
                while (node_idx < sorted_ids.len and sorted_ids[node_idx] < pk_source) {
                    results[node_idx] = .{
                        .node_id = sorted_ids[node_idx],
                        .edges_start = edges_start,
                        .edges_len = 0,
                    };
                    node_idx += 1;
                }
            } else if (iter_exhausted) {
                // Fill remaining nodes with empty results
                while (node_idx < sorted_ids.len) {
                    results[node_idx] = .{
                        .node_id = sorted_ids[node_idx],
                        .edges_start = edges_start,
                        .edges_len = 0,
                    };
                    node_idx += 1;
                }
            }
        }

        return BatchEdgeResults{
            .results = results,
            .edges = edges.toOwnedSlice(alloc) catch {
                return EdgeError.OutOfMemory;
            },
            .allocator = alloc,
        };
    }

    /// Get all edges (both directions) for a node
    pub fn getAllEdges(self: *Self, node_id: NodeId) EdgeError!EdgeIterator {
        const start_key = EdgeKey{
            .source = node_id,
            .direction = .outgoing,
            .edge_type = 0,
            .target = 0,
            .edge_id = 0,
        };

        const start_bytes = start_key.toBytes();
        const end_bytes = afterNodeEndBytes(node_id);

        const tree_iter = self.tree.range(&start_bytes, null) catch |err| {
            return mapBTreeError(err);
        };

        return EdgeIterator{
            .tree_iter = tree_iter,
            .allocator = self.allocator,
            .store = self,
            .done = false,
            .end_key_storage = end_bytes,
        };
    }

    /// Count outgoing edges from a node
    pub fn countOutgoing(self: *Self, node_id: NodeId) EdgeError!u64 {
        var iter = try self.getOutgoingRefs(node_id);
        defer iter.deinit();

        var count: u64 = 0;
        while (try iter.next()) |_| {
            count += 1;
        }
        return count;
    }

    /// Count incoming edges to a node
    pub fn countIncoming(self: *Self, node_id: NodeId) EdgeError!u64 {
        var iter = try self.getIncomingRefs(node_id);
        defer iter.deinit();

        var count: u64 = 0;
        while (try iter.next()) |_| {
            count += 1;
        }
        return count;
    }

    /// Check whether a fully serialized edge record is representable in this
    /// store's backing B+Tree.
    pub fn canFitEdge(
        self: *const Self,
        edge_id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
    ) bool {
        if (edge_id == EDGE_ID_META_KEY) return false;
        if (properties.len > std.math.maxInt(u16)) return false;

        const id_key = self.edgeIdToKey(edge_id);
        return self.edge_id_index.canFitLeafEntry(
            &id_key,
            serializedEdgeSize(source, target, edge_type, properties),
        );
    }

    /// Heap-allocate and serialize an edge's identity + properties.
    fn serializeEdgeScratch(
        self: *Self,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
        stack_buf: []u8,
        heap_out: *?[]u8,
    ) EdgeError![]const u8 {
        if (properties.len > std.math.maxInt(u16)) return EdgeError.BufferTooSmall;
        const size = serializedEdgeSize(source, target, edge_type, properties);
        const target_buf = if (size <= stack_buf.len)
            stack_buf[0..size]
        else blk: {
            const buf = self.allocator.alloc(u8, size) catch return EdgeError.OutOfMemory;
            heap_out.* = buf;
            break :blk buf;
        };
        const written = serializeEdge(source, target, edge_type, properties, target_buf) catch {
            return EdgeError.BufferTooSmall;
        };
        if (written.len != size) return EdgeError.InvalidData;
        return written;
    }

    fn serializeEdgeAlloc(
        self: *Self,
        source: NodeId,
        target: NodeId,
        edge_type: SymbolId,
        properties: []const Property,
    ) EdgeError![]u8 {
        if (properties.len > std.math.maxInt(u16)) return EdgeError.BufferTooSmall;

        const size = serializedEdgeSize(source, target, edge_type, properties);
        const buf = self.allocator.alloc(u8, size) catch return EdgeError.OutOfMemory;
        errdefer self.allocator.free(buf);
        const written = serializeEdge(source, target, edge_type, properties, buf) catch {
            return EdgeError.BufferTooSmall;
        };
        if (written.len != size) return EdgeError.InvalidData;
        return buf;
    }
};

// ============================================================================
// Serialization
// ============================================================================

/// Exact byte count that `serializeEdge` will emit for the given inputs.
fn serializedEdgeSize(
    source: NodeId,
    target: NodeId,
    edge_type: SymbolId,
    properties: []const Property,
) usize {
    _ = source;
    _ = target;
    _ = edge_type;

    // source u64 + target u64 + edge_type u16 + properties.len u16.
    var size: usize = 8 + 8 + 2 + 2;
    for (properties) |prop| {
        size += 2; // key_id u16
        size += serializedValueSize(prop.value);
    }
    return size;
}

/// Exact byte count that `serializeValue` will emit for a PropertyValue.
fn serializedValueSize(value: PropertyValue) usize {
    return switch (value) {
        .null_val => 1,
        .bool_val => 2,
        .int_val => 9,
        .float_val => 9,
        .string_val => |s| 5 + s.len,
        .bytes_val => |b| 5 + b.len,
        .vector_val => |v| 5 + v.len * 4,
        .list_val => |list| blk: {
            var s: usize = 5;
            for (list) |item| s += serializedValueSize(item);
            break :blk s;
        },
        .map_val => |map| blk: {
            var s: usize = 5;
            for (map) |entry| s += 4 + entry.key.len + serializedValueSize(entry.value);
            break :blk s;
        },
        .span_val => 1 + 16,
    };
}

/// Serialize full edge data for edge_id lookup tree.
fn serializeEdge(
    source: NodeId,
    target: NodeId,
    edge_type: SymbolId,
    properties: []const Property,
    buf: []u8,
) ![]u8 {
    var stream = @import("compat").fixedBufferStream(buf);
    const writer = stream.writer();

    try writer.writeInt(u64, source, .little);
    try writer.writeInt(u64, target, .little);
    try writer.writeInt(u16, edge_type, .little);

    // Write properties
    try writer.writeInt(u16, @intCast(properties.len), .little);
    for (properties) |prop| {
        try writer.writeInt(u16, prop.key_id, .little);
        try serializeValue(writer, prop.value);
    }

    return buf[0..stream.pos];
}

/// Serialize a property value (same as node.zig)
fn serializeValue(writer: anytype, value: PropertyValue) !void {
    switch (value) {
        .null_val => try writer.writeByte(0),
        .bool_val => |b| {
            try writer.writeByte(1);
            try writer.writeByte(if (b) 1 else 0);
        },
        .int_val => |i| {
            try writer.writeByte(2);
            try writer.writeInt(i64, i, .little);
        },
        .float_val => |f| {
            try writer.writeByte(3);
            try writer.writeInt(u64, @bitCast(f), .little);
        },
        .string_val => |s| {
            try writer.writeByte(4);
            try writer.writeInt(u32, @intCast(s.len), .little);
            try writer.writeAll(s);
        },
        .bytes_val => |b| {
            try writer.writeByte(5);
            try writer.writeInt(u32, @intCast(b.len), .little);
            try writer.writeAll(b);
        },
        .vector_val => |v| {
            try writer.writeByte(6);
            try writer.writeInt(u32, @intCast(v.len), .little);
            for (v) |f| {
                try writer.writeInt(u32, @bitCast(f), .little);
            }
        },
        .list_val => |list| {
            try writer.writeByte(7);
            try writer.writeInt(u32, @intCast(list.len), .little);
            for (list) |item| {
                try serializeValue(writer, item);
            }
        },
        .map_val => |map| {
            try writer.writeByte(8);
            try writer.writeInt(u32, @intCast(map.len), .little);
            for (map) |entry| {
                try writer.writeInt(u32, @intCast(entry.key.len), .little);
                try writer.writeAll(entry.key);
                try serializeValue(writer, entry.value);
            }
        },
        .span_val => |sp| {
            try writer.writeByte(9);
            try writer.writeInt(u64, sp.blob_id, .little);
            try writer.writeInt(u32, sp.offset, .little);
            try writer.writeInt(u32, sp.length, .little);
        },
    }
}

/// Deserialize edge data
fn deserializeEdge(
    allocator: Allocator,
    edge_id: EdgeId,
    data: []const u8,
) !Edge {
    var stream = @import("compat").fixedBufferStream(data);
    const reader = stream.reader();

    const source = try reader.readInt(u64, .little);
    const target = try reader.readInt(u64, .little);
    const edge_type = try reader.readInt(u16, .little);

    // Read properties
    const num_props = try reader.readInt(u16, .little);
    if (@as(usize, num_props) * 3 > data.len - stream.pos) return error.EndOfStream;
    const properties = try allocator.alloc(Property, num_props);
    // Only the properties decoded so far hold anything to free.
    var decoded: usize = 0;
    errdefer {
        for (properties[0..decoded]) |*prop| {
            var val = prop.value;
            val.deinit(allocator);
        }
        allocator.free(properties);
    }

    for (properties) |*prop| {
        prop.key_id = try reader.readInt(u16, .little);
        prop.value = try deserializeValue(allocator, reader);
        decoded += 1;
    }

    return Edge{
        .id = edge_id,
        .source = source,
        .target = target,
        .edge_type = edge_type,
        .properties = properties,
    };
}

/// Bytes before an edge record's property list: source, target and type.
const EDGE_REF_LEN = 18;

fn decodeEdgeProperty(allocator: Allocator, data: []const u8, key_id: SymbolId) EdgeError!?PropertyValue {
    if (data.len < EDGE_REF_LEN) return EdgeError.InvalidData;
    return node_mod.findStoredProperty(allocator, data[EDGE_REF_LEN..], key_id) catch |err| switch (err) {
        error.OutOfMemory => EdgeError.OutOfMemory,
        else => EdgeError.InvalidData,
    };
}

fn deserializeEdgeRef(edge_id: EdgeId, data: []const u8) !EdgeRef {
    if (data.len < 18) return EdgeError.InvalidData;
    return .{
        .id = edge_id,
        .source = std.mem.readInt(u64, data[0..8], .little),
        .target = std.mem.readInt(u64, data[8..16], .little),
        .edge_type = std.mem.readInt(u16, data[16..18], .little),
    };
}

const MAX_VALUE_NESTING: usize = 64;

fn readLength(reader: anytype, min_item_size: usize) error{EndOfStream}!u32 {
    const len = try reader.readInt(u32, .little);
    const remaining = reader.stream.buffer.len - reader.stream.pos;
    if (@as(usize, len) * min_item_size > remaining) return error.EndOfStream;
    return len;
}

/// Deserialize a property value
fn deserializeValue(allocator: Allocator, reader: anytype) !PropertyValue {
    return deserializeValueDepth(allocator, reader, 0);
}

fn deserializeValueDepth(allocator: Allocator, reader: anytype, depth: usize) !PropertyValue {
    if (depth > MAX_VALUE_NESTING) return error.InvalidData;
    const type_tag = try reader.readByte();

    return switch (type_tag) {
        0 => PropertyValue{ .null_val = {} },
        1 => PropertyValue{ .bool_val = (try reader.readByte()) != 0 },
        2 => PropertyValue{ .int_val = try reader.readInt(i64, .little) },
        3 => PropertyValue{ .float_val = @bitCast(try reader.readInt(u64, .little)) },
        4 => blk: {
            const len = try readLength(reader, 1);
            const str = try allocator.alloc(u8, len);
            errdefer allocator.free(str);
            const bytes_read = try reader.readAll(str);
            if (bytes_read != len) return error.EndOfStream;
            break :blk PropertyValue{ .string_val = str };
        },
        5 => blk: {
            const len = try readLength(reader, 1);
            const bytes = try allocator.alloc(u8, len);
            errdefer allocator.free(bytes);
            const bytes_read = try reader.readAll(bytes);
            if (bytes_read != len) return error.EndOfStream;
            break :blk PropertyValue{ .bytes_val = bytes };
        },
        6 => blk: {
            // Vector
            const len = try readLength(reader, 4);
            const vec = try allocator.alloc(f32, len);
            errdefer allocator.free(vec);
            for (0..len) |i| {
                vec[i] = @bitCast(try reader.readInt(u32, .little));
            }
            break :blk PropertyValue{ .vector_val = vec };
        },
        7 => blk: {
            // List
            const count = try readLength(reader, 1);
            if (count == 0) {
                break :blk PropertyValue{ .list_val = &[_]PropertyValue{} };
            }
            const list = try allocator.alloc(PropertyValue, count);
            var decoded: usize = 0;
            errdefer {
                for (list[0..decoded]) |*item| {
                    var mutable = item.*;
                    mutable.deinit(allocator);
                }
                allocator.free(list);
            }
            for (list) |*item| {
                item.* = try deserializeValueDepth(allocator, reader, depth + 1);
                decoded += 1;
            }
            break :blk PropertyValue{ .list_val = list };
        },
        8 => blk: {
            // Map
            const count = try readLength(reader, 5);
            if (count == 0) {
                break :blk PropertyValue{ .map_val = &[_]PropertyValue.MapEntry{} };
            }
            const map = try allocator.alloc(PropertyValue.MapEntry, count);
            var decoded: usize = 0;
            errdefer {
                for (map[0..decoded]) |*entry| {
                    allocator.free(entry.key);
                    var mutable = entry.value;
                    mutable.deinit(allocator);
                }
                allocator.free(map);
            }
            for (0..count) |i| {
                const key_len = try readLength(reader, 1);
                const key = try allocator.alloc(u8, key_len);
                errdefer allocator.free(key);
                const key_bytes_read = try reader.readAll(key);
                if (key_bytes_read != key_len) return error.EndOfStream;
                const value = try deserializeValueDepth(allocator, reader, depth + 1);
                map[i] = .{ .key = key, .value = value };
                decoded += 1;
            }
            break :blk PropertyValue{ .map_val = map };
        },
        9 => blk: {
            const blob_id = try reader.readInt(u64, .little);
            const offset = try reader.readInt(u32, .little);
            const length = try reader.readInt(u32, .little);
            break :blk PropertyValue{ .span_val = .{
                .blob_id = blob_id,
                .offset = offset,
                .length = length,
            } };
        },
        // A tag no writer produces means the record is damaged; reading it
        // as null would hand back a property that was never stored.
        else => error.InvalidData,
    };
}

/// Map B+Tree errors to Edge errors
fn mapBTreeError(err: BTreeError) EdgeError {
    return switch (err) {
        BTreeError.KeyNotFound => EdgeError.NotFound,
        BTreeError.OutOfMemory => EdgeError.OutOfMemory,
        BTreeError.PageFull, BTreeError.ValueTooLarge => EdgeError.BufferTooSmall,
        else => EdgeError.BTreeError,
    };
}

// ============================================================================
// Tests
// ============================================================================

test "edge store create and get" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);

    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    // Create an edge: (1)-[:KNOWS {since: 2020}]->(2)
    const edge_type: SymbolId = 1000; // KNOWS
    const properties = [_]Property{
        .{ .key_id = 2000, .value = .{ .int_val = 2020 } }, // since: 2020
    };

    try store.create(1, 2, edge_type, &properties);

    // Get the edge back
    var edge = try store.get(1, 2, edge_type);
    defer edge.deinit(allocator);

    try std.testing.expectEqual(@as(NodeId, 1), edge.source);
    try std.testing.expectEqual(@as(NodeId, 2), edge.target);
    try std.testing.expectEqual(edge_type, edge.edge_type);
    try std.testing.expectEqual(@as(usize, 1), edge.properties.len);
    try std.testing.expectEqual(@as(i64, 2020), edge.properties[0].value.int_val);
}

test "edge store double-write" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_doublewrite_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);

    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    // Create an edge
    const edge_type: SymbolId = 1000;
    try store.create(1, 2, edge_type, &[_]Property{});

    // Verify outgoing key exists
    const outgoing_key = EdgeKey{
        .source = 1,
        .direction = .outgoing,
        .edge_type = edge_type,
        .target = 2,
        .edge_id = 1,
    };
    const outgoing_bytes = outgoing_key.toBytes();
    const outgoing_result = tree.get(&outgoing_bytes) catch null;
    try std.testing.expect(outgoing_result != null);
    defer if (outgoing_result) |owned| tree.freeValue(owned);
    try std.testing.expectEqual(@as(usize, 0), outgoing_result.?.len);

    // Verify incoming key exists
    const incoming_key = EdgeKey{
        .source = 2,
        .direction = .incoming,
        .edge_type = edge_type,
        .target = 1,
        .edge_id = 1,
    };
    const incoming_bytes = incoming_key.toBytes();
    const incoming_result = tree.get(&incoming_bytes) catch null;
    try std.testing.expect(incoming_result != null);
    defer if (incoming_result) |owned| tree.freeValue(owned);
    try std.testing.expectEqual(@as(usize, 0), incoming_result.?.len);

    // Payload is stored once in edge_id index (space optimization).
    const id_key = store.id_keys.encode(1);
    const id_result = edge_id_tree.get(&id_key) catch null;
    try std.testing.expect(id_result != null);
    defer if (id_result) |owned| edge_id_tree.freeValue(owned);
    try std.testing.expect(id_result.?.len > 0);
}

test "edge store getOutgoing iteration" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_getoutgoing_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);

    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    // Create edges: 1 -> 2 (KNOWS), 1 -> 3 (LIKES)
    const knows_type: SymbolId = 1000;
    const likes_type: SymbolId = 1001;
    try store.create(1, 2, knows_type, &[_]Property{});
    try store.create(1, 3, likes_type, &[_]Property{});

    // Verify edges exist
    try std.testing.expect(store.exists(1, 2, knows_type));
    try std.testing.expect(store.exists(1, 3, likes_type));

    // Iterate outgoing edges from node 1
    var iter = try store.getOutgoing(1);
    defer iter.deinit();

    var count: usize = 0;
    while (try iter.next()) |edge| {
        var e = edge;
        e.deinit(allocator);
        count += 1;
    }

    try std.testing.expectEqual(@as(usize, 2), count);
}

test "edge store exists" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_exists_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);

    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    const edge_type: SymbolId = 1000;

    try std.testing.expect(!store.exists(1, 2, edge_type));

    try store.create(1, 2, edge_type, &[_]Property{});

    try std.testing.expect(store.exists(1, 2, edge_type));
}

test "edge key serialization" {
    const key = EdgeKey{
        .source = 123,
        .direction = .outgoing,
        .edge_type = 456,
        .target = 789,
        .edge_id = 42,
    };

    const bytes = key.toBytes();
    const parsed = EdgeKey.fromBytes(&bytes);

    try std.testing.expectEqual(key.source, parsed.source);
    try std.testing.expectEqual(key.direction, parsed.direction);
    try std.testing.expectEqual(key.edge_type, parsed.edge_type);
    try std.testing.expectEqual(key.target, parsed.target);
    try std.testing.expectEqual(key.edge_id, parsed.edge_id);
}

test "edge store delete" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_delete_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);

    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    const edge_type: SymbolId = 1000;

    // Create an edge
    try store.create(1, 2, edge_type, &[_]Property{});
    try std.testing.expect(store.exists(1, 2, edge_type));

    // Verify both outgoing and incoming keys exist
    const outgoing_key = EdgeKey{ .source = 1, .direction = .outgoing, .edge_type = edge_type, .target = 2, .edge_id = 1 };
    const incoming_key = EdgeKey{ .source = 2, .direction = .incoming, .edge_type = edge_type, .target = 1, .edge_id = 1 };
    try std.testing.expect(try tree.contains(&outgoing_key.toBytes()));
    try std.testing.expect(try tree.contains(&incoming_key.toBytes()));

    // Delete the edge
    try store.delete(1, 2, edge_type);
    try std.testing.expect(!store.exists(1, 2, edge_type));

    // Verify both keys are removed (double-delete)
    try std.testing.expect(!(try tree.contains(&outgoing_key.toBytes())));
    try std.testing.expect(!(try tree.contains(&incoming_key.toBytes())));

    // Deleting again should fail with NotFound
    try std.testing.expectError(EdgeError.NotFound, store.delete(1, 2, edge_type));
}

test "batch edge fetch matches individual fetches" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_batch_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);

    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    // Create a graph with gaps in node IDs to test sparse batching:
    // Node 1 -> 10, 20
    // Node 5 -> 30
    // Node 10 -> 1, 5
    // Node 50 -> 1
    // Node 100 (no outgoing edges)
    const type_a: SymbolId = 100;
    const type_b: SymbolId = 200;

    try store.create(1, 10, type_a, &[_]Property{});
    try store.create(1, 20, type_b, &[_]Property{});
    try store.create(5, 30, type_a, &[_]Property{});
    try store.create(10, 1, type_a, &[_]Property{});
    try store.create(10, 5, type_b, &[_]Property{});
    try store.create(50, 1, type_a, &[_]Property{});

    // Test batch fetch for nodes [1, 5, 10, 50, 100] (includes gaps and a node with no edges)
    const batch_nodes = [_]NodeId{ 100, 5, 1, 50, 10 }; // Unsorted to test sorting
    var batch_result = try store.getOutgoingRefsBatch(&batch_nodes, allocator);
    defer batch_result.deinit();

    // Verify we got 5 results (one per node)
    try std.testing.expectEqual(@as(usize, 5), batch_result.results.len);

    // Results should be sorted by node_id
    try std.testing.expectEqual(@as(NodeId, 1), batch_result.results[0].node_id);
    try std.testing.expectEqual(@as(NodeId, 5), batch_result.results[1].node_id);
    try std.testing.expectEqual(@as(NodeId, 10), batch_result.results[2].node_id);
    try std.testing.expectEqual(@as(NodeId, 50), batch_result.results[3].node_id);
    try std.testing.expectEqual(@as(NodeId, 100), batch_result.results[4].node_id);

    // Verify edge counts match individual fetches
    // Node 1: 2 outgoing edges
    try std.testing.expectEqual(@as(usize, 2), batch_result.getEdges(0).len);
    // Node 5: 1 outgoing edge
    try std.testing.expectEqual(@as(usize, 1), batch_result.getEdges(1).len);
    // Node 10: 2 outgoing edges
    try std.testing.expectEqual(@as(usize, 2), batch_result.getEdges(2).len);
    // Node 50: 1 outgoing edge
    try std.testing.expectEqual(@as(usize, 1), batch_result.getEdges(3).len);
    // Node 100: 0 outgoing edges
    try std.testing.expectEqual(@as(usize, 0), batch_result.getEdges(4).len);

    // Verify actual edge data matches individual iterator results
    // Node 1's edges
    const node1_edges = batch_result.getEdges(0);
    try std.testing.expectEqual(@as(NodeId, 1), node1_edges[0].source);
    try std.testing.expectEqual(@as(NodeId, 10), node1_edges[0].target);
    try std.testing.expectEqual(type_a, node1_edges[0].edge_type);
    try std.testing.expectEqual(@as(NodeId, 1), node1_edges[1].source);
    try std.testing.expectEqual(@as(NodeId, 20), node1_edges[1].target);
    try std.testing.expectEqual(type_b, node1_edges[1].edge_type);

    // Node 5's edges
    const node5_edges = batch_result.getEdges(1);
    try std.testing.expectEqual(@as(NodeId, 5), node5_edges[0].source);
    try std.testing.expectEqual(@as(NodeId, 30), node5_edges[0].target);

    // Node 10's edges
    const node10_edges = batch_result.getEdges(2);
    try std.testing.expectEqual(@as(NodeId, 10), node10_edges[0].source);
    try std.testing.expectEqual(@as(NodeId, 1), node10_edges[0].target);
    try std.testing.expectEqual(@as(NodeId, 10), node10_edges[1].source);
    try std.testing.expectEqual(@as(NodeId, 5), node10_edges[1].target);

    // Cross-check against individual getOutgoingRefs
    for (batch_result.results, 0..) |result, i| {
        var iter = try store.getOutgoingRefs(result.node_id);
        defer iter.deinit();

        const batch_edges = batch_result.getEdges(i);
        var individual_count: usize = 0;
        while (try iter.next()) |ref| {
            try std.testing.expect(individual_count < batch_edges.len);
            try std.testing.expectEqual(ref.source, batch_edges[individual_count].source);
            try std.testing.expectEqual(ref.target, batch_edges[individual_count].target);
            try std.testing.expectEqual(ref.edge_type, batch_edges[individual_count].edge_type);
            individual_count += 1;
        }
        try std.testing.expectEqual(batch_edges.len, individual_count);
    }
}

test "batch edge fetch empty input" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_batch_empty_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);

    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    // Empty batch
    const empty: []const NodeId = &.{};
    var result = try store.getOutgoingRefsBatch(empty, allocator);
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 0), result.results.len);
    try std.testing.expectEqual(@as(usize, 0), result.edges.len);
}

test "batch edge fetch nodes with no edges" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_batch_noedges_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);

    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    // Query nodes that don't exist in the tree
    const nodes = [_]NodeId{ 999, 1000, 1001 };
    var result = try store.getOutgoingRefsBatch(&nodes, allocator);
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 3), result.results.len);
    for (0..3) |i| {
        try std.testing.expectEqual(@as(usize, 0), result.getEdges(i).len);
    }
}

test "edge store supports parallel edges and deleteById" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_parallel_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);
    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    const edge_type: SymbolId = 1000;
    const props_a = [_]Property{.{ .key_id = 2000, .value = .{ .int_val = 1 } }};
    const props_b = [_]Property{.{ .key_id = 2000, .value = .{ .int_val = 2 } }};

    try store.create(1, 2, edge_type, &props_a);
    try store.create(1, 2, edge_type, &props_b);

    var refs_iter = try store.getOutgoingRefs(1);

    const ref1 = (try refs_iter.next()).?;
    const ref2 = (try refs_iter.next()).?;
    refs_iter.deinit();
    try std.testing.expect(ref1.id != ref2.id);

    var edge1 = try store.getById(ref1.id);
    defer edge1.deinit(allocator);
    var edge2 = try store.getById(ref2.id);
    defer edge2.deinit(allocator);

    try std.testing.expectEqual(@as(i64, 1), edge1.properties[0].value.int_val);
    try std.testing.expectEqual(@as(i64, 2), edge2.properties[0].value.int_val);

    try store.deleteById(ref1.id);
    try std.testing.expectEqual(@as(u64, 1), try store.countOutgoing(1));
    try std.testing.expect(store.exists(1, 2, edge_type));

    try store.delete(1, 2, edge_type);
    try std.testing.expectEqual(@as(u64, 0), try store.countOutgoing(1));
    try std.testing.expect(!store.exists(1, 2, edge_type));
}

test "edge id allocator persists across reopen" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_id_persist_test.db";
    vfs_impl.delete(db_path) catch {};

    var root_edge: types.PageId = types.NULL_PAGE;
    var root_edge_ids: types.PageId = types.NULL_PAGE;

    {
        var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
        defer pm.deinit();

        var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
        defer bp.deinit();

        var tree = try BTree.init(allocator, &bp);
        var edge_id_tree = try BTree.init(allocator, &bp);
        var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

        try store.create(1, 2, 1000, &[_]Property{});
        try store.create(1, 3, 1000, &[_]Property{});

        root_edge = tree.getRootPage();
        root_edge_ids = edge_id_tree.getRootPage();
    }

    {
        var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{});
        defer {
            pm.deinit();
            vfs_impl.delete(db_path) catch {};
        }

        var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
        defer bp.deinit();

        var tree = BTree.open(allocator, &bp, root_edge);
        var edge_id_tree = BTree.open(allocator, &bp, root_edge_ids);
        var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

        try store.create(1, 4, 1000, &[_]Property{});

        var refs_iter = try store.getOutgoingRefs(1);
        defer refs_iter.deinit();

        var max_id: EdgeId = 0;
        while (try refs_iter.next()) |ref| {
            max_id = @max(max_id, ref.id);
        }
        try std.testing.expectEqual(@as(EdgeId, 3), max_id);
    }
}

test "edge id allocator falls back to max id when metadata key is missing" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_id_fallback_meta_missing_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);
    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    try store.createWithId(10, 1, 2, 1000, &[_]Property{});
    try store.createWithId(25, 1, 3, 1000, &[_]Property{});

    // Simulate metadata loss: remove the allocator metadata key.
    const meta_key = store.edgeIdToKey(EdgeStore.EDGE_ID_META_KEY);
    try edge_id_tree.delete(&meta_key);

    // Reinitialize store against same trees; allocator should scan max edge_id.
    var reloaded = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);
    const next = try reloaded.createAndGetId(1, 4, 1000, &[_]Property{});
    try std.testing.expectEqual(@as(EdgeId, 26), next);
}

test "createWithId rejects duplicate edge_id" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_duplicate_id_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);
    var store = EdgeStore.init(allocator, &tree, &edge_id_tree, .big);

    try store.createWithId(7, 1, 2, 1000, &[_]Property{});
    try std.testing.expectError(
        EdgeError.AlreadyExists,
        store.createWithId(7, 1, 3, 1000, &[_]Property{}),
    );
}

test "deserializeEdge frees exactly what it decoded when it fails part way" {
    var list_items = [_]PropertyValue{ .{ .string_val = "first" }, .{ .bytes_val = "second" } };
    var map_entries = [_]PropertyValue.MapEntry{
        .{ .key = "inner", .value = .{ .list_val = &list_items } },
        .{ .key = "text", .value = .{ .string_val = "value" } },
    };
    const properties = [_]Property{
        .{ .key_id = 1, .value = .{ .string_val = "a string" } },
        .{ .key_id = 2, .value = .{ .list_val = &list_items } },
        .{ .key_id = 3, .value = .{ .map_val = &map_entries } },
        .{ .key_id = 4, .value = .{ .string_val = "last" } },
    };
    var buf: [512]u8 = undefined;
    const data = try serializeEdge(1, 2, 3, &properties, &buf);

    // Truncated anywhere: an error, and nothing leaked or freed twice.
    for (0..data.len) |len| {
        if (deserializeEdge(std.testing.allocator, 1, data[0..len])) |edge| {
            var e = edge;
            e.deinit(std.testing.allocator);
            return error.TestExpectedError;
        } else |_| {}
    }

    // Out of memory at every allocation in turn: the same.
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
        var edge = deserializeEdge(failing.allocator(), 1, data) catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            continue;
        };
        edge.deinit(failing.allocator());
        break;
    }
}

test "ensureWithId completes an edge from whichever of its entries are there" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_edge_ensure_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    for ([_]IdKeyOrder{ .little, .big }) |order| {
        // A pair of trees for each order: an edge id index is in one order
        // or the other, never both.
        var tree = try BTree.init(allocator, &bp);
        var edge_id_tree = try BTree.init(allocator, &bp);
        var store = EdgeStore.init(allocator, &tree, &edge_id_tree, order);
        const edge_type: SymbolId = 1000;
        const weight = [_]Property{.{ .key_id = 2000, .value = .{ .int_val = 7 } }};

        const Check = struct {
            fn whole(s: *EdgeStore, id: EdgeId, source: NodeId, target: NodeId, kind: SymbolId, properties: usize) !void {
                var edge = try s.getById(id);
                defer edge.deinit(std.testing.allocator);
                try std.testing.expectEqual(source, edge.source);
                try std.testing.expectEqual(target, edge.target);
                try std.testing.expectEqual(kind, edge.edge_type);
                try std.testing.expectEqual(properties, edge.properties.len);
                const keys = EdgeStore.traversalKeys(id, source, target, kind);
                try std.testing.expect(try s.tree.contains(&keys[0]));
                try std.testing.expect(try s.tree.contains(&keys[1]));
            }
        };

        // Nothing there: the edge is created.
        const base: EdgeId = 300;
        try store.ensureWithId(base + 1, 1, 2, edge_type, &weight);
        try Check.whole(&store, base + 1, 1, 2, edge_type, 1);
        try std.testing.expect(store.next_edge_id > base + 1);

        // All there: nothing is duplicated, and the record is replaced.
        try store.ensureWithId(base + 1, 1, 2, edge_type, &.{});
        try Check.whole(&store, base + 1, 1, 2, edge_type, 0);

        // Only the traversal keys, as a large commit leaves them before it
        // writes the records.
        const ahead = EdgeStore.traversalKeys(base + 2, 3, 4, edge_type);
        try store.insertTraversalKey(&ahead[0]);
        try store.insertTraversalKey(&ahead[1]);
        try std.testing.expectError(EdgeError.NotFound, store.getById(base + 2));
        try store.ensureWithId(base + 2, 3, 4, edge_type, &weight);
        try Check.whole(&store, base + 2, 3, 4, edge_type, 1);

        // One traversal key of the two.
        const half = EdgeStore.traversalKeys(base + 3, 5, 6, edge_type);
        try store.insertTraversalKey(&half[1]);
        try store.ensureWithId(base + 3, 5, 6, edge_type, &.{});
        try Check.whole(&store, base + 3, 5, 6, edge_type, 0);

        // Only the record.
        try store.createRecordWithId(base + 4, 7, 8, edge_type, &.{});
        try store.ensureWithId(base + 4, 7, 8, edge_type, &.{});
        try Check.whole(&store, base + 4, 7, 8, edge_type, 0);

        // A record that names other endpoints: its keys go, the new ones
        // come.
        try store.ensureWithId(base + 4, 9, 8, edge_type + 1, &.{});
        try Check.whole(&store, base + 4, 9, 8, edge_type + 1, 0);
        const stale = EdgeStore.traversalKeys(base + 4, 7, 8, edge_type);
        try std.testing.expect(!try store.tree.contains(&stale[0]));
        try std.testing.expect(!try store.tree.contains(&stale[1]));

        // Each edge is found once from each end. The iterator holds a page
        // of the tree, so it is closed before anything is inserted again.
        {
            var out = try store.getOutgoing(3);
            defer out.deinit();
            var count: usize = 0;
            while (try out.next()) |edge| {
                var e = edge;
                e.deinit(allocator);
                count += 1;
            }
            try std.testing.expectEqual(@as(usize, 1), count);
        }

        // A key that is already there is a duplicate to a commit, which
        // creates edges it knows are new.
        try std.testing.expectError(EdgeError.AlreadyExists, store.insertTraversalKey(&ahead[0]));
        try std.testing.expectError(EdgeError.AlreadyExists, store.createRecordWithId(base + 2, 3, 4, edge_type, &.{}));
    }
}

test "edge store range iterators work at maxInt(SymbolId) and maxInt(NodeId)" {
    const allocator = std.testing.allocator;
    var mem_vfs = lattice.storage.memory_vfs.MemoryVfs.init(allocator);
    defer mem_vfs.deinit();
    var pm = try lattice.storage.page_manager.PageManager.init(allocator, mem_vfs.vfs(), "max_edge.db", .{ .create = true });
    defer pm.deinit();
    var bp = try lattice.storage.buffer_pool.BufferPool.init(allocator, &pm, 32 * 4096);
    defer bp.deinit();
    var edges_tree = try BTree.init(allocator, &bp);
    var edge_id_tree = try BTree.init(allocator, &bp);
    var store = EdgeStore.init(allocator, &edges_tree, &edge_id_tree, .big);

    const max_node: NodeId = std.math.maxInt(NodeId);
    const max_type: SymbolId = std.math.maxInt(SymbolId);
    _ = try store.createAndGetId(1, max_node, max_type, &.{});
    _ = try store.createAndGetId(max_node, 1, max_type, &.{});

    {
        var out = try store.getOutgoingRefsByType(1, max_type);
        defer out.deinit();
        const ref = (try out.next()).?;
        try std.testing.expectEqual(max_node, ref.target);
        try std.testing.expect((try out.next()) == null);
    }
    {
        var inc = try store.getIncomingRefsByType(max_node, max_type);
        defer inc.deinit();
        const ref = (try inc.next()).?;
        try std.testing.expectEqual(@as(NodeId, 1), ref.source);
        try std.testing.expect((try inc.next()) == null);
    }
    try std.testing.expectEqual(@as(u64, 1), try store.countIncoming(max_node));
    try std.testing.expectEqual(@as(u64, 1), try store.countOutgoing(max_node));
}
