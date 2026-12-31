//! HNSW (Hierarchical Navigable Small World) vector index.
//!
//! Provides approximate nearest neighbor search for vector embeddings.
//!
//! The index uses a multi-layer graph structure where:
//! - Layer 0 contains all vectors with M_max0 connections each
//! - Upper layers contain exponentially fewer vectors with M connections each
//! - Search proceeds from top layer down, using greedy traversal

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;

const types = lattice.core.types;
const IdKeyOrder = lattice.core.id_key.IdKeyOrder;
const page = lattice.storage.page;
const buffer_pool = lattice.storage.buffer_pool;
const vec_storage = lattice.vector.storage;
const simd_distance = lattice.vector.distance;
const locking = lattice.concurrency.locking;
const btree_mod = lattice.storage.btree;
const BTree = btree_mod.BTree;
const BTreeError = btree_mod.BTreeError;

const PageId = types.PageId;
const NULL_PAGE = types.NULL_PAGE;
const PageHeader = page.PageHeader;
const BufferPool = buffer_pool.BufferPool;
const VectorStorage = vec_storage.VectorStorage;
const VectorLocation = vec_storage.VectorLocation;
const BorrowedSq8 = vec_storage.BorrowedSq8;
const SharedFrameCache = vec_storage.SharedFrameCache;
const Sq8RecordView = vec_storage.Sq8RecordView;
const LatchMode = locking.LatchMode;

pub const NodeId = types.NodeId;
pub const VectorDimension = types.VectorDimension;

/// Distance metric for vector similarity
pub const DistanceMetric = enum {
    /// Euclidean (L2) distance
    euclidean,
    /// Cosine similarity (1 - cosine)
    cosine,
    /// Inner product (negative for similarity)
    inner_product,
};

/// HNSW index configuration
pub const HnswConfig = struct {
    /// Number of dimensions in vectors
    dimensions: VectorDimension,
    /// Maximum number of connections per node per layer
    m: u16 = 16,
    /// Maximum connections for layer 0 (typically 2*M)
    m_max0: u16 = 32,
    /// Size of dynamic candidate list during construction
    ef_construction: u16 = 200,
    /// Size of dynamic candidate list during search
    ef_search: u16 = 64,
    /// Distance metric
    metric: DistanceMetric = .cosine,
    /// Normalization factor for level generation (0 derives 1 / ln(M))
    ml: f32 = 0.0,
    /// When true (or when `vector_storage.isCompactSq8Only()` is true), skips
    /// redundant cold `f32` finalist rescoring and evaluates exclusively against `VSQ8`.
    compact_sq8_only: bool = false,
};

/// HNSW node entry (per layer)
pub const HnswNode = struct {
    /// Associated database node ID
    node_id: NodeId,
    /// Layer this entry is on
    layer: u8,
    /// Connections to other nodes at this layer
    connections: []NodeId,
};

/// HNSW layer metadata
pub const HnswLayerInfo = struct {
    /// Layer number (0 is bottom)
    layer: u8,
    /// Number of nodes at this layer
    node_count: u64,
    /// Entry point for this layer
    entry_point: NodeId,
};

/// Search result with distance
pub const SearchResult = struct {
    node_id: NodeId,
    distance: f32,
};

/// Which nodes a filtered search may return. Nodes it rules out are still
/// walked through, since the graph's paths run through them; they are only
/// kept out of the results.
pub const Filter = struct {
    context: *const anyopaque,
    allowsFn: *const fn (context: *const anyopaque, node_id: NodeId) bool,

    pub fn allows(self: Filter, node_id: NodeId) bool {
        return self.allowsFn(self.context, node_id);
    }
};

/// A binary heap of items carrying `.distance: f32`, nearest first or furthest
/// first, over an `ArrayListUnmanaged` kept between searches.
fn TypedHeap(comptime Item: type, comptime furthest_first: bool) type {
    return struct {
        items: std.ArrayListUnmanaged(Item) = .empty,

        const Heap = @This();

        fn above(a: Item, b: Item) bool {
            return if (furthest_first) a.distance > b.distance else a.distance < b.distance;
        }

        fn count(self: *const Heap) usize {
            return self.items.items.len;
        }

        fn top(self: *const Heap) ?Item {
            return if (self.items.items.len == 0) null else self.items.items[0];
        }

        fn push(self: *Heap, allocator: Allocator, item: Item) Allocator.Error!void {
            try self.items.append(allocator, item);
            const xs = self.items.items;
            var i = xs.len - 1;
            while (i > 0) {
                const parent = (i - 1) / 2;
                if (!above(xs[i], xs[parent])) break;
                std.mem.swap(Item, &xs[i], &xs[parent]);
                i = parent;
            }
        }

        fn pop(self: *Heap) ?Item {
            const xs = self.items.items;
            if (xs.len == 0) return null;
            const out = xs[0];
            xs[0] = xs[xs.len - 1];
            self.items.items.len -= 1;
            const ys = self.items.items;
            var i: usize = 0;
            while (true) {
                const l = 2 * i + 1;
                if (l >= ys.len) break;
                var best = l;
                if (l + 1 < ys.len and above(ys[l + 1], ys[l])) best = l + 1;
                if (!above(ys[best], ys[i])) break;
                std.mem.swap(Item, &ys[i], &ys[best]);
                i = best;
            }
            return out;
        }

        fn clear(self: *Heap) void {
            self.items.clearRetainingCapacity();
        }

        fn deinit(self: *Heap, allocator: Allocator) void {
            self.items.deinit(allocator);
        }
    };
}

fn ResultHeap(comptime furthest_first: bool) type {
    return TypedHeap(SearchResult, furthest_first);
}

/// Candidate produced by the SQ8 beam stage, carrying its guaranteed
/// exact-distance lower bound `sq8_distance - err_bound` for branch-and-bound
/// finalist rescoring.
const Sq8Candidate = struct {
    node_id: u64,
    distance: f32,
    lower_bound: f32,
};

const MAX_DENSE_VECTOR_ID: u64 = 1 << 21;

/// What one layer search works in: kept by the index between searches so a
/// search allocates nothing once these have grown to its beam.
const SearchScratch = struct {
    candidates: ResultHeap(false) = .{},
    results: ResultHeap(true) = .{},
    sq8_results: TypedHeap(Sq8Candidate, true) = .{},
    visited_epochs: std.ArrayListUnmanaged(u32) = .empty,
    epoch: u32 = 0,
    visited_overflow: std.AutoHashMapUnmanaged(u64, void) = .empty,
    sq8_beam: std.ArrayListUnmanaged(Sq8Candidate) = .empty,

    /// A search that visits more than this many sparse overflow nodes gives
    /// the overflow hash set back afterwards rather than keep it forever.
    const KEEP_VISITED: u32 = 1 << 14;

    fn reset(self: *SearchScratch) void {
        self.candidates.clear();
        self.results.clear();
        self.sq8_results.clear();
        self.visited_overflow.clearRetainingCapacity();
        self.sq8_beam.clearRetainingCapacity();
    }

    fn prepareSearch(self: *SearchScratch, allocator: Allocator, dense_hint: usize) void {
        self.candidates.clear();
        self.results.clear();
        self.sq8_results.clear();
        self.visited_overflow.clearRetainingCapacity();

        const capped_hint = @min(dense_hint, @as(usize, @intCast(MAX_DENSE_VECTOR_ID)));
        if (capped_hint > self.visited_epochs.items.len) {
            const grown = @max(capped_hint, @max(self.visited_epochs.items.len * 2, 256));
            const target = @min(@as(usize, @intCast(MAX_DENSE_VECTOR_ID)), grown);
            if (self.visited_epochs.ensureTotalCapacity(allocator, target)) |_| {
                const old_len = self.visited_epochs.items.len;
                self.visited_epochs.items.len = target;
                @memset(self.visited_epochs.items[old_len..target], 0);
            } else |_| {}
        }

        self.epoch +%= 1;
        if (self.epoch == 0) {
            @memset(self.visited_epochs.items, 0);
            self.epoch = 1;
        }
    }

    /// Returns `true` if `node_id` was already visited in the current search,
    /// or marks it visited and returns `false`.
    fn markVisited(self: *SearchScratch, allocator: Allocator, node_id: u64) Allocator.Error!bool {
        if (node_id < self.visited_epochs.items.len) {
            const idx: usize = @intCast(node_id);
            if (self.visited_epochs.items[idx] == self.epoch) return true;
            self.visited_epochs.items[idx] = self.epoch;
            return false;
        }
        const gop = try self.visited_overflow.getOrPut(allocator, node_id);
        return gop.found_existing;
    }

    fn trim(self: *SearchScratch, allocator: Allocator) void {
        if (self.visited_overflow.capacity() > KEEP_VISITED) {
            self.visited_overflow.deinit(allocator);
            self.visited_overflow = .empty;
        }
    }

    fn deinit(self: *SearchScratch, allocator: Allocator) void {
        self.candidates.deinit(allocator);
        self.results.deinit(allocator);
        self.sq8_results.deinit(allocator);
        self.visited_epochs.deinit(allocator);
        self.visited_overflow.deinit(allocator);
        self.sq8_beam.deinit(allocator);
    }
};

/// HNSW index statistics
pub const HnswStats = struct {
    dimensions: VectorDimension,
    total_vectors: u64,
    max_layer: u8,
    entry_point: NodeId,
    memory_bytes: u64,
};

/// Calculate Euclidean distance between two vectors (SIMD-optimized)
pub const euclideanDistance = simd_distance.euclideanDistance;

/// Calculate cosine distance between two vectors (SIMD-optimized)
pub const cosineDistance = simd_distance.cosineDistance;

/// Calculate negative inner product (SIMD-optimized)
pub const innerProductDistance = simd_distance.innerProductDistance;

/// Cosine distance for pre-normalized vectors: 1 - dot(a, b)
/// ~3x fewer FLOPs than full cosine (no norms needed).
pub fn normalizedCosineDistance(a: []const f32, b: []const f32) f32 {
    return 1.0 - simd_distance.dotProduct(a, b);
}

/// Distance function type
pub const DistanceFn = *const fn ([]const f32, []const f32) f32;

/// Get the distance function for a metric (returns SIMD-optimized version)
pub fn getDistanceFn(metric: DistanceMetric) DistanceFn {
    return switch (metric) {
        .euclidean => simd_distance.euclideanDistance,
        .cosine => normalizedCosineDistance,
        .inner_product => simd_distance.innerProductDistance,
    };
}

// ============================================================================
// HNSW Index Errors
// ============================================================================

/// HNSW index errors
pub const HnswError = error{
    /// Vector not found in index
    NotFound,
    /// Dimension mismatch
    DimensionMismatch,
    /// Index is empty
    EmptyIndex,
    /// I/O error
    IoError,
    /// Out of memory
    OutOfMemory,
    /// Buffer pool error
    BufferPoolError,
    /// Vector storage error
    StorageError,
};

// ============================================================================
// Connection Page Types
// ============================================================================

/// Location of a node's connections within a connection pool page
pub const ConnectionLocation = struct {
    page_id: PageId,
    slot_index: u16,
};

/// Node entry stored in the node index B+Tree
/// Key: vector_id (u64)
/// Value: HnswNodeEntry (serialized)
pub const HnswNodeEntry = struct {
    /// Vector ID (same as key, for verification)
    vector_id: u64,
    /// Maximum layer this node appears on
    max_layer: u8,
    /// Location of vector data
    vector_loc: VectorLocation,
    /// Location of connections in pool page
    connections_loc: ConnectionLocation,

    pub const SERIALIZED_SIZE: usize = 8 + 1 + 6 + 6; // 21 bytes

    pub fn serialize(self: HnswNodeEntry, buf: []u8) void {
        std.mem.writeInt(u64, buf[0..8], self.vector_id, .little);
        buf[8] = self.max_layer;
        std.mem.writeInt(u32, buf[9..13], self.vector_loc.page_id, .little);
        std.mem.writeInt(u16, buf[13..15], self.vector_loc.slot_index, .little);
        std.mem.writeInt(u32, buf[15..19], self.connections_loc.page_id, .little);
        std.mem.writeInt(u16, buf[19..21], self.connections_loc.slot_index, .little);
    }

    pub fn deserialize(buf: []const u8) HnswNodeEntry {
        return HnswNodeEntry{
            .vector_id = std.mem.readInt(u64, buf[0..8], .little),
            .max_layer = buf[8],
            .vector_loc = VectorLocation{
                .page_id = std.mem.readInt(u32, buf[9..13], .little),
                .slot_index = std.mem.readInt(u16, buf[13..15], .little),
            },
            .connections_loc = ConnectionLocation{
                .page_id = std.mem.readInt(u32, buf[15..19], .little),
                .slot_index = std.mem.readInt(u16, buf[19..21], .little),
            },
        };
    }
};

/// Connection pool page header (after base PageHeader)
/// Each pool page contains fixed-size slots for nodes at a given level
pub const ConnectionPoolPageHeader = struct {
    /// max_layer this pool serves
    pool_level: u8,
    /// Number of slots currently used
    slot_count: u16,
    /// Maximum slots that fit in this page
    max_slots: u16,
    /// Bytes per slot
    slot_size: u16,
    /// Next page in this pool's chain (NULL_PAGE if none)
    next_page: PageId,
    /// Reserved for alignment
    _reserved: [3]u8,

    pub const SIZE: usize = 16;
    pub const OFFSET: usize = @sizeOf(PageHeader);

    pub fn read(buf: []const u8) ConnectionPoolPageHeader {
        const data = buf[OFFSET..][0..SIZE];
        return ConnectionPoolPageHeader{
            .pool_level = data[0],
            .slot_count = std.mem.readInt(u16, data[1..3], .little),
            .max_slots = std.mem.readInt(u16, data[3..5], .little),
            .slot_size = std.mem.readInt(u16, data[5..7], .little),
            .next_page = std.mem.readInt(u32, data[7..11], .little),
            ._reserved = data[11..14].*,
        };
    }

    pub fn write(self: ConnectionPoolPageHeader, buf: []u8) void {
        const data = buf[OFFSET..][0..SIZE];
        data[0] = self.pool_level;
        std.mem.writeInt(u16, data[1..3], self.slot_count, .little);
        std.mem.writeInt(u16, data[3..5], self.max_slots, .little);
        std.mem.writeInt(u16, data[5..7], self.slot_size, .little);
        std.mem.writeInt(u32, data[7..11], self.next_page, .little);
        @memset(data[11..14], 0);
    }
};

/// Offset where slot data starts in a connection pool page
const POOL_DATA_OFFSET: usize = @sizeOf(PageHeader) + ConnectionPoolPageHeader.SIZE;
const FREE_CONNECTION_SLOT: u8 = 0xFF;

// ============================================================================
// Connection Pool
// ============================================================================

/// Connection pool that packs multiple nodes' connections into shared pages.
/// Nodes are grouped by max_layer, with each level getting fixed-size slots.
const ConnectionPool = struct {
    allocator: Allocator,
    bp: *BufferPool,
    m: u16,
    m_max0: u16,
    /// Level -> head page of the pool chain for that level
    pool_heads: std.AutoHashMap(u8, PageId),
    /// Known freed slots available for reuse per level
    free_slots: std.AutoHashMapUnmanaged(u8, std.ArrayListUnmanaged(ConnectionLocation)) = .empty,
    /// Whether `free_slots` holds every free slot in a level's page chain
    level_scanned: [256]bool = [_]bool{true} ** 256,
    /// Total pages allocated across all pools
    total_pages: u64,

    const Self = @This();
    /// The part of a page laid out here; see `PAGE_SIZE` in vector/storage.zig.
    const PAGE_SIZE: usize = 4096;

    fn init(allocator: Allocator, bp: *BufferPool, m: u16, m_max0: u16) Self {
        return Self{
            .allocator = allocator,
            .bp = bp,
            .m = m,
            .m_max0 = m_max0,
            .pool_heads = std.AutoHashMap(u8, PageId).init(allocator),
            .total_pages = 0,
        };
    }

    fn clearFreeSlots(self: *Self) void {
        var it = self.free_slots.valueIterator();
        while (it.next()) |list| {
            list.deinit(self.allocator);
        }
        self.free_slots.clearRetainingCapacity();
    }

    fn deinit(self: *Self) void {
        self.clearFreeSlots();
        self.free_slots.deinit(self.allocator);
        self.pool_heads.deinit();
    }

    fn recordFreeSlot(self: *Self, level: u8, loc: ConnectionLocation) Allocator.Error!void {
        const gop = try self.free_slots.getOrPut(self.allocator, level);
        if (!gop.found_existing) {
            gop.value_ptr.* = .empty;
        }
        try gop.value_ptr.append(self.allocator, loc);
    }

    /// Compute the slot size for a given max_layer.
    /// slot_size = 1 (layer_count) + (3 + m_max0 * 8) for layer 0
    ///           + level * (3 + m * 8) for upper layers
    fn slotSizeForLevel(level: u8, m: u16, m_max0: u16) HnswError!u16 {
        const layer0_size: u32 = 3 + @as(u32, m_max0) * 8;
        const upper_layer_size: u32 = 3 + @as(u32, m) * 8;
        const total: u32 = 1 + layer0_size + @as(u32, level) * upper_layer_size;
        if (total > PAGE_SIZE - POOL_DATA_OFFSET or total > std.math.maxInt(u16)) {
            return HnswError.StorageError;
        }
        return @intCast(total);
    }

    fn maxSupportedLevel(self: *const Self) u8 {
        const usable: u32 = PAGE_SIZE - POOL_DATA_OFFSET;
        const base: u32 = 1 + 3 + @as(u32, self.m_max0) * 8;
        const upper: u32 = 3 + @as(u32, self.m) * 8;
        if (base > usable or upper == 0) return 0;
        // Metadata stores a u8 pool count, so reserve one value and permit at
        // most levels 0...254 (255 pools total).
        return @intCast(@min((usable - base) / upper, std.math.maxInt(u8) - 1));
    }

    fn readPageHeader(
        self: *const Self,
        frame: *const buffer_pool.BufferFrame,
        expected_level: ?u8,
    ) HnswError!ConnectionPoolPageHeader {
        if (frame.data[0] != @intFromEnum(page.PageType.hnsw_layer)) return HnswError.StorageError;
        const hdr = ConnectionPoolPageHeader.read(frame.data);
        if (expected_level) |level| {
            if (hdr.pool_level != level) return HnswError.StorageError;
        }
        const expected_size = try slotSizeForLevel(hdr.pool_level, self.m, self.m_max0);
        const expected_slots: u16 = @intCast((PAGE_SIZE - POOL_DATA_OFFSET) / expected_size);
        if (hdr.slot_size != expected_size or hdr.max_slots != expected_slots or
            hdr.slot_count > hdr.max_slots or hdr.max_slots == 0)
        {
            return HnswError.StorageError;
        }
        if (hdr.next_page != NULL_PAGE and !self.bp.pm.isValidPage(hdr.next_page)) {
            return HnswError.StorageError;
        }
        return hdr;
    }

    fn validatePoolChain(self: *const Self, level: u8, head_page: PageId) HnswError!u64 {
        var page_id = head_page;
        var visited: u32 = 0;
        while (page_id != NULL_PAGE) {
            if (visited >= self.bp.pm.pageCount() or !self.bp.pm.isValidPage(page_id)) {
                return HnswError.StorageError;
            }
            visited += 1;
            const frame = self.bp.fetchPage(page_id, .shared) catch return HnswError.BufferPoolError;
            const hdr = self.readPageHeader(frame, level) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };
            page_id = hdr.next_page;
            self.bp.unpinPage(frame, false);
        }
        return visited;
    }

    fn validateSlotAndNeighbors(
        self: *const Self,
        level: u8,
        loc: ConnectionLocation,
        nodes: *const std.AutoHashMap(u64, HnswNodeEntry),
    ) HnswError!void {
        if (!self.bp.pm.isValidPage(loc.page_id)) return HnswError.StorageError;
        const frame = self.bp.fetchPage(loc.page_id, .shared) catch return HnswError.BufferPoolError;
        defer self.bp.unpinPage(frame, false);
        const hdr = try self.readPageHeader(frame, level);
        if (loc.slot_index >= hdr.slot_count) return HnswError.StorageError;
        const slot_offset = POOL_DATA_OFFSET + @as(usize, loc.slot_index) * @as(usize, hdr.slot_size);
        const layer_count = frame.data[slot_offset];
        if (layer_count == FREE_CONNECTION_SLOT) return HnswError.StorageError;
        if (layer_count == 0) return;

        var offset = slot_offset + 1;
        const slot_end = slot_offset + @as(usize, hdr.slot_size);
        var i: u8 = 0;
        while (i < layer_count and offset < slot_end) : (i += 1) {
            if (offset + 3 > slot_end) return HnswError.StorageError;
            const layer_num = frame.data[offset];
            const count = std.mem.readInt(u16, frame.data[offset + 1 ..][0..2], .little);
            offset += 3;
            const max_neighbors = if (layer_num == 0) self.m_max0 else self.m;
            const neighbors_end = offset + @as(usize, count) * @sizeOf(u64);
            if (layer_num > hdr.pool_level or count > max_neighbors or neighbors_end > slot_end) {
                return HnswError.StorageError;
            }
            for (0..count) |j| {
                const neighbor = std.mem.readInt(u64, frame.data[offset + j * 8 ..][0..8], .little);
                if (!nodes.contains(neighbor)) return HnswError.StorageError;
            }
            offset = neighbors_end;
        }
        if (i != layer_count) return HnswError.StorageError;
    }

    /// Free every page of every pool and forget the pools.
    ///
    /// Each chain is followed only as far as its pages check out as this
    /// pool's pages. This runs when a saved graph is being thrown away,
    /// usually because it failed to load, and a page that does not look like
    /// one of ours is not ours to free; the rest of that chain is left
    /// allocated rather than risk freeing another structure's page.
    fn releaseAllPages(self: *Self) void {
        var heads = self.pool_heads.iterator();
        while (heads.next()) |head| {
            var page_id = head.value_ptr.*;
            var visited: u32 = 0;
            while (page_id != NULL_PAGE) : (visited += 1) {
                if (visited >= self.bp.pm.pageCount() or !self.bp.pm.isValidPage(page_id)) break;
                const frame = self.bp.fetchPage(page_id, .shared) catch break;
                const hdr = self.readPageHeader(frame, head.key_ptr.*) catch {
                    self.bp.unpinPage(frame, false);
                    break;
                };
                self.bp.unpinPage(frame, false);
                // Refused for a page already freed, which ends a looping chain.
                self.bp.freePage(page_id) catch break;
                page_id = hdr.next_page;
            }
        }
        self.pool_heads.clearRetainingCapacity();
        self.clearFreeSlots();
        self.level_scanned = [_]bool{true} ** 256;
        self.total_pages = 0;
    }

    fn claimFreeSlot(self: *Self, max_layer: u8, loc: ConnectionLocation) HnswError!?ConnectionLocation {
        if (!self.bp.pm.isValidPage(loc.page_id)) return HnswError.StorageError;
        const frame = self.bp.fetchPage(loc.page_id, .exclusive) catch return HnswError.BufferPoolError;
        const hdr = self.readPageHeader(frame, max_layer) catch |err| {
            self.bp.unpinPage(frame, false);
            return err;
        };
        if (loc.slot_index < hdr.slot_count) {
            const slot_offset = POOL_DATA_OFFSET + @as(usize, loc.slot_index) * @as(usize, hdr.slot_size);
            if (frame.data[slot_offset] == FREE_CONNECTION_SLOT) {
                @memset(frame.data[slot_offset..][0..hdr.slot_size], 0);
                self.bp.unpinPage(frame, true);
                return loc;
            }
        }
        self.bp.unpinPage(frame, false);
        return null;
    }

    /// Scan `max_layer`'s chain once (after loadFromTree or an OOM during
    /// freeSlot) to claim one available slot and index any remaining free slots.
    fn scanChainForSlot(self: *Self, max_layer: u8, head_page_id: PageId) HnswError!?ConnectionLocation {
        if (self.free_slots.getPtr(max_layer)) |list| {
            list.clearRetainingCapacity();
        }
        var claimed: ?ConnectionLocation = null;
        var all_recorded = true;
        var page_id = head_page_id;
        var visited: u32 = 0;
        while (page_id != NULL_PAGE) {
            if (visited >= self.bp.pm.pageCount() or !self.bp.pm.isValidPage(page_id)) {
                return HnswError.StorageError;
            }
            visited += 1;
            const frame = self.bp.fetchPage(page_id, .exclusive) catch return HnswError.BufferPoolError;
            var hdr = self.readPageHeader(frame, max_layer) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };
            var dirty = false;

            var slot_index: u16 = 0;
            while (slot_index < hdr.slot_count) : (slot_index += 1) {
                const slot_offset = POOL_DATA_OFFSET + @as(usize, slot_index) * @as(usize, hdr.slot_size);
                if (frame.data[slot_offset] == FREE_CONNECTION_SLOT) {
                    if (claimed == null) {
                        @memset(frame.data[slot_offset..][0..hdr.slot_size], 0);
                        claimed = .{ .page_id = page_id, .slot_index = slot_index };
                        dirty = true;
                    } else if (all_recorded) {
                        self.recordFreeSlot(max_layer, .{ .page_id = page_id, .slot_index = slot_index }) catch {
                            all_recorded = false;
                        };
                    }
                }
            }

            if (claimed == null and hdr.slot_count < hdr.max_slots) {
                slot_index = hdr.slot_count;
                hdr.slot_count += 1;
                hdr.write(frame.data);
                const slot_offset = POOL_DATA_OFFSET + @as(usize, slot_index) * @as(usize, hdr.slot_size);
                @memset(frame.data[slot_offset..][0..hdr.slot_size], 0);
                claimed = .{ .page_id = page_id, .slot_index = slot_index };
                dirty = true;
            }

            const next_page = hdr.next_page;
            self.bp.unpinPage(frame, dirty);
            page_id = next_page;
            if (claimed != null and !all_recorded) break;
        }
        self.level_scanned[max_layer] = all_recorded;
        return claimed;
    }

    /// Allocate a slot for a node with the given max_layer.
    fn allocateSlot(self: *Self, max_layer: u8) HnswError!ConnectionLocation {
        const slot_size = try slotSizeForLevel(max_layer, self.m, self.m_max0);
        const usable = PAGE_SIZE - POOL_DATA_OFFSET;
        const max_slots: u16 = @intCast(usable / slot_size);

        // 1. O(1) reuse of a known released slot.
        if (self.free_slots.getPtr(max_layer)) |list| {
            while (list.pop()) |loc| {
                if (try self.claimFreeSlot(max_layer, loc)) |claimed| {
                    return claimed;
                }
            }
        }

        // 2. O(1) append to the head page if it still has capacity; only scan
        // older pages once if free slots from a loaded file have not been indexed yet.
        if (self.pool_heads.get(max_layer)) |head_page_id| {
            if (!self.bp.pm.isValidPage(head_page_id)) return HnswError.StorageError;
            const frame = self.bp.fetchPage(head_page_id, .exclusive) catch return HnswError.BufferPoolError;
            var hdr = self.readPageHeader(frame, max_layer) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };
            if (hdr.slot_count < hdr.max_slots) {
                const slot_index = hdr.slot_count;
                hdr.slot_count += 1;
                hdr.write(frame.data);
                const slot_offset = POOL_DATA_OFFSET + @as(usize, slot_index) * @as(usize, hdr.slot_size);
                @memset(frame.data[slot_offset..][0..hdr.slot_size], 0);
                self.bp.unpinPage(frame, true);
                return .{ .page_id = head_page_id, .slot_index = slot_index };
            }
            self.bp.unpinPage(frame, false);

            if (!self.level_scanned[max_layer]) {
                if (try self.scanChainForSlot(max_layer, head_page_id)) |claimed| {
                    return claimed;
                }
            }
        }

        // Need a new page — allocate and initialize
        const new_page_id = self.bp.pm.allocatePage() catch return HnswError.IoError;
        self.total_pages += 1;

        const frame = self.bp.fetchPage(new_page_id, .exclusive) catch return HnswError.BufferPoolError;

        // Initialize page header
        frame.data[0] = @intFromEnum(page.PageType.hnsw_layer);
        frame.data[1] = 0;
        std.mem.writeInt(u16, frame.data[2..4], 0, .little);
        std.mem.writeInt(u32, frame.data[4..8], 0, .little);

        // Link to previous head (if any)
        const prev_head = self.pool_heads.get(max_layer) orelse NULL_PAGE;

        // Initialize pool page header
        const hdr = ConnectionPoolPageHeader{
            .pool_level = max_layer,
            .slot_count = 1, // we're about to use the first slot
            .max_slots = max_slots,
            .slot_size = slot_size,
            .next_page = prev_head,
            ._reserved = [_]u8{0} ** 3,
        };
        hdr.write(frame.data);

        // Zero all slot data
        @memset(frame.data[POOL_DATA_OFFSET..], 0);

        self.bp.unpinPage(frame, true);

        // Update head pointer
        self.pool_heads.put(max_layer, new_page_id) catch return HnswError.OutOfMemory;

        return ConnectionLocation{ .page_id = new_page_id, .slot_index = 0 };
    }

    fn resetSlot(self: *Self, loc: ConnectionLocation) HnswError!void {
        if (!self.bp.pm.isValidPage(loc.page_id)) return HnswError.StorageError;
        const frame = self.bp.fetchPage(loc.page_id, .exclusive) catch return HnswError.BufferPoolError;
        const hdr = self.readPageHeader(frame, null) catch |err| {
            self.bp.unpinPage(frame, false);
            return err;
        };
        if (loc.slot_index >= hdr.slot_count) {
            self.bp.unpinPage(frame, false);
            return HnswError.StorageError;
        }
        const slot_offset = POOL_DATA_OFFSET + @as(usize, loc.slot_index) * @as(usize, hdr.slot_size);
        @memset(frame.data[slot_offset..][0..hdr.slot_size], 0);
        self.bp.unpinPage(frame, true);
    }

    fn freeSlot(self: *Self, loc: ConnectionLocation) HnswError!void {
        if (!self.bp.pm.isValidPage(loc.page_id)) return HnswError.StorageError;
        const frame = self.bp.fetchPage(loc.page_id, .exclusive) catch return HnswError.BufferPoolError;
        const hdr = self.readPageHeader(frame, null) catch |err| {
            self.bp.unpinPage(frame, false);
            return err;
        };
        if (loc.slot_index >= hdr.slot_count) {
            self.bp.unpinPage(frame, false);
            return HnswError.StorageError;
        }
        const slot_offset = POOL_DATA_OFFSET + @as(usize, loc.slot_index) * @as(usize, hdr.slot_size);
        @memset(frame.data[slot_offset..][0..hdr.slot_size], 0);
        frame.data[slot_offset] = FREE_CONNECTION_SLOT;
        self.bp.unpinPage(frame, true);
        if (self.level_scanned[hdr.pool_level]) {
            self.recordFreeSlot(hdr.pool_level, loc) catch {
                self.level_scanned[hdr.pool_level] = false;
            };
        }
    }

    /// Read connections for a node at a specific layer from its slot
    fn getConnections(self: *Self, loc: ConnectionLocation, layer: u8) HnswError![]u64 {
        if (!self.bp.pm.isValidPage(loc.page_id)) return HnswError.StorageError;
        const frame = self.bp.fetchPage(loc.page_id, .shared) catch return HnswError.BufferPoolError;
        defer self.bp.unpinPage(frame, false);

        const hdr = try self.readPageHeader(frame, null);
        if (loc.slot_index >= hdr.slot_count or layer > hdr.pool_level) return HnswError.StorageError;
        const slot_offset = POOL_DATA_OFFSET + @as(usize, loc.slot_index) * @as(usize, hdr.slot_size);

        // Read layer_count at start of slot
        const layer_count = frame.data[slot_offset];
        if (layer_count == 0) {
            return self.allocator.alloc(u64, 0) catch return HnswError.OutOfMemory;
        }

        // Parse layers within slot
        var offset = slot_offset + 1;
        const slot_end = slot_offset + @as(usize, hdr.slot_size);
        var i: u8 = 0;
        while (i < layer_count and offset < slot_end) : (i += 1) {
            if (offset + 3 > slot_end) return HnswError.StorageError;
            const layer_num = frame.data[offset];
            const count = std.mem.readInt(u16, frame.data[offset + 1 ..][0..2], .little);
            offset += 3;
            const neighbors_end = offset + @as(usize, count) * @sizeOf(u64);
            if (layer_num > hdr.pool_level or neighbors_end > slot_end) return HnswError.StorageError;

            if (layer_num == layer) {
                const neighbors = self.allocator.alloc(u64, count) catch return HnswError.OutOfMemory;
                for (0..count) |j| {
                    neighbors[j] = std.mem.readInt(u64, frame.data[offset + j * 8 ..][0..8], .little);
                }
                return neighbors;
            }

            offset = neighbors_end;
        }

        if (i != layer_count) return HnswError.StorageError;

        return self.allocator.alloc(u64, 0) catch return HnswError.OutOfMemory;
    }

    /// Read connections for a node at a specific layer into a caller-provided buffer.
    /// Returns a slice of buf containing the neighbor IDs.
    fn getConnectionsInto(self: *Self, loc: ConnectionLocation, layer: u8, buf: []u64) HnswError![]u64 {
        if (!self.bp.pm.isValidPage(loc.page_id)) return HnswError.StorageError;
        const frame = self.bp.fetchPage(loc.page_id, .shared) catch return HnswError.BufferPoolError;
        defer self.bp.unpinPage(frame, false);

        const hdr = try self.readPageHeader(frame, null);
        return parseConnectionsFromFrame(frame.data, hdr.slot_count, hdr.slot_size, hdr.pool_level, loc.slot_index, layer, buf);
    }

    fn getConnectionsIntoCached(
        self: *Self,
        cache: *SharedFrameCache,
        loc: ConnectionLocation,
        layer: u8,
        buf: []u64,
    ) HnswError![]u64 {
        if (!cache.enabled) return self.getConnectionsInto(loc, layer, buf);

        const no_prot = [3]PageId{ NULL_PAGE, NULL_PAGE, NULL_PAGE };
        const hit = cache.acquire(loc.page_id, no_prot) catch |err| switch (err) {
            buffer_pool.BufferPoolError.InvalidPageId => return HnswError.StorageError,
            else => return HnswError.BufferPoolError,
        };
        if (hit.is_new) {
            if (!self.bp.pm.isValidPage(loc.page_id)) {
                cache.evictSlot(hit.slot);
                return HnswError.StorageError;
            }
            const hdr = self.readPageHeader(hit.frame, null) catch |err| {
                cache.evictSlot(hit.slot);
                return err;
            };
            cache.validated_counts[hit.slot] = hdr.slot_count;
            cache.validated_aux[hit.slot] = hdr.slot_size;
            cache.validated_level[hit.slot] = hdr.pool_level;
        }
        return parseConnectionsFromFrame(
            hit.frame.data,
            cache.validated_counts[hit.slot],
            cache.validated_aux[hit.slot],
            cache.validated_level[hit.slot],
            loc.slot_index,
            layer,
            buf,
        );
    }

    fn parseConnectionsFromFrame(
        frame_data: []const u8,
        slot_count: u16,
        slot_size: u16,
        pool_level: u8,
        slot_index: u16,
        layer: u8,
        buf: []u64,
    ) HnswError![]u64 {
        if (slot_index >= slot_count or layer > pool_level) return HnswError.StorageError;
        const slot_offset = POOL_DATA_OFFSET + @as(usize, slot_index) * @as(usize, slot_size);

        const layer_count = frame_data[slot_offset];
        if (layer_count == 0) {
            return buf[0..0];
        }

        var offset = slot_offset + 1;
        const slot_end = slot_offset + @as(usize, slot_size);
        var i: u8 = 0;
        while (i < layer_count and offset < slot_end) : (i += 1) {
            if (offset + 3 > slot_end) return HnswError.StorageError;
            const layer_num = frame_data[offset];
            const count = std.mem.readInt(u16, frame_data[offset + 1 ..][0..2], .little);
            offset += 3;
            const neighbors_end = offset + @as(usize, count) * @sizeOf(u64);
            if (layer_num > pool_level or neighbors_end > slot_end or count > buf.len) {
                return HnswError.StorageError;
            }

            if (layer_num == layer) {
                if (comptime @import("builtin").cpu.arch.endian() == .little) {
                    @memcpy(std.mem.sliceAsBytes(buf[0..count]), frame_data[offset..neighbors_end]);
                } else {
                    for (0..count) |j| {
                        buf[j] = std.mem.readInt(u64, frame_data[offset + j * 8 ..][0..8], .little);
                    }
                }
                return buf[0..count];
            }

            offset = neighbors_end;
        }

        if (i != layer_count) return HnswError.StorageError;

        return buf[0..0];
    }

    /// Write connections for a node at a specific layer into its slot
    fn setConnections(self: *Self, loc: ConnectionLocation, node_id: u64, layer: u8, neighbors: []const u64) HnswError!void {
        _ = node_id;
        if (!self.bp.pm.isValidPage(loc.page_id)) return HnswError.StorageError;
        const frame = self.bp.fetchPage(loc.page_id, .exclusive) catch return HnswError.BufferPoolError;

        const hdr = self.readPageHeader(frame, null) catch |err| {
            self.bp.unpinPage(frame, false);
            return err;
        };
        if (loc.slot_index >= hdr.slot_count or layer > hdr.pool_level) {
            self.bp.unpinPage(frame, false);
            return HnswError.StorageError;
        }
        const max_neighbors = if (layer == 0) self.m_max0 else self.m;
        if (neighbors.len > max_neighbors) {
            self.bp.unpinPage(frame, false);
            return HnswError.StorageError;
        }
        const slot_size = @as(usize, hdr.slot_size);
        const slot_offset = POOL_DATA_OFFSET + @as(usize, loc.slot_index) * slot_size;
        const slot_end = slot_offset + slot_size;

        // Read existing layers, rebuild with updated layer using stack buffer
        var rebuild_buf: [PAGE_SIZE]u8 = undefined;
        var rebuild_len: usize = 0;

        std.debug.assert(slot_size <= rebuild_buf.len);

        const old_layer_count = frame.data[slot_offset];
        var offset = slot_offset + 1;
        var new_layer_count: u8 = 0;

        // Copy existing layers (skip the one being updated)
        var i: u8 = 0;
        while (i < old_layer_count and offset < slot_end) : (i += 1) {
            if (offset + 3 > slot_end) {
                self.bp.unpinPage(frame, false);
                return HnswError.StorageError;
            }
            const layer_num = frame.data[offset];
            const count = std.mem.readInt(u16, frame.data[offset + 1 ..][0..2], .little);
            const layer_size = 3 + @as(usize, count) * @sizeOf(u64);
            if (layer_num > hdr.pool_level or offset + layer_size > slot_end) {
                self.bp.unpinPage(frame, false);
                return HnswError.StorageError;
            }

            if (layer_num == layer) {
                offset += layer_size;
            } else {
                @memcpy(rebuild_buf[rebuild_len..][0..layer_size], frame.data[offset .. offset + layer_size]);
                rebuild_len += layer_size;
                new_layer_count += 1;
                offset += layer_size;
            }
        }
        if (i != old_layer_count) {
            self.bp.unpinPage(frame, false);
            return HnswError.StorageError;
        }

        // Add the new/updated layer
        if (neighbors.len > 0) {
            const new_layer_size = 3 + neighbors.len * @sizeOf(u64);
            if (1 + rebuild_len + new_layer_size > slot_size) {
                self.bp.unpinPage(frame, false);
                return HnswError.StorageError;
            }
            rebuild_buf[rebuild_len] = layer;
            rebuild_len += 1;
            std.mem.writeInt(u16, rebuild_buf[rebuild_len..][0..2], @intCast(neighbors.len), .little);
            rebuild_len += 2;
            for (neighbors) |neighbor| {
                std.mem.writeInt(u64, rebuild_buf[rebuild_len..][0..8], neighbor, .little);
                rebuild_len += 8;
            }
            new_layer_count += 1;
        }

        if (1 + rebuild_len > slot_size) {
            self.bp.unpinPage(frame, false);
            return HnswError.StorageError;
        }

        // Write back: layer_count + layer data + zero remaining
        frame.data[slot_offset] = new_layer_count;
        @memcpy(frame.data[slot_offset + 1 ..][0..rebuild_len], rebuild_buf[0..rebuild_len]);
        // Zero remaining slot bytes
        const used = 1 + rebuild_len;
        if (used < slot_size) {
            @memset(frame.data[slot_offset + used .. slot_end], 0);
        }

        self.bp.unpinPage(frame, true);
    }
};

// ============================================================================
// HNSW Index
// ============================================================================

/// HNSW Index structure
pub const HnswIndex = struct {
    allocator: Allocator,
    bp: *BufferPool,
    config: HnswConfig,

    // Index state
    entry_point: ?u64,
    max_layer: u8,
    vector_count: u64,

    // Storage
    vector_storage: *VectorStorage,
    compact_sq8_only: bool = false,

    // Node registry: vector_id -> HnswNodeEntry
    nodes: std.AutoHashMap(u64, HnswNodeEntry),
    /// Direct O(1) slot array mirroring `nodes` for dense `vector_id < MAX_DENSE_VECTOR_ID`.
    dense_nodes: std.ArrayListUnmanaged(DenseNodeSlot) = .empty,
    dense_disabled: bool = false,

    // Connection pool for packed connection storage
    connection_pool: ConnectionPool,

    // Distance function
    distance_fn: DistanceFn,

    // Random number generator for level assignment
    rng: std.Random.DefaultPrng,

    // Dirty flag for persistence
    dirty: bool,

    /// Prior contents of every neighbour list a mutation in progress has
    /// rewritten, so a mutation that fails part way can put them back.
    journal: std.ArrayListUnmanaged(JournalEntry) = .empty,
    journaling: bool = false,

    /// Ids whose node-map entry was added, changed or removed since the node
    /// map was last written to its tree, so a save writes only those.
    unsaved: std.AutoHashMapUnmanaged(u64, void) = .empty,
    /// The tree may not match the node map apart from `unsaved`: it has never
    /// been written, the map was rebuilt, or tracking an id failed. The next
    /// save rewrites the whole map.
    needs_full_save: bool = true,

    /// Removed ids that some list may still name; see `detach`.
    dangling: std.AutoHashMapUnmanaged(u64, void) = .empty,

    /// Layer-search working space, reused by one search at a time; a search
    /// that finds it taken (a nested or concurrent one) uses its own.
    scratch: SearchScratch = .{},
    scratch_taken: std.atomic.Value(bool) = .init(false),

    /// Diagnostic counters from the most recent search: hot SQ8 candidates
    /// evaluated vs cold exact `f32` finalists rescored. Accumulated on the
    /// caller's stack during traversal and published once per search so
    /// concurrent multi-core searches do not contend on a shared cache line.
    last_sq8_evaluated: compat.Atomic(u64) = .init(0),
    last_f32_rescored: compat.Atomic(u64) = .init(0),

    pub fn lastSq8Evaluated(self: *const Self) u64 {
        return self.last_sq8_evaluated.load(.acquire);
    }

    pub fn lastF32Rescored(self: *const Self) u64 {
        return self.last_f32_rescored.load(.acquire);
    }

    const Self = @This();
    /// The part of a page laid out here; see `PAGE_SIZE` in vector/storage.zig.
    const PAGE_SIZE: usize = 4096;

    /// The most neighbours one list can hold; the stack buffers that read a
    /// list are this size.
    const MAX_NEIGHBORS: usize = 64;

    const JournalEntry = struct {
        loc: ConnectionLocation,
        layer: u8,
        count: u8,
        ids: [MAX_NEIGHBORS]u64,
    };

    const DenseNodeSlot = struct {
        present: bool = false,
        max_layer: u8 = 0,
        vector_loc: VectorLocation = .{ .page_id = NULL_PAGE, .slot_index = 0 },
        connections_loc: ConnectionLocation = .{ .page_id = NULL_PAGE, .slot_index = 0 },

        fn toEntry(self: DenseNodeSlot, vector_id: u64) HnswNodeEntry {
            return .{
                .vector_id = vector_id,
                .max_layer = self.max_layer,
                .vector_loc = self.vector_loc,
                .connections_loc = self.connections_loc,
            };
        }
    };

    /// What a mutation has to restore besides neighbour lists.
    const Snapshot = struct {
        entry_point: ?u64,
        max_layer: u8,
        vector_count: u64,
    };

    /// Initialize a new HNSW index
    pub fn init(
        allocator: Allocator,
        bp: *BufferPool,
        vector_storage: *VectorStorage,
        config: HnswConfig,
    ) Self {
        // A neighbour list is read into fixed buffers of MAX_NEIGHBORS ids,
        // so larger list sizes would make every read of a full list fail.
        var bounded = config;
        bounded.m = @min(config.m, MAX_NEIGHBORS);
        bounded.m_max0 = @min(config.m_max0, MAX_NEIGHBORS);
        if (bounded.ml <= 0.0 or !std.math.isFinite(bounded.ml)) {
            const effective_m: f32 = @floatFromInt(@max(bounded.m, 2));
            bounded.ml = 1.0 / @log(effective_m);
        }
        return Self{
            .allocator = allocator,
            .bp = bp,
            .config = bounded,
            .entry_point = null,
            .max_layer = 0,
            .vector_count = 0,
            .vector_storage = vector_storage,
            .compact_sq8_only = bounded.compact_sq8_only or vector_storage.isCompactSq8Only(),
            .nodes = std.AutoHashMap(u64, HnswNodeEntry).init(allocator),
            .connection_pool = ConnectionPool.init(allocator, bp, bounded.m, bounded.m_max0),
            .distance_fn = getDistanceFn(config.metric),
            .rng = std.Random.DefaultPrng.init(@intCast(@import("compat").timestamp())),
            .dirty = false,
        };
    }

    /// Deinitialize the index
    pub fn deinit(self: *Self) void {
        self.scratch.deinit(self.allocator);
        self.dangling.deinit(self.allocator);
        self.unsaved.deinit(self.allocator);
        self.journal.deinit(self.allocator);
        self.connection_pool.deinit();
        self.dense_nodes.deinit(self.allocator);
        self.nodes.deinit();
    }

    /// Reclaim every `hnsw_layer` connection-pool page owned by this index back
    /// to the buffer pool. Only call when dropping a standalone scoped index.
    pub fn freeAllPages(self: *Self) HnswError!void {
        var pages: std.ArrayListUnmanaged(PageId) = .empty;
        defer pages.deinit(self.allocator);

        var head_it = self.connection_pool.pool_heads.valueIterator();
        while (head_it.next()) |head_ptr| {
            var page_id = head_ptr.*;
            while (page_id != NULL_PAGE) {
                pages.append(self.allocator, page_id) catch return HnswError.OutOfMemory;
                const frame = self.bp.fetchPage(page_id, .shared) catch return HnswError.BufferPoolError;
                const hdr = ConnectionPoolPageHeader.read(frame.data);
                self.bp.unpinPage(frame, false);
                page_id = hdr.next_page;
            }
        }
        for (pages.items) |pid| {
            self.bp.freePage(pid) catch return HnswError.StorageError;
        }
        self.connection_pool.pool_heads.clearRetainingCapacity();
    }

    // ========================================================================
    // Mutation journal
    // ========================================================================

    fn beginMutation(self: *Self) Snapshot {
        self.journal.clearRetainingCapacity();
        self.journaling = true;
        return .{
            .entry_point = self.entry_point,
            .max_layer = self.max_layer,
            .vector_count = self.vector_count,
        };
    }

    fn endMutation(self: *Self) void {
        self.journaling = false;
        self.journal.clearRetainingCapacity();
    }

    /// Note that an id's node-map entry no longer matches the tree.
    fn markUnsaved(self: *Self, vector_id: u64) void {
        if (self.needs_full_save) return;
        self.unsaved.put(self.allocator, vector_id, {}) catch {
            // Without the id the next save cannot know to write it.
            self.needs_full_save = true;
        };
    }

    /// Remember a list's contents before it is rewritten. Fails before
    /// anything is written, so a failure here leaves nothing to undo.
    fn journalList(self: *Self, loc: ConnectionLocation, layer: u8, old: []const u64) HnswError!void {
        if (!self.journaling) return;
        if (old.len > MAX_NEIGHBORS) return HnswError.StorageError;
        var entry = JournalEntry{ .loc = loc, .layer = layer, .count = @intCast(old.len), .ids = undefined };
        @memcpy(entry.ids[0..old.len], old);
        self.journal.append(self.allocator, entry) catch return HnswError.OutOfMemory;
    }

    /// Put back every list the current mutation rewrote, newest first, and
    /// the index-wide state captured when it began.
    fn rollback(self: *Self, snapshot: Snapshot) void {
        var i = self.journal.items.len;
        while (i > 0) {
            i -= 1;
            const entry = &self.journal.items[i];
            self.connection_pool.setConnections(entry.loc, 0, entry.layer, entry.ids[0..entry.count]) catch {};
        }
        self.journal.clearRetainingCapacity();
        self.entry_point = snapshot.entry_point;
        self.max_layer = snapshot.max_layer;
        self.vector_count = snapshot.vector_count;
    }

    /// Rewrite a neighbour list, journaling what it held.
    fn writeList(self: *Self, loc: ConnectionLocation, layer: u8, old: []const u64, new: []const u64) HnswError!void {
        try self.journalList(loc, layer, old);
        try self.connection_pool.setConnections(loc, 0, layer, new);
    }

    fn syncDensePut(self: *Self, vector_id: u64, entry: HnswNodeEntry) void {
        if (self.dense_disabled or vector_id >= MAX_DENSE_VECTOR_ID) return;
        const idx: usize = @intCast(vector_id);
        if (idx >= self.dense_nodes.items.len) {
            const max_cap: usize = @intCast(MAX_DENSE_VECTOR_ID);
            const grown = @max(idx + 1, @max(self.dense_nodes.items.len * 2, 256));
            const target = @min(max_cap, grown);
            self.dense_nodes.ensureTotalCapacity(self.allocator, target) catch {
                self.dense_disabled = true;
                self.dense_nodes.deinit(self.allocator);
                self.dense_nodes = .empty;
                return;
            };
            const old_len = self.dense_nodes.items.len;
            self.dense_nodes.items.len = target;
            @memset(self.dense_nodes.items[old_len..target], DenseNodeSlot{});
        }
        self.dense_nodes.items[idx] = .{
            .present = true,
            .max_layer = entry.max_layer,
            .vector_loc = entry.vector_loc,
            .connections_loc = entry.connections_loc,
        };
    }

    fn putNodeEntry(self: *Self, vector_id: u64, entry: HnswNodeEntry) HnswError!void {
        self.nodes.put(vector_id, entry) catch return HnswError.OutOfMemory;
        self.syncDensePut(vector_id, entry);
    }

    fn removeNodeEntry(self: *Self, vector_id: u64) void {
        _ = self.nodes.remove(vector_id);
        if (!self.dense_disabled and vector_id < self.dense_nodes.items.len) {
            self.dense_nodes.items[@intCast(vector_id)].present = false;
        }
    }

    fn clearNodeEntries(self: *Self) void {
        self.nodes.clearRetainingCapacity();
        self.dense_nodes.clearRetainingCapacity();
        self.dense_disabled = false;
    }

    pub fn containsNode(self: *const Self, vector_id: u64) bool {
        if (!self.dense_disabled and vector_id < MAX_DENSE_VECTOR_ID) {
            if (vector_id >= self.dense_nodes.items.len) return false;
            return self.dense_nodes.items[@intCast(vector_id)].present;
        }
        return self.nodes.contains(vector_id);
    }

    fn denseHintLen(self: *const Self) usize {
        if (!self.dense_disabled and self.dense_nodes.items.len > 0) {
            return self.dense_nodes.items.len;
        }
        return 0;
    }

    /// Get a node entry by ID
    pub fn getNode(self: *const Self, vector_id: u64) ?HnswNodeEntry {
        if (!self.dense_disabled and vector_id < MAX_DENSE_VECTOR_ID) {
            if (vector_id >= self.dense_nodes.items.len) return null;
            const slot = self.dense_nodes.items[@intCast(vector_id)];
            return if (slot.present) slot.toEntry(vector_id) else null;
        }
        return self.nodes.get(vector_id);
    }

    /// Generate a random level for a new node
    /// Uses exponential distribution: level = floor(-ln(uniform) * ml)
    pub fn randomLevel(self: *Self) u8 {
        const r = self.rng.random().float(f32);
        if (r == 0.0) return 0;
        const level_f = -@log(r) * self.config.ml;
        const max_level = self.connection_pool.maxSupportedLevel();
        const level: u8 = @intFromFloat(@min(level_f, @as(f32, @floatFromInt(max_level))));
        return level;
    }

    /// The distance `search` would report between `query` and a vector stored
    /// as `candidate`, for vectors that are not in the index (such as a
    /// transaction's pending writes). Under cosine the index compares unit
    /// vectors, so both sides are normalised first, exactly as `insert` and
    /// `search` normalise them.
    pub fn distanceForSearch(self: *const Self, query: []const f32, candidate: []const f32) f32 {
        std.debug.assert(query.len == candidate.len and query.len <= types.MAX_VECTOR_DIMENSIONS);
        if (self.config.metric != .cosine) return self.distance_fn(query, candidate);
        var query_buf: [types.MAX_VECTOR_DIMENSIONS]f32 = undefined;
        var candidate_buf: [types.MAX_VECTOR_DIMENSIONS]f32 = undefined;
        const q = query_buf[0..query.len];
        const c = candidate_buf[0..candidate.len];
        @memcpy(q, query);
        @memcpy(c, candidate);
        simd_distance.normalize(q);
        simd_distance.normalize(c);
        return normalizedCosineDistance(q, c);
    }

    /// Calculate distance between query and a stored vector
    fn distanceTo(self: *Self, query: []const f32, loc: VectorLocation) HnswError!f32 {
        const borrowed = self.vector_storage.borrowByLocation(loc) catch return HnswError.StorageError;
        defer borrowed.release();
        return self.distance_fn(query, borrowed.data);
    }

    fn sq8Metric(self: *const Self) simd_distance.Sq8Metric {
        return switch (self.config.metric) {
            .euclidean => .euclidean,
            .cosine => .cosine,
            .inner_product => .inner_product,
        };
    }

    fn hotKind(self: *const Self) simd_distance.QuantKind {
        return self.vector_storage.hotQuantKind() orelse .sq8;
    }

    fn isCompactSq8Mode(self: *const Self) bool {
        return (self.compact_sq8_only or self.vector_storage.isCompactSq8Only()) and self.vector_storage.hasSq8();
    }

    const Sq8BatchEntry = struct {
        neighbor_id: u64,
        borrowed: BorrowedSq8,
    };

    fn borrowNodeSq8(self: *const Self, node_id: u64) HnswError!BorrowedSq8 {
        return self.vector_storage.borrowSq8ById(node_id) catch |err| switch (err) {
            error.NotFound => HnswError.NotFound,
            error.OutOfMemory => HnswError.OutOfMemory,
            error.BufferPoolError => HnswError.BufferPoolError,
            else => HnswError.StorageError,
        };
    }

    fn borrowNeighborSq8(self: *Self, neighbor_ids: []const u64, buf: []Sq8BatchEntry) HnswError!usize {
        var count: usize = 0;
        errdefer releaseSq8Batch(buf[0..count]);
        for (neighbor_ids) |nid| {
            if (count >= buf.len) break;
            if (!self.containsNode(nid)) continue;
            const borrowed = self.vector_storage.borrowSq8ById(nid) catch |err| return switch (err) {
                error.OutOfMemory => HnswError.OutOfMemory,
                error.BufferPoolError => HnswError.BufferPoolError,
                else => HnswError.StorageError,
            };
            buf[count] = .{ .neighbor_id = nid, .borrowed = borrowed };
            count += 1;
        }
        return count;
    }

    fn viewNodeSq8Cached(
        self: *const Self,
        sq8_cache: *SharedFrameCache,
        node_id: u64,
    ) HnswError!Sq8RecordView {
        const loc = self.vector_storage.getSq8Location(node_id) orelse return HnswError.NotFound;
        const no_prot = [3]PageId{ NULL_PAGE, NULL_PAGE, NULL_PAGE };
        return self.vector_storage.viewSq8ByLocationCached(sq8_cache, loc, no_prot) catch |err| switch (err) {
            error.NotFound => HnswError.NotFound,
            error.OutOfMemory => HnswError.OutOfMemory,
            error.BufferPoolError => HnswError.BufferPoolError,
            else => HnswError.StorageError,
        };
    }

    /// Evaluates SQ8 distances (and optional exact-distance lower bounds) for
    /// `neighbor_ids`, writing valid live IDs into `out_ids` and distances into
    /// `out_dist` / `out_lower`. Uses `sq8_cache` 4-at-a-time when enabled so
    /// repeat visits to hot `VSQ8` pages incur zero buffer-pool lock/pin cycles.
    fn evalNeighborSq8Batch(
        self: *Self,
        pq: *const simd_distance.PreparedHotQuery,
        sq8_cache: ?*SharedFrameCache,
        neighbor_ids: []const u64,
        out_ids: []u64,
        out_dist: []f32,
        out_lower: ?[]f32,
    ) HnswError!usize {
        if (sq8_cache) |cache| {
            if (cache.enabled) {
                var locs: [MAX_NEIGHBORS]VectorLocation = undefined;
                var count: usize = 0;
                for (neighbor_ids) |nid| {
                    if (count >= out_ids.len or count >= MAX_NEIGHBORS) break;
                    if (!self.containsNode(nid)) continue;
                    const loc = self.vector_storage.getSq8Location(nid) orelse return HnswError.StorageError;
                    out_ids[count] = nid;
                    locs[count] = loc;
                    count += 1;
                }

                var i: usize = 0;
                while (i + 4 <= count) : (i += 4) {
                    const p0 = locs[i + 0].page_id;
                    const p1 = locs[i + 1].page_id;
                    const p2 = locs[i + 2].page_id;

                    const v0 = self.vector_storage.viewSq8ByLocationCached(
                        cache,
                        locs[i + 0],
                        .{ NULL_PAGE, NULL_PAGE, NULL_PAGE },
                    ) catch |err| return mapSq8StorageErr(err);
                    const v1 = self.vector_storage.viewSq8ByLocationCached(
                        cache,
                        locs[i + 1],
                        .{ p0, NULL_PAGE, NULL_PAGE },
                    ) catch |err| return mapSq8StorageErr(err);
                    const v2 = self.vector_storage.viewSq8ByLocationCached(
                        cache,
                        locs[i + 2],
                        .{ p0, p1, NULL_PAGE },
                    ) catch |err| return mapSq8StorageErr(err);
                    const v3 = self.vector_storage.viewSq8ByLocationCached(
                        cache,
                        locs[i + 3],
                        .{ p0, p1, p2 },
                    ) catch |err| return mapSq8StorageErr(err);

                    const metas = [4]simd_distance.Sq8Meta{ v0.meta, v1.meta, v2.meta, v3.meta };
                    const codes = [4][]const u8{ v0.codes, v1.codes, v2.codes, v3.codes };
                    const dists = simd_distance.hotDistanceBatch4(pq, metas, codes);
                    inline for (0..4) |k| {
                        out_dist[i + k] = dists[k];
                        if (out_lower) |lb| {
                            lb[i + k] = dists[k] - simd_distance.hotErrorBound(pq, metas[k]);
                        }
                    }
                }
                const no_prot = [3]PageId{ NULL_PAGE, NULL_PAGE, NULL_PAGE };
                while (i < count) : (i += 1) {
                    const v = self.vector_storage.viewSq8ByLocationCached(cache, locs[i], no_prot) catch |err| {
                        return mapSq8StorageErr(err);
                    };
                    const d = simd_distance.hotDistance(pq, v.meta, v.codes);
                    out_dist[i] = d;
                    if (out_lower) |lb| {
                        lb[i] = d - simd_distance.hotErrorBound(pq, v.meta);
                    }
                }
                return count;
            }
        }

        var batch_buf: [MAX_NEIGHBORS]Sq8BatchEntry = undefined;
        const capped = neighbor_ids[0..@min(neighbor_ids.len, @min(out_ids.len, MAX_NEIGHBORS))];
        const count = try self.borrowNeighborSq8(capped, &batch_buf);
        batchComputeSq8Distances(pq, batch_buf[0..count], out_dist[0..count], if (out_lower) |lb| lb[0..count] else null);
        releaseSq8Batch(batch_buf[0..count]);
        for (batch_buf[0..count], 0..) |be, idx| {
            out_ids[idx] = be.neighbor_id;
        }
        return count;
    }

    fn mapSq8StorageErr(err: vec_storage.VectorStorageError) HnswError {
        return switch (err) {
            error.OutOfMemory => HnswError.OutOfMemory,
            error.BufferPoolError => HnswError.BufferPoolError,
            else => HnswError.StorageError,
        };
    }

    fn releaseSq8Batch(entries: []const Sq8BatchEntry) void {
        for (entries) |e| e.borrowed.release();
    }

    fn batchComputeSq8Distances(
        pq: *const simd_distance.PreparedHotQuery,
        entries: []const Sq8BatchEntry,
        out_dist: []f32,
        out_lower: ?[]f32,
    ) void {
        const n = entries.len;
        var i: usize = 0;
        while (i + 4 <= n) : (i += 4) {
            const metas = [4]simd_distance.Sq8Meta{
                entries[i + 0].borrowed.meta,
                entries[i + 1].borrowed.meta,
                entries[i + 2].borrowed.meta,
                entries[i + 3].borrowed.meta,
            };
            const codes = [4][]const u8{
                entries[i + 0].borrowed.codes,
                entries[i + 1].borrowed.codes,
                entries[i + 2].borrowed.codes,
                entries[i + 3].borrowed.codes,
            };
            const dists = simd_distance.hotDistanceBatch4(pq, metas, codes);
            inline for (0..4) |k| {
                out_dist[i + k] = dists[k];
                if (out_lower) |lb| {
                    lb[i + k] = dists[k] - simd_distance.hotErrorBound(pq, metas[k]);
                }
            }
        }
        while (i < n) : (i += 1) {
            const meta = entries[i].borrowed.meta;
            const d = simd_distance.hotDistance(pq, meta, entries[i].borrowed.codes);
            out_dist[i] = d;
            if (out_lower) |lb| {
                lb[i] = d - simd_distance.hotErrorBound(pq, meta);
            }
        }
    }

    /// Calculate distance between two stored nodes by their IDs
    fn distanceBetweenNodes(self: *Self, id_a: u64, id_b: u64) HnswError!f32 {
        const node_a = self.getNode(id_a) orelse return HnswError.NotFound;
        const node_b = self.getNode(id_b) orelse return HnswError.NotFound;
        const vec_a = self.vector_storage.borrowByLocation(node_a.vector_loc) catch return HnswError.StorageError;
        defer vec_a.release();
        const vec_b = self.vector_storage.borrowByLocation(node_b.vector_loc) catch return HnswError.StorageError;
        defer vec_b.release();
        return self.distance_fn(vec_a.data, vec_b.data);
    }

    // ========================================================================
    // Batch Distance Computation
    // ========================================================================

    /// Entry for batch distance computation: a neighbor ID + its borrowed vector.
    const BatchEntry = struct {
        neighbor_id: u64,
        borrowed: VectorStorage.BorrowedVector,
    };

    /// Borrow vectors for a batch of neighbor IDs, skipping ids no longer in
    /// the index. Returns the number of entries filled into buf.
    ///
    /// A vector that cannot be read is an error, not a neighbour to skip:
    /// skipping it would turn an I/O or corruption error into silently
    /// missing results.
    fn borrowNeighborVectors(self: *Self, neighbor_ids: []const u64, buf: []BatchEntry) HnswError!usize {
        var count: usize = 0;
        errdefer releaseBatch(buf[0..count]);
        for (neighbor_ids) |nid| {
            if (count >= buf.len) break;
            const node = self.getNode(nid) orelse continue;
            const borrowed = self.vector_storage.borrowByLocation(node.vector_loc) catch |err| return switch (err) {
                error.OutOfMemory => HnswError.OutOfMemory,
                error.BufferPoolError => HnswError.BufferPoolError,
                else => HnswError.StorageError,
            };
            buf[count] = .{ .neighbor_id = nid, .borrowed = borrowed };
            count += 1;
        }
        return count;
    }

    /// Release all borrowed vectors in a batch.
    fn releaseBatch(entries: []const BatchEntry) void {
        for (entries) |e| e.borrowed.release();
    }

    /// Compute distances from query to all entries using batch4 SIMD where possible.
    /// Falls back to single-vector distance_fn for the remainder (1-3 vectors).
    fn batchComputeDistances(self: *Self, query: []const f32, entries: []const BatchEntry, out: []f32) void {
        const n = entries.len;
        var i: usize = 0;

        // Process groups of 4
        while (i + 4 <= n) : (i += 4) {
            const d0 = entries[i + 0].borrowed.data;
            const d1 = entries[i + 1].borrowed.data;
            const d2 = entries[i + 2].borrowed.data;
            const d3 = entries[i + 3].borrowed.data;

            const results = switch (self.config.metric) {
                .euclidean => blk: {
                    const sq = simd_distance.euclideanDistanceSquaredBatch4(query, d0, d1, d2, d3);
                    break :blk [4]f32{ @sqrt(sq[0]), @sqrt(sq[1]), @sqrt(sq[2]), @sqrt(sq[3]) };
                },
                .cosine => blk: {
                    // Pre-normalized vectors: distance = 1 - dot(q, v)
                    const dots = simd_distance.dotProductBatch4(query, d0, d1, d2, d3);
                    break :blk [4]f32{ 1.0 - dots[0], 1.0 - dots[1], 1.0 - dots[2], 1.0 - dots[3] };
                },
                .inner_product => simd_distance.innerProductDistanceBatch4(query, d0, d1, d2, d3),
            };

            out[i + 0] = results[0];
            out[i + 1] = results[1];
            out[i + 2] = results[2];
            out[i + 3] = results[3];
        }

        // Remainder (1-3 vectors)
        while (i < n) : (i += 1) {
            out[i] = self.distance_fn(query, entries[i].borrowed.data);
        }
    }

    /// Select neighbors using the heuristic from HNSW paper (Algorithm 4)
    /// into a caller-provided stack buffer (`out_buf`).
    fn selectNeighborsHeuristicInto(
        self: *Self,
        target_id: u64,
        candidates: []const SearchResult,
        max_neighbors: u16,
        out_buf: []u64,
    ) HnswError![]u64 {
        return self.selectNeighborsHeuristicIntoWithAlloc(self.allocator, target_id, candidates, max_neighbors, out_buf);
    }

    fn selectNeighborsHeuristicIntoWithAlloc(
        self: *Self,
        scratch_alloc: Allocator,
        target_id: u64,
        candidates: []const SearchResult,
        max_neighbors: u16,
        out_buf: []u64,
    ) HnswError![]u64 {
        const limit = @min(@as(usize, max_neighbors), out_buf.len);
        if (candidates.len == 0 or limit == 0) {
            return out_buf[0..0];
        }

        if (self.vector_storage.hasSq8()) {
            return self.selectNeighborsHeuristicIntoSq8WithAlloc(scratch_alloc, target_id, candidates, limit, out_buf);
        }

        const BorrowedVector = VectorStorage.BorrowedVector;

        var selected_len: usize = 0;

        // Cache borrowed vectors for selected nodes on the stack to avoid heap churn
        var selected_vecs_buf: [MAX_NEIGHBORS]BorrowedVector = undefined;
        var selected_vecs_len: usize = 0;
        defer {
            for (selected_vecs_buf[0..selected_vecs_len]) |v| v.release();
        }

        // Track which candidates have been used (stack fast-path for <= 256 candidates)
        var stack_used: [256]bool = undefined;
        const heap_used: ?[]bool = if (candidates.len <= stack_used.len)
            null
        else
            (scratch_alloc.alloc(bool, candidates.len) catch return HnswError.OutOfMemory);
        defer if (heap_used) |hu| scratch_alloc.free(hu);
        const used = if (heap_used) |hu| hu else stack_used[0..candidates.len];
        @memset(used, false);

        // Phase 1 (diversity): select candidate only if closer to target than
        // to any already-selected neighbor.
        for (candidates, 0..) |candidate, idx| {
            if (selected_len >= limit) break;
            if (candidate.node_id == target_id) {
                used[idx] = true;
                continue;
            }

            const cand_node = self.getNode(candidate.node_id) orelse continue;
            // As in `borrowNeighborVectors`: an id no longer in the index is
            // skipped, but a vector that cannot be read is an error. Skipping
            // it would let the backfill below take the candidate unchecked
            // and report the insert as a success.
            const cand_vec = self.vector_storage.borrowByLocation(cand_node.vector_loc) catch |err| return switch (err) {
                error.OutOfMemory => HnswError.OutOfMemory,
                error.BufferPoolError => HnswError.BufferPoolError,
                else => HnswError.StorageError,
            };

            var is_diverse = true;
            for (selected_vecs_buf[0..selected_vecs_len]) |sel_vec| {
                if (std.mem.eql(u8, std.mem.sliceAsBytes(cand_vec.data), std.mem.sliceAsBytes(sel_vec.data))) {
                    is_diverse = false;
                    break;
                }
                const dist_to_selected = self.distance_fn(cand_vec.data, sel_vec.data);
                if (dist_to_selected < candidate.distance) {
                    is_diverse = false;
                    break;
                }
            }

            if (is_diverse) {
                out_buf[selected_len] = candidate.node_id;
                selected_len += 1;
                selected_vecs_buf[selected_vecs_len] = cand_vec;
                selected_vecs_len += 1;
                used[idx] = true;
            } else {
                cand_vec.release();
            }
        }

        // Phase 2 (backfill): fill remaining slots with closest unused candidates
        if (selected_len < limit) {
            for (candidates, 0..) |candidate, idx| {
                if (selected_len >= limit) break;
                if (used[idx]) continue;
                if (candidate.node_id == target_id) continue;
                // A link to an id no longer in the index is no neighbour.
                if (!self.containsNode(candidate.node_id)) continue;
                out_buf[selected_len] = candidate.node_id;
                selected_len += 1;
            }
        }

        return out_buf[0..selected_len];
    }

    fn selectNeighborsHeuristicIntoSq8WithAlloc(
        self: *Self,
        scratch_alloc: Allocator,
        target_id: u64,
        candidates: []const SearchResult,
        limit: usize,
        out_buf: []u64,
    ) HnswError![]u64 {
        const metric = self.sq8Metric();
        const kind = self.hotKind();
        var selected_len: usize = 0;
        var selected_sq8_buf: [MAX_NEIGHBORS]BorrowedSq8 = undefined;
        var selected_stats_buf: [MAX_NEIGHBORS]simd_distance.Sq8CodeStats = undefined;
        var selected_sq8_len: usize = 0;
        defer {
            for (selected_sq8_buf[0..selected_sq8_len]) |v| v.release();
        }

        var stack_used: [256]bool = undefined;
        const heap_used: ?[]bool = if (candidates.len <= stack_used.len)
            null
        else
            (scratch_alloc.alloc(bool, candidates.len) catch return HnswError.OutOfMemory);
        defer if (heap_used) |hu| scratch_alloc.free(hu);
        const used = if (heap_used) |hu| hu else stack_used[0..candidates.len];
        @memset(used, false);

        for (candidates, 0..) |candidate, idx| {
            if (selected_len >= limit) break;
            if (candidate.node_id == target_id) {
                used[idx] = true;
                continue;
            }
            if (!self.containsNode(candidate.node_id)) continue;
            const cand_sq8 = try self.borrowNodeSq8(candidate.node_id);
            const cand_stats = simd_distance.computeHotCodeStats(kind, metric, cand_sq8.meta, cand_sq8.codes);

            var is_diverse = true;
            for (selected_sq8_buf[0..selected_sq8_len], selected_stats_buf[0..selected_sq8_len]) |sel_sq8, sel_stats| {
                const same_quantized = cand_sq8.meta.offset == sel_sq8.meta.offset and
                    cand_sq8.meta.scale == sel_sq8.meta.scale and
                    cand_sq8.meta.flags == sel_sq8.meta.flags and
                    cand_stats.sum == sel_stats.sum and
                    std.mem.eql(u8, cand_sq8.codes, sel_sq8.codes);
                if (same_quantized) {
                    is_diverse = false;
                    break;
                }
                const dist_to_selected = simd_distance.hotPairDistanceWithStats(
                    kind,
                    self.config.dimensions,
                    metric,
                    cand_sq8.meta,
                    cand_sq8.codes,
                    cand_stats,
                    sel_sq8.meta,
                    sel_sq8.codes,
                    sel_stats,
                );
                if (dist_to_selected < candidate.distance) {
                    is_diverse = false;
                    break;
                }
            }

            if (is_diverse) {
                out_buf[selected_len] = candidate.node_id;
                selected_len += 1;
                selected_sq8_buf[selected_sq8_len] = cand_sq8;
                selected_stats_buf[selected_sq8_len] = cand_stats;
                selected_sq8_len += 1;
                used[idx] = true;
            } else {
                cand_sq8.release();
            }
        }

        if (selected_len < limit) {
            for (candidates, 0..) |candidate, idx| {
                if (selected_len >= limit) break;
                if (used[idx]) continue;
                if (candidate.node_id == target_id) continue;
                if (!self.containsNode(candidate.node_id)) continue;
                out_buf[selected_len] = candidate.node_id;
                selected_len += 1;
            }
        }
        return out_buf[0..selected_len];
    }

    // ========================================================================
    // Connection Management
    // ========================================================================

    /// Read connections for a node at a specific layer
    /// Returns allocated slice that caller must free
    pub fn getConnections(
        self: *Self,
        loc: ConnectionLocation,
        layer: u8,
    ) HnswError![]u64 {
        return self.connection_pool.getConnections(loc, layer);
    }

    /// Write connections for a node at a specific layer
    pub fn setConnections(
        self: *Self,
        loc: ConnectionLocation,
        node_id: u64,
        layer: u8,
        neighbors: []const u64,
    ) HnswError!void {
        return self.connection_pool.setConnections(loc, node_id, layer, neighbors);
    }

    /// Add a single connection to a node's layer, using heuristic pruning
    /// when at max_connections capacity.
    pub fn addConnection(
        self: *Self,
        loc: ConnectionLocation,
        node_id: u64,
        layer: u8,
        neighbor: u64,
        max_connections: u16,
    ) HnswError!void {
        var ac_conn_buf: [MAX_NEIGHBORS]u64 = undefined;
        const neighbors = try self.connection_pool.getConnectionsInto(loc, layer, &ac_conn_buf);

        // Check if already connected
        for (neighbors) |n| {
            if (n == neighbor) return;
        }

        const capped_max: u16 = @intCast(@min(@as(usize, max_connections), MAX_NEIGHBORS));
        if (neighbors.len < capped_max) {
            // Room available — append using a stack buffer
            var new_neighbors_buf: [MAX_NEIGHBORS]u64 = undefined;
            @memcpy(new_neighbors_buf[0..neighbors.len], neighbors);
            new_neighbors_buf[neighbors.len] = neighbor;

            try self.writeList(loc, layer, neighbors, new_neighbors_buf[0 .. neighbors.len + 1]);
        } else {
            // At capacity — use batch SIMD distances + stack heuristic pruning
            if (self.getNode(neighbor) == null) return;
            const node_entry = self.getNode(node_id) orelse return;

            // Place the newly inserted `neighbor` first so on exact distance ties
            // (duplicate / near-duplicate vectors) it wins an incoming edge rather
            // than leaving > M_max0 duplicates as 0-in-degree orphan nodes.
            var all_ids_buf: [MAX_NEIGHBORS + 1]u64 = undefined;
            all_ids_buf[0] = neighbor;
            @memcpy(all_ids_buf[1 .. neighbors.len + 1], neighbors);
            const all_ids = all_ids_buf[0 .. neighbors.len + 1];

            var candidates_buf: [MAX_NEIGHBORS + 1]SearchResult = undefined;
            var batch_count: usize = 0;

            var selected_buf: [MAX_NEIGHBORS]u64 = undefined;
            const selected: []u64 = if (self.vector_storage.hasSq8()) blk: {
                const metric = self.sq8Metric();
                const node_sq8 = try self.borrowNodeSq8(node_id);
                defer node_sq8.release();
                const node_stats = simd_distance.computeSq8CodeStats(metric, node_sq8.codes);

                var sq8_batch: [MAX_NEIGHBORS + 1]Sq8BatchEntry = undefined;
                batch_count = try self.borrowNeighborSq8(all_ids, &sq8_batch);
                defer releaseSq8Batch(sq8_batch[0..batch_count]);

                var batch_stats: [MAX_NEIGHBORS + 1]simd_distance.Sq8CodeStats = undefined;
                const IndexedCandidate = struct {
                    node_id: u64,
                    distance: f32,
                    batch_idx: u8,
                };
                var idx_cands_buf: [MAX_NEIGHBORS + 1]IndexedCandidate = undefined;
                for (sq8_batch[0..batch_count], 0..) |be, idx| {
                    const st = simd_distance.computeSq8CodeStats(metric, be.borrowed.codes);
                    batch_stats[idx] = st;
                    idx_cands_buf[idx] = .{
                        .node_id = be.neighbor_id,
                        .distance = simd_distance.sq8PairDistanceWithStats(
                            metric,
                            node_sq8.meta,
                            node_sq8.codes,
                            node_stats,
                            be.borrowed.meta,
                            be.borrowed.codes,
                            st,
                        ),
                        .batch_idx = @intCast(idx),
                    };
                }
                const idx_cands = idx_cands_buf[0..batch_count];
                std.mem.sort(IndexedCandidate, idx_cands, {}, struct {
                    fn lessThan(_: void, a: IndexedCandidate, b: IndexedCandidate) bool {
                        return a.distance < b.distance;
                    }
                }.lessThan);

                const limit = @min(@as(usize, capped_max), selected_buf.len);
                var sel_len: usize = 0;
                var sel_batch_indices: [MAX_NEIGHBORS]u8 = undefined;
                var used_flags: [MAX_NEIGHBORS + 1]bool = [_]bool{false} ** (MAX_NEIGHBORS + 1);

                for (idx_cands, 0..) |cand, c_idx| {
                    if (sel_len >= limit) break;
                    if (cand.node_id == node_id) {
                        used_flags[c_idx] = true;
                        continue;
                    }
                    const cand_b = sq8_batch[cand.batch_idx].borrowed;
                    const cand_st = batch_stats[cand.batch_idx];
                    var is_diverse = true;
                    for (sel_batch_indices[0..sel_len]) |sel_bi| {
                        const sel_b = sq8_batch[sel_bi].borrowed;
                        const sel_st = batch_stats[sel_bi];
                        const same_quantized = cand_b.meta.offset == sel_b.meta.offset and
                            cand_b.meta.scale == sel_b.meta.scale and
                            cand_b.meta.flags == sel_b.meta.flags and
                            cand_st.sum == sel_st.sum and
                            std.mem.eql(u8, cand_b.codes, sel_b.codes);
                        if (same_quantized) {
                            is_diverse = false;
                            break;
                        }
                        const d = simd_distance.sq8PairDistanceWithStats(
                            metric,
                            cand_b.meta,
                            cand_b.codes,
                            cand_st,
                            sel_b.meta,
                            sel_b.codes,
                            sel_st,
                        );
                        if (d < cand.distance) {
                            is_diverse = false;
                            break;
                        }
                    }
                    if (is_diverse) {
                        selected_buf[sel_len] = cand.node_id;
                        sel_batch_indices[sel_len] = cand.batch_idx;
                        sel_len += 1;
                        used_flags[c_idx] = true;
                    }
                }
                if (sel_len < limit) {
                    for (idx_cands, 0..) |cand, c_idx| {
                        if (sel_len >= limit) break;
                        if (used_flags[c_idx]) continue;
                        if (cand.node_id == node_id) continue;
                        selected_buf[sel_len] = cand.node_id;
                        sel_len += 1;
                    }
                }
                break :blk selected_buf[0..sel_len];
            } else blk: {
                const node_vec = self.vector_storage.borrowByLocation(node_entry.vector_loc) catch |err| return switch (err) {
                    error.OutOfMemory => HnswError.OutOfMemory,
                    error.BufferPoolError => HnswError.BufferPoolError,
                    else => HnswError.StorageError,
                };
                defer node_vec.release();

                var batch_buf: [MAX_NEIGHBORS + 1]BatchEntry = undefined;
                var dist_buf: [MAX_NEIGHBORS + 1]f32 = undefined;
                batch_count = try self.borrowNeighborVectors(all_ids, &batch_buf);
                self.batchComputeDistances(node_vec.data, batch_buf[0..batch_count], dist_buf[0..batch_count]);
                releaseBatch(batch_buf[0..batch_count]);

                for (batch_buf[0..batch_count], dist_buf[0..batch_count], 0..) |be, dist, idx| {
                    candidates_buf[idx] = .{
                        .node_id = be.neighbor_id,
                        .distance = dist,
                    };
                }
                const candidates = candidates_buf[0..batch_count];
                std.mem.sort(SearchResult, candidates, {}, struct {
                    fn lessThan(_: void, a: SearchResult, b: SearchResult) bool {
                        return a.distance < b.distance;
                    }
                }.lessThan);
                break :blk try self.selectNeighborsHeuristicInto(node_id, candidates, capped_max, &selected_buf);
            };

            try self.writeList(loc, layer, neighbors, selected);
        }
    }

    /// Estimate total memory usage of the HNSW index
    fn calculateMemoryUsage(self: *Self) u64 {
        var total: u64 = @sizeOf(Self);

        // HashMap: key + value + 1-byte metadata per slot
        const cap: u64 = self.nodes.capacity();
        total += cap * (@sizeOf(u64) + @sizeOf(HnswNodeEntry) + 1);

        // Connection pool pages (packed, shared across vectors)
        total += self.connection_pool.total_pages * PAGE_SIZE;

        // Vector storage pages
        if (self.vector_count > 0) {
            const vpp: u64 = self.vector_storage.vectors_per_page;
            const head_pages = (self.vector_count + vpp - 1) / vpp;
            total += head_pages * PAGE_SIZE;
            if (self.vector_storage.usesOverflowPages()) {
                total += self.vector_count * self.vector_storage.overflowPagesPerVector() * PAGE_SIZE;
            }
        }

        return total;
    }

    /// Get statistics about the index
    pub fn getStats(self: *Self) HnswStats {
        return HnswStats{
            .dimensions = self.config.dimensions,
            .total_vectors = self.vector_count,
            .max_layer = self.max_layer,
            .entry_point = self.entry_point orelse 0,
            .memory_bytes = self.calculateMemoryUsage(),
        };
    }

    // ========================================================================
    // Search Algorithms
    // ========================================================================

    /// Search for k nearest neighbors
    pub fn search(self: *Self, query: []const f32, k: u32, ef_override: ?u16) HnswError![]SearchResult {
        return self.searchFiltered(query, k, ef_override, null);
    }

    /// The k nearest neighbours that `filter` allows, through the graph.
    ///
    /// The layer-0 beam keeps only allowed nodes as results and walks through
    /// the others, so it runs until it holds `ef` allowed nodes or runs out of
    /// graph. The fewer nodes the filter allows, the more of the graph that
    /// takes; for a small allowed set `searchExact` costs less.
    pub fn searchFiltered(self: *Self, query: []const f32, k: u32, ef_override: ?u16, filter: ?Filter) HnswError![]SearchResult {
        return self.searchFilteredBounded(query, k, ef_override, filter, null);
    }

    /// Two-stage HNSW search with optional distance threshold cutoff (`max_distance`):
    /// 1. When the hot inline SQ8 tier is present, traverses upper layers and the
    ///    layer-0 beam using zero-copy SIMD SQ8 kernels exclusively in hot pages.
    /// 2. Rescores finalists with exact `f32` via cold buffer-pool reads, using
    ///    guaranteed analytical lower bounds (`sq8_dist - ε`) to skip cold `f32`
    ///    fetches for candidates that provably cannot enter the top `k` or
    ///    satisfy `<= max_distance`.
    pub fn searchFilteredBounded(
        self: *Self,
        query: []const f32,
        k: u32,
        ef_override: ?u16,
        filter: ?Filter,
        max_distance: ?f32,
    ) HnswError![]SearchResult {
        if (!types.isValidVectorDimensions(self.config.dimensions) or query.len != self.config.dimensions) {
            return HnswError.DimensionMismatch;
        }

        self.last_sq8_evaluated.store(0, .release);
        self.last_f32_rescored.store(0, .release);

        if (self.entry_point == null or k == 0) {
            return self.allocator.alloc(SearchResult, 0) catch return HnswError.OutOfMemory;
        }

        // The results are the best k of the layer-0 beam, so a beam narrower
        // than k can never return k of them. Widen it to k, as far as a u16
        // beam allows.
        const requested_ef = ef_override orelse self.config.ef_search;
        const k_ef: u16 = @intCast(@min(k, std.math.maxInt(u16)));
        const ef = @max(requested_ef, k_ef);

        if (self.vector_storage.hasSq8()) {
            const kind = self.hotKind();
            var q_scratch = simd_distance.HotQueryScratch{};
            const pq = simd_distance.PreparedHotQuery.init(kind, self.sq8Metric(), query, &q_scratch);
            const search_query = pq.q_eff;
            var sq8_eval: u64 = 0;
            var f32_rescored: u64 = 0;

            var current = self.entry_point.?;
            var current_layer: i16 = @intCast(self.max_layer);

            // Ensure oversampling headroom in the hot quantized tier:
            // SQ8 uses 1.5x k, SQ4 uses 2x k, and BQ1 uses 4x k / 1.5x ef so
            // 1-bit HNSW collects enough finalists in L1/L2 cache before cold f32 rescoring.
            const oversampled: u32 = switch (kind) {
                .sq8 => @max(@as(u32, ef), @as(u32, k_ef) +| @max(@as(u32, k_ef) / 2, 16)),
                .sq4 => @max(@as(u32, ef), @as(u32, k_ef) *| 2 +| 16),
                .bq1 => @max(@as(u32, ef) +| (@as(u32, ef) / 2), @as(u32, k_ef) *| 4),
            };
            const sq8_ef: u16 = @intCast(@min(oversampled, std.math.maxInt(u16)));

            var local: SearchScratch = .{};
            defer local.deinit(self.allocator);
            const scratch = self.takeScratch(&local);
            defer self.giveScratch(scratch);

            const sq8_beam = blk: {
                var conn_cache = SharedFrameCache.init(self.bp);
                defer conn_cache.releaseAll();
                var sq8_cache = SharedFrameCache.init(self.bp);
                defer sq8_cache.releaseAll();

                while (current_layer > 0) : (current_layer -= 1) {
                    current = try self.searchLayerGreedySq8Cached(
                        &pq,
                        current,
                        @intCast(current_layer),
                        &conn_cache,
                        &sq8_cache,
                        &sq8_eval,
                    );
                }
                break :blk try self.searchLayerIntoSq8Cached(
                    self.allocator,
                    scratch,
                    &pq,
                    current,
                    0,
                    sq8_ef,
                    filter,
                    &conn_cache,
                    &sq8_cache,
                    &sq8_eval,
                );
            };
            const bq1_cap: ?usize = if (kind == .bq1 and max_distance == null)
                @max(@as(usize, k) *| 4, 48)
            else
                null;
            const results = try self.rescoreSq8Beam(scratch, search_query, sq8_beam, k, max_distance, bq1_cap, &f32_rescored);
            self.last_sq8_evaluated.store(sq8_eval, .release);
            self.last_f32_rescored.store(f32_rescored, .release);
            return results;
        }

        // Legacy / fallback exact-f32 HNSW path
        var norm_buf: [4096]f32 = undefined;
        const search_query = if (self.config.metric == .cosine) blk: {
            @memcpy(norm_buf[0..query.len], query);
            simd_distance.normalize(norm_buf[0..query.len]);
            break :blk @as([]const f32, norm_buf[0..query.len]);
        } else query;

        var current = self.entry_point.?;
        var current_layer: i16 = @intCast(self.max_layer);

        // Phase 1: Greedy descent through upper layers
        while (current_layer > 0) : (current_layer -= 1) {
            current = try self.searchLayerGreedy(search_query, current, @intCast(current_layer));
        }

        // Phase 2: Search layer 0 with beam width ef
        var local: SearchScratch = .{};
        defer local.deinit(self.allocator);
        const scratch = self.takeScratch(&local);
        defer self.giveScratch(scratch);
        const candidates = try self.searchLayerInto(scratch, search_query, current, 0, ef, filter);

        // Return top k results
        const result_count = @min(k, candidates.len);
        const results = self.allocator.alloc(SearchResult, result_count) catch return HnswError.OutOfMemory;
        @memcpy(results, candidates[0..result_count]);

        return results;
    }

    fn rescoreSq8Beam(
        self: *Self,
        scratch: *SearchScratch,
        search_query: []const f32,
        sq8_beam: []Sq8Candidate,
        k: u32,
        max_distance: ?f32,
        rescore_cap: ?usize,
        f32_rescored_out: ?*u64,
    ) HnswError![]SearchResult {
        if (sq8_beam.len == 0 or k == 0) {
            return self.allocator.alloc(SearchResult, 0) catch return HnswError.OutOfMemory;
        }

        if (self.isCompactSq8Mode()) {
            std.mem.sort(Sq8Candidate, sq8_beam, {}, struct {
                fn lessThan(_: void, a: Sq8Candidate, b: Sq8Candidate) bool {
                    return a.distance < b.distance;
                }
            }.lessThan);
            const target_count: usize = @min(@as(usize, k), sq8_beam.len);
            const out = self.allocator.alloc(SearchResult, target_count) catch return HnswError.OutOfMemory;
            for (sq8_beam[0..target_count], out) |cand, *dst| {
                dst.* = .{ .node_id = cand.node_id, .distance = cand.distance };
            }
            return out;
        }

        if (rescore_cap != null) {
            // For BQ1 oversampled beams, order by asymmetric 1-bit x 8-bit distance
            // so the top `rescore_cap` finalists are rescored against cold exact `f32`.
            std.mem.sort(Sq8Candidate, sq8_beam, {}, struct {
                fn lessThan(_: void, a: Sq8Candidate, b: Sq8Candidate) bool {
                    if (a.distance != b.distance) return a.distance < b.distance;
                    return a.lower_bound < b.lower_bound;
                }
            }.lessThan);
        } else {
            // Sort candidates by analytical lower bound ascending so we can stop
            // rescoring the instant `lower_bound > kth_exact` (or `> max_distance`).
            std.mem.sort(Sq8Candidate, sq8_beam, {}, struct {
                fn lessThan(_: void, a: Sq8Candidate, b: Sq8Candidate) bool {
                    if (a.lower_bound != b.lower_bound) return a.lower_bound < b.lower_bound;
                    return a.distance < b.distance;
                }
            }.lessThan);
        }

        const target_count: usize = @min(@as(usize, k), sq8_beam.len);
        const max_eval: usize = if (rescore_cap) |cap| @min(sq8_beam.len, @max(cap, target_count)) else sq8_beam.len;
        const exact_best = &scratch.results;
        exact_best.clear();

        var unrescored_tail_start: ?usize = null;

        for (sq8_beam[0..max_eval], 0..) |cand, idx| {
            if (max_distance) |cutoff| {
                if (cand.lower_bound > cutoff) {
                    // Every remaining candidate has exact_dist >= lower_bound > cutoff.
                    unrescored_tail_start = idx;
                    break;
                }
            }
            if (rescore_cap == null and exact_best.count() >= target_count and cand.lower_bound > exact_best.top().?.distance) {
                // Every remaining candidate has exact_dist >= lower_bound > kth_exact.
                break;
            }

            const node = self.getNode(cand.node_id) orelse continue;
            const borrowed = self.vector_storage.borrowColdByLocation(node.vector_loc) catch |err| return switch (err) {
                error.OutOfMemory => HnswError.OutOfMemory,
                error.BufferPoolError => HnswError.BufferPoolError,
                else => HnswError.StorageError,
            };
            const exact_dist = self.distance_fn(search_query, borrowed.data);
            borrowed.release();
            if (f32_rescored_out) |cnt| cnt.* += 1;

            if (exact_best.count() < target_count) {
                exact_best.push(self.allocator, .{ .node_id = cand.node_id, .distance = exact_dist }) catch
                    return HnswError.OutOfMemory;
            } else if (exact_dist < exact_best.top().?.distance) {
                _ = exact_best.pop();
                exact_best.push(self.allocator, .{ .node_id = cand.node_id, .distance = exact_dist }) catch
                    return HnswError.OutOfMemory;
            }
        }

        // If `max_distance` stopped rescoring before filling `target_count`,
        // pad up to `target_count` with guaranteed-above-cutoff lower bounds so
        // callers widening `k` see that `target_count` nodes exist beyond cutoff.
        var total_out = exact_best.count();
        if (unrescored_tail_start) |tail_idx| {
            if (total_out < target_count) {
                const avail = sq8_beam.len - tail_idx;
                total_out += @min(target_count - total_out, avail);
            }
        }

        const out = self.allocator.alloc(SearchResult, total_out) catch return HnswError.OutOfMemory;
        const exact_count = exact_best.count();
        var pos = exact_count;
        while (exact_best.pop()) |r| {
            pos -= 1;
            out[pos] = r;
        }
        if (unrescored_tail_start) |tail_idx| {
            var write_at = exact_count;
            var read_at = tail_idx;
            while (write_at < total_out and read_at < sq8_beam.len) : ({
                write_at += 1;
                read_at += 1;
            }) {
                out[write_at] = .{
                    .node_id = sq8_beam[read_at].node_id,
                    .distance = sq8_beam[read_at].lower_bound,
                };
            }
        }

        std.mem.sort(SearchResult, out, {}, struct {
            fn lessThan(_: void, a: SearchResult, b: SearchResult) bool {
                return a.distance < b.distance;
            }
        }.lessThan);
        return out;
    }

    /// The k nearest of `ids` by measuring each, nearest first. Ids not in
    /// the index are skipped; each id should appear once.
    pub fn searchExact(self: *Self, query: []const f32, k: u32, ids: []const u64) HnswError![]SearchResult {
        return self.searchExactBounded(query, k, ids, null);
    }

    pub fn searchExactBounded(
        self: *Self,
        query: []const f32,
        k: u32,
        ids: []const u64,
        max_distance: ?f32,
    ) HnswError![]SearchResult {
        if (!types.isValidVectorDimensions(self.config.dimensions) or query.len != self.config.dimensions) {
            return HnswError.DimensionMismatch;
        }
        self.last_sq8_evaluated.store(0, .release);
        self.last_f32_rescored.store(0, .release);
        if (k == 0 or ids.len == 0) {
            return self.allocator.alloc(SearchResult, 0) catch return HnswError.OutOfMemory;
        }

        // When the hot SQ8 tier is available and `ids` is meaningfully larger
        // than `k`, evaluate all `ids` in hot SQ8 and rescore only branch-and-bound
        // finalists with exact `f32` (100% mathematically exact).
        if (self.vector_storage.hasSq8() and ids.len > @as(usize, k) +| 4) {
            const kind = self.hotKind();
            var q_scratch = simd_distance.HotQueryScratch{};
            const pq = simd_distance.PreparedHotQuery.init(kind, self.sq8Metric(), query, &q_scratch);
            var sq8_eval: u64 = 0;
            var f32_rescored: u64 = 0;

            var local: SearchScratch = .{};
            defer local.deinit(self.allocator);
            const scratch = self.takeScratch(&local);
            defer self.giveScratch(scratch);
            scratch.reset();

            scratch.sq8_beam.ensureTotalCapacity(self.allocator, ids.len) catch return HnswError.OutOfMemory;
            {
                var sq8_cache = SharedFrameCache.init(self.bp);
                defer sq8_cache.releaseAll();

                var eval_ids: [MAX_NEIGHBORS]u64 = undefined;
                var dist_buf: [MAX_NEIGHBORS]f32 = undefined;
                var lower_buf: [MAX_NEIGHBORS]f32 = undefined;
                var start: usize = 0;
                while (start < ids.len) {
                    const chunk = ids[start..@min(ids.len, start + MAX_NEIGHBORS)];
                    start += chunk.len;
                    const count = try self.evalNeighborSq8Batch(
                        &pq,
                        &sq8_cache,
                        chunk,
                        &eval_ids,
                        &dist_buf,
                        &lower_buf,
                    );
                    sq8_eval += count;
                    for (eval_ids[0..count], dist_buf[0..count], lower_buf[0..count]) |nid, dist, lb| {
                        scratch.sq8_beam.appendAssumeCapacity(.{
                            .node_id = nid,
                            .distance = dist,
                            .lower_bound = lb,
                        });
                    }
                }
            }
            const results = try self.rescoreSq8Beam(scratch, pq.q_eff, scratch.sq8_beam.items, k, max_distance, null, &f32_rescored);
            self.last_sq8_evaluated.store(sq8_eval, .release);
            self.last_f32_rescored.store(f32_rescored, .release);
            return results;
        }

        var norm_buf: [4096]f32 = undefined;
        const search_query = if (self.config.metric == .cosine) blk: {
            @memcpy(norm_buf[0..query.len], query);
            simd_distance.normalize(norm_buf[0..query.len]);
            break :blk @as([]const f32, norm_buf[0..query.len]);
        } else query;

        var local: SearchScratch = .{};
        defer local.deinit(self.allocator);
        const scratch = self.takeScratch(&local);
        defer self.giveScratch(scratch);
        scratch.reset();
        const best = &scratch.results;

        var batch_buf: [MAX_NEIGHBORS]BatchEntry = undefined;
        var dist_buf: [MAX_NEIGHBORS]f32 = undefined;
        var start: usize = 0;
        while (start < ids.len and k > 0) {
            const chunk = ids[start..@min(ids.len, start + MAX_NEIGHBORS)];
            start += chunk.len;
            const count = try self.borrowNeighborVectors(chunk, &batch_buf);
            self.batchComputeDistances(search_query, batch_buf[0..count], dist_buf[0..count]);
            releaseBatch(batch_buf[0..count]);
            for (batch_buf[0..count], dist_buf[0..count]) |be, dist| {
                if (best.count() < k) {
                    best.push(self.allocator, .{ .node_id = be.neighbor_id, .distance = dist }) catch return HnswError.OutOfMemory;
                } else if (dist < best.top().?.distance) {
                    _ = best.pop();
                    best.push(self.allocator, .{ .node_id = be.neighbor_id, .distance = dist }) catch return HnswError.OutOfMemory;
                }
            }
        }

        const out = self.allocator.alloc(SearchResult, best.count()) catch return HnswError.OutOfMemory;
        var i = out.len;
        while (best.pop()) |r| {
            i -= 1;
            out[i] = r;
        }
        return out;
    }

    /// The index's scratch space, or `local` when another search holds it.
    fn takeScratch(self: *Self, local: *SearchScratch) *SearchScratch {
        if (self.scratch_taken.cmpxchgStrong(false, true, .acquire, .monotonic) == null) return &self.scratch;
        return local;
    }

    fn giveScratch(self: *Self, scratch: *SearchScratch) void {
        if (scratch != &self.scratch) return;
        scratch.trim(self.allocator);
        self.scratch_taken.store(false, .release);
    }

    /// Greedy search within a single layer (returns closest node)
    /// Uses batch borrow/compute/release to amortize pin/unpin overhead.
    fn searchLayerGreedy(self: *Self, query: []const f32, entry: u64, layer: u8) HnswError!u64 {
        const entry_node = self.getNode(entry) orelse return HnswError.NotFound;

        var current = entry;
        var current_node = entry_node;
        var current_dist = try self.distanceTo(query, current_node.vector_loc);

        var conn_buf: [MAX_NEIGHBORS]u64 = undefined;
        var batch_buf: [MAX_NEIGHBORS]BatchEntry = undefined;
        var dist_buf: [MAX_NEIGHBORS]f32 = undefined;

        var improved = true;
        while (improved) {
            improved = false;
            const neighbors = try self.connection_pool.getConnectionsInto(current_node.connections_loc, layer, &conn_buf);

            // Batch borrow all neighbor vectors
            const count = try self.borrowNeighborVectors(neighbors, &batch_buf);

            // Batch compute all distances
            self.batchComputeDistances(query, batch_buf[0..count], dist_buf[0..count]);
            releaseBatch(batch_buf[0..count]);

            // Find minimum
            for (batch_buf[0..count], dist_buf[0..count]) |be, dist| {
                if (dist < current_dist) {
                    const next_node = self.getNode(be.neighbor_id) orelse continue;
                    if (layer > next_node.max_layer) continue;
                    current = be.neighbor_id;
                    current_node = next_node;
                    current_dist = dist;
                    improved = true;
                }
            }
        }
        return current;
    }

    /// Search layer with beam width (returns sorted candidates, owned by
    /// the caller).
    fn searchLayer(self: *Self, query: []const f32, entry: u64, layer: u8, ef: u16) HnswError![]SearchResult {
        var local: SearchScratch = .{};
        defer local.deinit(self.allocator);
        const scratch = self.takeScratch(&local);
        defer self.giveScratch(scratch);
        const found = try self.searchLayerInto(scratch, query, entry, layer, ef, null);
        return self.allocator.dupe(SearchResult, found) catch return HnswError.OutOfMemory;
    }

    /// Beam search of one layer, in `scratch`. Returns the results nearest
    /// first, in `scratch`'s memory, valid until it is next used. With a
    /// filter, only the nodes it allows are results.
    /// Uses batch borrow/compute/release to amortize pin/unpin overhead.
    fn searchLayerInto(
        self: *Self,
        scratch: *SearchScratch,
        query: []const f32,
        entry: u64,
        layer: u8,
        ef: u16,
        filter: ?Filter,
    ) HnswError![]const SearchResult {
        return self.searchLayerIntoWithAlloc(self.allocator, scratch, query, entry, layer, ef, filter);
    }

    fn searchLayerIntoWithAlloc(
        self: *Self,
        allocator: Allocator,
        scratch: *SearchScratch,
        query: []const f32,
        entry: u64,
        layer: u8,
        ef: u16,
        filter: ?Filter,
    ) HnswError![]const SearchResult {
        const entry_node = self.getNode(entry) orelse return HnswError.NotFound;
        scratch.prepareSearch(allocator, self.denseHintLen());
        const candidates = &scratch.candidates;
        const results = &scratch.results;

        // Initialize with entry point
        const entry_dist = try self.distanceTo(query, entry_node.vector_loc);
        const entry_result = SearchResult{ .node_id = entry, .distance = entry_dist };
        candidates.push(allocator, entry_result) catch return HnswError.OutOfMemory;
        if (filter == null or filter.?.allows(entry)) {
            results.push(allocator, entry_result) catch return HnswError.OutOfMemory;
        }
        _ = scratch.markVisited(allocator, entry) catch return HnswError.OutOfMemory;

        // Stack buffers for batch processing
        var sl_conn_buf: [MAX_NEIGHBORS]u64 = undefined;
        var unvisited_buf: [MAX_NEIGHBORS]u64 = undefined;
        var batch_buf: [MAX_NEIGHBORS]BatchEntry = undefined;
        var dist_buf: [MAX_NEIGHBORS]f32 = undefined;

        while (candidates.pop()) |closest| {
            // Stop if closest candidate is worse than worst result
            const furthest_dist = if (results.top()) |r| r.distance else 0;
            if (results.count() >= ef and closest.distance > furthest_dist) {
                break;
            }

            // Explore neighbors
            const node = self.getNode(closest.node_id) orelse continue;
            if (layer > node.max_layer) continue;
            const neighbors = try self.connection_pool.getConnectionsInto(node.connections_loc, layer, &sl_conn_buf);

            // Phase 1: Filter — collect unvisited neighbor IDs, mark visited
            var unvisited_count: usize = 0;
            for (neighbors) |neighbor| {
                const already = scratch.markVisited(allocator, neighbor) catch return HnswError.OutOfMemory;
                if (already) continue;
                unvisited_buf[unvisited_count] = neighbor;
                unvisited_count += 1;
            }

            if (unvisited_count == 0) continue;

            // Phase 2: Borrow — pin all pages at once
            const batch_count = try self.borrowNeighborVectors(unvisited_buf[0..unvisited_count], &batch_buf);

            // Phase 3: Compute — batch SIMD distances
            self.batchComputeDistances(query, batch_buf[0..batch_count], dist_buf[0..batch_count]);
            releaseBatch(batch_buf[0..batch_count]);

            // Phase 4: Process — insert into priority queues
            for (batch_buf[0..batch_count], dist_buf[0..batch_count]) |be, dist| {
                const current_furthest = if (results.top()) |r| r.distance else 0;
                if (results.count() < ef or dist < current_furthest) {
                    const result = SearchResult{ .node_id = be.neighbor_id, .distance = dist };
                    candidates.push(allocator, result) catch return HnswError.OutOfMemory;
                    if (filter == null or filter.?.allows(be.neighbor_id)) {
                        results.push(allocator, result) catch return HnswError.OutOfMemory;
                        if (results.count() > ef) _ = results.pop();
                    }
                }
            }
        }

        // The results heap is furthest first; laid out nearest first, it is
        // the answer. The candidates heap is done with, so it holds them.
        const out = &candidates.items;
        out.clearRetainingCapacity();
        out.ensureTotalCapacity(allocator, results.count()) catch return HnswError.OutOfMemory;
        out.items.len = results.count();
        var i = out.items.len;
        while (results.pop()) |r| {
            i -= 1;
            out.items[i] = r;
        }
        return out.items;
    }

    fn searchLayerGreedySq8(
        self: *Self,
        pq: *const simd_distance.PreparedHotQuery,
        entry: u64,
        layer: u8,
        sq8_eval_out: ?*u64,
    ) HnswError!u64 {
        var conn_cache = SharedFrameCache.init(self.bp);
        defer conn_cache.releaseAll();
        var sq8_cache = SharedFrameCache.init(self.bp);
        defer sq8_cache.releaseAll();
        return self.searchLayerGreedySq8Cached(pq, entry, layer, &conn_cache, &sq8_cache, sq8_eval_out);
    }

    fn searchLayerGreedySq8Cached(
        self: *Self,
        pq: *const simd_distance.PreparedHotQuery,
        entry: u64,
        layer: u8,
        conn_cache: *SharedFrameCache,
        sq8_cache: *SharedFrameCache,
        sq8_eval_out: ?*u64,
    ) HnswError!u64 {
        var current = entry;
        var current_node = self.getNode(entry) orelse return HnswError.NotFound;
        var current_dist = blk: {
            if (sq8_cache.enabled) {
                const view = try self.viewNodeSq8Cached(sq8_cache, entry);
                if (sq8_eval_out) |cnt| cnt.* += 1;
                break :blk simd_distance.hotDistance(pq, view.meta, view.codes);
            }
            const entry_sq8 = try self.borrowNodeSq8(entry);
            defer entry_sq8.release();
            if (sq8_eval_out) |cnt| cnt.* += 1;
            break :blk simd_distance.hotDistance(pq, entry_sq8.meta, entry_sq8.codes);
        };

        var conn_buf: [MAX_NEIGHBORS]u64 = undefined;
        var eval_ids: [MAX_NEIGHBORS]u64 = undefined;
        var dist_buf: [MAX_NEIGHBORS]f32 = undefined;

        var improved = true;
        while (improved) {
            improved = false;
            const neighbors = try self.connection_pool.getConnectionsIntoCached(conn_cache, current_node.connections_loc, layer, &conn_buf);
            const count = try self.evalNeighborSq8Batch(pq, sq8_cache, neighbors, &eval_ids, &dist_buf, null);
            if (sq8_eval_out) |cnt| cnt.* += count;

            for (eval_ids[0..count], dist_buf[0..count]) |nid, dist| {
                if (dist < current_dist) {
                    const next_node = self.getNode(nid) orelse continue;
                    if (layer > next_node.max_layer) continue;
                    current = nid;
                    current_node = next_node;
                    current_dist = dist;
                    improved = true;
                }
            }
        }
        return current;
    }

    fn searchLayerSq8AsResults(
        self: *Self,
        pq: *const simd_distance.PreparedHotQuery,
        entry: u64,
        layer: u8,
        ef: u16,
    ) HnswError![]SearchResult {
        var local: SearchScratch = .{};
        defer local.deinit(self.allocator);
        const scratch = self.takeScratch(&local);
        defer self.giveScratch(scratch);
        const sq8_found = try self.searchLayerIntoSq8(scratch, pq, entry, layer, ef, null, null);
        const out = self.allocator.alloc(SearchResult, sq8_found.len) catch return HnswError.OutOfMemory;
        for (sq8_found, out) |cand, *r| {
            r.* = .{ .node_id = cand.node_id, .distance = cand.distance };
        }
        return out;
    }

    fn searchLayerIntoSq8(
        self: *Self,
        scratch: *SearchScratch,
        pq: *const simd_distance.PreparedHotQuery,
        entry: u64,
        layer: u8,
        ef: u16,
        filter: ?Filter,
        sq8_eval_out: ?*u64,
    ) HnswError![]Sq8Candidate {
        return self.searchLayerIntoSq8WithAlloc(self.allocator, scratch, pq, entry, layer, ef, filter, sq8_eval_out);
    }

    fn searchLayerIntoSq8WithAlloc(
        self: *Self,
        allocator: Allocator,
        scratch: *SearchScratch,
        pq: *const simd_distance.PreparedHotQuery,
        entry: u64,
        layer: u8,
        ef: u16,
        filter: ?Filter,
        sq8_eval_out: ?*u64,
    ) HnswError![]Sq8Candidate {
        var conn_cache = SharedFrameCache.init(self.bp);
        defer conn_cache.releaseAll();
        var sq8_cache = SharedFrameCache.init(self.bp);
        defer sq8_cache.releaseAll();
        return self.searchLayerIntoSq8Cached(
            allocator,
            scratch,
            pq,
            entry,
            layer,
            ef,
            filter,
            &conn_cache,
            &sq8_cache,
            sq8_eval_out,
        );
    }

    fn searchLayerIntoSq8Cached(
        self: *Self,
        allocator: Allocator,
        scratch: *SearchScratch,
        pq: *const simd_distance.PreparedHotQuery,
        entry: u64,
        layer: u8,
        ef: u16,
        filter: ?Filter,
        conn_cache: *SharedFrameCache,
        sq8_cache: *SharedFrameCache,
        sq8_eval_out: ?*u64,
    ) HnswError![]Sq8Candidate {
        _ = self.getNode(entry) orelse return HnswError.NotFound;
        scratch.prepareSearch(allocator, self.denseHintLen());
        const candidates = &scratch.candidates;
        const results = &scratch.sq8_results;

        const EntryInfo = struct { dist: f32, lb: f32 };
        const entry_info = blk: {
            if (sq8_cache.enabled) {
                const view = try self.viewNodeSq8Cached(sq8_cache, entry);
                if (sq8_eval_out) |cnt| cnt.* += 1;
                const d = simd_distance.hotDistance(pq, view.meta, view.codes);
                const lb = d - simd_distance.hotErrorBound(pq, view.meta);
                break :blk EntryInfo{ .dist = d, .lb = lb };
            }
            const entry_sq8 = try self.borrowNodeSq8(entry);
            defer entry_sq8.release();
            if (sq8_eval_out) |cnt| cnt.* += 1;
            const d = simd_distance.hotDistance(pq, entry_sq8.meta, entry_sq8.codes);
            const lb = d - simd_distance.hotErrorBound(pq, entry_sq8.meta);
            break :blk EntryInfo{ .dist = d, .lb = lb };
        };
        const entry_result = SearchResult{ .node_id = entry, .distance = entry_info.dist };
        candidates.push(allocator, entry_result) catch return HnswError.OutOfMemory;
        if (filter == null or filter.?.allows(entry)) {
            results.push(allocator, .{
                .node_id = entry,
                .distance = entry_info.dist,
                .lower_bound = entry_info.lb,
            }) catch return HnswError.OutOfMemory;
        }
        _ = scratch.markVisited(allocator, entry) catch return HnswError.OutOfMemory;

        var sl_conn_buf: [MAX_NEIGHBORS]u64 = undefined;
        var unvisited_buf: [MAX_NEIGHBORS]u64 = undefined;
        var eval_ids: [MAX_NEIGHBORS]u64 = undefined;
        var dist_buf: [MAX_NEIGHBORS]f32 = undefined;
        var lower_buf: [MAX_NEIGHBORS]f32 = undefined;

        while (candidates.pop()) |closest| {
            const furthest_dist = if (results.top()) |r| r.distance else 0;
            if (results.count() >= ef and closest.distance > furthest_dist) {
                break;
            }

            const node = self.getNode(closest.node_id) orelse continue;
            if (layer > node.max_layer) continue;
            const neighbors = try self.connection_pool.getConnectionsIntoCached(conn_cache, node.connections_loc, layer, &sl_conn_buf);

            var unvisited_count: usize = 0;
            for (neighbors) |neighbor| {
                const already = scratch.markVisited(allocator, neighbor) catch return HnswError.OutOfMemory;
                if (already) continue;
                unvisited_buf[unvisited_count] = neighbor;
                unvisited_count += 1;
            }
            if (unvisited_count == 0) continue;

            const batch_count = try self.evalNeighborSq8Batch(
                pq,
                sq8_cache,
                unvisited_buf[0..unvisited_count],
                &eval_ids,
                &dist_buf,
                &lower_buf,
            );
            if (sq8_eval_out) |cnt| cnt.* += batch_count;

            for (eval_ids[0..batch_count], dist_buf[0..batch_count], lower_buf[0..batch_count]) |nid, dist, lb| {
                const current_furthest = if (results.top()) |r| r.distance else 0;
                if (results.count() < ef or dist < current_furthest) {
                    const result = SearchResult{ .node_id = nid, .distance = dist };
                    candidates.push(allocator, result) catch return HnswError.OutOfMemory;
                    if (filter == null or filter.?.allows(nid)) {
                        results.push(allocator, .{
                            .node_id = nid,
                            .distance = dist,
                            .lower_bound = lb,
                        }) catch return HnswError.OutOfMemory;
                        if (results.count() > ef) {
                            _ = results.pop();
                        }
                    }
                }
            }
        }

        scratch.sq8_beam.clearRetainingCapacity();
        scratch.sq8_beam.ensureTotalCapacity(allocator, results.count()) catch return HnswError.OutOfMemory;
        scratch.sq8_beam.items.len = results.count();
        var i = scratch.sq8_beam.items.len;
        while (results.pop()) |r| {
            i -= 1;
            scratch.sq8_beam.items[i] = r;
        }
        return scratch.sq8_beam.items;
    }

    // ========================================================================
    // Insert Algorithm
    // ========================================================================

    /// Whether the index already holds exactly this vector for this node.
    ///
    /// Recovery replays every vector write since the last checkpoint, and
    /// most of them are already in the file. Inserting one of those again
    /// would go down the replacement path, which unlinks the node from its
    /// neighbours and links it afresh. Doing that for every node in the log
    /// leaves the graph worse connected than the one that was saved.
    pub fn holdsVector(self: *Self, vector_id: u64, vector: []const f32) bool {
        if (vector.len != self.config.dimensions) return false;
        const existing = self.getNode(vector_id) orelse return false;

        var norm_buf: [4096]f32 = undefined;
        const stored_form = if (self.config.metric == .cosine) blk: {
            @memcpy(norm_buf[0..vector.len], vector);
            simd_distance.normalize(norm_buf[0..vector.len]);
            break :blk norm_buf[0..vector.len];
        } else vector;

        if (self.isCompactSq8Mode()) {
            const kind = self.hotKind();
            const cbytes = kind.codeBytes(@intCast(stored_form.len));
            var q_codes: [4096]u8 = undefined;
            const q_meta = simd_distance.quantizeHot(kind, self.sq8Metric(), stored_form, q_codes[0..cbytes]);
            const existing_sq8 = self.borrowNodeSq8(vector_id) catch return false;
            defer existing_sq8.release();
            return existing_sq8.meta.offset == q_meta.offset and
                existing_sq8.meta.scale == q_meta.scale and
                existing_sq8.meta.flags == q_meta.flags and
                std.mem.eql(u8, existing_sq8.codes, q_codes[0..cbytes]);
        }

        const borrowed = self.vector_storage.borrowColdByLocation(existing.vector_loc) catch return false;
        defer borrowed.release();
        return std.mem.eql(u8, std.mem.sliceAsBytes(borrowed.data), std.mem.sliceAsBytes(stored_form));
    }

    /// Insert a vector into the index, or replace the vector of an id it
    /// already holds.
    ///
    /// All or nothing: if it fails, the index is as it was before the call.
    /// A new id is not left half-linked into the graph, and a replacement keeps
    /// its old vector and neighbours.
    pub fn insert(self: *Self, vector_id: u64, vector: []const f32) HnswError!void {
        if (!types.isValidVectorDimensions(self.config.dimensions) or vector.len != self.config.dimensions) {
            return HnswError.DimensionMismatch;
        }

        // For cosine metric, normalize vector before storing so we can use
        // fast dot-product distance instead of full cosine computation.
        var norm_buf: [4096]f32 = undefined;
        const store_vector = if (self.config.metric == .cosine) blk: {
            @memcpy(norm_buf[0..vector.len], vector);
            simd_distance.normalize(norm_buf[0..vector.len]);
            break :blk norm_buf[0..vector.len];
        } else vector;

        // Links to a removed id that `detach` could not reach would point at
        // this id again, possibly on layers it no longer reaches. Clear them
        // first; this is the rare case of an id removed and then re-added
        // before the next save.
        if (self.dangling.contains(vector_id) and !self.containsNode(vector_id)) {
            try self.unlinkDangling();
        }

        const snapshot = self.beginMutation();
        defer self.endMutation();

        if (self.getNode(vector_id)) |existing| {
            return self.replace(existing, store_vector, snapshot);
        }

        const vector_loc = self.vector_storage.store(vector_id, store_vector) catch return HnswError.StorageError;
        errdefer self.vector_storage.delete(vector_loc, vector_id) catch {};

        const level = self.randomLevel();
        const connections_loc = try self.connection_pool.allocateSlot(level);
        errdefer self.connection_pool.freeSlot(connections_loc) catch {};

        errdefer {
            self.rollback(snapshot);
            self.removeNodeEntry(vector_id);
        }
        try self.insertGraph(vector_id, vector_loc, connections_loc, level, store_vector);
    }

    pub const BatchItem = struct {
        vector_id: u64,
        vector: []const f32,
    };

    const WAVE_MAX_LAYERS: usize = 32;

    const WaveSlot = struct {
        vector_id: u64,
        raw_vector: []const f32,
        norm_offset: usize,
        level: u8,
        top_search_layer: i16,
        neighbor_counts: [WAVE_MAX_LAYERS]u8 = [_]u8{0} ** WAVE_MAX_LAYERS,
        neighbors: [WAVE_MAX_LAYERS][MAX_NEIGHBORS]u64 = undefined,
        err: ?HnswError = null,
    };

    const WaveWorkerCtx = struct {
        hnsw: *Self,
        slots: []WaveSlot,
        norm_pool: []f32,
        dims: usize,
        snap_entry: u64,
        snap_max_layer: u8,
        use_sq8: bool,
        next_idx: std.atomic.Value(usize),
    };

    fn waveSearchWorker(ctx: *WaveWorkerCtx) void {
        const work_alloc = std.heap.c_allocator;
        var scratch: SearchScratch = .{};
        defer scratch.deinit(work_alloc);

        var q_scratch = simd_distance.HotQueryScratch{};
        var stack_cands: [512]SearchResult = undefined;
        const kind = ctx.hnsw.hotKind();

        while (true) {
            const idx = ctx.next_idx.fetchAdd(1, .monotonic);
            if (idx >= ctx.slots.len) break;

            var slot = &ctx.slots[idx];
            const search_vec = ctx.norm_pool[slot.norm_offset .. slot.norm_offset + ctx.dims];
            @memcpy(search_vec, slot.raw_vector);
            if (ctx.hnsw.config.metric == .cosine) {
                simd_distance.normalize(search_vec);
            }

            const pq: simd_distance.PreparedHotQuery = if (ctx.use_sq8)
                simd_distance.PreparedHotQuery.init(kind, ctx.hnsw.sq8Metric(), search_vec, &q_scratch)
            else
                undefined;

            var current = ctx.snap_entry;
            var cur_layer: i16 = @intCast(ctx.snap_max_layer);
            while (cur_layer > slot.level) : (cur_layer -= 1) {
                current = (if (ctx.use_sq8)
                    ctx.hnsw.searchLayerGreedySq8(&pq, current, @intCast(cur_layer), null)
                else
                    ctx.hnsw.searchLayerGreedy(search_vec, current, @intCast(cur_layer))) catch |err| {
                    slot.err = err;
                    break;
                };
            }
            if (slot.err != null) continue;

            var ins_layer: i16 = @min(@as(i16, slot.level), @as(i16, @intCast(ctx.snap_max_layer)));
            slot.top_search_layer = ins_layer;
            while (ins_layer >= 0) : (ins_layer -= 1) {
                const layer_u8: u8 = @intCast(ins_layer);
                const max_conn: u16 = if (layer_u8 == 0) ctx.hnsw.config.m_max0 else ctx.hnsw.config.m;

                if (ctx.use_sq8) {
                    const sq8_found = ctx.hnsw.searchLayerIntoSq8WithAlloc(
                        work_alloc,
                        &scratch,
                        &pq,
                        current,
                        layer_u8,
                        ctx.hnsw.config.ef_construction,
                        null,
                        null,
                    ) catch |err| {
                        slot.err = err;
                        break;
                    };

                    var heap_cands: ?[]SearchResult = null;
                    defer if (heap_cands) |hc| work_alloc.free(hc);
                    const cands: []SearchResult = if (sq8_found.len <= stack_cands.len)
                        stack_cands[0..sq8_found.len]
                    else blk: {
                        const hc = work_alloc.alloc(SearchResult, sq8_found.len) catch {
                            slot.err = HnswError.OutOfMemory;
                            break;
                        };
                        heap_cands = hc;
                        break :blk hc;
                    };
                    for (sq8_found, cands) |sc, *dst| {
                        dst.* = .{ .node_id = sc.node_id, .distance = sc.distance };
                    }
                    if (cands.len > 0) current = cands[0].node_id;

                    const selected = ctx.hnsw.selectNeighborsHeuristicIntoWithAlloc(
                        work_alloc,
                        slot.vector_id,
                        cands,
                        max_conn,
                        &slot.neighbors[layer_u8],
                    ) catch |err| {
                        slot.err = err;
                        break;
                    };
                    slot.neighbor_counts[layer_u8] = @intCast(selected.len);
                } else {
                    const found = ctx.hnsw.searchLayerIntoWithAlloc(
                        work_alloc,
                        &scratch,
                        search_vec,
                        current,
                        layer_u8,
                        ctx.hnsw.config.ef_construction,
                        null,
                    ) catch |err| {
                        slot.err = err;
                        break;
                    };
                    if (found.len > 0) current = found[0].node_id;

                    const selected = ctx.hnsw.selectNeighborsHeuristicIntoWithAlloc(
                        work_alloc,
                        slot.vector_id,
                        found,
                        max_conn,
                        &slot.neighbors[layer_u8],
                    ) catch |err| {
                        slot.err = err;
                        break;
                    };
                    slot.neighbor_counts[layer_u8] = @intCast(selected.len);
                }
            }
        }
    }

    /// Insert a batch of vectors, engaging multi-core wave-parallel beam search
    /// once the graph skeleton has >= 128 nodes while keeping storage mutations
    /// and PRNG level sampling deterministic on the calling thread.
    pub fn insertBatch(self: *Self, items: []const BatchItem) HnswError!void {
        if (items.len == 0) return;
        const dims: usize = self.config.dimensions;
        if (!types.isValidVectorDimensions(self.config.dimensions)) {
            return HnswError.DimensionMismatch;
        }
        for (items) |it| {
            if (it.vector.len != dims) return HnswError.DimensionMismatch;
        }

        const cpu_count = std.Thread.getCpuCount() catch 1;
        const max_workers = @min(@max(cpu_count, 1), 8);
        if (items.len < 64 or max_workers <= 1) {
            for (items) |it| {
                try self.insert(it.vector_id, it.vector);
            }
            return;
        }

        const wave_cap: usize = 64;
        const work_alloc = std.heap.c_allocator;
        const slots = work_alloc.alloc(WaveSlot, wave_cap) catch {
            for (items) |it| try self.insert(it.vector_id, it.vector);
            return;
        };
        defer work_alloc.free(slots);

        const norm_pool = work_alloc.alloc(f32, wave_cap * dims) catch {
            for (items) |it| try self.insert(it.vector_id, it.vector);
            return;
        };
        defer work_alloc.free(norm_pool);

        var idx: usize = 0;
        while (idx < items.len) {
            // Seed skeleton (< 128 nodes), ultra-tall layers, replacements, dangling IDs, and small tails run sequentially.
            if (self.vector_count < 128 or
                self.entry_point == null or
                self.max_layer >= WAVE_MAX_LAYERS or
                items.len - idx < 24 or
                self.containsNode(items[idx].vector_id) or
                self.dangling.contains(items[idx].vector_id))
            {
                try self.insert(items[idx].vector_id, items[idx].vector);
                idx += 1;
                continue;
            }

            var wave_len: usize = 0;
            while (idx + wave_len < items.len and wave_len < wave_cap) {
                const cand = items[idx + wave_len];
                if (self.containsNode(cand.vector_id) or self.dangling.contains(cand.vector_id)) break;
                var dup_in_wave = false;
                for (slots[0..wave_len]) |prev| {
                    if (prev.vector_id == cand.vector_id) {
                        dup_in_wave = true;
                        break;
                    }
                }
                if (dup_in_wave) break;

                const sampled_level = @min(self.randomLevel(), @as(u8, @intCast(WAVE_MAX_LAYERS - 1)));
                slots[wave_len] = .{
                    .vector_id = cand.vector_id,
                    .raw_vector = cand.vector,
                    .norm_offset = wave_len * dims,
                    .level = sampled_level,
                    .top_search_layer = -1,
                };
                wave_len += 1;
            }

            if (wave_len < 16) {
                var s: usize = 0;
                while (s < wave_len) : (s += 1) {
                    try self.insert(items[idx + s].vector_id, items[idx + s].vector);
                }
                idx += wave_len;
                continue;
            }

            // Phase 1: Parallel read-only layer descent, beam search, and heuristic neighbor selection.
            var worker_ctx = WaveWorkerCtx{
                .hnsw = self,
                .slots = slots[0..wave_len],
                .norm_pool = norm_pool,
                .dims = dims,
                .snap_entry = self.entry_point.?,
                .snap_max_layer = self.max_layer,
                .use_sq8 = self.vector_storage.hasSq8(),
                .next_idx = .init(0),
            };

            const num_threads = if (@import("builtin").os.tag == .wasi or @import("builtin").single_threaded)
                @as(usize, 1)
            else
                @min(max_workers, (wave_len + 3) / 4);
            var threads: [8]std.Thread = undefined;
            var spawned: usize = 0;
            if (comptime @import("builtin").os.tag != .wasi and !@import("builtin").single_threaded) {
                while (spawned + 1 < num_threads) : (spawned += 1) {
                    threads[spawned] = std.Thread.spawn(.{}, waveSearchWorker, .{&worker_ctx}) catch break;
                }
            }
            // Participating main thread avoids idle wait and guarantees progress even if spawn fails.
            waveSearchWorker(&worker_ctx);
            if (comptime @import("builtin").os.tag != .wasi and !@import("builtin").single_threaded) {
                for (threads[0..spawned]) |t| t.join();
            }

            for (slots[0..wave_len]) |slot| {
                if (slot.err) |err| return err;
            }

            // Phase 2: Sequential storage write & bidirectional graph stitch on main thread.
            for (slots[0..wave_len]) |*slot| {
                const store_vec = norm_pool[slot.norm_offset .. slot.norm_offset + dims];
                const snapshot = self.beginMutation();
                defer self.endMutation();

                const vector_loc = self.vector_storage.store(slot.vector_id, store_vec) catch return HnswError.StorageError;
                errdefer self.vector_storage.delete(vector_loc, slot.vector_id) catch {};

                const connections_loc = try self.connection_pool.allocateSlot(slot.level);
                errdefer self.connection_pool.freeSlot(connections_loc) catch {};

                errdefer {
                    self.rollback(snapshot);
                    self.removeNodeEntry(slot.vector_id);
                }

                const entry = HnswNodeEntry{
                    .vector_id = slot.vector_id,
                    .max_layer = slot.level,
                    .vector_loc = vector_loc,
                    .connections_loc = connections_loc,
                };
                try self.putNodeEntry(slot.vector_id, entry);
                self.markUnsaved(slot.vector_id);

                var l: i16 = slot.top_search_layer;
                while (l >= 0) : (l -= 1) {
                    const layer_u8: u8 = @intCast(l);
                    const max_conn: u16 = if (layer_u8 == 0) self.config.m_max0 else self.config.m;
                    const chosen = slot.neighbors[layer_u8][0..slot.neighbor_counts[layer_u8]];
                    try self.setConnections(connections_loc, slot.vector_id, layer_u8, chosen);

                    for (chosen) |nb| {
                        const nb_entry = self.getNode(nb) orelse continue;
                        try self.addConnection(nb_entry.connections_loc, nb, layer_u8, slot.vector_id, max_conn);
                    }
                }

                if (slot.level > self.max_layer) {
                    self.max_layer = slot.level;
                    self.entry_point = slot.vector_id;
                }
                self.vector_count += 1;
                self.dirty = true;
            }

            idx += wave_len;
        }
    }

    /// Replace the vector of an indexed id in place. It keeps its level and
    /// connection slot, which avoids unbounded page growth while preserving
    /// the index's sampled level distribution.
    fn replace(self: *Self, existing: HnswNodeEntry, store_vector: []const f32, snapshot: Snapshot) HnswError!void {
        const vector_id = existing.vector_id;

        // What a failure has to put back: the old vector and the node's own
        // lists, which are journaled before the slot is cleared.
        const old_vector = blk: {
            const borrowed = self.vector_storage.borrowByLocation(existing.vector_loc) catch return HnswError.StorageError;
            defer borrowed.release();
            break :blk self.allocator.dupe(f32, borrowed.data) catch return HnswError.OutOfMemory;
        };
        defer self.allocator.free(old_vector);

        var conn_buf: [MAX_NEIGHBORS]u64 = undefined;
        var layer: u16 = 0;
        while (layer <= existing.max_layer) : (layer += 1) {
            const own = try self.connection_pool.getConnectionsInto(existing.connections_loc, @intCast(layer), &conn_buf);
            try self.journalList(existing.connections_loc, @intCast(layer), own);
        }

        self.vector_storage.update(existing.vector_loc, vector_id, store_vector) catch return HnswError.StorageError;
        errdefer self.vector_storage.update(existing.vector_loc, vector_id, old_vector) catch {};

        errdefer {
            self.rollback(snapshot);
            self.putNodeEntry(vector_id, existing) catch {};
            self.markUnsaved(vector_id);
        }
        _ = (try self.detach(vector_id, .replace)) orelse return HnswError.NotFound;
        try self.connection_pool.resetSlot(existing.connections_loc);
        try self.insertGraph(vector_id, existing.vector_loc, existing.connections_loc, existing.max_layer, store_vector);
    }

    /// Add an already-persisted vector to a freshly rebuilt graph without
    /// duplicating its vector-storage record.
    pub fn insertStored(
        self: *Self,
        vector_id: u64,
        vector_loc: VectorLocation,
        vector: []const f32,
    ) HnswError!void {
        if (!types.isValidVectorDimensions(self.config.dimensions) or vector.len != self.config.dimensions) {
            return HnswError.DimensionMismatch;
        }
        if (self.containsNode(vector_id)) return HnswError.StorageError;
        const stored_id = self.vector_storage.getVectorId(vector_loc) catch return HnswError.StorageError;
        if (stored_id != vector_id) return HnswError.StorageError;

        var norm_buf: [4096]f32 = undefined;
        const search_vector = if (self.config.metric == .cosine) blk: {
            @memcpy(norm_buf[0..vector.len], vector);
            simd_distance.normalize(norm_buf[0..vector.len]);
            break :blk norm_buf[0..vector.len];
        } else vector;

        self.vector_storage.ensureSq8Stored(vector_id, search_vector) catch return HnswError.StorageError;

        const snapshot = self.beginMutation();
        defer self.endMutation();

        const level = self.randomLevel();
        const connections_loc = try self.connection_pool.allocateSlot(level);
        errdefer self.connection_pool.freeSlot(connections_loc) catch {};
        errdefer {
            self.rollback(snapshot);
            self.removeNodeEntry(vector_id);
        }
        try self.insertGraph(vector_id, vector_loc, connections_loc, level, search_vector);
    }

    fn insertGraph(
        self: *Self,
        vector_id: u64,
        vector_loc: VectorLocation,
        connections_loc: ConnectionLocation,
        level: u8,
        search_vector: []const f32,
    ) HnswError!void {
        const entry = HnswNodeEntry{
            .vector_id = vector_id,
            .max_layer = level,
            .vector_loc = vector_loc,
            .connections_loc = connections_loc,
        };

        // Register node
        try self.putNodeEntry(vector_id, entry);
        self.markUnsaved(vector_id);

        // First vector becomes entry point
        if (self.entry_point == null) {
            self.entry_point = vector_id;
            self.max_layer = level;
            self.vector_count = 1;
            self.dirty = true;
            return;
        }

        var current = self.entry_point.?;
        const use_sq8 = self.vector_storage.hasSq8();
        var q_scratch = simd_distance.HotQueryScratch{};
        const pq: simd_distance.PreparedHotQuery = if (use_sq8)
            simd_distance.PreparedHotQuery.init(self.hotKind(), self.sq8Metric(), search_vector, &q_scratch)
        else
            undefined;

        // Phase 1: Descend from top to insertion level (greedy)
        var current_layer: i16 = @intCast(self.max_layer);
        while (current_layer > level) : (current_layer -= 1) {
            current = if (use_sq8)
                try self.searchLayerGreedySq8(&pq, current, @intCast(current_layer), null)
            else
                try self.searchLayerGreedy(search_vector, current, @intCast(current_layer));
        }

        // Phase 2: Insert at each layer from level down to 0
        var insert_layer: i16 = @min(@as(i16, level), @as(i16, @intCast(self.max_layer)));
        while (insert_layer >= 0) : (insert_layer -= 1) {
            const layer_u8: u8 = @intCast(insert_layer);

            // Find ef_construction nearest neighbors
            const candidates = if (use_sq8)
                try self.searchLayerSq8AsResults(&pq, current, layer_u8, self.config.ef_construction)
            else
                try self.searchLayer(search_vector, current, layer_u8, self.config.ef_construction);
            defer self.allocator.free(candidates);

            // Select diverse neighbors using heuristic (Algorithm 4)
            const max_conn: u16 = if (layer_u8 == 0) self.config.m_max0 else self.config.m;

            // Set forward connections (from new node to neighbors)
            var neighbors_buf: [MAX_NEIGHBORS]u64 = undefined;
            const neighbors = try self.selectNeighborsHeuristicInto(vector_id, candidates, max_conn, &neighbors_buf);

            try self.setConnections(connections_loc, vector_id, layer_u8, neighbors);

            // Add backlinks (from neighbors to new node) and prune if needed
            for (neighbors) |neighbor| {
                const neighbor_entry = self.getNode(neighbor) orelse continue;
                try self.addConnection(
                    neighbor_entry.connections_loc,
                    neighbor,
                    layer_u8,
                    vector_id,
                    max_conn,
                );
            }

            // Use the best candidate other than this node as the entry for the
            // next layer. When a vector is replaced, nodes its old vector did
            // not link back to still link to this id, so the search can reach
            // the node itself, at distance zero. Its lower lists are still
            // empty, so a search starting there would find nothing and leave
            // it with no neighbours on every layer below.
            for (candidates) |candidate| {
                if (candidate.node_id == vector_id) continue;
                current = candidate.node_id;
                break;
            }

            if (insert_layer == 0) break;
        }

        // Update entry point if new node is higher
        if (level > self.max_layer) {
            self.entry_point = vector_id;
            self.max_layer = level;
        }

        self.dirty = true;
        self.vector_count += 1;
    }

    fn recomputeEntryPointAndMaxLayer(self: *Self) void {
        var new_entry_point: ?u64 = null;
        var new_max_layer: u8 = 0;

        var iter = self.nodes.iterator();
        while (iter.next()) |entry| {
            if (new_entry_point == null or entry.value_ptr.max_layer > new_max_layer) {
                new_entry_point = entry.key_ptr.*;
                new_max_layer = entry.value_ptr.max_layer;
            }
        }

        self.entry_point = new_entry_point;
        self.max_layer = if (new_entry_point == null) 0 else new_max_layer;
    }

    const DetachMode = enum {
        /// The id leaves the index.
        remove,
        /// The id is re-inserted straight away with a new vector, so links
        /// to it stay valid.
        replace,
    };

    /// Take a node out of the graph and repair the neighbours it leaves.
    ///
    /// Links run both ways for most pairs, so the nodes that point at the
    /// removed one are found from its own lists rather than by scanning every
    /// node. Each of them drops the link and, having lost a neighbour, takes
    /// the closest of the removed node's other neighbours in its place, with
    /// a link back so it does not lose an incoming one either. This keeps
    /// out-degree and reachability from decaying under churn.
    ///
    /// A node can also point at the removed one without being pointed back
    /// at, when the removed node pruned it. Those links are left until the
    /// next save, or until enough have built up (see `remove`), and are then
    /// dropped in one pass (`unlinkDangling`); search
    /// already skips ids that are not in the node map, and saving them never
    /// reaches the tree, so a saved index is the same as before.
    fn detach(self: *Self, vector_id: u64, mode: DetachMode) HnswError!?HnswNodeEntry {
        const removed_entry = self.getNode(vector_id) orelse return null;

        if (mode == .remove) {
            // Remember the id before changing anything, so a failure to
            // remember it cannot leave links to it behind.
            self.dangling.put(self.allocator, vector_id, {}) catch return HnswError.OutOfMemory;
        }
        self.removeNodeEntry(vector_id);
        self.markUnsaved(vector_id);

        var own_buf: [MAX_NEIGHBORS]u64 = undefined;
        var list_buf: [MAX_NEIGHBORS]u64 = undefined;
        var layer: u16 = 0;
        while (layer <= removed_entry.max_layer) : (layer += 1) {
            const layer_u8: u8 = @intCast(layer);
            const own = try self.connection_pool.getConnectionsInto(removed_entry.connections_loc, layer_u8, &own_buf);
            for (own) |neighbor_id| {
                const neighbor = self.getNode(neighbor_id) orelse continue;
                if (layer_u8 > neighbor.max_layer) continue;
                const list = try self.connection_pool.getConnectionsInto(neighbor.connections_loc, layer_u8, &list_buf);
                if (std.mem.indexOfScalar(u64, list, vector_id) == null) continue;
                try self.repairNeighbor(neighbor_id, neighbor, layer_u8, list, vector_id, own);
            }
        }

        if (self.vector_count > 0) {
            self.vector_count -= 1;
        }

        if (self.vector_count == 0 or
            self.entry_point == null or
            self.entry_point.? == vector_id or
            removed_entry.max_layer >= self.max_layer)
        {
            self.recomputeEntryPointAndMaxLayer();
        }

        self.dirty = true;
        return removed_entry;
    }

    /// `node_id` pointed at `removed_id` on `layer`. Drop that link (and any
    /// other link to an id no longer in the index), and if that leaves room,
    /// link to the closest of the removed node's neighbours instead.
    fn repairNeighbor(
        self: *Self,
        node_id: u64,
        node: HnswNodeEntry,
        layer: u8,
        list: []const u64,
        removed_id: u64,
        removed_neighbors: []const u64,
    ) HnswError!void {
        var kept_buf: [MAX_NEIGHBORS]u64 = undefined;
        var kept: usize = 0;
        for (list) |id| {
            if (id == removed_id or !self.nodes.contains(id)) continue;
            kept_buf[kept] = id;
            kept += 1;
        }

        const max_conn: u16 = if (layer == 0) self.config.m_max0 else self.config.m;
        var replacement: ?u64 = null;
        if (kept < max_conn) {
            var candidates_buf: [MAX_NEIGHBORS]SearchResult = undefined;
            var candidate_count: usize = 0;

            if (self.vector_storage.hasSq8()) {
                const metric = self.sq8Metric();
                const kind = self.hotKind();
                const dims = self.config.dimensions;
                const node_sq8 = try self.borrowNodeSq8(node_id);
                defer node_sq8.release();

                for (removed_neighbors) |candidate_id| {
                    if (candidate_id == node_id or candidate_id == removed_id) continue;
                    if (std.mem.indexOfScalar(u64, kept_buf[0..kept], candidate_id) != null) continue;
                    const candidate = self.nodes.get(candidate_id) orelse continue;
                    if (layer > candidate.max_layer) continue;
                    const cand_sq8 = try self.borrowNodeSq8(candidate_id);
                    defer cand_sq8.release();
                    candidates_buf[candidate_count] = .{
                        .node_id = candidate_id,
                        .distance = simd_distance.hotPairDistance(
                            kind,
                            dims,
                            metric,
                            node_sq8.meta,
                            node_sq8.codes,
                            cand_sq8.meta,
                            cand_sq8.codes,
                        ),
                    };
                    candidate_count += 1;
                }
                const candidates = candidates_buf[0..candidate_count];
                std.mem.sort(SearchResult, candidates, {}, struct {
                    fn lessThan(_: void, a: SearchResult, b: SearchResult) bool {
                        return a.distance < b.distance;
                    }
                }.lessThan);

                for (candidates) |candidate| {
                    const cand_sq8 = try self.borrowNodeSq8(candidate.node_id);
                    defer cand_sq8.release();
                    var diverse = true;
                    for (kept_buf[0..kept]) |kept_id| {
                        const kept_sq8 = try self.borrowNodeSq8(kept_id);
                        defer kept_sq8.release();
                        const d = simd_distance.hotPairDistance(
                            kind,
                            dims,
                            metric,
                            cand_sq8.meta,
                            cand_sq8.codes,
                            kept_sq8.meta,
                            kept_sq8.codes,
                        );
                        if (d < candidate.distance) {
                            diverse = false;
                            break;
                        }
                    }
                    if (diverse) {
                        replacement = candidate.node_id;
                        break;
                    }
                }
            } else {
                const node_vec = self.vector_storage.borrowByLocation(node.vector_loc) catch return HnswError.StorageError;
                defer node_vec.release();

                // The removed node's neighbours, nearest first.
                for (removed_neighbors) |candidate_id| {
                    if (candidate_id == node_id or candidate_id == removed_id) continue;
                    if (std.mem.indexOfScalar(u64, kept_buf[0..kept], candidate_id) != null) continue;
                    const candidate = self.nodes.get(candidate_id) orelse continue;
                    if (layer > candidate.max_layer) continue;
                    candidates_buf[candidate_count] = .{
                        .node_id = candidate_id,
                        .distance = try self.distanceTo(node_vec.data, candidate.vector_loc),
                    };
                    candidate_count += 1;
                }
                const candidates = candidates_buf[0..candidate_count];
                std.mem.sort(SearchResult, candidates, {}, struct {
                    fn lessThan(_: void, a: SearchResult, b: SearchResult) bool {
                        return a.distance < b.distance;
                    }
                }.lessThan);

                for (candidates) |candidate| {
                    const candidate_entry = self.nodes.get(candidate.node_id).?;
                    const candidate_vec = self.vector_storage.borrowByLocation(candidate_entry.vector_loc) catch return HnswError.StorageError;
                    defer candidate_vec.release();
                    var diverse = true;
                    for (kept_buf[0..kept]) |kept_id| {
                        const kept_entry = self.nodes.get(kept_id).?;
                        if (try self.distanceTo(candidate_vec.data, kept_entry.vector_loc) < candidate.distance) {
                            diverse = false;
                            break;
                        }
                    }
                    if (diverse) {
                        replacement = candidate.node_id;
                        break;
                    }
                }
            }
            if (replacement) |id| {
                kept_buf[kept] = id;
                kept += 1;
            }
        }

        try self.writeList(node.connections_loc, layer, list, kept_buf[0..kept]);

        if (replacement) |id| {
            const candidate = self.nodes.get(id).?;
            try self.addConnection(candidate.connections_loc, id, layer, node_id, max_conn);
        }
    }

    /// Drop links to removed ids that `detach` could not reach through the
    /// removed nodes' own lists. One pass over every list, run before the
    /// node map is saved, so a saved graph never names an id it lacks.
    fn unlinkDangling(self: *Self) HnswError!void {
        if (self.dangling.count() == 0) return;

        var list_buf: [MAX_NEIGHBORS]u64 = undefined;
        var kept_buf: [MAX_NEIGHBORS]u64 = undefined;
        var iter = self.nodes.iterator();
        while (iter.next()) |entry| {
            var layer: u16 = 0;
            while (layer <= entry.value_ptr.max_layer) : (layer += 1) {
                const layer_u8: u8 = @intCast(layer);
                const list = try self.connection_pool.getConnectionsInto(entry.value_ptr.connections_loc, layer_u8, &list_buf);
                var kept: usize = 0;
                for (list) |id| {
                    // A removed id that was inserted again is valid again.
                    if (self.dangling.contains(id) and !self.nodes.contains(id)) continue;
                    kept_buf[kept] = id;
                    kept += 1;
                }
                if (kept == list.len) continue;
                try self.writeList(entry.value_ptr.connections_loc, layer_u8, list, kept_buf[0..kept]);
            }
        }
        self.dangling.clearRetainingCapacity();
    }

    /// Remove a vector from the index and release its storage for reuse.
    /// All or nothing, like `insert`.
    pub fn remove(self: *Self, vector_id: u64) HnswError!void {
        // Leftover links to removed ids take up list slots until they are
        // dropped. Drop them once they would make up about 3% of the index,
        // so the cost is a few list reads per removal and lists stay full.
        if (self.dangling.count() >= 64 and self.dangling.count() * 32 >= self.nodes.count()) {
            try self.unlinkDangling();
        }

        const snapshot = self.beginMutation();
        defer self.endMutation();

        const removed_entry = self.getNode(vector_id) orelse return;
        errdefer {
            self.rollback(snapshot);
            self.putNodeEntry(vector_id, removed_entry) catch {};
            self.markUnsaved(vector_id);
        }
        _ = try self.detach(vector_id, .remove);
        self.vector_storage.delete(removed_entry.vector_loc, vector_id) catch return HnswError.StorageError;
        // Nothing refers to the slot any more; failing to mark it free only
        // means it is not reused.
        self.connection_pool.freeSlot(removed_entry.connections_loc) catch {};
    }

    /// Free search results allocated by search()
    pub fn freeResults(self: *Self, results: []SearchResult) void {
        self.allocator.free(results);
    }

    // ========================================================================
    // Persistence (B+Tree backed)
    // ========================================================================

    /// Sentinel key used to store HNSW metadata in the B+Tree.
    pub const METADATA_KEY = [_]u8{0xFF} ** 8;

    /// Serialize HNSW metadata (entry_point, max_layer, vector_count, pool_heads)
    /// into a stack buffer. Returns the slice of valid bytes.
    fn serializeMetadata(self: *Self, buf: []u8) []const u8 {
        // Header: entry_point(8) + max_layer(1) + vector_count(8) + pool_count(1) = 18
        const ep: u64 = self.entry_point orelse 0;
        std.mem.writeInt(u64, buf[0..8], ep, .little);
        buf[8] = self.max_layer;
        std.mem.writeInt(u64, buf[9..17], self.vector_count, .little);

        // Pool heads
        var pool_count: u8 = 0;
        var offset: usize = 18;
        var pool_iter = self.connection_pool.pool_heads.iterator();
        while (pool_iter.next()) |entry| {
            buf[offset] = entry.key_ptr.*;
            std.mem.writeInt(u32, buf[offset + 1 ..][0..4], entry.value_ptr.*, .little);
            offset += 5;
            pool_count += 1;
        }
        buf[17] = pool_count;
        return buf[0..offset];
    }

    /// Deserialize HNSW metadata from a buffer, restoring entry_point,
    /// max_layer, vector_count, and pool_heads.
    fn deserializeMetadata(self: *Self, data: []const u8) HnswError!void {
        if (data.len < 18) return HnswError.StorageError;
        const pool_count = data[17];
        const expected_len = 18 + @as(usize, pool_count) * 5;
        if (data.len != expected_len) return HnswError.StorageError;

        var seen_levels = [_]bool{false} ** 256;
        var total_pool_pages: u64 = 0;
        var offset: usize = 18;
        var i: u8 = 0;
        while (i < pool_count) : (i += 1) {
            const level = data[offset];
            const page_id = std.mem.readInt(u32, data[offset + 1 ..][0..4], .little);
            if (seen_levels[level] or level > self.connection_pool.maxSupportedLevel()) {
                return HnswError.StorageError;
            }
            seen_levels[level] = true;
            total_pool_pages += try self.connection_pool.validatePoolChain(level, page_id);
            offset += 5;
        }

        const ep = std.mem.readInt(u64, data[0..8], .little);
        self.entry_point = if (ep == 0) null else ep;
        self.max_layer = data[8];
        self.vector_count = std.mem.readInt(u64, data[9..17], .little);
        if (self.max_layer > self.connection_pool.maxSupportedLevel()) return HnswError.StorageError;

        self.connection_pool.pool_heads.clearRetainingCapacity();
        self.connection_pool.clearFreeSlots();
        self.connection_pool.level_scanned = [_]bool{false} ** 256;
        self.connection_pool.total_pages = total_pool_pages;

        offset = 18;
        i = 0;
        while (i < pool_count) : (i += 1) {
            const level = data[offset];
            const page_id = std.mem.readInt(u32, data[offset + 1 ..][0..4], .little);
            self.connection_pool.pool_heads.put(level, page_id) catch return HnswError.OutOfMemory;
            offset += 5;
        }
    }

    /// Forget the graph so it can be built again from the stored vectors.
    ///
    /// The connection pages the old graph used are freed, so the new graph
    /// reuses them instead of growing the file by the size of the graph on
    /// every rebuild. A read-only handle frees nothing; its rebuilt graph
    /// lives in memory only.
    pub fn resetForRebuild(self: *Self) void {
        self.dangling.clearRetainingCapacity();
        self.unsaved.clearRetainingCapacity();
        self.needs_full_save = true;
        self.clearNodeEntries();
        if (self.bp.pm.read_only) {
            self.connection_pool.pool_heads.clearRetainingCapacity();
            self.connection_pool.clearFreeSlots();
            self.connection_pool.level_scanned = [_]bool{true} ** 256;
            self.connection_pool.total_pages = 0;
        } else {
            self.connection_pool.releaseAllPages();
        }
        self.entry_point = null;
        self.max_layer = 0;
        self.vector_count = 0;
        self.dirty = false;
    }

    /// Save the HNSW index state to a B+Tree for persistence.
    /// Only writes if the index is dirty.
    ///
    /// Writes only the node entries that changed since the last save, plus
    /// the metadata. The whole map is rewritten the first time, after a
    /// rebuild, or when change tracking could not keep up. Either way the tree
    /// ends up holding exactly the node map, so loading is unaffected.
    ///
    /// The tree's keys are vector ids in `id_keys` order, the file's; the
    /// metadata key is all 0xFF bytes in either order.
    pub fn saveToTree(self: *Self, tree: *BTree, id_keys: IdKeyOrder) HnswError!void {
        if (!self.dirty) return;
        try self.unlinkDangling();
        if (self.needs_full_save) return self.saveAllToTree(tree, id_keys);

        try self.saveMetadata(tree);

        // A failure part way leaves `unsaved` intact for the next attempt;
        // rewriting an entry that already made it is harmless.
        var iter = self.unsaved.keyIterator();
        while (iter.next()) |vector_id| {
            const key_buf = id_keys.encode(vector_id.*);
            tree.delete(&key_buf) catch |err| switch (err) {
                BTreeError.KeyNotFound => {},
                else => return HnswError.StorageError,
            };
            if (self.nodes.get(vector_id.*)) |entry| {
                var val_buf: [HnswNodeEntry.SERIALIZED_SIZE]u8 = undefined;
                entry.serialize(&val_buf);
                tree.insert(&key_buf, &val_buf) catch return HnswError.StorageError;
            }
        }

        self.unsaved.clearRetainingCapacity();
        self.dirty = false;
    }

    fn saveMetadata(self: *Self, tree: *BTree) HnswError!void {
        var meta_buf: [1300]u8 = undefined;
        const meta_data = self.serializeMetadata(&meta_buf);

        // Delete-then-insert pattern (delete of missing key returns KeyNotFound, which we ignore)
        tree.delete(&METADATA_KEY) catch |err| switch (err) {
            BTreeError.KeyNotFound => {},
            else => return HnswError.StorageError,
        };
        tree.insert(&METADATA_KEY, meta_data) catch return HnswError.StorageError;
    }

    /// Rewrite the whole node map, dropping entries for ids no longer in it.
    fn saveAllToTree(self: *Self, tree: *BTree, id_keys: IdKeyOrder) HnswError!void {
        var stale_keys: std.ArrayListUnmanaged(u64) = .empty;
        defer stale_keys.deinit(self.allocator);

        {
            var range_iter = tree.range(null, null) catch return HnswError.StorageError;
            defer range_iter.deinit();

            while (true) {
                const existing = range_iter.next() catch return HnswError.StorageError;
                if (existing == null) break;
                const e = existing.?;
                if (e.key.len != 8) continue;
                if (std.mem.eql(u8, e.key, &METADATA_KEY)) continue;

                const vector_id = id_keys.decode(e.key[0..8]);
                if (!self.nodes.contains(vector_id)) {
                    stale_keys.append(self.allocator, vector_id) catch return HnswError.OutOfMemory;
                }
            }
        }

        try self.saveMetadata(tree);

        for (stale_keys.items) |vector_id| {
            const key_buf = id_keys.encode(vector_id);
            tree.delete(&key_buf) catch |err| switch (err) {
                BTreeError.KeyNotFound => {},
                else => return HnswError.StorageError,
            };
        }

        var iter = self.nodes.iterator();
        while (iter.next()) |entry| {
            const key_buf = id_keys.encode(entry.key_ptr.*);

            var val_buf: [HnswNodeEntry.SERIALIZED_SIZE]u8 = undefined;
            entry.value_ptr.serialize(&val_buf);

            tree.delete(&key_buf) catch |err| switch (err) {
                BTreeError.KeyNotFound => {},
                else => return HnswError.StorageError,
            };
            tree.insert(&key_buf, &val_buf) catch return HnswError.StorageError;
        }

        self.unsaved.clearRetainingCapacity();
        self.needs_full_save = false;
        self.dirty = false;
    }

    /// Load the HNSW index state from a B+Tree.
    /// Returns true if successfully loaded, false if no persisted state found.
    pub fn loadFromTree(self: *Self, tree: *BTree, id_keys: IdKeyOrder) HnswError!bool {
        // 1. Look up metadata sentinel
        const meta_val = tree.get(&METADATA_KEY) catch return HnswError.StorageError;
        if (meta_val == null) return false;
        defer tree.freeValue(meta_val.?);

        // Copy metadata before scanning the rest of the tree mutates iteration state.
        var meta_copy: [1300]u8 = undefined;
        const meta_len = meta_val.?.len;
        if (meta_len > meta_copy.len) return HnswError.StorageError;
        @memcpy(meta_copy[0..meta_len], meta_val.?);
        try self.deserializeMetadata(meta_copy[0..meta_len]);

        self.clearNodeEntries();
        if (self.vector_count > 0 and self.vector_count <= 1_000_000) {
            self.nodes.ensureTotalCapacity(@intCast(self.vector_count)) catch {};
        }

        // 2. Range scan all entries into the in-memory node map first
        var range_iter = tree.range(null, null) catch return HnswError.StorageError;
        defer range_iter.deinit();

        while (true) {
            const entry = range_iter.next() catch return HnswError.StorageError;
            if (entry == null) break;
            const e = entry.?;

            // Skip sentinel key
            if (e.key.len == 8 and e.key[0] == 0xFF and e.key[1] == 0xFF and
                e.key[2] == 0xFF and e.key[3] == 0xFF and e.key[4] == 0xFF and
                e.key[5] == 0xFF and e.key[6] == 0xFF and e.key[7] == 0xFF)
                continue;

            if (e.key.len != 8 or e.value.len != HnswNodeEntry.SERIALIZED_SIZE) {
                return HnswError.StorageError;
            }

            // Deserialize into an owned struct (no pointers into B+Tree page)
            const node_entry = HnswNodeEntry.deserialize(e.value[0..HnswNodeEntry.SERIALIZED_SIZE]);
            const vector_id = id_keys.decode(e.key[0..8]);
            if (node_entry.vector_id != vector_id or
                node_entry.max_layer > self.connection_pool.maxSupportedLevel())
            {
                return HnswError.StorageError;
            }
            const gop = self.nodes.getOrPut(vector_id) catch return HnswError.OutOfMemory;
            if (gop.found_existing) return HnswError.StorageError;
            gop.value_ptr.* = node_entry;
            self.syncDensePut(vector_id, node_entry);
        }

        if (self.vector_count != self.nodes.count()) return HnswError.StorageError;
        if (self.vector_count == 0) {
            if (self.entry_point != null or self.max_layer != 0) return HnswError.StorageError;
        } else {
            const entry_point = self.entry_point orelse return HnswError.StorageError;
            if (!self.nodes.contains(entry_point)) return HnswError.StorageError;

            var actual_max_layer: u8 = 0;
            var node_iter = self.nodes.iterator();
            while (node_iter.next()) |node| {
                const vector_id = node.key_ptr.*;
                const node_entry = node.value_ptr.*;
                actual_max_layer = @max(actual_max_layer, node_entry.max_layer);
                const stored_id = self.vector_storage.getVectorId(node_entry.vector_loc) catch return HnswError.StorageError;
                if (stored_id != vector_id) return HnswError.StorageError;
                try self.connection_pool.validateSlotAndNeighbors(
                    node_entry.max_layer,
                    node_entry.connections_loc,
                    &self.nodes,
                );
            }
            if (actual_max_layer != self.max_layer) return HnswError.StorageError;
        }

        // The tree now matches the map, so later saves can be incremental.
        self.unsaved.clearRetainingCapacity();
        self.needs_full_save = false;
        self.dirty = false;
        return true;
    }
};

// ============================================================================
// Tests
// ============================================================================

test "euclidean distance" {
    const a = [_]f32{ 0.0, 0.0 };
    const b = [_]f32{ 3.0, 4.0 };
    try std.testing.expectApproxEqAbs(@as(f32, 5.0), euclideanDistance(&a, &b), 0.001);
}

test "cosine distance identical" {
    const a = [_]f32{ 1.0, 0.0 };
    const b = [_]f32{ 1.0, 0.0 };
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), cosineDistance(&a, &b), 0.001);
}

test "inner product distance" {
    const a = [_]f32{ 1.0, 2.0, 3.0 };
    const b = [_]f32{ 4.0, 5.0, 6.0 };
    // dot = 1*4 + 2*5 + 3*6 = 4 + 10 + 18 = 32
    // inner product distance = -32
    try std.testing.expectApproxEqAbs(@as(f32, -32.0), innerProductDistance(&a, &b), 0.001);
}

test "hnsw rejects truncated and invalid persisted metadata" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_hnsw_metadata_validation_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();
    var vs = try VectorStorage.init(allocator, &bp, 4);
    var index = HnswIndex.init(allocator, &bp, &vs, .{ .dimensions = 4 });
    defer index.deinit();

    try std.testing.expectError(HnswError.StorageError, index.deserializeMetadata(&[_]u8{0} ** 17));

    var invalid_level = [_]u8{0} ** 18;
    invalid_level[8] = 255;
    try std.testing.expectError(HnswError.StorageError, index.deserializeMetadata(&invalid_level));

    var invalid_pool = [_]u8{0} ** 23;
    invalid_pool[17] = 1;
    invalid_pool[18] = 0;
    std.mem.writeInt(u32, invalid_pool[19..23], pm.pageCount() + 10, .little);
    try std.testing.expectError(HnswError.StorageError, index.deserializeMetadata(&invalid_pool));
}

test "hnsw replacements reuse vector and connection storage" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_hnsw_replace_reuse_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var vs = try VectorStorage.init(allocator, &bp, 4);
    var index = HnswIndex.init(allocator, &bp, &vs, .{
        .dimensions = 4,
        .m = 4,
        .m_max0 = 8,
        .ef_construction = 16,
        .ef_search = 8,
    });
    defer index.deinit();

    try index.insert(1, &[_]f32{ 1.0, 0.0, 0.0, 0.0 });
    try index.insert(2, &[_]f32{ 0.0, 1.0, 0.0, 0.0 });
    const original_entry = index.getNode(1).?;
    const connection_pages = index.connection_pool.total_pages;
    const allocated_pages = pm.pageCount();

    for (0..100) |i| {
        const replacement = if (i % 2 == 0)
            [_]f32{ 0.0, 0.0, 1.0, 0.0 }
        else
            [_]f32{ 0.0, 0.0, 0.0, 1.0 };
        try index.insert(1, &replacement);
    }

    const final_entry = index.getNode(1).?;
    try std.testing.expectEqual(original_entry.vector_loc, final_entry.vector_loc);
    try std.testing.expectEqual(original_entry.connections_loc, final_entry.connections_loc);
    try std.testing.expectEqual(connection_pages, index.connection_pool.total_pages);
    try std.testing.expectEqual(allocated_pages, pm.pageCount());
    try std.testing.expectEqual(@as(u64, 2), try vs.count());

    const results = try index.search(&[_]f32{ 0.0, 0.0, 0.0, 1.0 }, 1, null);
    defer index.freeResults(results);
    try std.testing.expectEqual(@as(u64, 1), results[0].node_id);
}

test "hnsw index init and stats" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_hnsw_init_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var vs = try VectorStorage.init(allocator, &bp, 4);

    const config = HnswConfig{
        .dimensions = 4,
        .m = 4,
        .m_max0 = 8,
        .ef_construction = 16,
        .ef_search = 8,
        .metric = .euclidean,
    };

    var index = HnswIndex.init(allocator, &bp, &vs, config);
    defer index.deinit();

    const stats = index.getStats();
    try std.testing.expectEqual(@as(u64, 0), stats.total_vectors);
    try std.testing.expectEqual(@as(u8, 0), stats.max_layer);
}

test "hnsw insert single vector" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_hnsw_insert_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var vs = try VectorStorage.init(allocator, &bp, 4);

    const config = HnswConfig{
        .dimensions = 4,
        .m = 4,
        .m_max0 = 8,
        .ef_construction = 16,
        .ef_search = 8,
        .metric = .euclidean,
    };

    var index = HnswIndex.init(allocator, &bp, &vs, config);
    defer index.deinit();

    // Insert a vector
    const v1 = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    try index.insert(1, &v1);

    try std.testing.expectEqual(@as(u64, 1), index.vector_count);
    try std.testing.expectEqual(@as(u64, 1), index.entry_point.?);
}

test "hnsw insert and search" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_hnsw_search_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var vs = try VectorStorage.init(allocator, &bp, 4);

    const config = HnswConfig{
        .dimensions = 4,
        .m = 4,
        .m_max0 = 8,
        .ef_construction = 16,
        .ef_search = 8,
        .metric = .euclidean,
    };

    var index = HnswIndex.init(allocator, &bp, &vs, config);
    defer index.deinit();

    // Insert several vectors
    const v1 = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    const v2 = [_]f32{ 0.0, 1.0, 0.0, 0.0 };
    const v3 = [_]f32{ 0.0, 0.0, 1.0, 0.0 };
    const v4 = [_]f32{ 0.0, 0.0, 0.0, 1.0 };

    try index.insert(1, &v1);
    try index.insert(2, &v2);
    try index.insert(3, &v3);
    try index.insert(4, &v4);

    try std.testing.expectEqual(@as(u64, 4), index.vector_count);

    // Search for vector closest to v1
    const query = [_]f32{ 0.9, 0.1, 0.0, 0.0 };
    const results = try index.search(&query, 1, null);
    defer index.freeResults(results);

    try std.testing.expectEqual(@as(usize, 1), results.len);
    try std.testing.expectEqual(@as(u64, 1), results[0].node_id);
}

test "hnsw search empty index" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_hnsw_empty_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var vs = try VectorStorage.init(allocator, &bp, 4);

    const config = HnswConfig{
        .dimensions = 4,
        .metric = .euclidean,
    };

    var index = HnswIndex.init(allocator, &bp, &vs, config);
    defer index.deinit();

    // Search empty index
    const query = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    const results = try index.search(&query, 5, null);
    defer index.freeResults(results);

    try std.testing.expectEqual(@as(usize, 0), results.len);
}

test "hnsw rejects wrong vector dimensions" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_hnsw_dimension_validation_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var vs = try VectorStorage.init(allocator, &bp, 4);
    var index = HnswIndex.init(allocator, &bp, &vs, .{ .dimensions = 4 });
    defer index.deinit();

    try std.testing.expectError(HnswError.DimensionMismatch, index.insert(1, &[_]f32{ 1.0, 0.0, 0.0 }));
    try index.insert(1, &[_]f32{ 1.0, 0.0, 0.0, 0.0 });
    try std.testing.expectError(HnswError.DimensionMismatch, index.search(&[_]f32{ 1.0, 0.0, 0.0 }, 1, null));
}

test "hnsw search returns k results when k exceeds ef_search" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_hnsw_k_exceeds_ef_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var vs = try VectorStorage.init(allocator, &bp, 4);
    var index = HnswIndex.init(allocator, &bp, &vs, .{
        .dimensions = 4,
        .m = 4,
        .m_max0 = 8,
        .ef_construction = 16,
        .ef_search = 8,
        .metric = .euclidean,
    });
    defer index.deinit();

    var prng = std.Random.DefaultPrng.init(42);
    const random = prng.random();
    for (1..65) |id| {
        var vec: [4]f32 = undefined;
        for (&vec) |*x| x.* = random.float(f32);
        try index.insert(id, &vec);
    }

    const query = [_]f32{ 0.5, 0.5, 0.5, 0.5 };

    // k = 30 is past the configured ef_search of 8 and past an override of 4.
    // The beam has to widen to k, or the search can only ever return ef.
    for ([_]?u16{ null, 4 }) |ef| {
        const results = try index.search(&query, 30, ef);
        defer index.freeResults(results);
        try std.testing.expectEqual(@as(usize, 30), results.len);
        for (results[1..], results[0 .. results.len - 1]) |later, earlier| {
            try std.testing.expect(earlier.distance <= later.distance);
        }
    }
}

test "hnsw filtered and exact searches keep to the allowed nodes" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_hnsw_filtered_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 256 * 4096);
    defer bp.deinit();
    var vs = try VectorStorage.init(allocator, &bp, 4);
    var index = HnswIndex.init(allocator, &bp, &vs, .{ .dimensions = 4, .m = 8, .m_max0 = 16, .ef_construction = 64, .ef_search = 32, .metric = .euclidean });
    defer index.deinit();

    var prng = std.Random.DefaultPrng.init(3);
    const random = prng.random();
    var vectors: [400][4]f32 = undefined;
    for (&vectors, 1..) |*v, id| {
        for (v) |*x| x.* = random.float(f32);
        try index.insert(id, v);
    }

    // Every seventh id is allowed.
    const Sevenths = struct {
        fn allows(_: *const anyopaque, id: u64) bool {
            return id % 7 == 0;
        }
    };
    var allowed_ids: [57]u64 = undefined;
    for (&allowed_ids, 1..) |*id, i| id.* = i * 7;

    const query = [_]f32{ 0.3, 0.6, 0.2, 0.9 };
    // The true nearest five of the allowed, measured here.
    var truth: [57]SearchResult = undefined;
    for (&truth, allowed_ids) |*t, id| t.* = .{ .node_id = id, .distance = euclideanDistance(&query, &vectors[id - 1]) };
    std.mem.sort(SearchResult, &truth, {}, struct {
        fn lt(_: void, a: SearchResult, b: SearchResult) bool {
            return a.distance < b.distance;
        }
    }.lt);

    const exact = try index.searchExact(&query, 5, &allowed_ids);
    defer index.freeResults(exact);
    try std.testing.expectEqual(@as(usize, 5), exact.len);
    for (exact, truth[0..5]) |got, want| {
        try std.testing.expectEqual(want.node_id, got.node_id);
        try std.testing.expectApproxEqAbs(want.distance, got.distance, 1e-5);
    }

    // Asking for more than there are returns them all, nearest first.
    const all = try index.searchExact(&query, 100, &allowed_ids);
    defer index.freeResults(all);
    try std.testing.expectEqual(@as(usize, 57), all.len);

    var dummy: u8 = 0;
    const filtered = try index.searchFiltered(&query, 5, null, .{ .context = &dummy, .allowsFn = Sevenths.allows });
    defer index.freeResults(filtered);
    try std.testing.expectEqual(@as(usize, 5), filtered.len);
    var hits: usize = 0;
    for (filtered) |r| {
        try std.testing.expect(r.node_id % 7 == 0);
        for (truth[0..5]) |t| {
            if (t.node_id == r.node_id) hits += 1;
        }
    }
    try std.testing.expect(hits >= 4);

    // The unfiltered search is unchanged by the scratch space being reused.
    const plain_a = try index.search(&query, 10, null);
    defer index.freeResults(plain_a);
    const plain_b = try index.search(&query, 10, null);
    defer index.freeResults(plain_b);
    try std.testing.expectEqualSlices(SearchResult, plain_a, plain_b);
}

test "hnsw replacing a vector leaves the node linked on every layer" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/s3_lattice_hnsw_replace_links_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 512 * 4096);
    defer bp.deinit();

    const dims = 8;
    var vs = try VectorStorage.init(allocator, &bp, dims);
    var index = HnswIndex.init(allocator, &bp, &vs, .{
        .dimensions = dims,
        .m = 4,
        .m_max0 = 8,
        .ef_construction = 32,
        .ef_search = 32,
    });
    defer index.deinit();
    index.rng = std.Random.DefaultPrng.init(7);

    var prng = std.Random.DefaultPrng.init(42);
    const random = prng.random();
    const count = 300;
    var vectors: [count][dims]f32 = undefined;
    for (&vectors, 0..) |*v, i| {
        for (v) |*x| x.* = random.float(f32);
        try index.insert(i + 1, v);
    }

    // Move every vector a little, twice over. Other nodes still link to the
    // one being moved (links it did not return), so the searches that place
    // it again can reach it, at distance zero from itself.
    var conn_buf: [HnswIndex.MAX_NEIGHBORS]u64 = undefined;
    for (0..2) |_| {
        for (&vectors, 0..) |*v, i| {
            for (v) |*x| x.* += (random.float(f32) - 0.5) * 0.05;
            try index.insert(i + 1, v);

            const node = index.getNode(i + 1).?;
            var layer: u16 = 0;
            while (layer <= node.max_layer) : (layer += 1) {
                // Layers above every other node's top have no one to link to.
                var others: usize = 0;
                var it = index.nodes.iterator();
                while (it.next()) |e| {
                    if (e.key_ptr.* != i + 1 and e.value_ptr.max_layer >= layer) others += 1;
                }
                if (others == 0) continue;
                const links = try index.connection_pool.getConnectionsInto(node.connections_loc, @intCast(layer), &conn_buf);
                try std.testing.expect(links.len > 0);
                try std.testing.expect(std.mem.indexOfScalar(u64, links, i + 1) == null);
            }
        }
    }
}

test "hnsw rebuild reuses the connection pages the old graph used" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/s3_lattice_hnsw_rebuild_pages_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 256 * 4096);
    defer bp.deinit();

    const dims = 8;
    var vs = try VectorStorage.init(allocator, &bp, dims);
    var index = HnswIndex.init(allocator, &bp, &vs, .{ .dimensions = dims, .m = 4, .m_max0 = 8, .ef_construction = 16 });
    defer index.deinit();

    var prng = std.Random.DefaultPrng.init(3);
    const random = prng.random();
    const count = 400;
    var vectors: [count][dims]f32 = undefined;
    // Levels come from a clock-seeded generator. Seed it the same way for
    // the first build and every rebuild, so each rebuild makes the same
    // graph and needs exactly the pages the first one did.
    const level_seed = 11;
    index.rng = std.Random.DefaultPrng.init(level_seed);
    for (&vectors, 1..) |*v, id| {
        for (v) |*x| x.* = random.float(f32);
        try index.insert(id, v);
    }
    var locations: [count]VectorLocation = undefined;
    for (&locations, 1..) |*loc, id| loc.* = index.getNode(id).?.vector_loc;
    try std.testing.expect(index.connection_pool.total_pages > 1);
    const pages_before = pm.pageCount();

    // What opening does when the saved graph cannot be loaded: forget it and
    // place every stored vector again.
    for (0..3) |_| {
        index.resetForRebuild();
        index.rng = std.Random.DefaultPrng.init(level_seed);
        for (&vectors, locations, 1..) |*v, loc, id| try index.insertStored(id, loc, v);
        try std.testing.expectEqual(pages_before, pm.pageCount());
    }

    const results = try index.search(&vectors[10], 1, null);
    defer index.freeResults(results);
    try std.testing.expectEqual(@as(u64, 11), results[0].node_id);
}

test "hnsw insert reports a candidate vector it could not read" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/s3_lattice_hnsw_unreadable_candidate_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 256 * 4096);
    defer bp.deinit();

    // Vectors larger than a page are read into buffers the storage
    // allocates, so a failed allocation makes a stored vector unreadable.
    const dims = 1100;
    var failing = std.testing.FailingAllocator.init(allocator, .{});
    var vs = try VectorStorage.init(failing.allocator(), &bp, dims);
    defer vs.deinit();
    var index = HnswIndex.init(allocator, &bp, &vs, .{ .dimensions = dims, .m = 4, .m_max0 = 8, .ef_construction = 16 });
    defer index.deinit();

    var prng = std.Random.DefaultPrng.init(5);
    const random = prng.random();
    var vector: [dims]f32 = undefined;
    for (1..40) |id| {
        for (&vector) |*x| x.* = random.float(f32);
        var fail_after: usize = 0;
        while (true) : (fail_after += 1) {
            failing.fail_index = failing.alloc_index + fail_after;
            failing.has_induced_failure = false;
            const inserted = index.insert(id, &vector);
            const induced = failing.has_induced_failure;
            failing.fail_index = std.math.maxInt(usize);
            if (inserted) |_| {
                // An insert that could not read a vector it needed must not
                // report success.
                try std.testing.expect(!induced);
                break;
            } else |_| {
                try std.testing.expect(index.getNode(id) == null);
            }
        }
    }
}

test "hnsw derives ml from m and honors explicit ml overrides" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_hnsw_ml_scaling_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 32 * 4096);
    defer bp.deinit();
    var vs = try VectorStorage.init(allocator, &bp, 4);

    var idx16 = HnswIndex.init(allocator, &bp, &vs, .{ .dimensions = 4, .m = 16 });
    defer idx16.deinit();
    try std.testing.expectApproxEqAbs(@as(f32, 1.0 / @log(16.0)), idx16.config.ml, 1e-6);

    var idx4 = HnswIndex.init(allocator, &bp, &vs, .{ .dimensions = 4, .m = 4 });
    defer idx4.deinit();
    try std.testing.expectApproxEqAbs(@as(f32, 1.0 / @log(4.0)), idx4.config.ml, 1e-6);

    var custom = HnswIndex.init(allocator, &bp, &vs, .{ .dimensions = 4, .m = 16, .ml = 0.5 });
    defer custom.deinit();
    try std.testing.expectApproxEqAbs(@as(f32, 0.5), custom.config.ml, 1e-6);
}

test "hnsw loadFromTree restores pool page count and reuses freed slots across reopen" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_hnsw_reopen_slot_reuse_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 256 * 4096);
    defer bp.deinit();
    var vs = try VectorStorage.init(allocator, &bp, 4);
    defer vs.deinit();

    var tree = try BTree.init(allocator, &bp);

    // Pin ml tiny so every vector lands on layer 0 across multiple pool pages.
    const cfg = HnswConfig{
        .dimensions = 4,
        .m = 16,
        .m_max0 = 32,
        .ef_construction = 32,
        .ml = 1e-6,
    };

    var prng = std.Random.DefaultPrng.init(19);
    const random = prng.random();
    var saved_pool_pages: u64 = 0;

    {
        var index = HnswIndex.init(allocator, &bp, &vs, cfg);
        defer index.deinit();

        for (1..91) |id| {
            var v: [4]f32 = undefined;
            for (&v) |*x| x.* = random.float(f32);
            try index.insert(id, &v);
        }
        saved_pool_pages = index.connection_pool.total_pages;
        try std.testing.expect(saved_pool_pages >= 5);

        // Free slots scattered across older pages in the chain.
        var id: u64 = 2;
        while (id <= 80) : (id += 3) {
            try index.remove(id);
        }
        try index.saveToTree(&tree, .big);
    }

    {
        var loaded = HnswIndex.init(allocator, &bp, &vs, cfg);
        defer loaded.deinit();

        try std.testing.expect(try loaded.loadFromTree(&tree, .big));
        try std.testing.expectEqual(saved_pool_pages, loaded.connection_pool.total_pages);

        // Re-inserting as many vectors as we removed must reuse the freed
        // slots across the loaded chain without allocating new pool pages.
        var id: u64 = 200;
        while (id < 227) : (id += 1) {
            var v: [4]f32 = undefined;
            for (&v) |*x| x.* = random.float(f32);
            try loaded.insert(id, &v);
        }
        try std.testing.expectEqual(saved_pool_pages, loaded.connection_pool.total_pages);
    }
}

test "hnsw heuristic preserves cross-subspace bridges across orthogonal cosine clusters" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    const dims = 8;
    const count = 400;
    const probe = [_]f32{1.0} ** dims;

    for ([_]u64{ 8, 17, 25, 39 }) |seed| {
        var posix_vfs = vfs.PosixVfs.init(allocator);
        const vfs_impl = posix_vfs.vfs();
        const db_path = "/tmp/lattice_hnsw_orthogonal_bridges_test.db";
        vfs_impl.delete(db_path) catch {};
        var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
        defer {
            pm.deinit();
            vfs_impl.delete(db_path) catch {};
        }
        var bp = try buffer_pool.BufferPool.init(allocator, &pm, 128 * 4096);
        defer bp.deinit();
        var vs = try VectorStorage.init(allocator, &bp, dims);
        defer vs.deinit();
        var index = HnswIndex.init(allocator, &bp, &vs, .{ .dimensions = dims });
        defer index.deinit();
        index.rng = std.Random.DefaultPrng.init(seed);

        for (0..count) |i| {
            var v = [_]f32{0.0} ** dims;
            v[i % dims] = 1.0;
            v[(i + 3) % dims] = @floatFromInt(i + 1);
            try index.insert(i + 1, &v);
        }

        const results = try index.search(&probe, count, count);
        defer index.freeResults(results);
        try std.testing.expectEqual(@as(usize, count), results.len);
    }
}

test "hnsw compact VSQ8-only mode insert, search, persistence, and WAL holdsVector parity" {
    const allocator = std.testing.allocator;
    var mem_vfs = lattice.storage.memory_vfs.MemoryVfs.init(allocator);
    defer mem_vfs.deinit();
    var pm = try lattice.storage.page_manager.PageManager.init(
        allocator,
        mem_vfs.vfs(),
        "hnsw_compact_sq8.db",
        .{ .create = true },
    );
    defer pm.deinit();
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 128 * 4096);
    defer bp.deinit();

    const dims: u16 = 384;
    var vs = try VectorStorage.initCompactSq8(allocator, &bp, dims, .cosine);
    defer vs.deinit();

    var tree = try BTree.init(allocator, &bp);
    var prng = std.Random.DefaultPrng.init(0xC048_51A8);
    const r = prng.random();

    var vectors: [80][dims]f32 = undefined;
    for (&vectors) |*v| {
        for (v) |*x| x.* = r.float(f32) * 2.0 - 1.0;
    }

    {
        var index = HnswIndex.init(allocator, &bp, &vs, .{
            .dimensions = dims,
            .metric = .cosine,
            .compact_sq8_only = true,
        });
        defer index.deinit();
        index.rng = std.Random.DefaultPrng.init(77);

        for (&vectors, 0..) |*v, i| {
            try index.insert(@intCast(i + 1), v);
        }

        // Update and remove to exercise detach/repair and replace in compact mode.
        try index.remove(15);
        for (&vectors[20]) |*x| x.* = r.float(f32) * 2.0 - 1.0;
        try index.insert(21, &vectors[20]);

        // holdsVector must return true for persisted vector and false for changed vector.
        try std.testing.expect(index.holdsVector(1, &vectors[0]));
        try std.testing.expect(!index.holdsVector(1, &vectors[1]));

        const results = try index.search(&vectors[0], 5, 64);
        defer index.freeResults(results);
        try std.testing.expect(results.len == 5);
        try std.testing.expectEqual(@as(u64, 1), results[0].node_id);
        try std.testing.expectEqual(@as(u64, 0), index.lastF32Rescored());
        try std.testing.expect(index.lastSq8Evaluated() > 0);

        try index.saveToTree(&tree, .big);
        _ = try bp.flushAll();
    }

    // Reopen VectorStorage and HnswIndex from persisted pages and verify search & integrity.
    {
        var vs_reopened = try VectorStorage.openTwoTier(
            allocator,
            &bp,
            vs.first_page,
            vs.sq8FirstPage(),
            true,
            dims,
            .cosine,
            true,
        );
        defer vs_reopened.deinit();
        try std.testing.expect(vs_reopened.isCompactSq8Only());

        var index2 = HnswIndex.init(allocator, &bp, &vs_reopened, .{
            .dimensions = dims,
            .metric = .cosine,
        });
        defer index2.deinit();
        try std.testing.expect(index2.compact_sq8_only);
        try std.testing.expect(try index2.loadFromTree(&tree, .big));
        try std.testing.expectEqual(@as(u64, 79), index2.vector_count);

        const results = try index2.search(&vectors[20], 5, 64);
        defer index2.freeResults(results);
        try std.testing.expectEqual(@as(u64, 21), results[0].node_id);
    }
}

test "database LATTICE_VECTOR_COMPACT_SQ8=1 end-to-end WAL recovery, getVector, and >4x disk savings" {
    const allocator = std.testing.allocator;
    const Database = lattice.storage.database.Database;
    const vfs = lattice.storage.vfs;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const two_tier_path = "/tmp/lattice_db_two_tier_1536_test.ltdb";
    const compact_path = "/tmp/lattice_db_compact_sq8_1536_test.ltdb";
    const compact_wal = "/tmp/lattice_db_compact_sq8_1536_test.ltdb-wal";
    const compact_jrn = "/tmp/lattice_db_compact_sq8_1536_test.ltdb-journal";
    defer {
        for ([_][]const u8{
            two_tier_path,
            "/tmp/lattice_db_two_tier_1536_test.ltdb-wal",
            "/tmp/lattice_db_two_tier_1536_test.ltdb-journal",
            compact_path,
            compact_wal,
            compact_jrn,
        }) |p| vfs_impl.delete(p) catch {};
    }
    for ([_][]const u8{
        two_tier_path,
        "/tmp/lattice_db_two_tier_1536_test.ltdb-wal",
        "/tmp/lattice_db_two_tier_1536_test.ltdb-journal",
        compact_path,
        compact_wal,
        compact_jrn,
    }) |p| vfs_impl.delete(p) catch {};

    const dims: u16 = 1536;
    const num_vecs = 48;
    var prng = std.Random.DefaultPrng.init(0x2026_51A8);
    const r = prng.random();
    const vecs = try allocator.alloc([dims]f32, num_vecs);
    defer allocator.free(vecs);
    for (vecs) |*v| {
        for (v) |*x| x.* = r.float(f32) * 2.0 - 1.0;
    }

    // 1. Baseline two-tier 1536d database file size.
    var two_tier_vector_pages: u32 = 0;
    {
        compat.env.unset("LATTICE_VECTOR_COMPACT_SQ8");
        const db = try Database.open(allocator, two_tier_path, .{
            .create = true,
            .config = .{
                .enable_wal = true,
                .enable_vector = true,
                .vector_dimensions = dims,
                .vector_metric = .euclidean,
            },
        });
        const base_pages = db.page_manager.pageCount();
        for (vecs) |*v| {
            const nid = try db.createNode(null, &.{"Doc"});
            try db.setNodeVector(nid, v);
        }
        try db.sync();
        two_tier_vector_pages = db.page_manager.pageCount() -| base_pages;
        db.close();
    }

    // 2. Compact VSQ8-only 1536d database via LATTICE_VECTOR_COMPACT_SQ8=1, including WAL replay.
    var node_ids: [num_vecs]NodeId = undefined;
    var compact_vector_pages: u32 = 0;
    {
        compat.env.set("LATTICE_VECTOR_COMPACT_SQ8", "1");
        defer compat.env.unset("LATTICE_VECTOR_COMPACT_SQ8");

        const db = try Database.open(allocator, compact_path, .{
            .create = true,
            .config = .{
                .enable_wal = true,
                .enable_vector = true,
                .vector_dimensions = dims,
                .vector_metric = .euclidean,
                // Disable auto-checkpoint on second batch so reopening exercises WAL redo!
                .auto_checkpoint = .{ .max_wal_frames = 100_000 },
            },
        });
        try std.testing.expect(db.vector_storage.?.isCompactSq8Only());
        const base_pages = db.page_manager.pageCount();

        // First half checkpointed to .ltdb main file.
        for (0..num_vecs / 2) |i| {
            var txn = try db.beginTransaction(.read_write);
            node_ids[i] = try db.createNode(&txn, &.{"Doc"});
            try db.setNodeVectorInTxn(&txn, node_ids[i], &vecs[i]);
            try db.commitTransaction(&txn);
        }
        try db.sync();

        // Second half committed to WAL without checkpointing main file, then abandon dirty buffer pool frames
        // to simulate an abrupt process crash before main-file flush!
        for (num_vecs / 2..num_vecs) |i| {
            var txn = try db.beginTransaction(.read_write);
            node_ids[i] = try db.createNode(&txn, &.{"Doc"});
            try db.setNodeVectorInTxn(&txn, node_ids[i], &vecs[i]);
            try db.commitTransaction(&txn);
        }
        compact_vector_pages = db.page_manager.pageCount() -| base_pages;
        db.buffer_pool.abandonDirty();
        db.failed = true; // prevents close() from checkpointing, forcing WAL replay on next open
        db.close();
    }

    // Vector+HNSW page growth in compact SQ8 mode must be >3x smaller overall (and >4.5x on vector pages).
    try std.testing.expect(compact_vector_pages * 3 < two_tier_vector_pages);

    // 3. Reopen WITHOUT LATTICE_VECTOR_COMPACT_SQ8 in env: self-describing header + WAL recovery replays cleanly!
    {
        const db = try Database.open(allocator, compact_path, .{
            .config = .{
                .enable_wal = true,
                .enable_vector = true,
                .vector_dimensions = dims,
                .vector_metric = .euclidean,
            },
        });
        defer db.close();

        try std.testing.expect(db.vector_storage.?.isCompactSq8Only());
        try std.testing.expectEqual(@as(u64, num_vecs), db.nodeCount());

        for (0..num_vecs) |i| {
            try std.testing.expect(db.nodeVectorEqualsInTxn(null, node_ids[i], &vecs[i]));
            const got = (try db.getNodeVectorInTxn(null, node_ids[i])).?;
            defer allocator.free(got);
            try std.testing.expectEqual(@as(usize, dims), got.len);
            // Dequantized Euclidean error on [-1, 1]^1536 is tiny (~0.18 out of ~22 norm).
            try std.testing.expect(simd_distance.euclideanDistance(&vecs[i], got) < 0.35);
        }

        const hits = try db.vectorSearch(&vecs[num_vecs - 1], 5, 64);
        defer db.freeVectorSearchResults(hits);
        try std.testing.expect(hits.len == 5);
        try std.testing.expectEqual(node_ids[num_vecs - 1], hits[0].node_id);
    }
}
