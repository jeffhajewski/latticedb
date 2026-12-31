//! Declared per-(Label, property) vector indexes stored in the shared index catalog.
//!
//! Property index definitions occupy leading bytes 1 (node) and 2 (edge) of
//! `TreeIndex.property_index_catalog`, and full-text index definitions occupy
//! leading bytes 3 (node) and 4 (edge). Declared vector index definitions
//! continue that numbering at 5 (`VectorEntityKind.node`), sharing the same
//! catalog B+Tree without colliding or requiring a file-header layout change.
//!
//! Each 5-byte key `[kind: u8][label_id: u16 BE][property_id: u16 BE]` maps to
//! a fixed 24-byte value recording the index's configuration (`dimensions`,
//! `metric`, `m`, `m_max0`, `ef_construction`), hot `VSQ8` sync state, and the
//! root/head pages of its dedicated `VectorStorage` chains and HNSW node `BTree`.

const std = @import("std");
const lattice = @import("lattice");

const types = lattice.core.types;
const PageId = types.PageId;
const NULL_PAGE = types.NULL_PAGE;
const BTree = lattice.storage.btree.BTree;
const BTreeError = lattice.storage.btree.BTreeError;
const FileHeader = lattice.storage.page.FileHeader;
const VectorMetric = FileHeader.VectorMetric;
const VectorQuantization = FileHeader.VectorQuantization;
const SymbolId = lattice.graph.symbols.SymbolId;

/// Kind discriminator in `property_index_catalog` (continues 1..4).
pub const VectorEntityKind = enum(u8) {
    node = 5,
};

pub const VectorCatalogError = error{
    NotFound,
    AlreadyExists,
    InvalidData,
    IoError,
    OutOfMemory,
};

pub const DEFINITION_KEY_SIZE = 5;
pub const RECORD_VERSION: u8 = 1;
pub const RECORD_SIZE: usize = 24;
pub const SQ8_SYNC_VALID_TAG: u16 = 0x5138;
pub const SQ4_SYNC_VALID_TAG: u16 = 0x5134;
pub const BQ1_SYNC_VALID_TAG: u16 = 0x4231;

pub fn syncTagForQuantization(quantization: VectorQuantization) u16 {
    return switch (quantization) {
        .sq8 => SQ8_SYNC_VALID_TAG,
        .sq4 => SQ4_SYNC_VALID_TAG,
        .bq1 => BQ1_SYNC_VALID_TAG,
        .f32, _ => 0,
    };
}

/// Persisted metadata and page roots for one declared `(Label, property)` vector index.
pub const VectorDefinition = struct {
    kind: VectorEntityKind = .node,
    /// Label symbol ID for a node vector index.
    scope_id: SymbolId,
    /// Property symbol ID holding the vector.
    property_id: SymbolId,
    dimensions: u16,
    metric: VectorMetric = .cosine,
    quantization: VectorQuantization = .sq8,
    m: u16 = 16,
    m_max0: u16 = 32,
    ef_construction: u16 = 200,
    sq8_sync_tag: u16 = 0,
    vector_first_page: PageId = NULL_PAGE,
    vector_sq8_first_page: PageId = NULL_PAGE,
    hnsw_tree_root: PageId = NULL_PAGE,

    pub fn isSq8SyncValid(self: VectorDefinition) bool {
        const expected = syncTagForQuantization(self.quantization);
        if (expected == 0) return false;
        return self.sq8_sync_tag == expected and self.vector_sq8_first_page != NULL_PAGE;
    }

    pub fn encodeValue(self: VectorDefinition) [RECORD_SIZE]u8 {
        var buf: [RECORD_SIZE]u8 = [_]u8{0} ** RECORD_SIZE;
        const q_nibble: u8 = switch (self.quantization) {
            .sq8 => 0,
            .sq4 => 1,
            .bq1 => 2,
            .f32 => 3,
            _ => 0,
        };
        buf[0] = RECORD_VERSION;
        buf[1] = (@intFromEnum(self.metric) & 0x0F) | (q_nibble << 4);
        std.mem.writeInt(u16, buf[2..4], self.dimensions, .little);
        std.mem.writeInt(u16, buf[4..6], self.m, .little);
        std.mem.writeInt(u16, buf[6..8], self.m_max0, .little);
        std.mem.writeInt(u16, buf[8..10], self.ef_construction, .little);
        std.mem.writeInt(u16, buf[10..12], self.sq8_sync_tag, .little);
        std.mem.writeInt(u32, buf[12..16], self.vector_first_page, .little);
        std.mem.writeInt(u32, buf[16..20], self.vector_sq8_first_page, .little);
        std.mem.writeInt(u32, buf[20..24], self.hnsw_tree_root, .little);
        return buf;
    }

    pub fn decode(key: []const u8, val: []const u8) VectorCatalogError!VectorDefinition {
        if (key.len != DEFINITION_KEY_SIZE or val.len != RECORD_SIZE) {
            return VectorCatalogError.InvalidData;
        }
        const kind: VectorEntityKind = switch (key[0]) {
            @intFromEnum(VectorEntityKind.node) => .node,
            else => return VectorCatalogError.InvalidData,
        };
        if (val[0] != RECORD_VERSION) return VectorCatalogError.InvalidData;
        const metric: VectorMetric = switch (val[1] & 0x0F) {
            1 => .cosine,
            2 => .euclidean,
            3 => .dot_product,
            else => return VectorCatalogError.InvalidData,
        };
        const quantization: VectorQuantization = switch (val[1] >> 4) {
            0 => .sq8,
            1 => .sq4,
            2 => .bq1,
            3 => .f32,
            else => return VectorCatalogError.InvalidData,
        };
        const dimensions = std.mem.readInt(u16, val[2..4], .little);
        const m = std.mem.readInt(u16, val[4..6], .little);
        const m_max0 = std.mem.readInt(u16, val[6..8], .little);
        const ef_construction = std.mem.readInt(u16, val[8..10], .little);
        if (!types.isValidVectorDimensions(dimensions) or
            !quantization.isValidForDimensions(dimensions) or
            m < 2 or m > 32 or
            m_max0 < 2 or m_max0 > 64 or
            ef_construction == 0 or ef_construction > 4096)
        {
            return VectorCatalogError.InvalidData;
        }

        return .{
            .kind = kind,
            .scope_id = std.mem.readInt(u16, key[1..3], .big),
            .property_id = std.mem.readInt(u16, key[3..5], .big),
            .dimensions = dimensions,
            .metric = metric,
            .quantization = quantization,
            .m = m,
            .m_max0 = m_max0,
            .ef_construction = ef_construction,
            .sq8_sync_tag = std.mem.readInt(u16, val[10..12], .little),
            .vector_first_page = std.mem.readInt(u32, val[12..16], .little),
            .vector_sq8_first_page = std.mem.readInt(u32, val[16..20], .little),
            .hnsw_tree_root = std.mem.readInt(u32, val[20..24], .little),
        };
    }
};

pub const VectorCatalog = struct {
    catalog: *BTree,

    const Self = @This();

    pub fn init(catalog: *BTree) Self {
        return .{ .catalog = catalog };
    }

    pub fn create(self: *Self, definition: VectorDefinition) VectorCatalogError!void {
        const key = definitionKey(definition.kind, definition.scope_id, definition.property_id);
        if (self.catalog.contains(&key) catch return VectorCatalogError.IoError) {
            return VectorCatalogError.AlreadyExists;
        }
        const val = definition.encodeValue();
        self.catalog.insert(&key, &val) catch |err| return mapBTreeError(err);
    }

    pub fn update(self: *Self, definition: VectorDefinition) VectorCatalogError!void {
        const key = definitionKey(definition.kind, definition.scope_id, definition.property_id);
        const val = definition.encodeValue();
        self.catalog.put(&key, &val) catch |err| return mapBTreeError(err);
    }

    pub fn drop(self: *Self, kind: VectorEntityKind, scope_id: SymbolId, property_id: SymbolId) VectorCatalogError!void {
        const key = definitionKey(kind, scope_id, property_id);
        self.catalog.delete(&key) catch |err| return mapBTreeError(err);
    }

    pub fn has(self: *Self, kind: VectorEntityKind, scope_id: SymbolId, property_id: SymbolId) VectorCatalogError!bool {
        const key = definitionKey(kind, scope_id, property_id);
        return self.catalog.contains(&key) catch return VectorCatalogError.IoError;
    }

    pub fn find(
        self: *Self,
        kind: VectorEntityKind,
        scope_id: SymbolId,
        property_id: SymbolId,
    ) VectorCatalogError!?VectorDefinition {
        const key = definitionKey(kind, scope_id, property_id);
        var borrowed = (self.catalog.getBorrowed(&key) catch |err| return mapBTreeError(err)) orelse return null;
        defer borrowed.release();
        return try VectorDefinition.decode(&key, borrowed.bytes);
    }

    pub const DefinitionIterator = struct {
        inner: BTree.Iterator,
        start: [1]u8 = undefined,
        end: [1]u8 = undefined,

        pub fn next(self: *DefinitionIterator) VectorCatalogError!?VectorDefinition {
            const entry = self.inner.next() catch |err| return mapBTreeError(err);
            const found = entry orelse return null;
            return try VectorDefinition.decode(found.key, found.value);
        }

        pub fn deinit(self: *DefinitionIterator) void {
            self.inner.deinit();
        }
    };

    pub fn iterate(self: *Self, kind: VectorEntityKind, out: *DefinitionIterator) VectorCatalogError!void {
        out.start = .{@intFromEnum(kind)};
        out.end = .{@intFromEnum(kind) + 1};
        out.inner = self.catalog.range(&out.start, &out.end) catch |err| return mapBTreeError(err);
    }
};

pub fn definitionKey(kind: VectorEntityKind, scope_id: SymbolId, property_id: SymbolId) [DEFINITION_KEY_SIZE]u8 {
    var key: [DEFINITION_KEY_SIZE]u8 = undefined;
    key[0] = @intFromEnum(kind);
    std.mem.writeInt(u16, key[1..3], scope_id, .big);
    std.mem.writeInt(u16, key[3..5], property_id, .big);
    return key;
}

fn mapBTreeError(err: BTreeError) VectorCatalogError {
    return switch (err) {
        BTreeError.KeyNotFound => VectorCatalogError.NotFound,
        BTreeError.DuplicateKey => VectorCatalogError.AlreadyExists,
        BTreeError.OutOfMemory => VectorCatalogError.OutOfMemory,
        else => VectorCatalogError.IoError,
    };
}

test "vector catalog keys stay disjoint from property and fts catalog keys" {
    const key = definitionKey(.node, 7, 9);
    try std.testing.expect(key[0] == 5);
    try std.testing.expect(key[0] > 4);
}

test "vector definition round-trips through 24-byte catalog record" {
    const def = VectorDefinition{
        .kind = .node,
        .scope_id = 12,
        .property_id = 34,
        .dimensions = 768,
        .metric = .dot_product,
        .m = 16,
        .m_max0 = 32,
        .ef_construction = 200,
        .sq8_sync_tag = SQ8_SYNC_VALID_TAG,
        .vector_first_page = 101,
        .vector_sq8_first_page = 102,
        .hnsw_tree_root = 103,
    };
    const key = definitionKey(def.kind, def.scope_id, def.property_id);
    const val = def.encodeValue();
    const decoded = try VectorDefinition.decode(&key, &val);
    try std.testing.expectEqual(def.scope_id, decoded.scope_id);
    try std.testing.expectEqual(def.property_id, decoded.property_id);
    try std.testing.expectEqual(def.dimensions, decoded.dimensions);
    try std.testing.expectEqual(def.metric, decoded.metric);
    try std.testing.expectEqual(def.m, decoded.m);
    try std.testing.expectEqual(def.m_max0, decoded.m_max0);
    try std.testing.expectEqual(def.ef_construction, decoded.ef_construction);
    try std.testing.expect(decoded.isSq8SyncValid());
    try std.testing.expectEqual(@as(PageId, 101), decoded.vector_first_page);
    try std.testing.expectEqual(@as(PageId, 102), decoded.vector_sq8_first_page);
    try std.testing.expectEqual(@as(PageId, 103), decoded.hnsw_tree_root);
}
