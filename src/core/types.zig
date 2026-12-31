//! Core type definitions for Lattice database.
//!
//! These types form the foundation of the database, defining identifiers,
//! property values, and constants used throughout the codebase.

const std = @import("std");

/// Page identifier - supports up to 16TB at 4KB pages
pub const PageId = u32;

/// Node identifier
pub const NodeId = u64;

/// Edge identifier
pub const EdgeId = u64;

/// Label identifier (max 65535 labels)
pub const LabelId = u16;

/// Property key identifier (max 65535 properties per node/edge)
pub const PropertyId = u16;

/// Null page marker
pub const NULL_PAGE: PageId = 0;

/// Null node marker
pub const NULL_NODE: NodeId = 0;

/// Null edge marker
pub const NULL_EDGE: EdgeId = 0;

/// Database file magic number: "LTDB" (0x4C544442)
pub const MAGIC_NUMBER: u32 = 0x4C544442;

/// WAL file magic number: "WLOG" (0x574C4F47)
pub const WAL_MAGIC_NUMBER: u32 = 0x574C4F47;

/// Default page size in bytes
pub const DEFAULT_PAGE_SIZE: u32 = 4096;

/// File format version.
///
/// 4 (0.17.0) added the node id counter and the vector index configuration
/// to the file header, past the end of the header 3 knows (see `FileHeader`),
/// and ordered property indexes, whose entries 0.16.0 (format 3) would read
/// as if they were digests and so answer every lookup with nothing.
///
/// 5 writes ids as big-endian B-tree keys, so ids handed out in order are
/// stored in order (see `id_key.zig`). Only files created in format 5 use
/// that layout, and they say so in the header (`FileFlags.ORDERED_ID_KEYS`)
/// and require a format-5 reader. A file created earlier keeps its
/// little-endian keys and stays readable by format-4 releases.
///
/// 6 adds content-addressed blobs (`FileHeader.blobs_root_page`), the 16-byte
/// `Span` property value type (`tag = 9`), and inline short full-text posting
/// lists inside `fts_dict` B+Tree leaves (`ReaderReason.inline_fts_postings`).
/// Files that hold neither keep `min_reader_version` unchanged so older
/// releases continue to read them.
pub const FORMAT_VERSION: u16 = 6;

/// The `min_reader_version` this release writes for a file that uses nothing
/// a format-3 reader (0.16.0) would misread. Such a reader ignores the
/// format-4 header fields and drops them when it writes the header, which
/// this release notices and recovers from, so it is not locked out. What
/// does raise the version, and to what, is listed in
/// `FileHeader.ReaderReason`: a file that holds any of it needs at least
/// `REASONS_READER_VERSION`, and a file with ordered id keys
/// `ORDERED_ID_KEYS_READER_VERSION`.
pub const MIN_READER_VERSION: u16 = 3;

/// The `min_reader_version` of a file holding something format 4 introduced
/// that 0.16.0 would misread rather than refuse: a vector index whose metric
/// or connection count format 3 cannot express, an ordered property index,
/// changefeed events in the compact format, or a full-text index that stores
/// positions. Every format-4 release (0.17.0 on) reads all of them, so they
/// require 4, not this release's format: a file that holds them but keeps
/// little-endian id keys stays open to 0.17.x and 0.18.x.
pub const REASONS_READER_VERSION: u16 = 4;

/// The `min_reader_version` of a file whose id keys are big-endian. A
/// format-4 release would read those keys as little-endian ids and find
/// nothing where it looked, so it has to refuse the file.
pub const ORDERED_ID_KEYS_READER_VERSION: u16 = 5;

/// The `min_reader_version` of a file that stores `Span` values and a `BLOBS`
/// B+Tree. Earlier releases do not know value tag 9 and would reject node or
/// edge records holding a span as corrupted data instead of reporting a version
/// mismatch on open.
pub const BLOBS_READER_VERSION: u16 = 6;

/// The `min_reader_version` of a file whose `fts_dict` B+Tree leaves store
/// short posting lists inline (`posting_page == 0` with inline varint payload).
/// Earlier releases treat `posting_page == 0` as an empty term and would miss
/// matches on inline terms unless prevented from opening the file.
pub const INLINE_FTS_READER_VERSION: u16 = 6;

/// The `min_reader_version` of a file whose full-text index stores compound
/// identifier sub-tokens (`snake_case` / `camelCase`) or `\x01`-prefixed 3-gram
/// postings for infix substring search. Earlier releases do not split
/// identifier queries or filter `\x01` trigram keys from dictionary walks.
pub const FTS_SUBTOKENS_READER_VERSION: u16 = 6;

/// The `min_reader_version` of a file whose vector index configures a non-default
/// hot quantization tier (`SQ4`, `BQ1`, or `f32`-only). Default `SQ8` indexes do
/// not set this reason bit.
pub const VECTOR_QUANTIZATION_READER_VERSION: u16 = 6;

comptime {
    std.debug.assert(MIN_READER_VERSION < REASONS_READER_VERSION);
    std.debug.assert(INLINE_FTS_READER_VERSION <= FORMAT_VERSION);
    std.debug.assert(VECTOR_QUANTIZATION_READER_VERSION <= FORMAT_VERSION);
    std.debug.assert(REASONS_READER_VERSION < ORDERED_ID_KEYS_READER_VERSION);
    std.debug.assert(ORDERED_ID_KEYS_READER_VERSION < BLOBS_READER_VERSION);
    std.debug.assert(BLOBS_READER_VERSION <= FORMAT_VERSION);
}

/// A 16-byte byte-range slice into an immutable content-addressed blob stored
/// in the database's `BLOBS` B+Tree. Fits inside the existing 16-byte union
/// payload of `PropertyValue`, `ResultValue`, and `lattice_value` without
/// growing in-memory value size.
pub const Span = extern struct {
    blob_id: u64,
    offset: u32,
    length: u32,

    pub fn eql(a: Span, b: Span) bool {
        return a.blob_id == b.blob_id and a.offset == b.offset and a.length == b.length;
    }

    pub fn order(a: Span, b: Span) std.math.Order {
        const c1 = std.math.order(a.blob_id, b.blob_id);
        if (c1 != .eq) return c1;
        const c2 = std.math.order(a.offset, b.offset);
        if (c2 != .eq) return c2;
        return std.math.order(a.length, b.length);
    }

    comptime {
        std.debug.assert(@sizeOf(Span) == 16);
    }
};

/// Property value - a tagged union supporting multiple types
pub const PropertyValue = union(enum) {
    null_val: void,
    bool_val: bool,
    int_val: i64,
    float_val: f64,
    string_val: []const u8,
    bytes_val: []const u8,
    vector_val: []const f32,
    list_val: []const PropertyValue,
    map_val: []const MapEntry,
    span_val: Span,

    pub const MapEntry = struct {
        key: []const u8,
        value: PropertyValue,
    };

    pub fn clone(self: PropertyValue, allocator: std.mem.Allocator) std.mem.Allocator.Error!PropertyValue {
        return switch (self) {
            .null_val => .{ .null_val = {} },
            .bool_val => |b| .{ .bool_val = b },
            .int_val => |i| .{ .int_val = i },
            .float_val => |f| .{ .float_val = f },
            .string_val => |s| .{ .string_val = try allocator.dupe(u8, s) },
            .bytes_val => |b| .{ .bytes_val = try allocator.dupe(u8, b) },
            .vector_val => |v| .{ .vector_val = try allocator.dupe(f32, v) },
            .list_val => |list| blk: {
                const cloned_list = try allocator.alloc(PropertyValue, list.len);
                var initialized: usize = 0;
                errdefer {
                    for (cloned_list[0..initialized]) |*item| {
                        item.deinit(allocator);
                    }
                    allocator.free(cloned_list);
                }

                for (list, 0..) |item, i| {
                    cloned_list[i] = try item.clone(allocator);
                    initialized += 1;
                }

                break :blk .{ .list_val = cloned_list };
            },
            .map_val => |map| blk: {
                const cloned_map = try allocator.alloc(MapEntry, map.len);
                var initialized: usize = 0;
                errdefer {
                    for (cloned_map[0..initialized]) |*entry| {
                        allocator.free(entry.key);
                        var mutable_value = entry.value;
                        mutable_value.deinit(allocator);
                    }
                    allocator.free(cloned_map);
                }

                for (map, 0..) |entry, i| {
                    const key = try allocator.dupe(u8, entry.key);
                    errdefer allocator.free(key);

                    const value = try entry.value.clone(allocator);
                    errdefer {
                        var mutable_value = value;
                        mutable_value.deinit(allocator);
                    }

                    cloned_map[i] = .{
                        .key = key,
                        .value = value,
                    };
                    initialized += 1;
                }

                break :blk .{ .map_val = cloned_map };
            },
            .span_val => |sp| .{ .span_val = sp },
        };
    }

    pub fn deinit(self: *PropertyValue, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .string_val => |s| allocator.free(s),
            .bytes_val => |b| allocator.free(b),
            .vector_val => |v| allocator.free(v),
            .list_val => |list| {
                for (list) |*item| {
                    var mutable_item = item.*;
                    mutable_item.deinit(allocator);
                }
                allocator.free(list);
            },
            .map_val => |map| {
                for (map) |*entry| {
                    allocator.free(entry.key);
                    var mutable_value = entry.value;
                    mutable_value.deinit(allocator);
                }
                allocator.free(map);
            },
            else => {},
        }
    }
};

/// Vector dimension type
pub const VectorDimension = u16;

/// Maximum supported vector dimensions
pub const MAX_VECTOR_DIMENSIONS: VectorDimension = 4096;

/// Minimum vector dimensions required for 1-bit Binary Quantization (`BQ1`).
pub const BQ1_MIN_VECTOR_DIMENSIONS: VectorDimension = 1024;

/// Vector dimension validation error
pub const VectorDimensionError = error{
    InvalidVectorDimensions,
};

/// Return true when a vector dimension count is within the supported range.
pub fn isValidVectorDimensions(dimensions: anytype) bool {
    return dimensions > 0 and dimensions <= MAX_VECTOR_DIMENSIONS;
}

/// Validate a vector dimension count against the supported range.
pub fn validateVectorDimensions(dimensions: anytype) VectorDimensionError!void {
    if (!isValidVectorDimensions(dimensions)) {
        return VectorDimensionError.InvalidVectorDimensions;
    }
}

/// Error codes for database operations
pub const Error = error{
    OutOfMemory,
    IoError,
    Corruption,
    InvalidArgument,
    NotFound,
    AlreadyExists,
    TransactionAborted,
    LockTimeout,
    ReadOnly,
    Full,
    VersionMismatch,
    ChecksumMismatch,
};

test "property value null" {
    const val = PropertyValue{ .null_val = {} };
    _ = val;
}

test "property value int" {
    const val = PropertyValue{ .int_val = 42 };
    try std.testing.expectEqual(@as(i64, 42), val.int_val);
}

test "property value clone deep copies heap-backed variants" {
    const allocator = std.testing.allocator;

    const payload = [_]u8{ 0xAB, 0xCD };
    const embedding = [_]f32{ 0.25, 0.5, 0.75 };
    var tags = [_]PropertyValue{
        .{ .string_val = "graph" },
        .{ .bytes_val = &payload },
    };
    var entries = [_]PropertyValue.MapEntry{
        .{ .key = "name", .value = .{ .string_val = "Alice" } },
        .{ .key = "embedding", .value = .{ .vector_val = &embedding } },
        .{ .key = "tags", .value = .{ .list_val = &tags } },
    };

    var cloned = try (PropertyValue{ .map_val = &entries }).clone(allocator);
    defer cloned.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 3), cloned.map_val.len);
    try std.testing.expectEqualStrings("name", cloned.map_val[0].key);
    try std.testing.expectEqualStrings("Alice", cloned.map_val[0].value.string_val);
    try std.testing.expect(cloned.map_val[0].key.ptr != entries[0].key.ptr);
    try std.testing.expect(cloned.map_val[0].value.string_val.ptr != entries[0].value.string_val.ptr);

    try std.testing.expectEqualSlices(f32, embedding[0..], cloned.map_val[1].value.vector_val);
    try std.testing.expect(cloned.map_val[1].value.vector_val.ptr != embedding[0..].ptr);

    const cloned_tags = cloned.map_val[2].value.list_val;
    try std.testing.expectEqual(@as(usize, 2), cloned_tags.len);
    try std.testing.expect(cloned_tags.ptr != tags[0..].ptr);
    try std.testing.expectEqualStrings("graph", cloned_tags[0].string_val);
    try std.testing.expect(cloned_tags[0].string_val.ptr != tags[0].string_val.ptr);
    try std.testing.expectEqualSlices(u8, payload[0..], cloned_tags[1].bytes_val);
    try std.testing.expect(cloned_tags[1].bytes_val.ptr != payload[0..].ptr);
}
