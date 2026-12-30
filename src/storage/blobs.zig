//! Content-Addressed Immutable Blobs & Spans (`BLOBS` B+Tree).
//!
//! Backs LatticeDB's 16-byte `Span { blob_id: u64, offset: u32, length: u32 }`
//! value type using one lazy B+Tree rooted at `FileHeader.blobs_root_page`:
//!
//!   - `0x00 || "meta"` (5 B)                     -> `next_blob_id: u64 LE, next_chunk_id: u64 LE` (16 B)
//!   - `0x01 || is_text (u8) || blake3[32]` (34 B)-> `blob_id: u64 LE` (8 B)
//!   - `0x02 || blob_id_be[8]` (9 B)              -> `BlobMeta` (64 B)
//!   - `0x03 || chunk_id_be[8]` (9 B)             -> `ChunkHeader (12 B) || payload`
//!   - `0x04 || release_ts_be[8] || blob_id_be[8]`-> empty (0 B) deferred zero-ref queue
//!
//! Design properties:
//!   - Lazy on disk and in RAM: databases without spans allocate 0 `BLOBS` pages,
//!     keep `min_reader_version` unchanged, and allocate 0 bytes of chunk cache.
//!   - Small blobs (`<= chunk_size / 2`) committed in the same transaction pack
//!     into shared chunks without crossing a chunk boundary; large blobs own
//!     consecutive `chunk_id`s (`chunk_idx = offset / chunk_size`).
//!   - Committed chunks are 100% immutable (never reopened by later commits).
//!   - Each chunk uses pure-Zig `lz4` with automatic `raw` fallback when LZ4
//!     saves `< 3.1%`, read through `BufferPool.fetchPageCold` into a lazily
//!     allocated decompressed chunk cache (`min(8 MiB, buffer_pool_bytes / 8)`).

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const Blake3 = std.crypto.hash.Blake3;

const types = lattice.core.types;
const PageId = types.PageId;
const NULL_PAGE = types.NULL_PAGE;
const Span = types.Span;
const PropertyValue = types.PropertyValue;

const btree_mod = lattice.storage.btree;
const BTree = btree_mod.BTree;
const BTreeError = btree_mod.BTreeError;
const BufferPool = lattice.storage.buffer_pool.BufferPool;
const lz4 = lattice.storage.lz4;

pub const DEFAULT_CHUNK_SIZE: u32 = 32 * 1024;
pub const MIN_CHUNK_SIZE: u32 = 4 * 1024;
pub const MAX_CHUNK_SIZE: u32 = 256 * 1024;
pub const MAX_DEFAULT_CACHE_BYTES: usize = 8 * 1024 * 1024;

pub const PREFIX_META: u8 = 0x00;
pub const PREFIX_HASH: u8 = 0x01;
pub const PREFIX_BLOB: u8 = 0x02;
pub const PREFIX_CHUNK: u8 = 0x03;
pub const PREFIX_REMOVAL: u8 = 0x04;

pub const BLOB_FLAG_IS_TEXT: u8 = 0x01;
pub const CHUNK_FLAG_PACKED: u8 = 0x01;

pub const BlobError = error{
    OutOfMemory,
    IoError,
    BufferPoolFull,
    Corruption,
    NotFound,
    InvalidSpanRange,
    InvalidUtf8,
    Utf8BoundarySplit,
    NotTextBlob,
    ValueTooLarge,
    ActiveReadersPresent,
};

pub const ChunkCodec = enum(u8) {
    raw = 0,
    lz4 = 1,
};

pub const BlobMeta = struct {
    byte_length: u32,
    flags: u8,
    /// Per-blob chunk stride in bytes for multi-chunk (`chunk_count > 1`) blobs,
    /// stored in bytes `5..8` (`u24` LE, up to 16 MiB - 1) so databases remain
    /// readable, verifiable, and GC-able even if `blob_chunk_size` changes across opens.
    chunk_stride: u32 = 0,
    blake3_hash: [32]u8,
    ref_count: u64,
    first_chunk_id: u64,
    chunk_count: u32,
    offset_in_first_chunk: u32,

    pub const SERIALIZED_SIZE: usize = 64;

    pub fn isText(self: BlobMeta) bool {
        return (self.flags & BLOB_FLAG_IS_TEXT) != 0;
    }

    pub fn effectiveChunkStride(self: BlobMeta, fallback: u32) usize {
        return if (self.chunk_stride > 0) self.chunk_stride else fallback;
    }

    pub fn serialize(self: BlobMeta) [SERIALIZED_SIZE]u8 {
        var buf: [SERIALIZED_SIZE]u8 = [_]u8{0} ** SERIALIZED_SIZE;
        std.mem.writeInt(u32, buf[0..4], self.byte_length, .little);
        buf[4] = self.flags;
        std.mem.writeInt(u24, buf[5..8], @intCast(@min(self.chunk_stride, std.math.maxInt(u24))), .little);
        @memcpy(buf[8..40], &self.blake3_hash);
        std.mem.writeInt(u64, buf[40..48], self.ref_count, .little);
        std.mem.writeInt(u64, buf[48..56], self.first_chunk_id, .little);
        std.mem.writeInt(u32, buf[56..60], self.chunk_count, .little);
        std.mem.writeInt(u32, buf[60..64], self.offset_in_first_chunk, .little);
        return buf;
    }

    pub fn deserialize(bytes: []const u8) BlobError!BlobMeta {
        if (bytes.len != SERIALIZED_SIZE) return BlobError.Corruption;
        return .{
            .byte_length = std.mem.readInt(u32, bytes[0..4], .little),
            .flags = bytes[4],
            .chunk_stride = std.mem.readInt(u24, bytes[5..8], .little),
            .blake3_hash = bytes[8..40].*,
            .ref_count = std.mem.readInt(u64, bytes[40..48], .little),
            .first_chunk_id = std.mem.readInt(u64, bytes[48..56], .little),
            .chunk_count = std.mem.readInt(u32, bytes[56..60], .little),
            .offset_in_first_chunk = std.mem.readInt(u32, bytes[60..64], .little),
        };
    }
};

pub const ChunkHeader = struct {
    codec: ChunkCodec,
    flags: u8 = 0,
    raw_length: u32,
    live_bytes: u32,

    pub const SERIALIZED_SIZE: usize = 12;

    pub fn isPacked(self: ChunkHeader) bool {
        return (self.flags & CHUNK_FLAG_PACKED) != 0;
    }

    pub fn serialize(self: ChunkHeader, out: *[SERIALIZED_SIZE]u8) void {
        out[0] = @intFromEnum(self.codec);
        out[1] = self.flags;
        out[2] = 0;
        out[3] = 0;
        std.mem.writeInt(u32, out[4..8], self.raw_length, .little);
        std.mem.writeInt(u32, out[8..12], self.live_bytes, .little);
    }

    pub fn deserialize(bytes: []const u8) BlobError!ChunkHeader {
        if (bytes.len < SERIALIZED_SIZE) return BlobError.Corruption;
        const codec = std.enums.fromInt(ChunkCodec, bytes[0]) orelse return BlobError.Corruption;
        const raw_length = std.mem.readInt(u32, bytes[4..8], .little);
        const live_bytes = std.mem.readInt(u32, bytes[8..12], .little);
        if (raw_length == 0 or live_bytes > raw_length) return BlobError.Corruption;
        return .{
            .codec = codec,
            .flags = bytes[1],
            .raw_length = raw_length,
            .live_bytes = live_bytes,
        };
    }
};

pub const HashLookupKey = struct {
    is_text: bool,
    hash: [32]u8,
};

pub const StagedBlobInput = struct {
    blob_id: u64,
    is_text: bool,
    hash: [32]u8,
    data: []const u8,
};

pub const PackedBlobEntry = struct {
    blob_id: u64,
    meta: BlobMeta,
};

pub const PackedChunkEntry = struct {
    chunk_id: u64,
    header: ChunkHeader,
    /// Owned slice holding `[ChunkHeader (12B) || payload_bytes]` ready for
    /// direct `0x03` B+Tree insertion and WAL `blob_put` logging.
    encoded_record: []u8,
};

pub const PackedBatch = struct {
    blobs: []PackedBlobEntry,
    chunks: []PackedChunkEntry,
    next_blob_id: u64,
    next_chunk_id: u64,

    pub fn deinit(self: *PackedBatch, allocator: Allocator) void {
        for (self.chunks) |c| {
            allocator.free(c.encoded_record);
        }
        allocator.free(self.chunks);
        allocator.free(self.blobs);
        self.* = undefined;
    }
};

pub const GcStats = struct {
    chunks_scanned: u64 = 0,
    chunks_compacted: u64 = 0,
    blobs_relocated: u64 = 0,
    bytes_reclaimed: u64 = 0,
};

pub const IntegrityStats = struct {
    blobs_checked: u64 = 0,
    chunks_checked: u64 = 0,
    queued_removals: u64 = 0,
    total_raw_bytes: u64 = 0,
    total_compressed_bytes: u64 = 0,
};

pub const SpanRangeRead = struct {
    bytes_read: usize,
    is_text: bool,
};

const CachedChunk = struct {
    data: []u8,
    usage: bool = true,
};

const META_KEY = [5]u8{ PREFIX_META, 'm', 'e', 't', 'a' };

fn makeHashKey(is_text: bool, hash: [32]u8) [34]u8 {
    var k: [34]u8 = undefined;
    k[0] = PREFIX_HASH;
    k[1] = if (is_text) 1 else 0;
    @memcpy(k[2..34], &hash);
    return k;
}

fn makeIdKey(prefix: u8, id: u64) [9]u8 {
    var k: [9]u8 = undefined;
    k[0] = prefix;
    std.mem.writeInt(u64, k[1..9], id, .big);
    return k;
}

fn makeRemovalKey(release_ts: u64, blob_id: u64) [17]u8 {
    var k: [17]u8 = undefined;
    k[0] = PREFIX_REMOVAL;
    std.mem.writeInt(u64, k[1..9], release_ts, .big);
    std.mem.writeInt(u64, k[9..17], blob_id, .big);
    return k;
}

fn mapBTreeErr(err: BTreeError) BlobError {
    return switch (err) {
        BTreeError.OutOfMemory => BlobError.OutOfMemory,
        BTreeError.BufferPoolFull => BlobError.BufferPoolFull,
        BTreeError.InvalidPage => BlobError.Corruption,
        BTreeError.ValueTooLarge, BTreeError.PageFull => BlobError.ValueTooLarge,
        else => BlobError.IoError,
    };
}

pub fn computeBlake3(data: []const u8) [32]u8 {
    var out: [32]u8 = undefined;
    Blake3.hash(data, &out, .{});
    return out;
}

/// Accumulate `delta` (+1 or -1) for every `Span` inside `value` (recursing
/// into nested `list_val` and `map_val` containers).
pub fn collectValueSpanDeltas(
    allocator: Allocator,
    deltas: *std.AutoHashMapUnmanaged(u64, i64),
    value: PropertyValue,
    delta: i64,
) Allocator.Error!void {
    switch (value) {
        .span_val => |sp| {
            const gop = try deltas.getOrPut(allocator, sp.blob_id);
            if (!gop.found_existing) {
                gop.value_ptr.* = delta;
            } else {
                gop.value_ptr.* += delta;
            }
        },
        .list_val => |items| {
            for (items) |item| {
                try collectValueSpanDeltas(allocator, deltas, item, delta);
            }
        },
        .map_val => |entries| {
            for (entries) |entry| {
                try collectValueSpanDeltas(allocator, deltas, entry.value, delta);
            }
        },
        else => {},
    }
}

pub fn valueContainsSpan(value: PropertyValue) bool {
    return switch (value) {
        .span_val => true,
        .list_val => |items| {
            for (items) |item| {
                if (valueContainsSpan(item)) return true;
            }
            return false;
        },
        .map_val => |entries| {
            for (entries) |entry| {
                if (valueContainsSpan(entry.value)) return true;
            }
            return false;
        },
        else => false,
    };
}

/// Compress `raw` into a serialized `0x03` chunk record (`ChunkHeader || payload`),
/// automatically falling back to `ChunkCodec.raw` when LZ4 saves `< 3.1%`.
pub fn encodeChunkRecord(
    allocator: Allocator,
    raw: []const u8,
    live_bytes: u32,
    is_packed: bool,
) BlobError!struct { header: ChunkHeader, record: []u8 } {
    std.debug.assert(raw.len > 0 and raw.len <= std.math.maxInt(u32));
    const flags: u8 = if (is_packed) CHUNK_FLAG_PACKED else 0;
    const min_lz4_target: usize = raw.len - (raw.len / 32);

    if (raw.len >= 64) {
        if (lz4.maxCompressedLen(raw.len)) |max_comp| {
            const scratch = allocator.alloc(u8, ChunkHeader.SERIALIZED_SIZE + max_comp) catch {
                return BlobError.OutOfMemory;
            };
            if (lz4.compress(raw, scratch[ChunkHeader.SERIALIZED_SIZE..])) |comp_len| {
                if (comp_len > 0 and comp_len < min_lz4_target) {
                    const hdr = ChunkHeader{
                        .codec = .lz4,
                        .flags = flags,
                        .raw_length = @intCast(raw.len),
                        .live_bytes = live_bytes,
                    };
                    hdr.serialize(scratch[0..ChunkHeader.SERIALIZED_SIZE]);
                    const total_len = ChunkHeader.SERIALIZED_SIZE + comp_len;
                    const shrunk = allocator.realloc(scratch, total_len) catch scratch[0..total_len];
                    return .{ .header = hdr, .record = shrunk };
                }
            } else |_| {}
            allocator.free(scratch);
        }
    }

    const record = allocator.alloc(u8, ChunkHeader.SERIALIZED_SIZE + raw.len) catch {
        return BlobError.OutOfMemory;
    };
    const hdr = ChunkHeader{
        .codec = .raw,
        .flags = flags,
        .raw_length = @intCast(raw.len),
        .live_bytes = live_bytes,
    };
    hdr.serialize(record[0..ChunkHeader.SERIALIZED_SIZE]);
    @memcpy(record[ChunkHeader.SERIALIZED_SIZE..], raw);
    return .{ .header = hdr, .record = record };
}

pub const BlobStore = struct {
    allocator: Allocator,
    bp: *BufferPool,
    tree: ?BTree = null,
    chunk_size: u32 = DEFAULT_CHUNK_SIZE,
    next_blob_id: u64 = 1,
    next_chunk_id: u64 = 1,

    // Lazily allocated decompressed chunk cache (0 bytes until first chunk read)
    cache_mutex: compat.Mutex = .{},
    cache_map: std.AutoHashMapUnmanaged(u64, CachedChunk) = .empty,
    cache_ring: std.ArrayListUnmanaged(u64) = .empty,
    cache_hand: usize = 0,
    cache_bytes: usize = 0,
    max_cache_bytes: usize = MAX_DEFAULT_CACHE_BYTES,

    const Self = @This();

    pub fn init(
        allocator: Allocator,
        bp: *BufferPool,
        root_page: PageId,
        buffer_pool_bytes: usize,
        chunk_size: u32,
    ) BlobError!Self {
        const clamped_chunk = std.math.clamp(chunk_size, MIN_CHUNK_SIZE, MAX_CHUNK_SIZE);
        const min_cache = @as(usize, clamped_chunk) * 2;
        const max_cache = @max(min_cache, @min(MAX_DEFAULT_CACHE_BYTES, buffer_pool_bytes / 8));

        var self = Self{
            .allocator = allocator,
            .bp = bp,
            .chunk_size = clamped_chunk,
            .max_cache_bytes = max_cache,
        };

        if (root_page != NULL_PAGE) {
            var t = BTree.open(allocator, bp, root_page);
            t.skip_overflow_lz4 = true;
            t.cold_overflow_reads = true;
            self.tree = t;
            try self.loadCounters();
        }

        return self;
    }

    pub fn deinit(self: *Self) void {
        self.clearCache();
        self.cache_map.deinit(self.allocator);
        self.cache_ring.deinit(self.allocator);
    }

    pub fn clearCache(self: *Self) void {
        self.cache_mutex.lock();
        defer self.cache_mutex.unlock();

        var it = self.cache_map.valueIterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.data);
        }
        self.cache_map.clearRetainingCapacity();
        self.cache_ring.clearRetainingCapacity();
        self.cache_hand = 0;
        self.cache_bytes = 0;
    }

    fn evictCacheChunk(self: *Self, chunk_id: u64) void {
        self.cache_mutex.lock();
        defer self.cache_mutex.unlock();

        if (self.cache_map.fetchRemove(chunk_id)) |kv| {
            self.cache_bytes -|= kv.value.data.len;
            self.allocator.free(kv.value.data);
        }
    }

    pub fn rootPage(self: *const Self) PageId {
        return if (self.tree) |t| t.getRootPage() else NULL_PAGE;
    }

    pub fn ensureTree(self: *Self) BlobError!*BTree {
        if (self.tree == null) {
            var t = BTree.init(self.allocator, self.bp) catch |err| return mapBTreeErr(err);
            t.skip_overflow_lz4 = true;
            t.cold_overflow_reads = true;
            self.tree = t;
            try self.persistCounters();
        }
        return &self.tree.?;
    }

    fn loadCounters(self: *Self) BlobError!void {
        const tree = &(self.tree orelse return);
        const raw = (tree.get(&META_KEY) catch |err| return mapBTreeErr(err)) orelse return;
        defer tree.freeValue(raw);
        if (raw.len != 16) return BlobError.Corruption;
        self.next_blob_id = @max(1, std.mem.readInt(u64, raw[0..8], .little));
        self.next_chunk_id = @max(1, std.mem.readInt(u64, raw[8..16], .little));
    }

    pub fn persistCounters(self: *Self) BlobError!void {
        const tree = try self.ensureTree();
        var buf: [16]u8 = undefined;
        std.mem.writeInt(u64, buf[0..8], self.next_blob_id, .little);
        std.mem.writeInt(u64, buf[8..16], self.next_chunk_id, .little);
        try upsertEntry(tree, &META_KEY, &buf);
    }

    fn upsertEntry(tree: *BTree, key: []const u8, value: []const u8) BlobError!void {
        tree.replace(key, value) catch |err| switch (err) {
            BTreeError.KeyNotFound => {
                tree.insert(key, value) catch |ins_err| return mapBTreeErr(ins_err);
            },
            else => return mapBTreeErr(err),
        };
    }

    fn deleteIfPresent(tree: *BTree, key: []const u8) BlobError!void {
        tree.delete(key) catch |err| switch (err) {
            BTreeError.KeyNotFound => {},
            else => return mapBTreeErr(err),
        };
    }

    pub fn reserveBlobId(self: *Self) u64 {
        const id = self.next_blob_id;
        self.next_blob_id += 1;
        return id;
    }

    pub fn lookupByHash(self: *Self, is_text: bool, hash: [32]u8) BlobError!?u64 {
        const tree = &(self.tree orelse return null);
        const key = makeHashKey(is_text, hash);
        var borrowed = (tree.getBorrowed(&key) catch |err| return mapBTreeErr(err)) orelse return null;
        defer borrowed.release();
        if (borrowed.bytes.len != 8) return BlobError.Corruption;
        return std.mem.readInt(u64, borrowed.bytes[0..8], .little);
    }

    pub fn getMeta(self: *Self, blob_id: u64) BlobError!?BlobMeta {
        const tree = &(self.tree orelse return null);
        const key = makeIdKey(PREFIX_BLOB, blob_id);
        var borrowed = (tree.getBorrowed(&key) catch |err| return mapBTreeErr(err)) orelse return null;
        defer borrowed.release();
        return try BlobMeta.deserialize(borrowed.bytes);
    }

    /// Pack surviving staged blobs into immutable compressed/raw chunks without
    /// mutating the B+Tree yet (ready for WAL logging followed by B+Tree apply).
    pub fn packStagedBlobs(
        self: *Self,
        allocator: Allocator,
        staged: []const StagedBlobInput,
    ) BlobError!PackedBatch {
        var blobs_out: std.ArrayListUnmanaged(PackedBlobEntry) = .empty;
        errdefer blobs_out.deinit(allocator);
        blobs_out.ensureTotalCapacity(allocator, staged.len) catch return BlobError.OutOfMemory;

        var chunks_out: std.ArrayListUnmanaged(PackedChunkEntry) = .empty;
        errdefer {
            for (chunks_out.items) |c| allocator.free(c.encoded_record);
            chunks_out.deinit(allocator);
        }

        const chunk_cap: usize = self.chunk_size;
        const pack_threshold: usize = chunk_cap / 2;

        var acc_buf = allocator.alloc(u8, chunk_cap) catch return BlobError.OutOfMemory;
        defer allocator.free(acc_buf);
        var acc_len: usize = 0;
        var acc_chunk_id: u64 = 0;
        var acc_blob_count: usize = 0;

        var next_cid = self.next_chunk_id;
        var max_bid = self.next_blob_id;

        const flushAccumulator = struct {
            fn run(
                alloc: Allocator,
                list: *std.ArrayListUnmanaged(PackedChunkEntry),
                buf: []const u8,
                len: *usize,
                cid: u64,
                blob_cnt: *usize,
            ) BlobError!void {
                if (len.* == 0) return;
                const encoded = try encodeChunkRecord(alloc, buf[0..len.*], @intCast(len.*), blob_cnt.* > 1);
                list.append(alloc, .{
                    .chunk_id = cid,
                    .header = encoded.header,
                    .encoded_record = encoded.record,
                }) catch {
                    alloc.free(encoded.record);
                    return BlobError.OutOfMemory;
                };
                len.* = 0;
                blob_cnt.* = 0;
            }
        }.run;

        for (staged) |item| {
            if (item.data.len > std.math.maxInt(u32)) return BlobError.ValueTooLarge;
            if (item.blob_id >= max_bid) max_bid = item.blob_id + 1;
            const flags: u8 = if (item.is_text) BLOB_FLAG_IS_TEXT else 0;

            if (item.data.len == 0) {
                blobs_out.appendAssumeCapacity(.{
                    .blob_id = item.blob_id,
                    .meta = .{
                        .byte_length = 0,
                        .flags = flags,
                        .blake3_hash = item.hash,
                        .ref_count = 0,
                        .first_chunk_id = 0,
                        .chunk_count = 0,
                        .offset_in_first_chunk = 0,
                    },
                });
                continue;
            }

            if (item.data.len <= pack_threshold) {
                if (acc_len > 0 and acc_len + item.data.len > chunk_cap) {
                    try flushAccumulator(allocator, &chunks_out, acc_buf, &acc_len, acc_chunk_id, &acc_blob_count);
                }
                if (acc_len == 0) {
                    acc_chunk_id = next_cid;
                    next_cid += 1;
                }
                const offset_in_chunk: u32 = @intCast(acc_len);
                @memcpy(acc_buf[acc_len..][0..item.data.len], item.data);
                acc_len += item.data.len;
                acc_blob_count += 1;

                blobs_out.appendAssumeCapacity(.{
                    .blob_id = item.blob_id,
                    .meta = .{
                        .byte_length = @intCast(item.data.len),
                        .flags = flags,
                        .blake3_hash = item.hash,
                        .ref_count = 0,
                        .first_chunk_id = acc_chunk_id,
                        .chunk_count = 1,
                        .offset_in_first_chunk = offset_in_chunk,
                    },
                });
            } else {
                // Flush pending packed accumulator first so large blob gets contiguous chunk IDs
                // cleanly without holding open an older chunk_id.
                try flushAccumulator(allocator, &chunks_out, acc_buf, &acc_len, acc_chunk_id, &acc_blob_count);

                const first_cid = next_cid;
                var offset: usize = 0;
                var c_count: u32 = 0;
                while (offset < item.data.len) {
                    const take = @min(chunk_cap, item.data.len - offset);
                    const cid = next_cid;
                    next_cid += 1;
                    c_count += 1;

                    const encoded = try encodeChunkRecord(allocator, item.data[offset..][0..take], @intCast(take), false);
                    chunks_out.append(allocator, .{
                        .chunk_id = cid,
                        .header = encoded.header,
                        .encoded_record = encoded.record,
                    }) catch {
                        allocator.free(encoded.record);
                        return BlobError.OutOfMemory;
                    };
                    offset += take;
                }

                blobs_out.appendAssumeCapacity(.{
                    .blob_id = item.blob_id,
                    .meta = .{
                        .byte_length = @intCast(item.data.len),
                        .flags = flags,
                        .chunk_stride = @intCast(chunk_cap),
                        .blake3_hash = item.hash,
                        .ref_count = 0,
                        .first_chunk_id = first_cid,
                        .chunk_count = c_count,
                        .offset_in_first_chunk = 0,
                    },
                });
            }
        }

        try flushAccumulator(allocator, &chunks_out, acc_buf, &acc_len, acc_chunk_id, &acc_blob_count);

        return .{
            .blobs = blobs_out.toOwnedSlice(allocator) catch return BlobError.OutOfMemory,
            .chunks = chunks_out.toOwnedSlice(allocator) catch return BlobError.OutOfMemory,
            .next_blob_id = max_bid,
            .next_chunk_id = next_cid,
        };
    }

    /// Apply a `PackedBatch` (at commit apply time or WAL recovery replay).
    /// Idempotent on replay: if `0x02 || blob_id` already exists on disk, its
    /// existing `ref_count` is preserved.
    pub fn applyPackedBatch(self: *Self, batch: *const PackedBatch) BlobError!void {
        if (batch.blobs.len == 0 and batch.chunks.len == 0) return;
        const tree = try self.ensureTree();

        for (batch.chunks) |chunk| {
            const ckey = makeIdKey(PREFIX_CHUNK, chunk.chunk_id);
            // If replaying onto an already-flushed tree, keep existing live_bytes
            if (tree.contains(&ckey) catch |err| return mapBTreeErr(err)) {
                continue;
            }
            try upsertEntry(tree, &ckey, chunk.encoded_record);
        }

        for (batch.blobs) |entry| {
            var meta = entry.meta;
            if (try self.getMeta(entry.blob_id)) |existing| {
                meta.ref_count = existing.ref_count;
            }
            const bkey = makeIdKey(PREFIX_BLOB, entry.blob_id);
            const meta_bytes = meta.serialize();
            try upsertEntry(tree, &bkey, &meta_bytes);

            const hkey = makeHashKey(meta.isText(), meta.blake3_hash);
            var id_le: [8]u8 = undefined;
            std.mem.writeInt(u64, &id_le, entry.blob_id, .little);
            try upsertEntry(tree, &hkey, &id_le);
        }

        if (batch.next_blob_id > self.next_blob_id) self.next_blob_id = batch.next_blob_id;
        if (batch.next_chunk_id > self.next_chunk_id) self.next_chunk_id = batch.next_chunk_id;
        try self.persistCounters();
    }

    /// Apply aggregated per-blob reference deltas (`+k` / `-k`) for a commit or
    /// recovery step. When `active_readers == 0`, zero-ref blobs and chunks are
    /// reclaimed immediately; otherwise they enter the `0x04` deferred removal queue.
    pub fn applyRefDeltas(
        self: *Self,
        deltas: *const std.AutoHashMapUnmanaged(u64, i64),
        active_readers: usize,
        commit_ts: u64,
        oldest_reader_ts: ?u64,
    ) BlobError!void {
        if (deltas.count() == 0 and self.tree == null) return;

        if (deltas.count() > 0) {
            const tree = try self.ensureTree();
            var it = deltas.iterator();
            while (it.next()) |kv| {
                const blob_id = kv.key_ptr.*;
                const delta = kv.value_ptr.*;
                if (delta == 0) continue;

                var meta = (try self.getMeta(blob_id)) orelse return BlobError.Corruption;
                const old_ref = meta.ref_count;
                const new_ref: u64 = if (delta > 0)
                    std.math.add(u64, old_ref, @intCast(delta)) catch return BlobError.ValueTooLarge
                else blk: {
                    const dec: u64 = @intCast(-delta);
                    if (dec > old_ref) return BlobError.Corruption;
                    break :blk old_ref - dec;
                };

                if (old_ref == 0 and new_ref > 0) {
                    // Resurrected while sitting in `0x04` deferred removal queue!
                    try self.removeQueuedBlob(blob_id);
                }

                if (new_ref == 0) {
                    if (active_readers == 0) {
                        try self.purgeZeroRefBlob(blob_id, meta);
                    } else {
                        meta.ref_count = 0;
                        const bkey = makeIdKey(PREFIX_BLOB, blob_id);
                        const serialized = meta.serialize();
                        try upsertEntry(tree, &bkey, &serialized);

                        const rkey = makeRemovalKey(commit_ts, blob_id);
                        try upsertEntry(tree, &rkey, &.{});
                    }
                } else {
                    meta.ref_count = new_ref;
                    const bkey = makeIdKey(PREFIX_BLOB, blob_id);
                    const serialized = meta.serialize();
                    try upsertEntry(tree, &bkey, &serialized);
                }
            }
        }

        if (self.tree != null) {
            if (active_readers == 0) {
                try self.drainRemovalQueue(null);
            } else if (oldest_reader_ts) |horizon| {
                try self.drainRemovalQueue(horizon);
            }
        }
    }

    fn removeQueuedBlob(self: *Self, target_blob_id: u64) BlobError!void {
        const tree = &(self.tree orelse return);
        const start_key = [1]u8{PREFIX_REMOVAL};
        const end_key = [1]u8{PREFIX_REMOVAL + 1};

        var to_delete: std.ArrayListUnmanaged([17]u8) = .empty;
        defer to_delete.deinit(self.allocator);

        {
            var iter = tree.range(&start_key, &end_key) catch |err| return mapBTreeErr(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapBTreeErr(err)) |entry| {
                if (entry.key.len != 17) continue;
                const bid = std.mem.readInt(u64, entry.key[9..17], .big);
                if (bid == target_blob_id) {
                    to_delete.append(self.allocator, entry.key[0..17].*) catch return BlobError.OutOfMemory;
                }
            }
        }
        for (to_delete.items) |k| {
            try deleteIfPresent(tree, &k);
        }
    }

    /// Drain `0x04` queued removals with `release_ts < before_ts` (or all entries
    /// when `before_ts == null`, e.g. on open after WAL recovery or when no reader is open).
    pub fn drainRemovalQueue(self: *Self, before_ts: ?u64) BlobError!void {
        const tree = &(self.tree orelse return);
        const start_key = [1]u8{PREFIX_REMOVAL};
        const end_key = [1]u8{PREFIX_REMOVAL + 1};

        const Item = struct { key: [17]u8, blob_id: u64 };
        var ready: std.ArrayListUnmanaged(Item) = .empty;
        defer ready.deinit(self.allocator);

        {
            var iter = tree.range(&start_key, &end_key) catch |err| return mapBTreeErr(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapBTreeErr(err)) |entry| {
                if (entry.key.len != 17) continue;
                const rel_ts = std.mem.readInt(u64, entry.key[1..9], .big);
                if (before_ts) |horizon| {
                    if (rel_ts >= horizon) break;
                }
                const bid = std.mem.readInt(u64, entry.key[9..17], .big);
                ready.append(self.allocator, .{
                    .key = entry.key[0..17].*,
                    .blob_id = bid,
                }) catch return BlobError.OutOfMemory;
            }
        }

        for (ready.items) |item| {
            try deleteIfPresent(tree, &item.key);
            if (try self.getMeta(item.blob_id)) |meta| {
                if (meta.ref_count == 0) {
                    try self.purgeZeroRefBlob(item.blob_id, meta);
                }
            }
        }
    }

    fn purgeZeroRefBlob(self: *Self, blob_id: u64, meta: BlobMeta) BlobError!void {
        const tree = &(self.tree orelse return);
        const hkey = makeHashKey(meta.isText(), meta.blake3_hash);
        const bkey = makeIdKey(PREFIX_BLOB, blob_id);

        // Only delete `0x01` hash pointer if it still points to `blob_id`
        if (try self.lookupByHash(meta.isText(), meta.blake3_hash)) |mapped_id| {
            if (mapped_id == blob_id) {
                try deleteIfPresent(tree, &hkey);
            }
        }
        try deleteIfPresent(tree, &bkey);

        if (meta.chunk_count == 0 or meta.byte_length == 0) return;

        if (meta.chunk_count == 1) {
            try self.decrementChunkLiveBytes(meta.first_chunk_id, meta.byte_length);
        } else {
            const csize = meta.effectiveChunkStride(self.chunk_size);
            var rem: usize = meta.byte_length;
            var c: u32 = 0;
            while (c < meta.chunk_count) : (c += 1) {
                const cid = meta.first_chunk_id + c;
                const take: u32 = @intCast(@min(csize, rem));
                try self.decrementChunkLiveBytes(cid, take);
                rem -|= take;
            }
        }
    }

    fn decrementChunkLiveBytes(self: *Self, chunk_id: u64, released_bytes: u32) BlobError!void {
        const tree = &(self.tree orelse return);
        const ckey = makeIdKey(PREFIX_CHUNK, chunk_id);
        const raw = (tree.get(&ckey) catch |err| return mapBTreeErr(err)) orelse return;
        defer tree.freeValue(raw);

        var hdr = try ChunkHeader.deserialize(raw);
        if (released_bytes >= hdr.live_bytes) {
            try deleteIfPresent(tree, &ckey);
            self.evictCacheChunk(chunk_id);
            return;
        }

        hdr.live_bytes -= released_bytes;
        const updated = self.allocator.dupe(u8, raw) catch return BlobError.OutOfMemory;
        defer self.allocator.free(updated);
        hdr.serialize(updated[0..ChunkHeader.SERIALIZED_SIZE]);
        try upsertEntry(tree, &ckey, updated);
    }

    // ========================================================================
    // Lazy Cold Chunk Reading & UTF-8 Boundary Validation
    // ========================================================================

    /// Read and decompress `chunk_id`, caching the decompressed bytes in the
    /// lazy chunk cache (`min(8 MiB, buffer_pool_bytes / 8)`), and copy
    /// `[slice_start .. slice_start + dst.len)` into `dst`.
    fn copyFromChunk(self: *Self, chunk_id: u64, slice_start: usize, dst: []u8) BlobError!void {
        if (dst.len == 0) return;

        // 1. Check lazy chunk cache under mutex
        {
            self.cache_mutex.lock();
            defer self.cache_mutex.unlock();
            if (self.cache_map.getPtr(chunk_id)) |cached| {
                cached.usage = true;
                if (slice_start + dst.len > cached.data.len) return BlobError.Corruption;
                @memcpy(dst, cached.data[slice_start..][0..dst.len]);
                return;
            }
        }

        // 2. Miss: read `0x03 || chunk_id` from `blobs_tree` (which uses `fetchPageCold`)
        const tree = &(self.tree orelse return BlobError.NotFound);
        const ckey = makeIdKey(PREFIX_CHUNK, chunk_id);
        const record = (tree.get(&ckey) catch |err| return mapBTreeErr(err)) orelse return BlobError.Corruption;
        defer tree.freeValue(record);

        const hdr = try ChunkHeader.deserialize(record);
        const payload = record[ChunkHeader.SERIALIZED_SIZE..];
        const decompressed = self.allocator.alloc(u8, hdr.raw_length) catch return BlobError.OutOfMemory;
        errdefer self.allocator.free(decompressed);

        switch (hdr.codec) {
            .raw => {
                if (payload.len != hdr.raw_length) return BlobError.Corruption;
                @memcpy(decompressed, payload);
            },
            .lz4 => {
                const n = lz4.decompress(payload, decompressed) catch return BlobError.Corruption;
                if (n != hdr.raw_length) return BlobError.Corruption;
            },
        }

        if (slice_start + dst.len > decompressed.len) return BlobError.Corruption;
        @memcpy(dst, decompressed[slice_start..][0..dst.len]);

        // 3. Insert into lazy chunk cache (Clock eviction)
        if (decompressed.len <= self.max_cache_bytes) {
            self.cache_mutex.lock();
            defer self.cache_mutex.unlock();

            if (self.cache_map.contains(chunk_id)) {
                self.allocator.free(decompressed);
                return;
            }

            while (self.cache_bytes + decompressed.len > self.max_cache_bytes and self.cache_ring.items.len > 0) {
                if (self.cache_hand >= self.cache_ring.items.len) self.cache_hand = 0;
                const candidate_id = self.cache_ring.items[self.cache_hand];
                if (self.cache_map.getPtr(candidate_id)) |cand| {
                    if (cand.usage) {
                        cand.usage = false;
                        self.cache_hand +%= 1;
                        continue;
                    }
                    const removed = self.cache_map.fetchRemove(candidate_id).?;
                    self.cache_bytes -|= removed.value.data.len;
                    self.allocator.free(removed.value.data);
                }
                _ = self.cache_ring.swapRemove(self.cache_hand);
            }

            self.cache_map.put(self.allocator, chunk_id, .{ .data = decompressed, .usage = true }) catch {
                self.allocator.free(decompressed);
                return;
            };
            self.cache_ring.append(self.allocator, chunk_id) catch {
                _ = self.cache_map.remove(chunk_id);
                self.allocator.free(decompressed);
                return;
            };
            self.cache_bytes += decompressed.len;
        } else {
            self.allocator.free(decompressed);
        }
    }

    /// Read `[rel_offset .. rel_offset + out.len)` within a committed `span` into `out`.
    /// Returns the actual number of bytes read (clamped to `span.length - rel_offset`)
    /// and whether the underlying blob is flagged as UTF-8 text.
    pub fn readCommittedRange(
        self: *Self,
        span: Span,
        rel_offset: u32,
        out: []u8,
    ) BlobError!SpanRangeRead {
        const meta = (try self.getMeta(span.blob_id)) orelse return BlobError.NotFound;
        if (@as(u64, span.offset) + @as(u64, span.length) > meta.byte_length) {
            return BlobError.InvalidSpanRange;
        }
        if (rel_offset > span.length) return BlobError.InvalidSpanRange;

        const avail: usize = span.length - rel_offset;
        const to_read = @min(out.len, avail);
        if (to_read == 0) return .{ .bytes_read = 0, .is_text = meta.isText() };

        const abs_start: usize = @as(usize, span.offset) + @as(usize, rel_offset);
        if (meta.chunk_count == 1) {
            const chunk_off = @as(usize, meta.offset_in_first_chunk) + abs_start;
            try self.copyFromChunk(meta.first_chunk_id, chunk_off, out[0..to_read]);
        } else {
            std.debug.assert(meta.offset_in_first_chunk == 0);
            const csize: usize = meta.effectiveChunkStride(self.chunk_size);
            var done: usize = 0;
            while (done < to_read) {
                const pos = abs_start + done;
                const chunk_idx = pos / csize;
                if (chunk_idx >= meta.chunk_count) return BlobError.Corruption;
                const in_chunk_off = pos % csize;
                const take = @min(to_read - done, csize - in_chunk_off);
                try self.copyFromChunk(meta.first_chunk_id + chunk_idx, in_chunk_off, out[done..][0..take]);
                done += take;
            }
        }

        return .{ .bytes_read = to_read, .is_text = meta.isText() };
    }

    pub fn materializeCommittedSpan(
        self: *Self,
        allocator: Allocator,
        span: Span,
        require_utf8: bool,
    ) BlobError![]u8 {
        const meta = (try self.getMeta(span.blob_id)) orelse return BlobError.NotFound;
        if (@as(u64, span.offset) + @as(u64, span.length) > meta.byte_length) {
            return BlobError.InvalidSpanRange;
        }
        const buf = allocator.alloc(u8, span.length) catch return BlobError.OutOfMemory;
        errdefer allocator.free(buf);
        const res = try self.readCommittedRange(span, 0, buf);
        std.debug.assert(res.bytes_read == span.length);
        if (require_utf8 and !res.is_text) {
            if (!std.unicode.utf8ValidateSlice(buf)) return BlobError.NotTextBlob;
        }
        return buf;
    }

    /// Validate and construct `subspan(parent, rel_offset, sub_length)` on a
    /// committed blob, checking UTF-8 continuation bytes at the 2 slice
    /// boundaries when `meta.isText()` is true.
    pub fn subspanCommitted(
        self: *Self,
        parent: Span,
        rel_offset: u32,
        sub_length: u32,
    ) BlobError!Span {
        const meta = (try self.getMeta(parent.blob_id)) orelse return BlobError.NotFound;
        if (@as(u64, parent.offset) + @as(u64, parent.length) > meta.byte_length) {
            return BlobError.InvalidSpanRange;
        }
        if (@as(u64, rel_offset) + @as(u64, sub_length) > parent.length) {
            return BlobError.InvalidSpanRange;
        }

        const new_offset: u32 = parent.offset + rel_offset;
        if (meta.isText() and sub_length > 0) {
            var b: [1]u8 = undefined;
            if (new_offset > 0) {
                const full = Span{ .blob_id = parent.blob_id, .offset = 0, .length = meta.byte_length };
                _ = try self.readCommittedRange(full, new_offset, &b);
                if ((b[0] & 0xC0) == 0x80) return BlobError.Utf8BoundarySplit;
            }
            const end_offset = new_offset + sub_length;
            if (end_offset < meta.byte_length) {
                const full = Span{ .blob_id = parent.blob_id, .offset = 0, .length = meta.byte_length };
                _ = try self.readCommittedRange(full, end_offset, &b);
                if ((b[0] & 0xC0) == 0x80) return BlobError.Utf8BoundarySplit;
            }
        } else if (meta.isText() and sub_length == 0 and new_offset > 0 and new_offset < meta.byte_length) {
            var b: [1]u8 = undefined;
            const full = Span{ .blob_id = parent.blob_id, .offset = 0, .length = meta.byte_length };
            _ = try self.readCommittedRange(full, new_offset, &b);
            if ((b[0] & 0xC0) == 0x80) return BlobError.Utf8BoundarySplit;
        }

        return .{
            .blob_id = parent.blob_id,
            .offset = new_offset,
            .length = sub_length,
        };
    }

    // ========================================================================
    // Chunk Compaction (`lattice blobs gc`) & Integrity Audit (`lattice check`)
    // ========================================================================

    /// Repack packed small-blob chunks whose live byte ratio is strictly below
    /// `max_live_pct` (e.g. `50` for `lattice blobs gc`, `25` for opportunistic
    /// checkpoint compaction). Updates only `0x02` and `0x03`, never node/edge records.
    pub fn compactFragmentedChunks(
        self: *Self,
        active_readers: usize,
        max_live_pct: u8,
        max_chunks: usize,
    ) BlobError!GcStats {
        if (active_readers > 0) return BlobError.ActiveReadersPresent;
        if (self.tree == null or max_chunks == 0) return .{};

        try self.drainRemovalQueue(null);
        const tree = &self.tree.?;

        // 1. Scan `0x03` chunks to identify fragmented packed chunks (`0 < live_bytes * 100 < raw_length * max_live_pct`)
        var candidate_chunks = std.AutoHashMapUnmanaged(u64, u32).empty;
        defer candidate_chunks.deinit(self.allocator);

        var stats = GcStats{};
        {
            const start_c = [1]u8{PREFIX_CHUNK};
            const end_c = [1]u8{PREFIX_CHUNK + 1};
            var iter = tree.range(&start_c, &end_c) catch |err| return mapBTreeErr(err);
            defer iter.deinit();

            while (iter.next() catch |err| return mapBTreeErr(err)) |entry| {
                if (entry.key.len != 9) continue;
                stats.chunks_scanned += 1;
                const cid = std.mem.readInt(u64, entry.key[1..9], .big);
                const hdr = try ChunkHeader.deserialize(entry.value);
                if (hdr.live_bytes == 0) {
                    candidate_chunks.put(self.allocator, cid, hdr.raw_length) catch return BlobError.OutOfMemory;
                } else if (@as(u64, hdr.live_bytes) * 100 < @as(u64, hdr.raw_length) * max_live_pct) {
                    if (candidate_chunks.count() < max_chunks) {
                        candidate_chunks.put(self.allocator, cid, hdr.raw_length - hdr.live_bytes) catch return BlobError.OutOfMemory;
                    }
                }
            }
        }

        if (candidate_chunks.count() == 0) return stats;

        // 2. Find all live `0x02` blobs (`chunk_count == 1` and `ref_count > 0`) residing in `candidate_chunks`
        const RelocBlob = struct {
            blob_id: u64,
            meta: BlobMeta,
            bytes: []u8,
        };
        var relocs: std.ArrayListUnmanaged(RelocBlob) = .empty;
        defer {
            for (relocs.items) |r| self.allocator.free(r.bytes);
            relocs.deinit(self.allocator);
        }

        {
            const start_b = [1]u8{PREFIX_BLOB};
            const end_b = [1]u8{PREFIX_BLOB + 1};
            var iter = tree.range(&start_b, &end_b) catch |err| return mapBTreeErr(err);
            defer iter.deinit();

            while (iter.next() catch |err| return mapBTreeErr(err)) |entry| {
                if (entry.key.len != 9) continue;
                const bid = std.mem.readInt(u64, entry.key[1..9], .big);
                const meta = try BlobMeta.deserialize(entry.value);
                if (meta.ref_count == 0 or meta.chunk_count != 1) continue;
                if (!candidate_chunks.contains(meta.first_chunk_id)) continue;

                const buf = self.allocator.alloc(u8, meta.byte_length) catch return BlobError.OutOfMemory;
                errdefer self.allocator.free(buf);
                relocs.append(self.allocator, .{
                    .blob_id = bid,
                    .meta = meta,
                    .bytes = buf,
                }) catch {
                    self.allocator.free(buf);
                    return BlobError.OutOfMemory;
                };
            }
        }

        // Materialize each surviving blob's bytes before deleting old chunks
        for (relocs.items) |*r| {
            try self.copyFromChunk(r.meta.first_chunk_id, r.meta.offset_in_first_chunk, r.bytes);
        }

        // 3. Repack surviving blobs into fresh chunks
        const cap: usize = self.chunk_size;
        const acc = self.allocator.alloc(u8, cap) catch return BlobError.OutOfMemory;
        defer self.allocator.free(acc);
        var acc_len: usize = 0;
        var acc_cid: u64 = 0;
        var acc_cnt: usize = 0;

        for (relocs.items) |*r| {
            if (acc_len > 0 and acc_len + r.bytes.len > cap) {
                const enc = try encodeChunkRecord(self.allocator, acc[0..acc_len], @intCast(acc_len), acc_cnt > 1);
                defer self.allocator.free(enc.record);
                const ckey = makeIdKey(PREFIX_CHUNK, acc_cid);
                try upsertEntry(tree, &ckey, enc.record);
                acc_len = 0;
                acc_cnt = 0;
            }
            if (acc_len == 0) {
                acc_cid = self.next_chunk_id;
                self.next_chunk_id += 1;
            }
            const new_off: u32 = @intCast(acc_len);
            @memcpy(acc[acc_len..][0..r.bytes.len], r.bytes);
            acc_len += r.bytes.len;
            acc_cnt += 1;

            r.meta.first_chunk_id = acc_cid;
            r.meta.offset_in_first_chunk = new_off;
            const bkey = makeIdKey(PREFIX_BLOB, r.blob_id);
            const meta_bytes = r.meta.serialize();
            try upsertEntry(tree, &bkey, &meta_bytes);
            stats.blobs_relocated += 1;
        }

        if (acc_len > 0) {
            const enc = try encodeChunkRecord(self.allocator, acc[0..acc_len], @intCast(acc_len), acc_cnt > 1);
            defer self.allocator.free(enc.record);
            const ckey = makeIdKey(PREFIX_CHUNK, acc_cid);
            try upsertEntry(tree, &ckey, enc.record);
        }

        // 4. Delete old fragmented chunks and evict from chunk cache
        var cit = candidate_chunks.iterator();
        while (cit.next()) |kv| {
            const old_cid = kv.key_ptr.*;
            const dead_bytes = kv.value_ptr.*;
            const ckey = makeIdKey(PREFIX_CHUNK, old_cid);
            try deleteIfPresent(tree, &ckey);
            self.evictCacheChunk(old_cid);
            stats.chunks_compacted += 1;
            stats.bytes_reclaimed += dead_bytes;
        }

        try self.persistCounters();
        return stats;
    }

    /// Audit `BLOBS` B+Tree consistency against `expected_refs` tallied from all
    /// live graph nodes and edges (`lattice check`).
    pub fn verifyIntegrity(
        self: *Self,
        expected_refs: *const std.AutoHashMapUnmanaged(u64, u64),
        verify_content_hashes: bool,
    ) BlobError!IntegrityStats {
        if (self.tree == null) {
            if (expected_refs.count() > 0) return BlobError.Corruption;
            return .{};
        }
        const tree = &self.tree.?;
        var stats = IntegrityStats{};

        var queued_set = std.AutoHashMapUnmanaged(u64, void).empty;
        defer queued_set.deinit(self.allocator);
        {
            const start_r = [1]u8{PREFIX_REMOVAL};
            const end_r = [1]u8{PREFIX_REMOVAL + 1};
            var iter = tree.range(&start_r, &end_r) catch |err| return mapBTreeErr(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapBTreeErr(err)) |entry| {
                if (entry.key.len != 17) return BlobError.Corruption;
                const bid = std.mem.readInt(u64, entry.key[9..17], .big);
                queued_set.put(self.allocator, bid, {}) catch return BlobError.OutOfMemory;
                stats.queued_removals += 1;
            }
        }

        var expected_chunk_live = std.AutoHashMapUnmanaged(u64, u64).empty;
        defer expected_chunk_live.deinit(self.allocator);

        var seen_blobs = std.AutoHashMapUnmanaged(u64, BlobMeta).empty;
        defer seen_blobs.deinit(self.allocator);

        {
            const start_b = [1]u8{PREFIX_BLOB};
            const end_b = [1]u8{PREFIX_BLOB + 1};
            var iter = tree.range(&start_b, &end_b) catch |err| return mapBTreeErr(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapBTreeErr(err)) |entry| {
                if (entry.key.len != 9) return BlobError.Corruption;
                const bid = std.mem.readInt(u64, entry.key[1..9], .big);
                if (bid == 0 or bid >= self.next_blob_id) return BlobError.Corruption;
                const meta = try BlobMeta.deserialize(entry.value);

                const graph_refs = expected_refs.get(bid) orelse 0;
                if (meta.ref_count != graph_refs) return BlobError.Corruption;
                if (meta.ref_count == 0 and !queued_set.contains(bid)) return BlobError.Corruption;

                const mapped = (try self.lookupByHash(meta.isText(), meta.blake3_hash)) orelse return BlobError.Corruption;
                if (mapped != bid) return BlobError.Corruption;

                if (meta.byte_length == 0) {
                    if (meta.chunk_count != 0) return BlobError.Corruption;
                } else if (meta.chunk_count == 1) {
                    const gop = expected_chunk_live.getOrPut(self.allocator, meta.first_chunk_id) catch return BlobError.OutOfMemory;
                    if (!gop.found_existing) gop.value_ptr.* = 0;
                    gop.value_ptr.* += meta.byte_length;
                } else {
                    if (meta.offset_in_first_chunk != 0) return BlobError.Corruption;
                    const csize = meta.effectiveChunkStride(self.chunk_size);
                    var rem: usize = meta.byte_length;
                    var c: u32 = 0;
                    while (c < meta.chunk_count) : (c += 1) {
                        const take = @min(csize, rem);
                        const gop = expected_chunk_live.getOrPut(self.allocator, meta.first_chunk_id + c) catch return BlobError.OutOfMemory;
                        if (!gop.found_existing) gop.value_ptr.* = 0;
                        gop.value_ptr.* += take;
                        rem -|= take;
                    }
                    if (rem != 0) return BlobError.Corruption;
                }

                seen_blobs.put(self.allocator, bid, meta) catch return BlobError.OutOfMemory;
                stats.blobs_checked += 1;
                stats.total_raw_bytes += meta.byte_length;
            }
        }

        // Every graph span reference must exist in `0x02`
        var exp_it = expected_refs.iterator();
        while (exp_it.next()) |kv| {
            if (kv.value_ptr.* > 0 and !seen_blobs.contains(kv.key_ptr.*)) {
                return BlobError.Corruption;
            }
        }

        // Verify `0x01` hash index count matches `0x02`
        var hash_entries: u64 = 0;
        {
            const start_h = [1]u8{PREFIX_HASH};
            const end_h = [1]u8{PREFIX_HASH + 1};
            var iter = tree.range(&start_h, &end_h) catch |err| return mapBTreeErr(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapBTreeErr(err)) |entry| {
                if (entry.key.len != 34 or entry.value.len != 8) return BlobError.Corruption;
                const bid = std.mem.readInt(u64, entry.value[0..8], .little);
                if (!seen_blobs.contains(bid)) return BlobError.Corruption;
                hash_entries += 1;
            }
        }
        if (hash_entries != stats.blobs_checked) return BlobError.Corruption;

        // Verify `0x03` chunks and `live_bytes` accounting
        {
            const start_c = [1]u8{PREFIX_CHUNK};
            const end_c = [1]u8{PREFIX_CHUNK + 1};
            var iter = tree.range(&start_c, &end_c) catch |err| return mapBTreeErr(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapBTreeErr(err)) |entry| {
                if (entry.key.len != 9) return BlobError.Corruption;
                const cid = std.mem.readInt(u64, entry.key[1..9], .big);
                if (cid == 0 or cid >= self.next_chunk_id) return BlobError.Corruption;
                const hdr = try ChunkHeader.deserialize(entry.value);
                const exp_live = expected_chunk_live.get(cid) orelse 0;
                if (hdr.live_bytes != exp_live) return BlobError.Corruption;
                stats.chunks_checked += 1;
                stats.total_compressed_bytes += entry.value.len - ChunkHeader.SERIALIZED_SIZE;
            }
        }
        if (stats.chunks_checked != expected_chunk_live.count()) return BlobError.Corruption;

        if (verify_content_hashes) {
            var bit = seen_blobs.iterator();
            while (bit.next()) |kv| {
                const bid = kv.key_ptr.*;
                const meta = kv.value_ptr.*;
                const bytes = try self.materializeCommittedSpan(
                    self.allocator,
                    .{ .blob_id = bid, .offset = 0, .length = meta.byte_length },
                    meta.isText(),
                );
                defer self.allocator.free(bytes);
                const digest = computeBlake3(bytes);
                if (!std.mem.eql(u8, &digest, &meta.blake3_hash)) return BlobError.Corruption;
            }
        }

        return stats;
    }
};

test "BlobStore: pack small and large blobs, read ranges, subspan UTF-8 checks, refcount GC, and integrity" {
    const allocator = std.testing.allocator;
    var mem_vfs = lattice.storage.memory_vfs.MemoryVfs.init(allocator);
    defer mem_vfs.deinit();

    var pm = try lattice.storage.page_manager.PageManager.init(
        allocator,
        mem_vfs.vfs(),
        "blobs_unit.ltdb",
        .{ .create = true },
    );
    defer pm.deinit();

    var bp = try BufferPool.init(allocator, &pm, 2 * 1024 * 1024);
    defer bp.deinit();

    var store = try BlobStore.init(allocator, &bp, NULL_PAGE, 2 * 1024 * 1024, 16 * 1024);
    defer store.deinit();

    // Lazy before first write
    try std.testing.expectEqual(NULL_PAGE, store.rootPage());
    try std.testing.expectEqual(@as(usize, 0), store.cache_bytes);

    const text1 = "Hello café world! " ** 40; // 760 B UTF-8 with 2-byte 'é' (0xC3 0xA9)
    const text2 = "Second packed small blob in same commit batch.";
    const big_bin = try allocator.alloc(u8, 40_000); // > 16 KiB -> 3 chunks
    defer allocator.free(big_bin);
    for (big_bin, 0..) |*b, idx| b.* = @truncate(idx *% 31 +% 7);

    const b1 = store.reserveBlobId();
    const b2 = store.reserveBlobId();
    const b3 = store.reserveBlobId();

    const staged = [_]StagedBlobInput{
        .{ .blob_id = b1, .is_text = true, .hash = computeBlake3(text1), .data = text1 },
        .{ .blob_id = b2, .is_text = true, .hash = computeBlake3(text2), .data = text2 },
        .{ .blob_id = b3, .is_text = false, .hash = computeBlake3(big_bin), .data = big_bin },
    };

    var batch = try store.packStagedBlobs(allocator, &staged);
    defer batch.deinit(allocator);

    // b1 and b2 packed into chunk 1; b3 spans chunks 2, 3, 4
    try std.testing.expectEqual(@as(usize, 4), batch.chunks.len);
    try store.applyPackedBatch(&batch);

    var deltas = std.AutoHashMapUnmanaged(u64, i64).empty;
    defer deltas.deinit(allocator);
    try deltas.put(allocator, b1, 2);
    try deltas.put(allocator, b2, 1);
    try deltas.put(allocator, b3, 1);
    try store.applyRefDeltas(&deltas, 0, 10, null);

    // UTF-8 subspan boundary check: "Hello caf" = 9 bytes, 'é' is at bytes 9..11 (byte 10 is 0xA9 continuation)
    const full_s1 = Span{ .blob_id = b1, .offset = 0, .length = @intCast(text1.len) };
    try std.testing.expectError(BlobError.Utf8BoundarySplit, store.subspanCommitted(full_s1, 0, 10));
    try std.testing.expectError(BlobError.Utf8BoundarySplit, store.subspanCommitted(full_s1, 10, 5));
    const valid_sub = try store.subspanCommitted(full_s1, 6, 5); // "café" = 5 bytes
    const slice = try store.materializeCommittedSpan(allocator, valid_sub, true);
    defer allocator.free(slice);
    try std.testing.expectEqualStrings("café", slice);

    // Cross-chunk binary ranged read on b3
    var range_buf: [5000]u8 = undefined;
    const rres = try store.readCommittedRange(.{ .blob_id = b3, .offset = 14_000, .length = 20_000 }, 1_000, &range_buf);
    try std.testing.expectEqual(@as(usize, 5000), rres.bytes_read);
    try std.testing.expect(!rres.is_text);
    try std.testing.expectEqualSlices(u8, big_bin[15_000..20_000], &range_buf);

    // Verify integrity
    var expected = std.AutoHashMapUnmanaged(u64, u64).empty;
    defer expected.deinit(allocator);
    try expected.put(allocator, b1, 2);
    try expected.put(allocator, b2, 1);
    try expected.put(allocator, b3, 1);
    _ = try store.verifyIntegrity(&expected, true);

    // Release b1 while 1 reader is open -> enters 0x04 queue, still readable!
    deltas.clearRetainingCapacity();
    try deltas.put(allocator, b1, -2);
    try store.applyRefDeltas(&deltas, 1, 20, 15);
    const still_there = try store.materializeCommittedSpan(allocator, valid_sub, true);
    defer allocator.free(still_there);
    try std.testing.expectEqualStrings("café", still_there);

    // Reader closes -> drain queue -> chunk 1 is now <50% live (only 46 B of 806 B live!), compact it!
    try store.drainRemovalQueue(null);
    _ = expected.remove(b1);
    _ = try store.verifyIntegrity(&expected, true);

    const gc_stats = try store.compactFragmentedChunks(0, 50, 16);
    try std.testing.expectEqual(@as(u64, 1), gc_stats.chunks_compacted);
    try std.testing.expectEqual(@as(u64, 1), gc_stats.blobs_relocated);
    _ = try store.verifyIntegrity(&expected, true);

    const s2 = try store.materializeCommittedSpan(allocator, .{ .blob_id = b2, .offset = 0, .length = @intCast(text2.len) }, true);
    defer allocator.free(s2);
    try std.testing.expectEqualStrings(text2, s2);
}
