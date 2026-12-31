//! Vector Storage for HNSW index.
//!
//! Stores vectors in dedicated pages separate from the HNSW graph structure.
//! This separation improves cache efficiency during distance calculations.
//!
//! Page layout:
//!   - Header (24 bytes): dimensions, vector_count, bytes_per_vector, next_page
//!   - Inline vector data: [vector_id: u64][f32; dimensions] × vector_count
//!   - Large vector data: [vector_id: u64][first_overflow_page: u32][reserved: u32]
//!     × vector_count, with f32 payloads stored in linked overflow pages.

const std = @import("std");
const builtin = @import("builtin");
const lattice = @import("lattice");
const compat = @import("compat");

const Allocator = std.mem.Allocator;

const types = lattice.core.types;
const page = lattice.storage.page;
const buffer_pool = lattice.storage.buffer_pool;
const locking = lattice.concurrency.locking;
const simd_distance = lattice.vector.distance;

const PageId = types.PageId;
const NULL_PAGE = types.NULL_PAGE;
const PageHeader = page.PageHeader;
const PageType = page.PageType;
const VectorQuantization = page.FileHeader.VectorQuantization;
const BufferPool = buffer_pool.BufferPool;
const BufferFrame = buffer_pool.BufferFrame;
const LatchMode = locking.LatchMode;
/// The part of a page this code lays out, which is not the database's page
/// size. Databases can use pages of 4096 to 65535 bytes; these pages use
/// their first 4096 bytes whatever the page size and leave the rest unused.
/// That is the layout files are written with, so it is a format constant:
/// sizing the layout from the real page size would misread every page an
/// existing large-page database already holds.
const PAGE_SIZE: usize = 4096;

/// Vector storage errors
pub const VectorStorageError = error{
    /// Vector not found
    NotFound,
    /// Dimension mismatch
    DimensionMismatch,
    /// Vector too large for page
    VectorTooLarge,
    /// Vector dimension count is outside the supported range
    InvalidDimensions,
    /// Storage is full
    StorageFull,
    /// I/O error
    IoError,
    /// Persisted vector pages are structurally invalid
    Corruption,
    /// Out of memory
    OutOfMemory,
    /// Buffer pool error
    BufferPoolError,
};

/// Location of a vector in storage
pub const VectorLocation = struct {
    page_id: PageId,
    slot_index: u16,
};

/// Vector page header (after base PageHeader)
pub const VectorPageHeader = struct {
    /// Vector dimensions
    dimensions: u16,
    /// Number of vectors currently on this page
    vector_count: u16,
    /// Bytes per vector page record
    bytes_per_vector: u32,
    /// Next page in chain (0 if none)
    next_page: PageId,
    /// Reserved for future use
    _reserved: u32,

    pub const SIZE: usize = 16;
    pub const OFFSET: usize = @sizeOf(PageHeader);

    pub fn read(buf: []const u8) VectorPageHeader {
        const data = buf[OFFSET..][0..SIZE];
        return VectorPageHeader{
            .dimensions = std.mem.readInt(u16, data[0..2], .little),
            .vector_count = std.mem.readInt(u16, data[2..4], .little),
            .bytes_per_vector = std.mem.readInt(u32, data[4..8], .little),
            .next_page = std.mem.readInt(u32, data[8..12], .little),
            ._reserved = std.mem.readInt(u32, data[12..16], .little),
        };
    }

    pub fn write(self: VectorPageHeader, buf: []u8) void {
        const data = buf[OFFSET..][0..SIZE];
        std.mem.writeInt(u16, data[0..2], self.dimensions, .little);
        std.mem.writeInt(u16, data[2..4], self.vector_count, .little);
        std.mem.writeInt(u32, data[4..8], self.bytes_per_vector, .little);
        std.mem.writeInt(u32, data[8..12], self.next_page, .little);
        std.mem.writeInt(u32, data[12..16], self._reserved, .little);
    }
};

/// Offset where vector data starts
const VECTOR_DATA_OFFSET: usize = @sizeOf(PageHeader) + VectorPageHeader.SIZE;
const INLINE_VECTOR_ID_SIZE: usize = 8;
const OVERFLOW_HEAD_RECORD_SIZE: u32 = 16;
const OVERFLOW_LAYOUT_MAGIC: u32 = 0x564F_4631; // "VOF1"
const SQ8_LAYOUT_MAGIC: u32 = 0x5653_5138; // "VSQ8"
const SQ4_LAYOUT_MAGIC: u32 = 0x5653_5134; // "VSQ4"
const BQ1_LAYOUT_MAGIC: u32 = 0x5653_4231; // "VSB1"
const SQ8_RECORD_HEADER_SIZE: usize = INLINE_VECTOR_ID_SIZE + simd_distance.Sq8Meta.SIZE;
pub const SQ8_MAX_INLINE_DIMENSIONS: u16 = @intCast(PAGE_SIZE - VECTOR_DATA_OFFSET - SQ8_RECORD_HEADER_SIZE);
const DELETED_VECTOR_ID: u64 = 0;

fn hotLayoutMagic(kind: simd_distance.QuantKind) u32 {
    return switch (kind) {
        .sq8 => SQ8_LAYOUT_MAGIC,
        .sq4 => SQ4_LAYOUT_MAGIC,
        .bq1 => BQ1_LAYOUT_MAGIC,
    };
}

fn quantKindFromMagic(magic: u32) ?simd_distance.QuantKind {
    return switch (magic) {
        SQ8_LAYOUT_MAGIC => .sq8,
        SQ4_LAYOUT_MAGIC => .sq4,
        BQ1_LAYOUT_MAGIC => .bq1,
        else => null,
    };
}

pub fn quantKindForMode(quantization: VectorQuantization) ?simd_distance.QuantKind {
    return switch (quantization) {
        .sq8 => .sq8,
        .sq4 => .sq4,
        .bq1 => .bq1,
        .f32 => null,
        _ => .sq8,
    };
}

fn modeForQuantKind(kind: simd_distance.QuantKind) VectorQuantization {
    return switch (kind) {
        .sq8 => .sq8,
        .sq4 => .sq4,
        .bq1 => .bq1,
    };
}

/// Vector payload overflow page header (after base PageHeader)
const VectorOverflowPageHeader = struct {
    /// Next overflow page in this vector's payload chain
    next_page: PageId,
    /// Number of data bytes used in this page
    bytes_used: u32,

    pub const SIZE: usize = 8;
    pub const OFFSET: usize = @sizeOf(PageHeader);

    pub fn read(buf: []const u8) VectorOverflowPageHeader {
        const data = buf[OFFSET..][0..SIZE];
        return .{
            .next_page = std.mem.readInt(u32, data[0..4], .little),
            .bytes_used = std.mem.readInt(u32, data[4..8], .little),
        };
    }

    pub fn write(self: VectorOverflowPageHeader, buf: []u8) void {
        const data = buf[OFFSET..][0..SIZE];
        std.mem.writeInt(u32, data[0..4], self.next_page, .little);
        std.mem.writeInt(u32, data[4..8], self.bytes_used, .little);
    }
};

const OVERFLOW_DATA_OFFSET: usize = @sizeOf(PageHeader) + VectorOverflowPageHeader.SIZE;
const OVERFLOW_DATA_CAPACITY: usize = PAGE_SIZE - OVERFLOW_DATA_OFFSET;
const OVERFLOW_FLOATS_PER_PAGE: usize = OVERFLOW_DATA_CAPACITY / @sizeOf(f32);

pub const VectorLayout = enum {
    inline_data,
    overflow,
};

/// Zero-copy view of a quantized hot-tier record (`SQ8`, `SQ4`, or `BQ1`) inside a pinned 4 KB buffer frame.
pub const BorrowedSq8 = struct {
    kind: simd_distance.QuantKind = .sq8,
    meta: simd_distance.Sq8Meta,
    codes: []const u8,
    frame: *BufferFrame,
    bp: *BufferPool,

    pub fn dequantize(self: BorrowedSq8, out: []f32) void {
        simd_distance.dequantizeHot(self.kind, self.meta, self.codes, out);
    }

    pub fn release(self: BorrowedSq8) void {
        self.bp.unpinPage(self.frame, false);
    }
};

/// Zero-copy view of a quantized SQ8 vector inside a frame held by `SharedFrameCache`.
pub const Sq8RecordView = struct {
    meta: simd_distance.Sq8Meta,
    codes: []const u8,
};

/// Stack-local 4-way set-associative cache of `.shared`-pinned `BufferFrame`s
/// used during read-only HNSW traversal and exact SQ8 scans.
///
/// With 4 ways per set and at most 3 protected pages in a 4-way SIMD batch,
/// every set is guaranteed by the pigeonhole principle to have an unprotected
/// slot available on a miss. Disabled automatically when `bp.frame_count < 128`
/// so tiny buffer-pool eviction unit tests keep all frames unpinned.
pub const SharedFrameCache = struct {
    pub const SETS: usize = 8;
    pub const WAYS: usize = 4;
    pub const CAPACITY: usize = SETS * WAYS;
    pub const UNVALIDATED: u16 = 0xFFFF;

    bp: *BufferPool,
    enabled: bool,
    pages: [CAPACITY]PageId = [_]PageId{NULL_PAGE} ** CAPACITY,
    frames: [CAPACITY]?*BufferFrame = [_]?*BufferFrame{null} ** CAPACITY,
    validated_counts: [CAPACITY]u16 = [_]u16{UNVALIDATED} ** CAPACITY,
    validated_aux: [CAPACITY]u16 = [_]u16{0} ** CAPACITY,
    validated_level: [CAPACITY]u8 = [_]u8{0} ** CAPACITY,
    hands: [SETS]u8 = [_]u8{0} ** SETS,

    pub const Hit = struct {
        frame: *BufferFrame,
        slot: u8,
        is_new: bool,
    };

    pub fn init(bp: *BufferPool) SharedFrameCache {
        return .{
            .bp = bp,
            .enabled = bp.frame_count >= 160,
        };
    }

    pub fn acquire(self: *SharedFrameCache, page_id: PageId, protected: [3]PageId) buffer_pool.BufferPoolError!Hit {
        const set_idx: usize = @as(usize, (@as(u32, page_id) *% 0x9E3779B1) >> 29) & (SETS - 1);
        const base: usize = set_idx * WAYS;

        inline for (0..WAYS) |w| {
            if (self.pages[base + w] == page_id) {
                return .{
                    .frame = self.frames[base + w].?,
                    .slot = @intCast(base + w),
                    .is_new = false,
                };
            }
        }

        inline for (0..WAYS) |w| {
            if (self.pages[base + w] == NULL_PAGE) {
                const frame = try self.bp.fetchPage(page_id, .shared);
                self.pages[base + w] = page_id;
                self.frames[base + w] = frame;
                self.validated_counts[base + w] = UNVALIDATED;
                return .{
                    .frame = frame,
                    .slot = @intCast(base + w),
                    .is_new = true,
                };
            }
        }

        const start_hand: usize = self.hands[set_idx];
        var step: usize = 0;
        while (step < WAYS) : (step += 1) {
            const w = (start_hand + step) & (WAYS - 1);
            const p = self.pages[base + w];
            if (p != protected[0] and p != protected[1] and p != protected[2]) {
                const old_frame = self.frames[base + w].?;
                self.bp.unpinPage(old_frame, false);
                self.pages[base + w] = NULL_PAGE;
                self.frames[base + w] = null;
                self.validated_counts[base + w] = UNVALIDATED;

                const frame = try self.bp.fetchPage(page_id, .shared);
                self.pages[base + w] = page_id;
                self.frames[base + w] = frame;
                self.hands[set_idx] = @intCast((w + 1) & (WAYS - 1));
                return .{
                    .frame = frame,
                    .slot = @intCast(base + w),
                    .is_new = true,
                };
            }
        }
        unreachable;
    }

    pub fn evictSlot(self: *SharedFrameCache, slot: u8) void {
        if (self.frames[slot]) |f| {
            self.bp.unpinPage(f, false);
            self.frames[slot] = null;
            self.pages[slot] = NULL_PAGE;
            self.validated_counts[slot] = UNVALIDATED;
        }
    }

    pub fn releaseAll(self: *SharedFrameCache) void {
        for (&self.frames, &self.pages, &self.validated_counts) |*f_slot, *p_slot, *vc| {
            if (f_slot.*) |f| {
                self.bp.unpinPage(f, false);
                f_slot.* = null;
                p_slot.* = NULL_PAGE;
                vc.* = UNVALIDATED;
            }
        }
    }
};

/// Hot inline SQ8 tier paired with exact `f32` `VectorStorage`.
///
/// Packs `[vector_id: u64][Sq8Meta: 16B][codes: dims * u8]` inline on single
/// 4 KB `vector_data` pages (`_reserved = SQ8_LAYOUT_MAGIC`) for dimensions up
/// to `4,048` (e.g. 2 vectors/page at 1536d, 1 vector/page at 3072d), giving
/// single-page zero-copy SIMD traversal while `VectorStorage` retains exact
/// `f32` payloads for finalist rescoring and `n.embedding` reads.
pub const Sq8Tier = struct {
    allocator: Allocator,
    bp: *BufferPool,
    kind: simd_distance.QuantKind = .sq8,
    dimensions: u16,
    code_bytes: u16,
    metric: simd_distance.Sq8Metric,
    bytes_per_vector: u32,
    vectors_per_page: u16,
    first_page: PageId,
    last_page: PageId,
    locations: std.AutoHashMapUnmanaged(u64, VectorLocation) = .{},
    dense_locations: std.ArrayListUnmanaged(VectorLocation) = .empty,
    dense_disabled: bool = false,
    free_slots: std.ArrayListUnmanaged(VectorLocation) = .empty,

    pub const MAX_DENSE_VECTOR_ID: u64 = 1 << 21;

    fn syncDensePut(self: *Sq8Tier, vector_id: u64, loc: VectorLocation) void {
        if (self.dense_disabled or vector_id >= MAX_DENSE_VECTOR_ID) return;
        const idx: usize = @intCast(vector_id);
        if (idx >= self.dense_locations.items.len) {
            const max_cap: usize = @intCast(MAX_DENSE_VECTOR_ID);
            const grown = @max(idx + 1, @max(self.dense_locations.items.len * 2, 256));
            const target = @min(max_cap, grown);
            self.dense_locations.ensureTotalCapacity(self.allocator, target) catch {
                self.dense_disabled = true;
                self.dense_locations.deinit(self.allocator);
                self.dense_locations = .empty;
                return;
            };
            const old_len = self.dense_locations.items.len;
            self.dense_locations.items.len = target;
            @memset(
                self.dense_locations.items[old_len..target],
                VectorLocation{ .page_id = NULL_PAGE, .slot_index = 0 },
            );
        }
        self.dense_locations.items[idx] = loc;
    }

    fn syncDenseRemove(self: *Sq8Tier, vector_id: u64) void {
        if (!self.dense_disabled and vector_id < self.dense_locations.items.len) {
            self.dense_locations.items[@intCast(vector_id)] = .{ .page_id = NULL_PAGE, .slot_index = 0 };
        }
    }

    pub fn getLocation(self: *const Sq8Tier, vector_id: u64) ?VectorLocation {
        if (!self.dense_disabled and vector_id < MAX_DENSE_VECTOR_ID) {
            if (vector_id >= self.dense_locations.items.len) return null;
            const loc = self.dense_locations.items[@intCast(vector_id)];
            return if (loc.page_id != NULL_PAGE) loc else null;
        }
        return self.locations.get(vector_id);
    }

    pub fn supportsInlineKind(kind: simd_distance.QuantKind, dimensions: u16) bool {
        return dimensions > 0 and kind.codeBytes(dimensions) <= SQ8_MAX_INLINE_DIMENSIONS;
    }

    pub fn supportsInline(dimensions: u16) bool {
        return supportsInlineKind(.sq8, dimensions);
    }

    pub fn bytesPerRecordKind(kind: simd_distance.QuantKind, dimensions: u16) u32 {
        return @as(u32, SQ8_RECORD_HEADER_SIZE) + @as(u32, @intCast(kind.codeBytes(dimensions)));
    }

    pub fn bytesPerRecord(dimensions: u16) u32 {
        return bytesPerRecordKind(.sq8, dimensions);
    }

    pub fn init(
        allocator: Allocator,
        bp: *BufferPool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
    ) VectorStorageError!Sq8Tier {
        return initKind(allocator, bp, dimensions, metric, .sq8);
    }

    pub fn initKind(
        allocator: Allocator,
        bp: *BufferPool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
        kind: simd_distance.QuantKind,
    ) VectorStorageError!Sq8Tier {
        if (!supportsInlineKind(kind, dimensions)) return VectorStorageError.VectorTooLarge;
        const cbytes: u16 = @intCast(kind.codeBytes(dimensions));
        const bpv = bytesPerRecordKind(kind, dimensions);
        const vpp: u16 = @intCast((PAGE_SIZE - VECTOR_DATA_OFFSET) / bpv);
        const first_page = bp.pm.allocatePage() catch return VectorStorageError.IoError;
        const frame = bp.fetchPage(first_page, .exclusive) catch return VectorStorageError.BufferPoolError;
        writeHotPageHeader(frame, kind, dimensions, bpv);
        bp.unpinPage(frame, true);

        return .{
            .allocator = allocator,
            .bp = bp,
            .kind = kind,
            .dimensions = dimensions,
            .code_bytes = cbytes,
            .metric = metric,
            .bytes_per_vector = bpv,
            .vectors_per_page = vpp,
            .first_page = first_page,
            .last_page = first_page,
        };
    }

    pub fn open(
        allocator: Allocator,
        bp: *BufferPool,
        first_page: PageId,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
    ) VectorStorageError!Sq8Tier {
        return openKind(allocator, bp, first_page, dimensions, metric, .sq8);
    }

    pub fn openKind(
        allocator: Allocator,
        bp: *BufferPool,
        first_page: PageId,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
        expected_kind: ?simd_distance.QuantKind,
    ) VectorStorageError!Sq8Tier {
        if (!bp.pm.isValidPage(first_page)) return VectorStorageError.Corruption;
        const detected_kind: simd_distance.QuantKind = blk: {
            const first_frame = bp.fetchPage(first_page, .shared) catch return VectorStorageError.BufferPoolError;
            defer bp.unpinPage(first_frame, false);
            if (first_frame.data[0] != @intFromEnum(PageType.vector_data)) return VectorStorageError.Corruption;
            const head_vph = VectorPageHeader.read(first_frame.data);
            const k = quantKindFromMagic(head_vph._reserved) orelse return VectorStorageError.Corruption;
            if (expected_kind) |exp| {
                if (k != exp) return VectorStorageError.Corruption;
            }
            break :blk k;
        };
        if (!supportsInlineKind(detected_kind, dimensions)) return VectorStorageError.VectorTooLarge;

        const cbytes: u16 = @intCast(detected_kind.codeBytes(dimensions));
        const bpv = bytesPerRecordKind(detected_kind, dimensions);
        const vpp: u16 = @intCast((PAGE_SIZE - VECTOR_DATA_OFFSET) / bpv);

        var tier = Sq8Tier{
            .allocator = allocator,
            .bp = bp,
            .kind = detected_kind,
            .dimensions = dimensions,
            .code_bytes = cbytes,
            .metric = metric,
            .bytes_per_vector = bpv,
            .vectors_per_page = vpp,
            .first_page = first_page,
            .last_page = first_page,
        };
        errdefer tier.deinit();

        var last_page = first_page;
        var current_page = first_page;
        var visited: u32 = 0;
        const page_count = bp.pm.pageCount();
        while (current_page != NULL_PAGE) {
            if (visited >= page_count) return VectorStorageError.Corruption;
            visited += 1;
            const frame = bp.fetchPage(current_page, .shared) catch return VectorStorageError.BufferPoolError;
            const vph = tier.readPageHeader(frame) catch |err| {
                bp.unpinPage(frame, false);
                return err;
            };

            var slot: u16 = 0;
            while (slot < vph.vector_count) : (slot += 1) {
                const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * tier.bytes_per_vector;
                const vid = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
                const loc = VectorLocation{ .page_id = current_page, .slot_index = slot };
                if (vid == DELETED_VECTOR_ID) {
                    tier.free_slots.append(allocator, loc) catch {
                        bp.unpinPage(frame, false);
                        return VectorStorageError.OutOfMemory;
                    };
                } else {
                    tier.locations.put(allocator, vid, loc) catch {
                        bp.unpinPage(frame, false);
                        return VectorStorageError.OutOfMemory;
                    };
                    tier.syncDensePut(vid, loc);
                }
            }

            last_page = current_page;
            current_page = vph.next_page;
            bp.unpinPage(frame, false);
        }

        std.mem.reverse(VectorLocation, tier.free_slots.items);
        tier.last_page = last_page;
        return tier;
    }

    pub fn deinit(self: *Sq8Tier) void {
        self.dense_locations.deinit(self.allocator);
        self.dense_locations = .empty;
        self.locations.deinit(self.allocator);
        self.locations = .{};
        self.free_slots.deinit(self.allocator);
        self.free_slots = .empty;
    }

    fn writeHotPageHeader(
        frame: *BufferFrame,
        kind: simd_distance.QuantKind,
        dimensions: u16,
        bytes_per_vector: u32,
    ) void {
        frame.data[0] = @intFromEnum(PageType.vector_data);
        frame.data[1] = 0;
        std.mem.writeInt(u16, frame.data[2..4], 0, .little);
        std.mem.writeInt(u32, frame.data[4..8], 0, .little);
        const vph = VectorPageHeader{
            .dimensions = dimensions,
            .vector_count = 0,
            .bytes_per_vector = bytes_per_vector,
            .next_page = NULL_PAGE,
            ._reserved = hotLayoutMagic(kind),
        };
        vph.write(frame.data);
    }

    fn readPageHeader(self: *const Sq8Tier, frame: *const BufferFrame) VectorStorageError!VectorPageHeader {
        if (frame.data[0] != @intFromEnum(PageType.vector_data)) return VectorStorageError.Corruption;
        const vph = VectorPageHeader.read(frame.data);
        if (vph._reserved != hotLayoutMagic(self.kind)) return VectorStorageError.Corruption;
        if (vph.dimensions != self.dimensions or vph.bytes_per_vector != self.bytes_per_vector) {
            return VectorStorageError.DimensionMismatch;
        }
        if (vph.vector_count > self.vectors_per_page) return VectorStorageError.Corruption;
        if (vph.next_page != NULL_PAGE and !self.bp.pm.isValidPage(vph.next_page)) {
            return VectorStorageError.Corruption;
        }
        return vph;
    }

    fn writeQuantizedRecord(self: *const Sq8Tier, frame_data: []u8, slot: u16, vector_id: u64, vector: []const f32) void {
        const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * self.bytes_per_vector;
        const meta_slice = frame_data[offset + INLINE_VECTOR_ID_SIZE ..][0..simd_distance.Sq8Meta.SIZE];
        const codes_slice = frame_data[offset + SQ8_RECORD_HEADER_SIZE ..][0..self.code_bytes];
        const meta = simd_distance.quantizeHot(self.kind, self.metric, vector, codes_slice);
        std.mem.writeInt(u64, frame_data[offset..][0..8], vector_id, .little);
        meta.write(meta_slice);
    }

    pub fn upsert(self: *Sq8Tier, vector_id: u64, vector: []const f32) VectorStorageError!VectorLocation {
        if (vector.len != self.dimensions or vector_id == DELETED_VECTOR_ID) {
            return VectorStorageError.DimensionMismatch;
        }

        // Update existing slot in-place if already present.
        if (self.getLocation(vector_id)) |existing_loc| {
            const frame = self.bp.fetchPage(existing_loc.page_id, .exclusive) catch return VectorStorageError.BufferPoolError;
            const vph = self.readPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };
            if (existing_loc.slot_index >= vph.vector_count) {
                self.bp.unpinPage(frame, false);
                return VectorStorageError.Corruption;
            }
            self.writeQuantizedRecord(frame.data, existing_loc.slot_index, vector_id, vector);
            self.bp.unpinPage(frame, true);
            return existing_loc;
        }

        // Reuse a deleted slot if available.
        while (self.free_slots.pop()) |loc| {
            const frame = self.bp.fetchPage(loc.page_id, .exclusive) catch return VectorStorageError.BufferPoolError;
            const vph = self.readPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };
            if (loc.slot_index >= vph.vector_count) {
                self.bp.unpinPage(frame, false);
                continue;
            }
            const offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * self.bytes_per_vector;
            if (std.mem.readInt(u64, frame.data[offset..][0..8], .little) != DELETED_VECTOR_ID) {
                self.bp.unpinPage(frame, false);
                continue;
            }
            self.locations.put(self.allocator, vector_id, loc) catch {
                self.bp.unpinPage(frame, false);
                self.free_slots.append(self.allocator, loc) catch {};
                return VectorStorageError.OutOfMemory;
            };
            self.syncDensePut(vector_id, loc);
            self.writeQuantizedRecord(frame.data, loc.slot_index, vector_id, vector);
            self.bp.unpinPage(frame, true);
            return loc;
        }

        // Append to tail page, allocating a new page when full.
        var current_page = self.last_page;
        var frame = self.bp.fetchPage(current_page, .exclusive) catch return VectorStorageError.BufferPoolError;
        while (true) {
            var vph = self.readPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };
            if (vph.vector_count < self.vectors_per_page) {
                const slot = vph.vector_count;
                const loc = VectorLocation{ .page_id = current_page, .slot_index = slot };
                self.locations.put(self.allocator, vector_id, loc) catch {
                    self.bp.unpinPage(frame, false);
                    return VectorStorageError.OutOfMemory;
                };
                self.syncDensePut(vector_id, loc);
                self.writeQuantizedRecord(frame.data, slot, vector_id, vector);
                vph.vector_count = slot + 1;
                vph.write(frame.data);
                self.bp.unpinPage(frame, true);
                return loc;
            }

            if (vph.next_page != NULL_PAGE) {
                const next_page = vph.next_page;
                self.bp.unpinPage(frame, false);
                current_page = next_page;
                frame = self.bp.fetchPage(current_page, .exclusive) catch return VectorStorageError.BufferPoolError;
            } else {
                const new_page = self.bp.pm.allocatePage() catch {
                    self.bp.unpinPage(frame, false);
                    return VectorStorageError.IoError;
                };
                vph.next_page = new_page;
                vph.write(frame.data);
                self.bp.unpinPage(frame, true);

                frame = self.bp.fetchPage(new_page, .exclusive) catch return VectorStorageError.BufferPoolError;
                writeHotPageHeader(frame, self.kind, self.dimensions, self.bytes_per_vector);
                current_page = new_page;
                self.last_page = new_page;
            }
        }
    }

    pub fn deleteById(self: *Sq8Tier, vector_id: u64) VectorStorageError!void {
        const entry = self.locations.fetchRemove(vector_id) orelse return;
        self.syncDenseRemove(vector_id);
        const loc = entry.value;
        const frame = self.bp.fetchPage(loc.page_id, .exclusive) catch return VectorStorageError.BufferPoolError;
        const vph = self.readPageHeader(frame) catch |err| {
            self.bp.unpinPage(frame, false);
            return err;
        };
        if (loc.slot_index >= vph.vector_count) {
            self.bp.unpinPage(frame, false);
            return;
        }
        const offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * self.bytes_per_vector;
        if (std.mem.readInt(u64, frame.data[offset..][0..8], .little) == vector_id) {
            std.mem.writeInt(u64, frame.data[offset..][0..8], DELETED_VECTOR_ID, .little);
            self.bp.unpinPage(frame, true);
            self.free_slots.append(self.allocator, loc) catch {};
        } else {
            self.bp.unpinPage(frame, false);
        }
    }

    pub fn clearAll(self: *Sq8Tier) VectorStorageError!void {
        self.locations.clearRetainingCapacity();
        self.dense_locations.clearRetainingCapacity();
        self.dense_disabled = false;
        self.free_slots.clearRetainingCapacity();
        var current_page = self.first_page;
        while (current_page != NULL_PAGE) {
            const frame = self.bp.fetchPage(current_page, .exclusive) catch return VectorStorageError.BufferPoolError;
            var vph = self.readPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };
            const next_page = vph.next_page;
            vph.vector_count = 0;
            vph.write(frame.data);
            self.bp.unpinPage(frame, true);
            current_page = next_page;
        }
        self.last_page = self.first_page;
    }

    pub fn borrowByLocation(self: *const Sq8Tier, loc: VectorLocation) VectorStorageError!BorrowedSq8 {
        const frame = self.bp.fetchPage(loc.page_id, .shared) catch return VectorStorageError.BufferPoolError;
        const vph = self.readPageHeader(frame) catch |err| {
            self.bp.unpinPage(frame, false);
            return err;
        };
        if (loc.slot_index >= vph.vector_count) {
            self.bp.unpinPage(frame, false);
            return VectorStorageError.NotFound;
        }
        const offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * self.bytes_per_vector;
        if (std.mem.readInt(u64, frame.data[offset..][0..8], .little) == DELETED_VECTOR_ID) {
            self.bp.unpinPage(frame, false);
            return VectorStorageError.NotFound;
        }
        const meta = simd_distance.Sq8Meta.read(frame.data[offset + INLINE_VECTOR_ID_SIZE ..][0..simd_distance.Sq8Meta.SIZE]);
        const codes = frame.data[offset + SQ8_RECORD_HEADER_SIZE ..][0..self.code_bytes];
        return .{
            .kind = self.kind,
            .meta = meta,
            .codes = codes,
            .frame = frame,
            .bp = self.bp,
        };
    }

    pub fn borrowById(self: *const Sq8Tier, vector_id: u64) VectorStorageError!BorrowedSq8 {
        const loc = self.getLocation(vector_id) orelse return VectorStorageError.NotFound;
        return self.borrowByLocation(loc);
    }

    pub fn viewByLocationCached(
        self: *const Sq8Tier,
        cache: *SharedFrameCache,
        loc: VectorLocation,
        protected: [3]PageId,
    ) VectorStorageError!Sq8RecordView {
        const hit = cache.acquire(loc.page_id, protected) catch return VectorStorageError.BufferPoolError;
        if (hit.is_new) {
            const vph = self.readPageHeader(hit.frame) catch |err| {
                cache.evictSlot(hit.slot);
                return err;
            };
            cache.validated_counts[hit.slot] = vph.vector_count;
        }
        if (loc.slot_index >= cache.validated_counts[hit.slot]) {
            return VectorStorageError.NotFound;
        }
        const offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * self.bytes_per_vector;
        if (std.mem.readInt(u64, hit.frame.data[offset..][0..8], .little) == DELETED_VECTOR_ID) {
            return VectorStorageError.NotFound;
        }
        return .{
            .meta = simd_distance.Sq8Meta.read(
                hit.frame.data[offset + INLINE_VECTOR_ID_SIZE ..][0..simd_distance.Sq8Meta.SIZE],
            ),
            .codes = hit.frame.data[offset + SQ8_RECORD_HEADER_SIZE ..][0..self.code_bytes],
        };
    }
};

/// Vector storage manager
pub const VectorStorage = struct {
    allocator: Allocator,
    bp: *BufferPool,
    dimensions: u16,
    bytes_per_vector: u32,
    vectors_per_page: u16,
    first_page: PageId,
    last_page: PageId,
    layout: VectorLayout,

    /// Deleted records that a store can reuse, so a store does not have to
    /// walk the page chain looking for one. Filled by one walk the first time
    /// a store needs it, then kept up to date by `delete`.
    free_slots: std.ArrayListUnmanaged(VectorLocation) = .empty,
    free_slots_known: bool = false,

    /// Buffers that borrowed overflow vectors are copied into, reused from
    /// one borrow to the next. Allocated on the first overflow borrow.
    scratch: ?*ScratchPool = null,
    scratch_mutex: compat.Mutex = .{},
    /// Optional hot inline quantized tier (`SQ8`, `SQ4`, or `BQ1`) paired with exact `f32` storage.
    sq8: ?Sq8Tier = null,
    /// Configured quantization mode for this storage instance.
    quantization: VectorQuantization = .sq8,
    /// True when only `VSQ8` pages are stored on disk (`first_page == sq8.?.first_page`),
    /// cutting vector storage pages by ~4-5x while dequantizing `BorrowedSq8` on demand
    /// for `getByLocation` / `borrowByLocation`.
    compact_sq8_only: bool = false,

    const Self = @This();

    /// The most overflow vectors borrowed at once. The graph code holds at
    /// most a batch of 64 neighbours, or a node, a candidate and 64 selected
    /// neighbours; a borrow past this falls back to allocating.
    const SCRATCH_SLOTS = 160;

    pub const ScratchPool = struct {
        mutex: compat.Mutex = .{},
        buffers: [SCRATCH_SLOTS]?[]f32 = @splat(null),
        in_use: std.StaticBitSet(SCRATCH_SLOTS) = .initEmpty(),

        fn acquire(pool: *ScratchPool, allocator: Allocator, dimensions: usize) ?u8 {
            pool.mutex.lock();
            defer pool.mutex.unlock();
            var unused = pool.in_use.complement().iterator(.{});
            const slot = unused.next() orelse return null;
            if (pool.buffers[slot] == null) {
                pool.buffers[slot] = allocator.alloc(f32, dimensions) catch return null;
            }
            pool.in_use.set(slot);
            return @intCast(slot);
        }

        fn release(pool: *ScratchPool, slot: u8) void {
            pool.mutex.lock();
            defer pool.mutex.unlock();
            pool.in_use.unset(slot);
        }

        fn deinit(pool: *ScratchPool, allocator: Allocator) void {
            for (pool.buffers) |buffer| if (buffer) |b| allocator.free(b);
        }
    };

    fn validateDimensions(dimensions: u16) VectorStorageError!void {
        types.validateVectorDimensions(dimensions) catch return VectorStorageError.InvalidDimensions;
    }

    fn layoutForDimensions(dimensions: u16) VectorLayout {
        const inline_bytes = inlineBytesPerVector(dimensions);
        return if (inline_bytes <= inlinePageCapacity()) .inline_data else .overflow;
    }

    fn inlinePageCapacity() usize {
        return PAGE_SIZE - VECTOR_DATA_OFFSET;
    }

    fn inlineBytesPerVector(dimensions: u16) u32 {
        return @as(u32, INLINE_VECTOR_ID_SIZE) + @as(u32, dimensions) * @as(u32, @sizeOf(f32));
    }

    fn bytesPerRecord(dimensions: u16, layout: VectorLayout) u32 {
        return switch (layout) {
            .inline_data => inlineBytesPerVector(dimensions),
            .overflow => OVERFLOW_HEAD_RECORD_SIZE,
        };
    }

    fn layoutMagic(layout: VectorLayout) u32 {
        return switch (layout) {
            .inline_data => 0,
            .overflow => OVERFLOW_LAYOUT_MAGIC,
        };
    }

    fn layoutFromHeader(vph: VectorPageHeader) VectorStorageError!VectorLayout {
        return switch (vph._reserved) {
            0 => .inline_data,
            OVERFLOW_LAYOUT_MAGIC => .overflow,
            else => VectorStorageError.Corruption,
        };
    }

    fn initPageHeader(frame: *BufferFrame, page_type: PageType) void {
        frame.data[0] = @intFromEnum(page_type);
        frame.data[1] = 0; // flags
        std.mem.writeInt(u16, frame.data[2..4], 0, .little); // reserved
        std.mem.writeInt(u32, frame.data[4..8], 0, .little); // checksum
    }

    fn writeVectorPageHeader(frame: *BufferFrame, dimensions: u16, bytes_per_vector: u32, layout: VectorLayout) void {
        initPageHeader(frame, .vector_data);
        const vph = VectorPageHeader{
            .dimensions = dimensions,
            .vector_count = 0,
            .bytes_per_vector = bytes_per_vector,
            .next_page = NULL_PAGE,
            ._reserved = layoutMagic(layout),
        };
        vph.write(frame.data);
    }

    fn validatePageHeader(self: *const Self, vph: VectorPageHeader) VectorStorageError!void {
        if (vph.dimensions != self.dimensions) return VectorStorageError.DimensionMismatch;
        const layout = try layoutFromHeader(vph);
        if (layout != self.layout) return VectorStorageError.DimensionMismatch;
        if (vph.bytes_per_vector != self.bytes_per_vector) return VectorStorageError.DimensionMismatch;
        if (vph.vector_count > self.vectors_per_page) return VectorStorageError.Corruption;
    }

    fn readVectorPageHeader(self: *const Self, frame: *const BufferFrame) VectorStorageError!VectorPageHeader {
        if (frame.data[0] != @intFromEnum(PageType.vector_data)) return VectorStorageError.Corruption;
        const vph = VectorPageHeader.read(frame.data);
        try self.validatePageHeader(vph);
        if (vph.next_page != NULL_PAGE and !self.bp.pm.isValidPage(vph.next_page)) {
            return VectorStorageError.Corruption;
        }
        return vph;
    }

    fn validatePageId(self: *const Self, page_id: PageId) VectorStorageError!void {
        if (!self.bp.pm.isValidPage(page_id)) return VectorStorageError.Corruption;
    }

    pub fn usesOverflowPages(self: *const Self) bool {
        return !self.compact_sq8_only and self.layout == .overflow;
    }

    pub fn isCompactSq8Only(self: *const Self) bool {
        return self.compact_sq8_only;
    }

    /// Check whether `LATTICE_VECTOR_COMPACT_SQ8=1` (or `true`) is set in the process environment.
    pub fn envCompactSq8Enabled() bool {
        if (builtin.os.tag == .wasi) return false;
        if (std.c.getenv("LATTICE_VECTOR_COMPACT_SQ8")) |value| {
            const text = std.mem.span(value);
            if (std.mem.eql(u8, text, "1") or std.ascii.eqlIgnoreCase(text, "true")) return true;
            if (std.mem.eql(u8, text, "0") or std.ascii.eqlIgnoreCase(text, "false")) return false;
        }
        return false;
    }

    fn detectHotHeadKind(bp: *BufferPool, first_page: PageId) VectorStorageError!?simd_distance.QuantKind {
        if (!bp.pm.isValidPage(first_page)) return VectorStorageError.Corruption;
        const frame = bp.fetchPage(first_page, .shared) catch return VectorStorageError.BufferPoolError;
        defer bp.unpinPage(frame, false);
        if (frame.data[0] != @intFromEnum(PageType.vector_data)) return VectorStorageError.Corruption;
        const vph = VectorPageHeader.read(frame.data);
        return quantKindFromMagic(vph._reserved);
    }

    pub fn overflowPagesPerVector(self: *const Self) u64 {
        if (!self.usesOverflowPages()) return 0;
        const floats_per_page: u64 = OVERFLOW_FLOATS_PER_PAGE;
        return (@as(u64, self.dimensions) + floats_per_page - 1) / floats_per_page;
    }

    /// Initialize vector storage
    pub fn init(allocator: Allocator, bp: *BufferPool, dimensions: u16) !Self {
        try validateDimensions(dimensions);

        const layout = layoutForDimensions(dimensions);
        const bytes_per_vector = bytesPerRecord(dimensions, layout);
        const vectors_per_page: u16 = @intCast(inlinePageCapacity() / bytes_per_vector);

        // Allocate first page
        const first_page = bp.pm.allocatePage() catch return VectorStorageError.IoError;

        // Initialize first page
        const frame = bp.fetchPage(first_page, .exclusive) catch return VectorStorageError.BufferPoolError;

        writeVectorPageHeader(frame, dimensions, bytes_per_vector, layout);
        bp.unpinPage(frame, true);

        return Self{
            .allocator = allocator,
            .bp = bp,
            .dimensions = dimensions,
            .bytes_per_vector = bytes_per_vector,
            .vectors_per_page = vectors_per_page,
            .first_page = first_page,
            .last_page = first_page,
            .layout = layout,
        };
    }

    /// Release the in-memory free-slot list. The storage stays usable; the
    /// list is rebuilt from the pages if it is needed again.
    pub fn deinit(self: *Self) void {
        self.free_slots.deinit(self.allocator);
        self.free_slots = .empty;
        self.free_slots_known = false;
        if (self.scratch) |pool| {
            pool.deinit(self.allocator);
            self.allocator.destroy(pool);
            self.scratch = null;
        }
        if (self.sq8) |*tier| {
            tier.deinit();
        }
    }

    /// Reclaim every page owned by this `VectorStorage` (exact `f32` chain,
    /// `VOF1` overflow chains, and hot `VSQ8` chain) back to the buffer pool.
    /// Only call when dropping or rebuilding a standalone scoped vector index.
    pub fn freeAllPages(self: *Self) VectorStorageError!void {
        var pages: std.ArrayListUnmanaged(PageId) = .empty;
        defer pages.deinit(self.allocator);

        if (!self.compact_sq8_only) {
            var current_page = self.first_page;
            while (current_page != NULL_PAGE) {
                pages.append(self.allocator, current_page) catch return VectorStorageError.OutOfMemory;
                const frame = self.bp.fetchPage(current_page, .shared) catch return VectorStorageError.BufferPoolError;
                const vph = self.readVectorPageHeader(frame) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };
                if (self.layout == .overflow) {
                    var slot: u16 = 0;
                    while (slot < vph.vector_count) : (slot += 1) {
                        const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * self.bytes_per_vector;
                        const first_overflow = std.mem.readInt(u32, frame.data[offset + 8 ..][0..4], .little);
                        var ov_page = first_overflow;
                        while (ov_page != NULL_PAGE) {
                            pages.append(self.allocator, ov_page) catch {
                                self.bp.unpinPage(frame, false);
                                return VectorStorageError.OutOfMemory;
                            };
                            const ov_frame = self.bp.fetchPageCold(ov_page, .shared) catch {
                                self.bp.unpinPage(frame, false);
                                return VectorStorageError.BufferPoolError;
                            };
                            const oph = VectorOverflowPageHeader.read(ov_frame.data);
                            self.bp.unpinPage(ov_frame, false);
                            ov_page = oph.next_page;
                        }
                    }
                }
                const next_page = vph.next_page;
                self.bp.unpinPage(frame, false);
                current_page = next_page;
            }
        }

        if (self.sq8) |tier| {
            var sq8_page = tier.first_page;
            while (sq8_page != NULL_PAGE) {
                pages.append(self.allocator, sq8_page) catch return VectorStorageError.OutOfMemory;
                const sq8_frame = self.bp.fetchPage(sq8_page, .shared) catch return VectorStorageError.BufferPoolError;
                const vph = VectorPageHeader.read(sq8_frame.data);
                self.bp.unpinPage(sq8_frame, false);
                sq8_page = vph.next_page;
            }
        }

        for (pages.items) |pid| {
            self.bp.freePage(pid) catch return VectorStorageError.IoError;
        }
        self.first_page = NULL_PAGE;
        if (self.sq8) |*tier| {
            tier.first_page = NULL_PAGE;
        }
    }

    /// Initialize compact `VSQ8`-only vector storage without allocating exact
    /// `f32` pages (supported for `1..=SQ8_MAX_INLINE_DIMENSIONS`).
    pub fn initCompactSq8(
        allocator: Allocator,
        bp: *BufferPool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
    ) !Self {
        try validateDimensions(dimensions);
        const tier = try Sq8Tier.init(allocator, bp, dimensions, metric);
        return Self{
            .allocator = allocator,
            .bp = bp,
            .dimensions = dimensions,
            .bytes_per_vector = tier.bytes_per_vector,
            .vectors_per_page = tier.vectors_per_page,
            .first_page = tier.first_page,
            .last_page = tier.last_page,
            .layout = .inline_data,
            .sq8 = tier,
            .compact_sq8_only = true,
        };
    }

    pub fn initTwoTierWithOptions(
        allocator: Allocator,
        bp: *BufferPool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
        compact_sq8_only: bool,
    ) !Self {
        if (compact_sq8_only and Sq8Tier.supportsInline(dimensions)) {
            return Self.initCompactSq8(allocator, bp, dimensions, metric);
        }
        return Self.initTwoTierQuantized(allocator, bp, dimensions, metric, .sq8);
    }

    pub fn initTwoTierQuantized(
        allocator: Allocator,
        bp: *BufferPool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
        quantization: VectorQuantization,
    ) !Self {
        if (quantization == .sq8 and envCompactSq8Enabled() and Sq8Tier.supportsInline(dimensions)) {
            return Self.initCompactSq8(allocator, bp, dimensions, metric);
        }
        var storage = try Self.init(allocator, bp, dimensions);
        errdefer storage.deinit();
        storage.quantization = quantization;
        if (quantKindForMode(quantization)) |kind| {
            if (Sq8Tier.supportsInlineKind(kind, dimensions)) {
                storage.sq8 = try Sq8Tier.initKind(allocator, bp, dimensions, metric, kind);
            }
        }
        return storage;
    }

    /// Initialize exact `f32` vector storage paired with an inline hot `SQ8`
    /// tier whenever `dimensions <= SQ8_MAX_INLINE_DIMENSIONS` (up to 4,048d),
    /// or compact `VSQ8`-only storage when `LATTICE_VECTOR_COMPACT_SQ8=1` is active.
    pub fn initTwoTier(
        allocator: Allocator,
        bp: *BufferPool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
    ) !Self {
        return Self.initTwoTierWithOptions(allocator, bp, dimensions, metric, envCompactSq8Enabled());
    }

    /// Open existing `f32` vector storage and its persisted `SQ8` hot tier (if
    /// `sq8_first_page != NULL_PAGE`), or open a compact `VSQ8`-only chain directly
    /// when `first_page` carries `SQ8_LAYOUT_MAGIC`.
    pub fn openTwoTier(
        allocator: Allocator,
        bp: *BufferPool,
        first_page: PageId,
        sq8_first_page: PageId,
        sq8_sync_valid: bool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
        allow_rebuild: bool,
    ) !Self {
        return Self.openTwoTierQuantized(
            allocator,
            bp,
            first_page,
            sq8_first_page,
            sq8_sync_valid,
            dimensions,
            metric,
            .sq8,
            allow_rebuild,
        );
    }

    pub fn openTwoTierQuantized(
        allocator: Allocator,
        bp: *BufferPool,
        first_page: PageId,
        sq8_first_page: PageId,
        sq8_sync_valid: bool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
        quantization: VectorQuantization,
        allow_rebuild: bool,
    ) !Self {
        try validateDimensions(dimensions);
        if (try detectHotHeadKind(bp, first_page)) |compact_kind| {
            if (sq8_first_page != NULL_PAGE and sq8_first_page != first_page) {
                return VectorStorageError.Corruption;
            }
            const tier = try Sq8Tier.openKind(allocator, bp, first_page, dimensions, metric, compact_kind);
            return Self{
                .allocator = allocator,
                .bp = bp,
                .dimensions = dimensions,
                .bytes_per_vector = tier.bytes_per_vector,
                .vectors_per_page = tier.vectors_per_page,
                .first_page = tier.first_page,
                .last_page = tier.last_page,
                .layout = .inline_data,
                .sq8 = tier,
                .quantization = modeForQuantKind(compact_kind),
                .compact_sq8_only = true,
            };
        }

        var storage = try Self.open(allocator, bp, first_page, dimensions);
        errdefer storage.deinit();
        storage.quantization = quantization;

        if (quantKindForMode(quantization)) |kind| {
            if (Sq8Tier.supportsInlineKind(kind, dimensions)) {
                if (sq8_first_page != NULL_PAGE) {
                    if (!sq8_sync_valid) {
                        if (allow_rebuild) {
                            if (Sq8Tier.openKind(allocator, bp, sq8_first_page, dimensions, metric, kind)) |tier| {
                                storage.sq8 = tier;
                            } else |err| {
                                if (err == VectorStorageError.OutOfMemory) return err;
                            }
                            try storage.rebuildHotFromF32(metric, quantization);
                        }
                    } else if (Sq8Tier.openKind(allocator, bp, sq8_first_page, dimensions, metric, kind)) |tier| {
                        storage.sq8 = tier;
                    } else |err| {
                        if (err == VectorStorageError.OutOfMemory) return err;
                        if (allow_rebuild) {
                            try storage.rebuildHotFromF32(metric, quantization);
                        }
                    }
                } else if (allow_rebuild) {
                    try storage.rebuildHotFromF32(metric, quantization);
                }
            }
        }
        return storage;
    }

    pub const TwoTierVerifyStats = struct {
        live_f32_count: usize,
        live_sq8_count: usize,
    };

    fn isMetaValidForKind(kind: simd_distance.QuantKind, dimensions: u16, meta: simd_distance.Sq8Meta) bool {
        if (!std.math.isFinite(meta.offset) or
            !std.math.isFinite(meta.scale) or
            meta.scale < 0.0 or
            std.math.isNan(meta.l2_err) or
            meta.l2_err < 0.0)
        {
            return false;
        }
        return switch (kind) {
            .sq8, .sq4 => (meta.flags & ~@as(u32, simd_distance.Sq8Meta.FLAG_ZERO_VECTOR)) == 0,
            .bq1 => (meta.flags >> 1) <= dimensions,
        };
    }

    pub const TwoTierVerifyResult = struct {
        storage: Self,
        stats: TwoTierVerifyStats,
    };

    /// Structurally verify the persisted exact `f32` vector page chain (inline
    /// or `VOF1` overflow chains), the hot inline quantized page chain (when
    /// `sq8_first_page != NULL_PAGE`), and live-ID set parity between the two
    /// tiers (when `sq8_sync_valid` is true).
    pub fn verifyTwoTierIntegrity(
        allocator: Allocator,
        bp: *BufferPool,
        first_page: PageId,
        sq8_first_page: PageId,
        sq8_sync_valid: bool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
    ) VectorStorageError!TwoTierVerifyResult {
        return verifyTwoTierIntegrityQuantized(
            allocator,
            bp,
            first_page,
            sq8_first_page,
            sq8_sync_valid,
            dimensions,
            metric,
            .sq8,
        );
    }

    pub fn verifyTwoTierIntegrityQuantized(
        allocator: Allocator,
        bp: *BufferPool,
        first_page: PageId,
        sq8_first_page: PageId,
        sq8_sync_valid: bool,
        dimensions: u16,
        metric: simd_distance.Sq8Metric,
        quantization: VectorQuantization,
    ) VectorStorageError!TwoTierVerifyResult {
        try validateDimensions(dimensions);
        if (try detectHotHeadKind(bp, first_page)) |compact_kind| {
            if (!Sq8Tier.supportsInlineKind(compact_kind, dimensions)) return VectorStorageError.Corruption;
            if (sq8_first_page != NULL_PAGE and (sq8_first_page != first_page or !sq8_sync_valid)) {
                return VectorStorageError.Corruption;
            }

            const sq8_bpv = Sq8Tier.bytesPerRecordKind(compact_kind, dimensions);
            const sq8_vpp: u16 = @intCast((PAGE_SIZE - VECTOR_DATA_OFFSET) / sq8_bpv);
            const expected_magic = hotLayoutMagic(compact_kind);

            var visited_sq8: std.AutoHashMapUnmanaged(PageId, void) = .{};
            defer visited_sq8.deinit(allocator);
            var live_sq8_ids: std.AutoHashMapUnmanaged(u64, void) = .{};
            defer live_sq8_ids.deinit(allocator);

            var sq8_page = first_page;
            while (sq8_page != NULL_PAGE) {
                const page_gop = visited_sq8.getOrPut(allocator, sq8_page) catch return VectorStorageError.OutOfMemory;
                if (page_gop.found_existing) return VectorStorageError.Corruption;

                const frame = bp.fetchPage(sq8_page, .shared) catch return VectorStorageError.BufferPoolError;
                defer bp.unpinPage(frame, false);

                if (frame.data[0] != @intFromEnum(PageType.vector_data)) return VectorStorageError.Corruption;
                const vph = VectorPageHeader.read(frame.data);
                if (vph._reserved != expected_magic or
                    vph.dimensions != dimensions or
                    vph.bytes_per_vector != sq8_bpv or
                    vph.vector_count > sq8_vpp or
                    (vph.next_page != NULL_PAGE and !bp.pm.isValidPage(vph.next_page)))
                {
                    return VectorStorageError.Corruption;
                }

                var slot: u16 = 0;
                while (slot < vph.vector_count) : (slot += 1) {
                    const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * sq8_bpv;
                    const vid = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
                    if (vid != DELETED_VECTOR_ID) {
                        const id_gop = live_sq8_ids.getOrPut(allocator, vid) catch return VectorStorageError.OutOfMemory;
                        if (id_gop.found_existing) return VectorStorageError.Corruption;

                        const meta = simd_distance.Sq8Meta.read(
                            frame.data[offset + INLINE_VECTOR_ID_SIZE ..][0..simd_distance.Sq8Meta.SIZE],
                        );
                        if (!isMetaValidForKind(compact_kind, dimensions, meta)) {
                            return VectorStorageError.Corruption;
                        }
                    }
                }
                sq8_page = vph.next_page;
            }

            const tier = try Sq8Tier.openKind(allocator, bp, first_page, dimensions, metric, compact_kind);
            const live_count = live_sq8_ids.count();
            return .{
                .storage = Self{
                    .allocator = allocator,
                    .bp = bp,
                    .dimensions = dimensions,
                    .bytes_per_vector = tier.bytes_per_vector,
                    .vectors_per_page = tier.vectors_per_page,
                    .first_page = tier.first_page,
                    .last_page = tier.last_page,
                    .layout = .inline_data,
                    .sq8 = tier,
                    .quantization = modeForQuantKind(compact_kind),
                    .compact_sq8_only = true,
                },
                .stats = .{
                    .live_f32_count = live_count,
                    .live_sq8_count = live_count,
                },
            };
        }

        var storage = try Self.open(allocator, bp, first_page, dimensions);
        errdefer storage.deinit();
        storage.quantization = quantization;

        var visited_pages: std.AutoHashMapUnmanaged(PageId, void) = .{};
        defer visited_pages.deinit(allocator);

        var live_f32_ids: std.AutoHashMapUnmanaged(u64, void) = .{};
        defer live_f32_ids.deinit(allocator);

        var current_page = storage.first_page;
        while (current_page != NULL_PAGE) {
            const page_gop = visited_pages.getOrPut(allocator, current_page) catch return VectorStorageError.OutOfMemory;
            if (page_gop.found_existing) return VectorStorageError.Corruption;

            const frame = bp.fetchPage(current_page, .shared) catch return VectorStorageError.BufferPoolError;
            defer bp.unpinPage(frame, false);

            const vph = try storage.readVectorPageHeader(frame);
            var slot: u16 = 0;
            while (slot < vph.vector_count) : (slot += 1) {
                const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * storage.bytes_per_vector;
                const vid = std.mem.readInt(u64, frame.data[offset..][0..8], .little);

                if (storage.layout == .overflow) {
                    const first_overflow = std.mem.readInt(u32, frame.data[offset + 8 ..][0..4], .little);
                    const reserved_tail = std.mem.readInt(u32, frame.data[offset + 12 ..][0..4], .little);
                    if (first_overflow == NULL_PAGE or reserved_tail != 0) {
                        return VectorStorageError.Corruption;
                    }
                    var ov_page = first_overflow;
                    var floats_seen: usize = 0;
                    while (ov_page != NULL_PAGE) {
                        if (!bp.pm.isValidPage(ov_page) or floats_seen >= storage.dimensions) {
                            return VectorStorageError.Corruption;
                        }
                        const ov_gop = visited_pages.getOrPut(allocator, ov_page) catch return VectorStorageError.OutOfMemory;
                        if (ov_gop.found_existing) return VectorStorageError.Corruption;

                        const ov_frame = bp.fetchPageCold(ov_page, .shared) catch return VectorStorageError.BufferPoolError;
                        if (ov_frame.data[0] != @intFromEnum(PageType.overflow)) {
                            bp.unpinPage(ov_frame, false);
                            return VectorStorageError.Corruption;
                        }
                        const oph = VectorOverflowPageHeader.read(ov_frame.data);
                        const expected_floats = @min(OVERFLOW_FLOATS_PER_PAGE, @as(usize, storage.dimensions) - floats_seen);
                        const expected_bytes = @as(u32, @intCast(expected_floats)) * @as(u32, @sizeOf(f32));
                        if (oph.bytes_used != expected_bytes or
                            (oph.next_page != NULL_PAGE and !bp.pm.isValidPage(oph.next_page)))
                        {
                            bp.unpinPage(ov_frame, false);
                            return VectorStorageError.Corruption;
                        }
                        floats_seen += expected_floats;
                        ov_page = oph.next_page;
                        bp.unpinPage(ov_frame, false);
                    }
                    if (floats_seen != storage.dimensions) return VectorStorageError.Corruption;
                }

                if (vid != DELETED_VECTOR_ID) {
                    const id_gop = live_f32_ids.getOrPut(allocator, vid) catch return VectorStorageError.OutOfMemory;
                    if (id_gop.found_existing) return VectorStorageError.Corruption;
                }
            }
            current_page = vph.next_page;
        }

        var live_sq8_count: usize = 0;
        if (sq8_first_page != NULL_PAGE) {
            const expected_kind = quantKindForMode(quantization) orelse return VectorStorageError.Corruption;
            if (!Sq8Tier.supportsInlineKind(expected_kind, dimensions)) return VectorStorageError.Corruption;
            if (!bp.pm.isValidPage(sq8_first_page)) return VectorStorageError.Corruption;

            const sq8_bpv = Sq8Tier.bytesPerRecordKind(expected_kind, dimensions);
            const sq8_vpp: u16 = @intCast((PAGE_SIZE - VECTOR_DATA_OFFSET) / sq8_bpv);
            const expected_magic = hotLayoutMagic(expected_kind);

            var live_sq8_ids: std.AutoHashMapUnmanaged(u64, void) = .{};
            defer live_sq8_ids.deinit(allocator);

            var sq8_page = sq8_first_page;
            while (sq8_page != NULL_PAGE) {
                const page_gop = visited_pages.getOrPut(allocator, sq8_page) catch return VectorStorageError.OutOfMemory;
                if (page_gop.found_existing) return VectorStorageError.Corruption;

                const frame = bp.fetchPage(sq8_page, .shared) catch return VectorStorageError.BufferPoolError;
                defer bp.unpinPage(frame, false);

                if (frame.data[0] != @intFromEnum(PageType.vector_data)) return VectorStorageError.Corruption;
                const vph = VectorPageHeader.read(frame.data);
                if (vph._reserved != expected_magic or
                    vph.dimensions != dimensions or
                    vph.bytes_per_vector != sq8_bpv or
                    vph.vector_count > sq8_vpp or
                    (vph.next_page != NULL_PAGE and !bp.pm.isValidPage(vph.next_page)))
                {
                    return VectorStorageError.Corruption;
                }

                var slot: u16 = 0;
                while (slot < vph.vector_count) : (slot += 1) {
                    const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * sq8_bpv;
                    const vid = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
                    if (vid != DELETED_VECTOR_ID) {
                        const id_gop = live_sq8_ids.getOrPut(allocator, vid) catch return VectorStorageError.OutOfMemory;
                        if (id_gop.found_existing) return VectorStorageError.Corruption;

                        const meta = simd_distance.Sq8Meta.read(
                            frame.data[offset + INLINE_VECTOR_ID_SIZE ..][0..simd_distance.Sq8Meta.SIZE],
                        );
                        if (!isMetaValidForKind(expected_kind, dimensions, meta)) {
                            return VectorStorageError.Corruption;
                        }
                    }
                }
                sq8_page = vph.next_page;
            }

            live_sq8_count = live_sq8_ids.count();
            if (sq8_sync_valid) {
                if (live_sq8_count != live_f32_ids.count()) return VectorStorageError.Corruption;
                var f32_it = live_f32_ids.keyIterator();
                while (f32_it.next()) |vid| {
                    if (!live_sq8_ids.contains(vid.*)) return VectorStorageError.Corruption;
                }
                storage.sq8 = try Sq8Tier.openKind(allocator, bp, sq8_first_page, dimensions, metric, expected_kind);
            }
        }

        return .{
            .storage = storage,
            .stats = .{
                .live_f32_count = live_f32_ids.count(),
                .live_sq8_count = live_sq8_count,
            },
        };
    }

    pub fn hasSq8(self: *const Self) bool {
        return self.sq8 != null;
    }

    pub fn hotQuantKind(self: *const Self) ?simd_distance.QuantKind {
        return if (self.sq8) |tier| tier.kind else null;
    }

    pub fn quantizationMode(self: *const Self) VectorQuantization {
        if (self.sq8) |tier| return modeForQuantKind(tier.kind);
        return self.quantization;
    }

    pub fn sq8FirstPage(self: *const Self) PageId {
        return if (self.sq8) |tier| tier.first_page else NULL_PAGE;
    }

    pub fn getSq8Location(self: *const Self, vector_id: u64) ?VectorLocation {
        return if (self.sq8) |*tier| tier.getLocation(vector_id) else null;
    }

    pub fn viewSq8ByLocationCached(
        self: *const Self,
        cache: *SharedFrameCache,
        loc: VectorLocation,
        protected: [3]PageId,
    ) VectorStorageError!Sq8RecordView {
        const tier = if (self.sq8) |*t| t else return VectorStorageError.NotFound;
        return tier.viewByLocationCached(cache, loc, protected);
    }

    pub fn borrowSq8ById(self: *const Self, vector_id: u64) VectorStorageError!BorrowedSq8 {
        const tier = if (self.sq8) |*t| t else return VectorStorageError.NotFound;
        return tier.borrowById(vector_id);
    }

    pub fn borrowSq8ByLocation(self: *const Self, loc: VectorLocation) VectorStorageError!BorrowedSq8 {
        const tier = if (self.sq8) |*t| t else return VectorStorageError.NotFound;
        return tier.borrowByLocation(loc);
    }

    /// Ensure `(vector_id, vector)` is present in the hot SQ8 tier when active.
    pub fn ensureSq8Stored(self: *Self, vector_id: u64, vector: []const f32) VectorStorageError!void {
        if (self.sq8) |*tier| {
            _ = try tier.upsert(vector_id, vector);
        }
    }

    /// Populate or resynchronize the hot quantized tier from all live exact `f32`
    /// records using cold buffer-pool fetches so the scan does not evict hot pages.
    pub fn rebuildSq8FromF32(self: *Self, metric: simd_distance.Sq8Metric) VectorStorageError!void {
        return self.rebuildHotFromF32(metric, self.quantization);
    }

    pub fn rebuildHotFromF32(
        self: *Self,
        metric: simd_distance.Sq8Metric,
        quantization: VectorQuantization,
    ) VectorStorageError!void {
        self.quantization = quantization;
        const kind = quantKindForMode(quantization) orelse return;
        if (!Sq8Tier.supportsInlineKind(kind, self.dimensions)) return;
        if (self.compact_sq8_only) {
            if (self.sq8) |*tier| tier.metric = metric;
            return;
        }
        if (self.sq8) |*tier| {
            if (tier.kind == kind) {
                tier.metric = metric;
                try tier.clearAll();
            } else {
                tier.deinit();
                self.sq8 = try Sq8Tier.initKind(self.allocator, self.bp, self.dimensions, metric, kind);
            }
        } else {
            self.sq8 = try Sq8Tier.initKind(self.allocator, self.bp, self.dimensions, metric, kind);
        }

        const vec_buf = self.allocator.alloc(f32, self.dimensions) catch return VectorStorageError.OutOfMemory;
        defer self.allocator.free(vec_buf);

        var current_page = self.first_page;
        while (current_page != NULL_PAGE) {
            const frame = self.bp.fetchPageCold(current_page, .shared) catch return VectorStorageError.BufferPoolError;
            const vph = self.readVectorPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };
            var slot: u16 = 0;
            while (slot < vph.vector_count) : (slot += 1) {
                const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * self.bytes_per_vector;
                const vid = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
                if (vid == DELETED_VECTOR_ID) continue;
                self.readVectorFromHeadFrameMode(frame, slot, vec_buf, true) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };
                _ = self.sq8.?.upsert(vid, vec_buf) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };
            }
            const next_page = vph.next_page;
            self.bp.unpinPage(frame, false);
            current_page = next_page;
        }
    }

    /// Open existing vector storage from a known first page
    pub fn open(allocator: Allocator, bp: *BufferPool, first_page: PageId, dimensions: u16) !Self {
        try validateDimensions(dimensions);
        if (!bp.pm.isValidPage(first_page)) return VectorStorageError.Corruption;

        if (try detectHotHeadKind(bp, first_page)) |compact_kind| {
            const tier = try Sq8Tier.openKind(allocator, bp, first_page, dimensions, .cosine, compact_kind);
            return Self{
                .allocator = allocator,
                .bp = bp,
                .dimensions = dimensions,
                .bytes_per_vector = tier.bytes_per_vector,
                .vectors_per_page = tier.vectors_per_page,
                .first_page = tier.first_page,
                .last_page = tier.last_page,
                .layout = .inline_data,
                .sq8 = tier,
                .quantization = modeForQuantKind(compact_kind),
                .compact_sq8_only = true,
            };
        }

        const expected_layout = layoutForDimensions(dimensions);
        const bytes_per_vector = bytesPerRecord(dimensions, expected_layout);
        const vectors_per_page: u16 = @intCast(inlinePageCapacity() / bytes_per_vector);

        var storage = Self{
            .allocator = allocator,
            .bp = bp,
            .dimensions = dimensions,
            .bytes_per_vector = bytes_per_vector,
            .vectors_per_page = vectors_per_page,
            .first_page = first_page,
            .last_page = first_page,
            .layout = expected_layout,
        };

        // Validate the page chain and find its tail. A valid chain cannot visit
        // more pages than the database file contains, which also catches cycles.
        var last_page = first_page;
        var current_page = first_page;
        var visited: u32 = 0;
        const page_count = bp.pm.pageCount();
        while (current_page != NULL_PAGE) {
            if (visited >= page_count) return VectorStorageError.Corruption;
            visited += 1;
            const frame = bp.fetchPage(current_page, .shared) catch return VectorStorageError.BufferPoolError;
            const vph = storage.readVectorPageHeader(frame) catch |err| {
                bp.unpinPage(frame, false);
                return err;
            };
            last_page = current_page;
            current_page = vph.next_page;
            bp.unpinPage(frame, false);
        }

        storage.last_page = last_page;
        return storage;
    }

    /// Store a vector and return its location
    pub fn store(self: *Self, vector_id: u64, vector: []const f32) VectorStorageError!VectorLocation {
        if (vector_id == DELETED_VECTOR_ID or vector.len != self.dimensions) {
            return VectorStorageError.DimensionMismatch;
        }

        if (self.compact_sq8_only) {
            const tier = if (self.sq8) |*t| t else return VectorStorageError.Corruption;
            const loc = try tier.upsert(vector_id, vector);
            self.last_page = tier.last_page;
            return loc;
        }

        if (!self.free_slots_known) try self.collectFreeSlots();
        while (self.free_slots.pop()) |loc| {
            // Reuse a listed record only if it is still free.
            const reused = self.writeAtLocation(loc, vector_id, vector, .only_if_free) catch |err| {
                self.free_slots.appendAssumeCapacity(loc);
                return err;
            };
            if (reused) {
                if (self.sq8) |*tier| {
                    _ = tier.upsert(vector_id, vector) catch |err| {
                        self.deleteF32Only(loc, vector_id) catch {};
                        return err;
                    };
                }
                return loc;
            }
        }

        const loc = try switch (self.layout) {
            .inline_data => self.storeInline(vector_id, vector),
            .overflow => self.storeOverflow(vector_id, vector),
        };
        if (self.sq8) |*tier| {
            _ = tier.upsert(vector_id, vector) catch |err| {
                self.deleteF32Only(loc, vector_id) catch {};
                return err;
            };
        }
        return loc;
    }

    /// Walk the page chain once and list every deleted record, first in chain
    /// order at the top so stores fill the chain from the front.
    fn collectFreeSlots(self: *Self) VectorStorageError!void {
        self.free_slots.clearRetainingCapacity();
        var current_page = self.first_page;
        while (current_page != NULL_PAGE) {
            const frame = self.bp.fetchPage(current_page, .shared) catch return VectorStorageError.BufferPoolError;
            defer self.bp.unpinPage(frame, false);
            const vph = try self.readVectorPageHeader(frame);

            var slot: u16 = 0;
            while (slot < vph.vector_count) : (slot += 1) {
                const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * self.bytes_per_vector;
                const vector_id = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
                if (vector_id == DELETED_VECTOR_ID) {
                    self.free_slots.append(self.allocator, .{ .page_id = current_page, .slot_index = slot }) catch
                        return VectorStorageError.OutOfMemory;
                }
            }
            current_page = vph.next_page;
        }
        std.mem.reverse(VectorLocation, self.free_slots.items);
        self.free_slots_known = true;
    }

    /// Replace an existing vector without allocating a new storage record.
    pub fn update(
        self: *Self,
        loc: VectorLocation,
        vector_id: u64,
        vector: []const f32,
    ) VectorStorageError!void {
        if (vector_id == DELETED_VECTOR_ID or vector.len != self.dimensions) {
            return VectorStorageError.DimensionMismatch;
        }
        const stored_id = try self.getVectorId(loc);
        if (stored_id != vector_id) return VectorStorageError.NotFound;
        if (self.compact_sq8_only) {
            const tier = if (self.sq8) |*t| t else return VectorStorageError.Corruption;
            _ = try tier.upsert(vector_id, vector);
            self.last_page = tier.last_page;
            return;
        }
        _ = try self.writeAtLocation(loc, vector_id, vector, .any);
        if (self.sq8) |*tier| {
            _ = try tier.upsert(vector_id, vector);
        }
    }

    /// Mark a stored vector record reusable by a future insertion.
    pub fn delete(self: *Self, loc: VectorLocation, vector_id: u64) VectorStorageError!void {
        if (self.compact_sq8_only) {
            const stored_id = try self.getVectorId(loc);
            if (stored_id != vector_id) return VectorStorageError.NotFound;
            const tier = if (self.sq8) |*t| t else return VectorStorageError.Corruption;
            try tier.deleteById(vector_id);
            return;
        }
        try self.deleteF32Only(loc, vector_id);
        if (self.sq8) |*tier| {
            try tier.deleteById(vector_id);
        }
    }

    fn deleteF32Only(self: *Self, loc: VectorLocation, vector_id: u64) VectorStorageError!void {
        const frame = self.bp.fetchPage(loc.page_id, .exclusive) catch return VectorStorageError.BufferPoolError;
        const vph = self.readVectorPageHeader(frame) catch |err| {
            self.bp.unpinPage(frame, false);
            return err;
        };
        if (loc.slot_index >= vph.vector_count) {
            self.bp.unpinPage(frame, false);
            return VectorStorageError.NotFound;
        }

        const offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * self.bytes_per_vector;
        const stored_id = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
        if (stored_id != vector_id) {
            self.bp.unpinPage(frame, false);
            return VectorStorageError.NotFound;
        }
        std.mem.writeInt(u64, frame.data[offset..][0..8], DELETED_VECTOR_ID, .little);
        self.bp.unpinPage(frame, true);

        if (self.free_slots_known) {
            self.free_slots.append(self.allocator, loc) catch {
                // The record is deleted either way; the next store that
                // needs a free record walks the chain to find it.
                self.free_slots.clearRetainingCapacity();
                self.free_slots_known = false;
            };
        }
    }

    const WriteMode = enum { any, only_if_free };

    /// Write a record in place. With `.only_if_free` the record must be
    /// deleted, and false is returned without writing if it is not.
    fn writeAtLocation(
        self: *Self,
        loc: VectorLocation,
        vector_id: u64,
        vector: []const f32,
        mode: WriteMode,
    ) VectorStorageError!bool {
        const frame = self.bp.fetchPage(loc.page_id, .exclusive) catch return VectorStorageError.BufferPoolError;
        const vph = self.readVectorPageHeader(frame) catch |err| {
            self.bp.unpinPage(frame, false);
            return err;
        };
        if (loc.slot_index >= vph.vector_count) {
            self.bp.unpinPage(frame, false);
            return VectorStorageError.NotFound;
        }

        const offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * self.bytes_per_vector;
        if (mode == .only_if_free and
            std.mem.readInt(u64, frame.data[offset..][0..8], .little) != DELETED_VECTOR_ID)
        {
            self.bp.unpinPage(frame, false);
            return false;
        }
        switch (self.layout) {
            .inline_data => {
                const float_offset = offset + INLINE_VECTOR_ID_SIZE;
                for (vector, 0..) |val, i| {
                    const byte_offset = float_offset + i * @sizeOf(f32);
                    std.mem.writeInt(u32, frame.data[byte_offset..][0..4], @bitCast(val), .little);
                }
            },
            .overflow => {
                const first_overflow = std.mem.readInt(u32, frame.data[offset + 8 ..][0..4], .little);
                self.writeOverflowChainAt(first_overflow, vector) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };
            },
        }
        std.mem.writeInt(u64, frame.data[offset..][0..8], vector_id, .little);
        self.bp.unpinPage(frame, true);
        return true;
    }

    fn storeInline(self: *Self, vector_id: u64, vector: []const f32) VectorStorageError!VectorLocation {
        std.debug.assert(self.layout == .inline_data);

        // Start from last known page (avoids O(n) chain walk)
        var current_page = self.last_page;
        var frame = self.bp.fetchPage(current_page, .exclusive) catch return VectorStorageError.BufferPoolError;

        while (true) {
            var vph = self.readVectorPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };

            if (vph.vector_count < self.vectors_per_page) {
                // Found space - write vector here
                const slot = vph.vector_count;
                const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * self.bytes_per_vector;

                // Write vector_id
                std.mem.writeInt(u64, frame.data[offset..][0..8], vector_id, .little);

                // Write vector data
                const float_offset = offset + 8;
                for (vector, 0..) |val, i| {
                    const byte_offset = float_offset + i * 4;
                    std.mem.writeInt(u32, frame.data[byte_offset..][0..4], @bitCast(val), .little);
                }

                // Update count
                vph.vector_count = slot + 1;
                vph.write(frame.data);

                self.bp.unpinPage(frame, true);

                return VectorLocation{
                    .page_id = current_page,
                    .slot_index = slot,
                };
            }

            // Page is full, check next page
            if (vph.next_page != NULL_PAGE) {
                const next_page = vph.next_page;
                self.bp.unpinPage(frame, false);
                current_page = next_page;
                frame = self.bp.fetchPage(current_page, .exclusive) catch return VectorStorageError.BufferPoolError;
            } else {
                // Allocate new page
                const new_page = self.bp.pm.allocatePage() catch {
                    self.bp.unpinPage(frame, false);
                    return VectorStorageError.IoError;
                };

                // Link to new page
                vph.next_page = new_page;
                vph.write(frame.data);
                self.bp.unpinPage(frame, true);

                // Initialize new page
                frame = self.bp.fetchPage(new_page, .exclusive) catch return VectorStorageError.BufferPoolError;

                writeVectorPageHeader(frame, self.dimensions, self.bytes_per_vector, self.layout);

                current_page = new_page;
                self.last_page = new_page;
                // Loop will find space on next iteration
            }
        }
    }

    fn storeOverflow(self: *Self, vector_id: u64, vector: []const f32) VectorStorageError!VectorLocation {
        std.debug.assert(self.layout == .overflow);

        var current_page = self.last_page;
        var frame = self.bp.fetchPage(current_page, .exclusive) catch return VectorStorageError.BufferPoolError;

        while (true) {
            var vph = self.readVectorPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };

            if (vph.vector_count < self.vectors_per_page) {
                const slot = vph.vector_count;
                const first_overflow = self.writeOverflowChain(vector) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };

                const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * self.bytes_per_vector;
                std.mem.writeInt(u64, frame.data[offset..][0..8], vector_id, .little);
                std.mem.writeInt(u32, frame.data[offset + 8 ..][0..4], first_overflow, .little);
                std.mem.writeInt(u32, frame.data[offset + 12 ..][0..4], 0, .little);

                vph.vector_count = slot + 1;
                vph.write(frame.data);

                self.bp.unpinPage(frame, true);
                return .{
                    .page_id = current_page,
                    .slot_index = slot,
                };
            }

            if (vph.next_page != NULL_PAGE) {
                const next_page = vph.next_page;
                self.bp.unpinPage(frame, false);
                current_page = next_page;
                frame = self.bp.fetchPage(current_page, .exclusive) catch return VectorStorageError.BufferPoolError;
            } else {
                const new_page = self.bp.pm.allocatePage() catch {
                    self.bp.unpinPage(frame, false);
                    return VectorStorageError.IoError;
                };

                vph.next_page = new_page;
                vph.write(frame.data);
                self.bp.unpinPage(frame, true);

                frame = self.bp.fetchPage(new_page, .exclusive) catch return VectorStorageError.BufferPoolError;
                writeVectorPageHeader(frame, self.dimensions, self.bytes_per_vector, self.layout);

                current_page = new_page;
                self.last_page = new_page;
            }
        }
    }

    fn writeOverflowChain(self: *Self, vector: []const f32) VectorStorageError!PageId {
        var first_page: PageId = NULL_PAGE;
        var previous_frame: ?*BufferFrame = null;
        errdefer if (previous_frame) |frame| self.bp.unpinPage(frame, false);

        var vector_offset: usize = 0;
        const cold_overflow = self.sq8 != null;
        while (vector_offset < vector.len) {
            const page_id = self.bp.pm.allocatePage() catch return VectorStorageError.IoError;
            const frame = (if (cold_overflow)
                self.bp.fetchPageCold(page_id, .exclusive)
            else
                self.bp.fetchPage(page_id, .exclusive)) catch return VectorStorageError.BufferPoolError;

            if (first_page == NULL_PAGE) {
                first_page = page_id;
            }

            if (previous_frame) |prev| {
                var prev_header = VectorOverflowPageHeader.read(prev.data);
                prev_header.next_page = page_id;
                prev_header.write(prev.data);
                self.bp.unpinPage(prev, true);
                previous_frame = null;
            }

            initPageHeader(frame, .overflow);

            const floats_this_page: usize = @min(OVERFLOW_FLOATS_PER_PAGE, vector.len - vector_offset);
            const bytes_used = @as(u32, @intCast(floats_this_page)) * @as(u32, @sizeOf(f32));
            const header = VectorOverflowPageHeader{
                .next_page = NULL_PAGE,
                .bytes_used = bytes_used,
            };
            header.write(frame.data);

            for (vector[vector_offset..][0..floats_this_page], 0..) |val, i| {
                const byte_offset = OVERFLOW_DATA_OFFSET + i * @sizeOf(f32);
                std.mem.writeInt(u32, frame.data[byte_offset..][0..4], @bitCast(val), .little);
            }

            previous_frame = frame;
            vector_offset += floats_this_page;
        }

        if (previous_frame) |frame| {
            self.bp.unpinPage(frame, true);
        }

        return first_page;
    }

    fn writeOverflowChainAt(self: *Self, first_page: PageId, vector: []const f32) VectorStorageError!void {
        if (first_page == NULL_PAGE) return VectorStorageError.Corruption;

        var current_page = first_page;
        var vector_offset: usize = 0;
        const cold_overflow = self.sq8 != null;
        while (vector_offset < vector.len) {
            if (current_page == NULL_PAGE) return VectorStorageError.Corruption;
            try self.validatePageId(current_page);
            const frame = (if (cold_overflow)
                self.bp.fetchPageCold(current_page, .exclusive)
            else
                self.bp.fetchPage(current_page, .exclusive)) catch return VectorStorageError.BufferPoolError;
            if (frame.data[0] != @intFromEnum(PageType.overflow)) {
                self.bp.unpinPage(frame, false);
                return VectorStorageError.Corruption;
            }
            const old_header = VectorOverflowPageHeader.read(frame.data);
            if (old_header.next_page != NULL_PAGE and !self.bp.pm.isValidPage(old_header.next_page)) {
                self.bp.unpinPage(frame, false);
                return VectorStorageError.Corruption;
            }
            const floats_this_page = @min(OVERFLOW_FLOATS_PER_PAGE, vector.len - vector_offset);
            const bytes_used = @as(u32, @intCast(floats_this_page)) * @as(u32, @sizeOf(f32));

            initPageHeader(frame, .overflow);
            const header = VectorOverflowPageHeader{
                .next_page = old_header.next_page,
                .bytes_used = bytes_used,
            };
            header.write(frame.data);
            for (vector[vector_offset..][0..floats_this_page], 0..) |val, i| {
                const byte_offset = OVERFLOW_DATA_OFFSET + i * @sizeOf(f32);
                std.mem.writeInt(u32, frame.data[byte_offset..][0..4], @bitCast(val), .little);
            }

            vector_offset += floats_this_page;
            current_page = old_header.next_page;
            self.bp.unpinPage(frame, true);
        }
        if (current_page != NULL_PAGE) return VectorStorageError.Corruption;
    }

    /// Get a vector by location
    pub fn getByLocation(self: *Self, loc: VectorLocation) VectorStorageError![]f32 {
        if (self.compact_sq8_only) {
            const tier = if (self.sq8) |*t| t else return VectorStorageError.Corruption;
            const b = try tier.borrowByLocation(loc);
            defer b.release();
            const result = self.allocator.alloc(f32, self.dimensions) catch return VectorStorageError.OutOfMemory;
            b.dequantize(result);
            return result;
        }

        const frame = self.bp.fetchPage(loc.page_id, .shared) catch return VectorStorageError.BufferPoolError;
        defer self.bp.unpinPage(frame, false);

        const vph = try self.readVectorPageHeader(frame);

        if (loc.slot_index >= vph.vector_count) {
            return VectorStorageError.NotFound;
        }

        const result = self.allocator.alloc(f32, self.dimensions) catch return VectorStorageError.OutOfMemory;
        errdefer self.allocator.free(result);

        try self.readVectorFromHeadFrame(frame, loc.slot_index, result);
        return result;
    }

    fn readVectorFromHeadFrame(
        self: *Self,
        frame: *BufferFrame,
        slot_index: u16,
        result: []f32,
    ) VectorStorageError!void {
        return self.readVectorFromHeadFrameMode(frame, slot_index, result, false);
    }

    fn readVectorFromHeadFrameMode(
        self: *Self,
        frame: *BufferFrame,
        slot_index: u16,
        result: []f32,
        cold: bool,
    ) VectorStorageError!void {
        std.debug.assert(result.len == self.dimensions);

        const offset = VECTOR_DATA_OFFSET + @as(usize, slot_index) * self.bytes_per_vector;
        if (std.mem.readInt(u64, frame.data[offset..][0..8], .little) == DELETED_VECTOR_ID) {
            return VectorStorageError.NotFound;
        }

        switch (self.layout) {
            .inline_data => {
                const float_offset = offset + INLINE_VECTOR_ID_SIZE;
                readFloats(result, frame.data[float_offset..][0 .. result.len * @sizeOf(f32)]);
            },
            .overflow => {
                const first_overflow = std.mem.readInt(u32, frame.data[offset + 8 ..][0..4], .little);
                try self.readOverflowChainMode(first_overflow, result, cold);
            },
        }
    }

    /// Copy little-endian f32s out of page bytes.
    fn readFloats(out: []f32, bytes: []const u8) void {
        std.debug.assert(bytes.len == out.len * @sizeOf(f32));
        if (comptime builtin.cpu.arch.endian() == .little) {
            @memcpy(std.mem.sliceAsBytes(out), bytes);
        } else {
            for (out, 0..) |*value, i| {
                value.* = @bitCast(std.mem.readInt(u32, bytes[i * 4 ..][0..4], .little));
            }
        }
    }

    fn readOverflowChain(self: *Self, first_page: PageId, result: []f32) VectorStorageError!void {
        return self.readOverflowChainMode(first_page, result, false);
    }

    fn readOverflowChainMode(self: *Self, first_page: PageId, result: []f32, cold: bool) VectorStorageError!void {
        if (first_page == NULL_PAGE) return VectorStorageError.Corruption;

        var current_page = first_page;
        var vector_offset: usize = 0;

        while (current_page != NULL_PAGE and vector_offset < result.len) {
            try self.validatePageId(current_page);
            const frame = (if (cold)
                self.bp.fetchPageCold(current_page, .shared)
            else
                self.bp.fetchPage(current_page, .shared)) catch return VectorStorageError.BufferPoolError;
            if (frame.data[0] != @intFromEnum(PageType.overflow)) {
                self.bp.unpinPage(frame, false);
                return VectorStorageError.Corruption;
            }
            const oph = VectorOverflowPageHeader.read(frame.data);

            if (oph.bytes_used > OVERFLOW_DATA_CAPACITY or oph.bytes_used % @sizeOf(f32) != 0) {
                self.bp.unpinPage(frame, false);
                return VectorStorageError.Corruption;
            }

            const expected_floats = @min(OVERFLOW_FLOATS_PER_PAGE, result.len - vector_offset);
            const expected_bytes = @as(u32, @intCast(expected_floats)) * @as(u32, @sizeOf(f32));
            if (oph.bytes_used != expected_bytes) {
                self.bp.unpinPage(frame, false);
                return VectorStorageError.Corruption;
            }
            if (oph.next_page != NULL_PAGE and !self.bp.pm.isValidPage(oph.next_page)) {
                self.bp.unpinPage(frame, false);
                return VectorStorageError.Corruption;
            }
            const floats_in_page: usize = expected_floats;
            readFloats(
                result[vector_offset..][0..floats_in_page],
                frame.data[OVERFLOW_DATA_OFFSET..][0 .. floats_in_page * @sizeOf(f32)],
            );

            vector_offset += floats_in_page;
            current_page = oph.next_page;
            self.bp.unpinPage(frame, false);
        }

        if (vector_offset != result.len or current_page != NULL_PAGE) {
            return VectorStorageError.Corruption;
        }
    }

    /// A borrowed vector that points directly into a pinned page buffer.
    /// Caller must call release() when done to unpin the page.
    pub const BorrowedVector = struct {
        data: []const f32,
        frame: ?*BufferFrame = null,
        bp: ?*BufferPool = null,
        owned_data: ?[]f32 = null,
        allocator: ?Allocator = null,
        scratch: ?*ScratchPool = null,
        scratch_slot: u8 = 0,

        pub fn release(self: BorrowedVector) void {
            if (self.frame) |frame| {
                self.bp.?.unpinPage(frame, false);
            }
            if (self.owned_data) |owned| {
                self.allocator.?.free(owned);
            }
            if (self.scratch) |pool| {
                pool.release(self.scratch_slot);
            }
        }
    };

    /// Borrow a vector by location, returning a zero-copy view into page data.
    /// The page stays pinned until the caller calls release() on the result.
    /// Only valid on little-endian architectures (comptime checked).
    pub fn borrowByLocation(self: *Self, loc: VectorLocation) VectorStorageError!BorrowedVector {
        return self.borrowByLocationMode(loc, false);
    }

    /// Borrow an exact `f32` vector for finalist rescoring without polluting
    /// hot buffer-pool frames.
    pub fn borrowColdByLocation(self: *Self, loc: VectorLocation) VectorStorageError!BorrowedVector {
        return self.borrowByLocationMode(loc, true);
    }

    fn borrowByLocationMode(self: *Self, loc: VectorLocation, cold: bool) VectorStorageError!BorrowedVector {
        comptime std.debug.assert(builtin.cpu.arch.endian() == .little);
        if (self.compact_sq8_only) {
            const tier = if (self.sq8) |*t| t else return VectorStorageError.Corruption;
            const b = try tier.borrowByLocation(loc);
            defer b.release();

            var borrowed = BorrowedVector{ .data = &.{} };
            const buffer = blk: {
                if (self.scratchPool()) |pool| {
                    if (pool.acquire(self.allocator, self.dimensions)) |slot| {
                        borrowed.scratch = pool;
                        borrowed.scratch_slot = slot;
                        break :blk pool.buffers[slot].?;
                    }
                }
                const owned = self.allocator.alloc(f32, self.dimensions) catch
                    return VectorStorageError.OutOfMemory;
                borrowed.owned_data = owned;
                borrowed.allocator = self.allocator;
                break :blk owned;
            };
            b.dequantize(buffer);
            borrowed.data = buffer;
            return borrowed;
        }

        const frame = (if (cold)
            self.bp.fetchPageCold(loc.page_id, .shared)
        else
            self.bp.fetchPage(loc.page_id, .shared)) catch return VectorStorageError.BufferPoolError;
        // No defer unpin — caller must release

        const vph = self.readVectorPageHeader(frame) catch |err| {
            self.bp.unpinPage(frame, false);
            return err;
        };

        if (loc.slot_index >= vph.vector_count) {
            self.bp.unpinPage(frame, false);
            return VectorStorageError.NotFound;
        }

        switch (self.layout) {
            .inline_data => {
                const float_offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * self.bytes_per_vector + INLINE_VECTOR_ID_SIZE;
                const f32_ptr: [*]const f32 = @ptrCast(@alignCast(frame.data[float_offset..].ptr));
                return BorrowedVector{
                    .data = f32_ptr[0..self.dimensions],
                    .frame = frame,
                    .bp = self.bp,
                };
            },
            .overflow => {
                // The payload spans pages, so it is copied out: into a reused
                // scratch buffer, or a fresh allocation if all are taken.
                defer self.bp.unpinPage(frame, false);
                var borrowed = BorrowedVector{ .data = &.{} };
                const buffer = blk: {
                    if (self.scratchPool()) |pool| {
                        if (pool.acquire(self.allocator, self.dimensions)) |slot| {
                            borrowed.scratch = pool;
                            borrowed.scratch_slot = slot;
                            break :blk pool.buffers[slot].?;
                        }
                    }
                    const owned = self.allocator.alloc(f32, self.dimensions) catch
                        return VectorStorageError.OutOfMemory;
                    borrowed.owned_data = owned;
                    borrowed.allocator = self.allocator;
                    break :blk owned;
                };
                borrowed.data = buffer;
                errdefer borrowed.release();

                try self.readVectorFromHeadFrameMode(frame, loc.slot_index, buffer, cold);
                return borrowed;
            },
        }
    }

    fn scratchPool(self: *Self) ?*ScratchPool {
        self.scratch_mutex.lock();
        defer self.scratch_mutex.unlock();
        if (self.scratch == null) {
            const pool = self.allocator.create(ScratchPool) catch return null;
            pool.* = .{};
            self.scratch = pool;
        }
        return self.scratch;
    }

    /// Get vector ID at a location
    pub fn getVectorId(self: *Self, loc: VectorLocation) VectorStorageError!u64 {
        if (self.compact_sq8_only) {
            const tier = if (self.sq8) |*t| t else return VectorStorageError.Corruption;
            const frame = self.bp.fetchPage(loc.page_id, .shared) catch return VectorStorageError.BufferPoolError;
            defer self.bp.unpinPage(frame, false);
            const vph = try tier.readPageHeader(frame);
            if (loc.slot_index >= vph.vector_count) return VectorStorageError.NotFound;
            const offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * tier.bytes_per_vector;
            const vid = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
            if (vid == DELETED_VECTOR_ID) return VectorStorageError.NotFound;
            return vid;
        }

        const frame = self.bp.fetchPage(loc.page_id, .shared) catch return VectorStorageError.BufferPoolError;
        defer self.bp.unpinPage(frame, false);

        const vph = try self.readVectorPageHeader(frame);

        if (loc.slot_index >= vph.vector_count) {
            return VectorStorageError.NotFound;
        }

        const offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * self.bytes_per_vector;
        const vector_id = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
        if (vector_id == DELETED_VECTOR_ID) return VectorStorageError.NotFound;
        return vector_id;
    }

    /// Free a stored vector (for future use, currently no-op)
    pub fn free(self: *Self, vector: []f32) void {
        self.allocator.free(vector);
    }

    /// Get total vector count across all pages
    pub fn count(self: *Self) VectorStorageError!u64 {
        if (self.compact_sq8_only) {
            const tier = if (self.sq8) |*t| t else return VectorStorageError.Corruption;
            var total_sq8: u64 = 0;
            var sq8_page = tier.first_page;
            while (sq8_page != NULL_PAGE) {
                const frame = self.bp.fetchPage(sq8_page, .shared) catch return VectorStorageError.BufferPoolError;
                const vph = tier.readPageHeader(frame) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };
                var slot: u16 = 0;
                while (slot < vph.vector_count) : (slot += 1) {
                    const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * tier.bytes_per_vector;
                    if (std.mem.readInt(u64, frame.data[offset..][0..8], .little) != DELETED_VECTOR_ID) {
                        total_sq8 += 1;
                    }
                }
                sq8_page = vph.next_page;
                self.bp.unpinPage(frame, false);
            }
            return total_sq8;
        }

        var total: u64 = 0;
        var current_page = self.first_page;

        while (current_page != NULL_PAGE) {
            const frame = self.bp.fetchPage(current_page, .shared) catch return VectorStorageError.BufferPoolError;
            const vph = self.readVectorPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };
            var slot: u16 = 0;
            while (slot < vph.vector_count) : (slot += 1) {
                const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * self.bytes_per_vector;
                if (std.mem.readInt(u64, frame.data[offset..][0..8], .little) != DELETED_VECTOR_ID) {
                    total += 1;
                }
            }
            current_page = vph.next_page;
            self.bp.unpinPage(frame, false);
        }

        return total;
    }

    /// Iterate over all stored vectors, calling the callback for each one.
    /// The callback receives (vector_id, vector_data) and returns true to continue, false to stop.
    /// The vector data is only valid during the callback.
    pub fn forEach(self: *Self, callback: *const fn (u64, []const f32) bool) VectorStorageError!void {
        const vector_buf = self.allocator.alloc(f32, self.dimensions) catch return VectorStorageError.OutOfMemory;
        defer self.allocator.free(vector_buf);

        if (self.compact_sq8_only) {
            const tier = if (self.sq8) |*t| t else return VectorStorageError.Corruption;
            var sq8_page = tier.first_page;
            while (sq8_page != NULL_PAGE) {
                const frame = self.bp.fetchPage(sq8_page, .shared) catch return VectorStorageError.BufferPoolError;
                const vph = tier.readPageHeader(frame) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };
                var slot: u16 = 0;
                while (slot < vph.vector_count) : (slot += 1) {
                    const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * tier.bytes_per_vector;
                    const vector_id = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
                    if (vector_id == DELETED_VECTOR_ID) continue;
                    const meta = simd_distance.Sq8Meta.read(
                        frame.data[offset + INLINE_VECTOR_ID_SIZE ..][0..simd_distance.Sq8Meta.SIZE],
                    );
                    const codes = frame.data[offset + SQ8_RECORD_HEADER_SIZE ..][0..tier.code_bytes];
                    simd_distance.dequantizeHot(tier.kind, meta, codes, vector_buf);
                    if (!callback(vector_id, vector_buf)) {
                        self.bp.unpinPage(frame, false);
                        return;
                    }
                }
                sq8_page = vph.next_page;
                self.bp.unpinPage(frame, false);
            }
            return;
        }

        var current_page = self.first_page;

        while (current_page != NULL_PAGE) {
            const frame = self.bp.fetchPage(current_page, .shared) catch return VectorStorageError.BufferPoolError;
            const vph = self.readVectorPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };

            // Process each vector on this page
            var slot: u16 = 0;
            while (slot < vph.vector_count) : (slot += 1) {
                const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * self.bytes_per_vector;

                // Read vector_id
                const vector_id = std.mem.readInt(u64, frame.data[offset..][0..8], .little);

                if (vector_id == DELETED_VECTOR_ID) continue;

                self.readVectorFromHeadFrame(frame, slot, vector_buf) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };

                // Call callback with vector data
                const should_continue = callback(vector_id, vector_buf);
                if (!should_continue) {
                    self.bp.unpinPage(frame, false);
                    return;
                }
            }

            current_page = vph.next_page;
            self.bp.unpinPage(frame, false);
        }
    }

    /// Entry returned by the iterator
    pub const VectorEntry = struct {
        id: u64,
        location: VectorLocation,
    };

    /// Get all vector IDs and their locations
    pub fn getAllEntries(self: *Self, allocator: Allocator) VectorStorageError![]VectorEntry {
        // First count total vectors
        const total_count = try self.count();
        if (total_count == 0) return &[_]VectorEntry{};

        // Allocate result array
        var entries = allocator.alloc(VectorEntry, @intCast(total_count)) catch return VectorStorageError.OutOfMemory;
        errdefer allocator.free(entries);

        var index: usize = 0;
        if (self.compact_sq8_only) {
            const tier = if (self.sq8) |*t| t else return VectorStorageError.Corruption;
            var sq8_page = tier.first_page;
            while (sq8_page != NULL_PAGE) {
                const frame = self.bp.fetchPage(sq8_page, .shared) catch return VectorStorageError.BufferPoolError;
                const vph = tier.readPageHeader(frame) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };
                var slot: u16 = 0;
                while (slot < vph.vector_count) : (slot += 1) {
                    const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * tier.bytes_per_vector;
                    const vector_id = std.mem.readInt(u64, frame.data[offset..][0..8], .little);
                    if (vector_id == DELETED_VECTOR_ID) continue;
                    entries[index] = .{
                        .id = vector_id,
                        .location = .{ .page_id = sq8_page, .slot_index = slot },
                    };
                    index += 1;
                }
                const next_page = vph.next_page;
                self.bp.unpinPage(frame, false);
                sq8_page = next_page;
            }
            return entries;
        }

        var current_page = self.first_page;

        while (current_page != NULL_PAGE) {
            const frame = self.bp.fetchPage(current_page, .shared) catch return VectorStorageError.BufferPoolError;
            const vph = self.readVectorPageHeader(frame) catch |err| {
                self.bp.unpinPage(frame, false);
                return err;
            };

            var slot: u16 = 0;
            while (slot < vph.vector_count) : (slot += 1) {
                const offset = VECTOR_DATA_OFFSET + @as(usize, slot) * self.bytes_per_vector;
                const vector_id = std.mem.readInt(u64, frame.data[offset..][0..8], .little);

                if (vector_id == DELETED_VECTOR_ID) continue;

                entries[index] = VectorEntry{
                    .id = vector_id,
                    .location = VectorLocation{
                        .page_id = current_page,
                        .slot_index = slot,
                    },
                };
                index += 1;
            }

            const next_page = vph.next_page;
            self.bp.unpinPage(frame, false);
            current_page = next_page;
        }

        return entries;
    }
};

// ============================================================================
// Tests
// ============================================================================

test "vector storage init" {
    const allocator = std.testing.allocator;

    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_vector_storage_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var vs = try VectorStorage.init(allocator, &bp, 128);

    // Verify we can count vectors (should be 0)
    const cnt = try vs.count();
    try std.testing.expectEqual(@as(u64, 0), cnt);
}

test "vector storage rejects corrupt page chains" {
    const allocator = std.testing.allocator;
    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_vector_corrupt_chain_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    const storage = try VectorStorage.init(allocator, &bp, 4);
    const frame = try bp.fetchPage(storage.first_page, .exclusive);
    var header = VectorPageHeader.read(frame.data);
    header.next_page = storage.first_page;
    header.write(frame.data);
    bp.unpinPage(frame, true);

    try std.testing.expectError(
        VectorStorageError.Corruption,
        VectorStorage.open(allocator, &bp, storage.first_page, 4),
    );
}

test "vector storage rejects cyclic overflow payloads" {
    const allocator = std.testing.allocator;
    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_vector_corrupt_overflow_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var storage = try VectorStorage.init(allocator, &bp, 1536);
    var vector: [1536]f32 = undefined;
    fillLargeVector(&vector, 1.0);
    const loc = try storage.store(7, &vector);

    const head_frame = try bp.fetchPage(loc.page_id, .shared);
    const record_offset = VECTOR_DATA_OFFSET + @as(usize, loc.slot_index) * storage.bytes_per_vector;
    var overflow_page = std.mem.readInt(u32, head_frame.data[record_offset + 8 ..][0..4], .little);
    bp.unpinPage(head_frame, false);

    while (true) {
        const overflow_frame = try bp.fetchPage(overflow_page, .exclusive);
        var overflow_header = VectorOverflowPageHeader.read(overflow_frame.data);
        if (overflow_header.next_page == NULL_PAGE) {
            overflow_header.next_page = overflow_page;
            overflow_header.write(overflow_frame.data);
            bp.unpinPage(overflow_frame, true);
            break;
        }
        overflow_page = overflow_header.next_page;
        bp.unpinPage(overflow_frame, false);
    }

    try std.testing.expectError(VectorStorageError.Corruption, storage.getByLocation(loc));
}

test "vector storage store and retrieve" {
    const allocator = std.testing.allocator;

    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_vector_store_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var storage = try VectorStorage.init(allocator, &bp, 4);

    // Store a vector
    const vector = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    const loc = try storage.store(42, &vector);

    try std.testing.expectEqual(@as(u16, 0), loc.slot_index);

    // Retrieve it
    const retrieved = try storage.getByLocation(loc);
    defer storage.free(retrieved);

    try std.testing.expectEqual(@as(usize, 4), retrieved.len);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), retrieved[0], 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), retrieved[1], 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 3.0), retrieved[2], 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 4.0), retrieved[3], 0.001);

    // Verify vector ID
    const id = try storage.getVectorId(loc);
    try std.testing.expectEqual(@as(u64, 42), id);
}

test "vector storage updates and reuses deleted records" {
    const allocator = std.testing.allocator;
    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_vector_reuse_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var storage = try VectorStorage.init(allocator, &bp, 4);
    defer storage.deinit();
    const original = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    const replacement = [_]f32{ 0.0, 1.0, 0.0, 0.0 };
    const reused = [_]f32{ 0.0, 0.0, 1.0, 0.0 };

    const loc = try storage.store(42, &original);
    try storage.update(loc, 42, &replacement);
    try std.testing.expectEqual(@as(u64, 1), try storage.count());
    const updated = try storage.getByLocation(loc);
    defer storage.free(updated);
    try std.testing.expectEqualSlices(f32, &replacement, updated);

    try storage.delete(loc, 42);
    try std.testing.expectEqual(@as(u64, 0), try storage.count());
    try std.testing.expectError(VectorStorageError.NotFound, storage.getVectorId(loc));

    const reused_loc = try storage.store(43, &reused);
    try std.testing.expectEqual(loc, reused_loc);
    try std.testing.expectEqual(@as(u64, 1), try storage.count());
    const reused_value = try storage.getByLocation(reused_loc);
    defer storage.free(reused_value);
    try std.testing.expectEqualSlices(f32, &reused, reused_value);
}

test "vector storage multiple vectors" {
    const allocator = std.testing.allocator;

    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_vector_multi_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var storage = try VectorStorage.init(allocator, &bp, 4);

    // Store multiple vectors
    const v1 = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    const v2 = [_]f32{ 0.0, 1.0, 0.0, 0.0 };
    const v3 = [_]f32{ 0.0, 0.0, 1.0, 0.0 };

    const loc1 = try storage.store(1, &v1);
    const loc2 = try storage.store(2, &v2);
    const loc3 = try storage.store(3, &v3);

    try std.testing.expectEqual(@as(u16, 0), loc1.slot_index);
    try std.testing.expectEqual(@as(u16, 1), loc2.slot_index);
    try std.testing.expectEqual(@as(u16, 2), loc3.slot_index);

    // All should be on same page
    try std.testing.expectEqual(loc1.page_id, loc2.page_id);
    try std.testing.expectEqual(loc2.page_id, loc3.page_id);

    // Count should be 3
    const cnt = try storage.count();
    try std.testing.expectEqual(@as(u64, 3), cnt);
}

test "vector storage page overflow" {
    const allocator = std.testing.allocator;

    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_vector_overflow_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    // Use 384 dimensions: 8 + 384*4 = 1544 bytes per vector
    // Available: 4096 - 24 = 4072 bytes
    // Vectors per page: 4072 / 1544 = 2
    var storage = try VectorStorage.init(allocator, &bp, 384);

    try std.testing.expectEqual(@as(u16, 2), storage.vectors_per_page);

    // Store 3 vectors - should span 2 pages
    var v1: [384]f32 = undefined;
    var v2: [384]f32 = undefined;
    var v3: [384]f32 = undefined;
    @memset(&v1, 1.0);
    @memset(&v2, 2.0);
    @memset(&v3, 3.0);

    const loc1 = try storage.store(1, &v1);
    const loc2 = try storage.store(2, &v2);
    const loc3 = try storage.store(3, &v3);

    // First two on page 1
    try std.testing.expectEqual(loc1.page_id, loc2.page_id);
    // Third on page 2
    try std.testing.expect(loc2.page_id != loc3.page_id);

    // Count should be 3
    const cnt = try storage.count();
    try std.testing.expectEqual(@as(u64, 3), cnt);
}

fn expectStoredVector(vector: []const f32, dimensions: usize, base: f32) !void {
    try std.testing.expectEqual(dimensions, vector.len);
    try std.testing.expectApproxEqAbs(base, vector[0], 0.001);
    try std.testing.expectApproxEqAbs(base + @as(f32, @floatFromInt(dimensions - 1)) * 0.001, vector[dimensions - 1], 0.001);
    try std.testing.expectApproxEqAbs(base + 0.127, vector[127], 0.001);
}

fn fillLargeVector(vector: []f32, base: f32) void {
    for (vector, 0..) |*value, i| {
        value.* = base + @as(f32, @floatFromInt(i)) * 0.001;
    }
}

fn testLargeVectorRoundTrip(comptime dimensions: usize) !void {
    const allocator = std.testing.allocator;

    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = try std.fmt.allocPrint(allocator, "/tmp/lattice_vector_large_{d}_test.db", .{dimensions});
    defer allocator.free(db_path);
    vfs_impl.delete(db_path) catch {};
    defer vfs_impl.delete(db_path) catch {};

    var loc: VectorLocation = undefined;
    var first_page: PageId = undefined;
    {
        var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
        defer pm.deinit();

        var bp = try buffer_pool.BufferPool.init(allocator, &pm, 96 * 4096);
        defer bp.deinit();

        var storage = try VectorStorage.init(allocator, &bp, @intCast(dimensions));
        defer storage.deinit();
        first_page = storage.first_page;

        var vector: [dimensions]f32 = undefined;
        fillLargeVector(&vector, 10.0);

        loc = try storage.store(9001, &vector);
        try std.testing.expectEqual(@as(u16, 0), loc.slot_index);

        {
            const borrowed = try storage.borrowByLocation(loc);
            defer borrowed.release();
            try expectStoredVector(borrowed.data, dimensions, 10.0);
        }

        const vector_id = try storage.getVectorId(loc);
        try std.testing.expectEqual(@as(u64, 9001), vector_id);

        fillLargeVector(&vector, 20.0);
        try storage.update(loc, 9001, &vector);
        {
            const updated = try storage.getByLocation(loc);
            defer storage.free(updated);
            try expectStoredVector(updated, dimensions, 20.0);
        }

        try storage.delete(loc, 9001);
        fillLargeVector(&vector, 30.0);
        const reused_loc = try storage.store(9002, &vector);
        try std.testing.expectEqual(loc, reused_loc);

        try bp.close();
    }

    {
        var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{});
        defer pm.deinit();

        var bp = try buffer_pool.BufferPool.init(allocator, &pm, 96 * 4096);
        defer bp.deinit();

        var storage = try VectorStorage.open(allocator, &bp, first_page, @intCast(dimensions));
        const retrieved = try storage.getByLocation(loc);
        defer storage.free(retrieved);

        try expectStoredVector(retrieved, dimensions, 30.0);
        try std.testing.expectEqual(@as(u64, 9002), try storage.getVectorId(loc));
        try std.testing.expectEqual(@as(u64, 1), try storage.count());
    }
}

test "vector storage large vector round trip 1536 dimensions" {
    try testLargeVectorRoundTrip(1536);
}

test "vector storage large vector round trip 3072 dimensions" {
    try testLargeVectorRoundTrip(3072);
}

test "vector storage large vector round trip 4096 dimensions" {
    try testLargeVectorRoundTrip(4096);
}

test "vector storage rejects invalid dimensions and mismatched vectors" {
    const allocator = std.testing.allocator;

    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_vector_invalid_dims_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    try std.testing.expectError(VectorStorageError.InvalidDimensions, VectorStorage.init(allocator, &bp, 0));
    try std.testing.expectError(VectorStorageError.InvalidDimensions, VectorStorage.init(allocator, &bp, 4097));

    var storage = try VectorStorage.init(allocator, &bp, 4);
    const wrong = [_]f32{ 1.0, 2.0, 3.0 };
    try std.testing.expectError(VectorStorageError.DimensionMismatch, storage.store(1, &wrong));
}

test "vector storage reuses records deleted before it was opened, then appends" {
    const allocator = std.testing.allocator;
    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_s2_vector_free_slots_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    // 384 dimensions fit two records to a page, so 9 records span 5 pages.
    var first = try VectorStorage.init(allocator, &bp, 384);
    defer first.deinit();
    var vector: [384]f32 = undefined;
    @memset(&vector, 0.5);
    var locs: [9]VectorLocation = undefined;
    for (&locs, 1..) |*loc, id| loc.* = try first.store(id, &vector);
    try first.delete(locs[1], 2);
    try first.delete(locs[6], 7);

    var reopened = try VectorStorage.open(allocator, &bp, first.first_page, 384);
    defer reopened.deinit();
    const a = try reopened.store(100, &vector);
    const b = try reopened.store(101, &vector);
    try std.testing.expectEqual(locs[1], a);
    try std.testing.expectEqual(locs[6], b);

    // No free record is left, so the next store appends after the last one.
    const c = try reopened.store(102, &vector);
    try std.testing.expect(!std.meta.eql(c, a) and !std.meta.eql(c, b));
    try std.testing.expectEqual(@as(u64, 10), try reopened.count());

    // A record deleted now is reused next.
    try reopened.delete(locs[3], 4);
    try std.testing.expectEqual(locs[3], try reopened.store(103, &vector));
}

test "borrowing overflow vectors reuses scratch buffers instead of allocating" {
    const allocator = std.testing.allocator;
    const vfs = @import("../storage/vfs.zig");
    const page_manager = @import("../storage/page_manager.zig");

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_s2_vector_scratch_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 256 * 4096);
    defer bp.deinit();

    var counting = std.testing.FailingAllocator.init(allocator, .{});
    var storage = try VectorStorage.init(counting.allocator(), &bp, 1536);
    defer storage.deinit();

    var locs: [3]VectorLocation = undefined;
    var vector: [1536]f32 = undefined;
    for (&locs, 0..) |*loc, i| {
        fillLargeVector(&vector, @floatFromInt(i + 1));
        loc.* = try storage.store(i + 1, &vector);
    }

    // The pool and one buffer per vector held at once are allocated on the
    // first pass; later passes allocate nothing.
    var allocations: usize = 0;
    for (0..50) |pass| {
        if (pass == 1) allocations = counting.allocations;
        const a = try storage.borrowByLocation(locs[0]);
        const b = try storage.borrowByLocation(locs[1]);
        const c = try storage.borrowByLocation(locs[2]);
        a.release();
        b.release();
        c.release();
    }
    try std.testing.expectEqual(allocations, counting.allocations);

    // Contents match a plain read, including past the scratch slots.
    var held: [VectorStorage.SCRATCH_SLOTS + 2]VectorStorage.BorrowedVector = undefined;
    for (&held, 0..) |*h, i| h.* = try storage.borrowByLocation(locs[i % 3]);
    defer for (held) |h| h.release();
    for (held, 0..) |h, i| {
        const copy = try storage.getByLocation(locs[i % 3]);
        defer storage.free(copy);
        try std.testing.expectEqualSlices(f32, copy, h.data);
    }
}

test "overflow scratch pool is thread-safe across concurrent borrows" {
    const allocator = std.testing.allocator;
    var mem_vfs = lattice.storage.memory_vfs.MemoryVfs.init(allocator);
    defer mem_vfs.deinit();
    var pm = try lattice.storage.page_manager.PageManager.init(allocator, mem_vfs.vfs(), "vec_threads.db", .{ .create = true });
    defer pm.deinit();
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 128 * 4096);
    defer bp.deinit();
    var storage = try VectorStorage.init(allocator, &bp, 1536);
    defer storage.deinit();

    var locs: [4]VectorLocation = undefined;
    var vec: [1536]f32 = undefined;
    for (&locs, 0..) |*loc, i| {
        fillLargeVector(&vec, @floatFromInt(i + 10));
        loc.* = try storage.store(i + 1, &vec);
    }

    const Worker = struct {
        fn run(vs: *VectorStorage, ls: *const [4]VectorLocation) void {
            var expected: [1536]f32 = undefined;
            for (0..64) |iter| {
                const idx = iter % 4;
                const b = vs.borrowByLocation(ls[idx]) catch unreachable;
                defer b.release();
                fillLargeVector(&expected, @floatFromInt(idx + 10));
                std.debug.assert(std.mem.eql(f32, &expected, b.data));
            }
        }
    };

    var threads: [4]std.Thread = undefined;
    for (&threads) |*t| {
        t.* = try std.Thread.spawn(.{}, Worker.run, .{ &storage, &locs });
    }
    for (threads) |t| t.join();
}

test "two-tier 1536d storage maintains inline SQ8 hot tier and rebuilds on stale sync" {
    const allocator = std.testing.allocator;
    var mem_vfs = lattice.storage.memory_vfs.MemoryVfs.init(allocator);
    defer mem_vfs.deinit();
    var pm = try lattice.storage.page_manager.PageManager.init(allocator, mem_vfs.vfs(), "two_tier_1536.db", .{ .create = true });
    defer pm.deinit();
    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var first_f32_page: PageId = NULL_PAGE;
    var first_sq8_page: PageId = NULL_PAGE;
    var loc1: VectorLocation = undefined;
    var loc2: VectorLocation = undefined;

    {
        var vs = try VectorStorage.initTwoTier(allocator, &bp, 1536, .cosine);
        defer vs.deinit();
        try std.testing.expect(vs.hasSq8());
        first_f32_page = vs.first_page;
        first_sq8_page = vs.sq8FirstPage();
        try std.testing.expect(first_sq8_page != NULL_PAGE);
        // 1536d SQ8 fits 2 vectors inline per 4KB page!
        try std.testing.expectEqual(@as(u16, 2), vs.sq8.?.vectors_per_page);

        var v1: [1536]f32 = undefined;
        var v2: [1536]f32 = undefined;
        fillLargeVector(&v1, 1.0);
        fillLargeVector(&v2, -2.0);
        loc1 = try vs.store(101, &v1);
        loc2 = try vs.store(102, &v2);

        // Zero-copy SQ8 borrow matches direct SQ8 distance within 1e-5.
        {
            const b1 = try vs.borrowSq8ById(101);
            defer b1.release();
            var norm_buf: [1536]f32 = undefined;
            const pq = simd_distance.PreparedSq8Query.init(.cosine, &v1, &norm_buf);
            const dist = simd_distance.sq8Distance(pq, b1.meta, b1.codes);
            try std.testing.expect(dist <= b1.meta.l2_err);
        }

        // Delete 101 and insert 103: both tiers reuse freed slot cleanly.
        try vs.delete(loc1, 101);
        try std.testing.expectError(VectorStorageError.NotFound, vs.borrowSq8ById(101));

        var v3: [1536]f32 = undefined;
        fillLargeVector(&v3, 5.0);
        const loc3 = try vs.store(103, &v3);
        try std.testing.expectEqual(loc1, loc3);

        // Update 102 in place.
        fillLargeVector(&v2, 9.0);
        try vs.update(loc2, 102, &v2);

        _ = try bp.flushAll();
    }

    // Reopen with stale sync tag (simulating an intermediate older release write)
    // and verify automatic in-place rebuild from exact f32.
    {
        var reopened = try VectorStorage.openTwoTier(
            allocator,
            &bp,
            first_f32_page,
            first_sq8_page,
            false,
            1536,
            .cosine,
            true,
        );
        defer reopened.deinit();
        try std.testing.expect(reopened.hasSq8());
        try std.testing.expectError(VectorStorageError.NotFound, reopened.borrowSq8ById(101));

        const sq8_102 = try reopened.borrowSq8ById(102);
        defer sq8_102.release();
        const exact_102 = try reopened.borrowColdByLocation(loc2);
        defer exact_102.release();
        try expectStoredVector(exact_102.data, 1536, 9.0);
    }
}

test "compact VSQ8-only vector storage mode cuts 1536d page footprint >4x and dequantizes cleanly" {
    const allocator = std.testing.allocator;

    var mem_two_tier = lattice.storage.memory_vfs.MemoryVfs.init(allocator);
    defer mem_two_tier.deinit();
    var pm_two_tier = try lattice.storage.page_manager.PageManager.init(
        allocator,
        mem_two_tier.vfs(),
        "two_tier_footprint.db",
        .{ .create = true },
    );
    defer pm_two_tier.deinit();
    var bp_two_tier = try buffer_pool.BufferPool.init(allocator, &pm_two_tier, 128 * 4096);
    defer bp_two_tier.deinit();

    var mem_compact = lattice.storage.memory_vfs.MemoryVfs.init(allocator);
    defer mem_compact.deinit();
    var pm_compact = try lattice.storage.page_manager.PageManager.init(
        allocator,
        mem_compact.vfs(),
        "compact_sq8_footprint.db",
        .{ .create = true },
    );
    defer pm_compact.deinit();
    var bp_compact = try buffer_pool.BufferPool.init(allocator, &pm_compact, 128 * 4096);
    defer bp_compact.deinit();

    const num_vecs = 40;
    var prng = std.Random.DefaultPrng.init(0x51A8_C0DE);
    const r = prng.random();
    var vecs: [num_vecs][1536]f32 = undefined;
    for (&vecs) |*v| {
        for (v) |*x| x.* = r.float(f32) * 2.0 - 1.0;
    }

    var two_tier_pages: u32 = 0;
    {
        var vs2 = try VectorStorage.initTwoTierWithOptions(allocator, &bp_two_tier, 1536, .euclidean, false);
        defer vs2.deinit();
        for (&vecs, 0..) |*v, i| {
            _ = try vs2.store(@intCast(i + 1), v);
        }
        _ = try bp_two_tier.flushAll();
        two_tier_pages = pm_two_tier.pageCount() - 1;
    }

    var compact_head: PageId = NULL_PAGE;
    var locs: [num_vecs]VectorLocation = undefined;
    {
        // Also exercise LATTICE_VECTOR_COMPACT_SQ8=1 env detection via initTwoTier.
        compat.env.set("LATTICE_VECTOR_COMPACT_SQ8", "1");
        defer compat.env.unset("LATTICE_VECTOR_COMPACT_SQ8");

        var vsc = try VectorStorage.initTwoTier(allocator, &bp_compact, 1536, .euclidean);
        defer vsc.deinit();
        try std.testing.expect(vsc.isCompactSq8Only());
        try std.testing.expectEqual(vsc.first_page, vsc.sq8FirstPage());
        compact_head = vsc.first_page;

        for (&vecs, 0..) |*v, i| {
            locs[i] = try vsc.store(@intCast(i + 1), v);
        }

        // Delete & reuse slot, update in place, and verify count.
        try vsc.delete(locs[3], 4);
        try std.testing.expectEqual(@as(u64, num_vecs - 1), try vsc.count());
        locs[3] = try vsc.store(4, &vecs[3]);
        try vsc.update(locs[5], 6, &vecs[5]);
        try std.testing.expectEqual(@as(u64, num_vecs), try vsc.count());

        _ = try bp_compact.flushAll();
    }

    const compact_pages = pm_compact.pageCount() - 1;
    // 40 x 1536d vectors: Two-Tier uses 1 + 80 + 20 = 101 pages; Compact VSQ8 uses 20 pages (>5x reduction!).
    try std.testing.expect(compact_pages * 4 < two_tier_pages);

    // Reopen WITHOUT LATTICE_VECTOR_COMPACT_SQ8 set: SQ8_LAYOUT_MAGIC on first_page
    // self-describes compact mode, passes verifyTwoTierIntegrity, and dequantizes within l2_err.
    {
        var verified = try VectorStorage.verifyTwoTierIntegrity(
            allocator,
            &bp_compact,
            compact_head,
            compact_head,
            true,
            1536,
            .euclidean,
        );
        defer verified.storage.deinit();
        try std.testing.expect(verified.storage.isCompactSq8Only());
        try std.testing.expectEqual(@as(usize, num_vecs), verified.stats.live_f32_count);
        try std.testing.expectEqual(@as(usize, num_vecs), verified.stats.live_sq8_count);

        for (&vecs, 0..) |*v, i| {
            try std.testing.expectEqual(@as(u64, i + 1), try verified.storage.getVectorId(locs[i]));

            const owned = try verified.storage.getByLocation(locs[i]);
            defer verified.storage.free(owned);

            const borrowed = try verified.storage.borrowByLocation(locs[i]);
            defer borrowed.release();
            try std.testing.expectEqualSlices(f32, owned, borrowed.data);

            const sq8_b = try verified.storage.borrowSq8ById(@intCast(i + 1));
            defer sq8_b.release();
            try std.testing.expect(simd_distance.euclideanDistance(v, borrowed.data) <= sq8_b.meta.l2_err);
        }

        const all_entries = try verified.storage.getAllEntries(allocator);
        defer allocator.free(all_entries);
        try std.testing.expectEqual(@as(usize, num_vecs), all_entries.len);
    }
}
