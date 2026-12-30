//! B+Tree implementation for Lattice database.
//!
//! Provides ordered key-value storage with point lookups and range scans.
//! Keys and values are variable-length byte slices.

const std = @import("std");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const Order = std.math.Order;

const types = lattice.core.types;
const page = lattice.storage.page;
const buffer_pool = lattice.storage.buffer_pool;
const locking = lattice.concurrency.locking;
pub const lz4 = @import("lz4.zig");

pub const PageId = types.PageId;
pub const NULL_PAGE = types.NULL_PAGE;
const PageHeader = page.PageHeader;
const PageType = page.PageType;
const BufferPool = buffer_pool.BufferPool;
const BufferFrame = buffer_pool.BufferFrame;
const LatchMode = locking.LatchMode;

/// B+Tree errors
pub const BTreeError = error{
    KeyNotFound,
    DuplicateKey,
    PageFull,
    ValueTooLarge,
    InvalidPage,
    TreeEmpty,
    IoError,
    OutOfMemory,
    BufferPoolFull,
};

/// Key comparator function type
pub const KeyComparator = *const fn (a: []const u8, b: []const u8) Order;

/// Default comparator: lexicographic byte comparison
pub fn defaultComparator(a: []const u8, b: []const u8) Order {
    return std.mem.order(u8, a, b);
}

// ============================================================================
// Node Layout Constants
// ============================================================================

/// Size of internal node header (after PageHeader)
const INTERNAL_HEADER_SIZE = 8; // num_keys(2) + level(2) + right_child(4)

/// Size of leaf node header (after PageHeader)
const LEAF_HEADER_SIZE = 12; // num_entries(2) + flags(2) + next_leaf(4) + prev_leaf(4)

/// Offset where slot array starts in internal node
const INTERNAL_SLOTS_OFFSET = @sizeOf(PageHeader) + INTERNAL_HEADER_SIZE;

/// Offset where slot array starts in leaf node
const LEAF_SLOTS_OFFSET = @sizeOf(PageHeader) + LEAF_HEADER_SIZE;

/// Each slot in internal node: offset(2) + child_page(4) = 6 bytes
const INTERNAL_SLOT_SIZE = 6;

/// Each slot in leaf node: offset(2) = 2 bytes (points to key-value entry)
const LEAF_SLOT_SIZE = 2;

/// Leaf value length sentinel for generic B-tree overflow values.
const OVERFLOW_VALUE_LEN_SENTINEL: u16 = std.math.maxInt(u16);

/// Maximum serialized value accepted by the B-tree layer.
pub const MAX_VALUE_SIZE: usize = 64 * 1024 * 1024;

/// Keep a small prefix on the leaf page so scans can inspect a little local
/// value data without following the overflow chain in future callers.
const OVERFLOW_LOCAL_PREFIX_TARGET: usize = 64;

const OVERFLOW_DESCRIPTOR_MAGIC: u32 = 0x31564f4c; // "LOV1"
const OVERFLOW_PAGE_MAGIC: u32 = 0x31564f42; // "BOV1"
const OVERFLOW_DESCRIPTOR_FIXED_SIZE: usize = 28;
const OVERFLOW_PAGE_HEADER_SIZE: usize = @sizeOf(PageHeader) + 12;
pub const OVERFLOW_FLAG_LZ4: u16 = 0x0001;
const OVERFLOW_KNOWN_FLAGS: u16 = OVERFLOW_FLAG_LZ4;
const OVERFLOW_LZ4_MIN_LEN: usize = 128;
const OVERFLOW_LZ4_MIN_SAVINGS: usize = 256;
const REBALANCE_OCCUPANCY_DIVISOR = 3;

/// Largest key a tree with this page size accepts.
///
/// A key can become a separator in an internal node, so internal nodes must
/// always be able to split into two non-empty halves around a promoted key.
/// Keeping every separator entry within a quarter of the internal payload
/// guarantees that: an overfull node then holds at least four entries, and a
/// byte-balanced split leaves each half at most five eighths full. It is 1012
/// bytes for 4 KB pages.
pub fn maxKeySize(page_size: u32) usize {
    if (page_size <= INTERNAL_SLOTS_OFFSET) return 0;
    const quarter = (@as(usize, page_size) - INTERNAL_SLOTS_OFFSET) / 4;
    if (quarter <= INTERNAL_SLOT_SIZE + 2) return 0;
    return quarter - INTERNAL_SLOT_SIZE - 2;
}

/// Key-value entry type returned by leaf operations
pub const Entry = struct {
    key: []const u8,
    value: []const u8,
};

const StoredEntry = struct {
    key: []const u8,
    value: []const u8,
    overflow: bool,
};

const StoredValue = struct {
    value: []const u8,
    overflow: bool,
};

const OverflowChain = struct {
    first_page: PageId,
    page_count: u32,
};

const OverflowDescriptor = struct {
    total_len: usize,
    first_page: PageId,
    page_count: u32,
    local_prefix_len: u16,
    flags: u16,
    checksum: u32,
    local_prefix: []const u8,

    fn storedLen(self: OverflowDescriptor) usize {
        return OVERFLOW_DESCRIPTOR_FIXED_SIZE + self.local_prefix_len;
    }
};

const PreparedStoredValue = struct {
    value: []const u8,
    overflow: bool,
    owns_value: bool,
    first_overflow_page: PageId,
    page_count: u32,

    fn deinit(self: *PreparedStoredValue, tree: *BTree) void {
        if (self.owns_value) {
            tree.allocator.free(@constCast(self.value));
            self.owns_value = false;
        }
    }

    fn rollback(self: *PreparedStoredValue, tree: *BTree) void {
        if (self.overflow and self.first_overflow_page != NULL_PAGE and self.page_count > 0) {
            tree.freeOverflowChain(self.first_overflow_page, self.page_count) catch {};
            self.first_overflow_page = NULL_PAGE;
            self.page_count = 0;
        }
    }
};

// ============================================================================
// Node Accessors - Work directly with page buffers
// ============================================================================

/// Internal node helper functions
pub const InternalNode = struct {
    /// Get number of keys in this internal node
    pub fn getNumKeys(buf: []const u8) u16 {
        return std.mem.readInt(u16, buf[@sizeOf(PageHeader)..][0..2], .little);
    }

    /// Set number of keys
    fn setNumKeys(buf: []u8, n: u16) void {
        std.mem.writeInt(u16, buf[@sizeOf(PageHeader)..][0..2], n, .little);
    }

    /// Get level (1 = just above leaves)
    pub fn getLevel(buf: []const u8) u16 {
        return std.mem.readInt(u16, buf[@sizeOf(PageHeader) + 2 ..][0..2], .little);
    }

    /// Set level
    fn setLevel(buf: []u8, level: u16) void {
        std.mem.writeInt(u16, buf[@sizeOf(PageHeader) + 2 ..][0..2], level, .little);
    }

    /// Get rightmost child pointer
    pub fn getRightChild(buf: []const u8) PageId {
        return std.mem.readInt(u32, buf[@sizeOf(PageHeader) + 4 ..][0..4], .little);
    }

    /// Set rightmost child pointer
    fn setRightChild(buf: []u8, child: PageId) void {
        std.mem.writeInt(u32, buf[@sizeOf(PageHeader) + 4 ..][0..4], child, .little);
    }

    /// Get key offset at slot index
    fn getKeyOffset(buf: []const u8, slot: u16) u16 {
        const start = INTERNAL_SLOTS_OFFSET + slot * INTERNAL_SLOT_SIZE;
        return std.mem.readInt(u16, buf[start..][0..2], .little);
    }

    /// Get child pointer at slot index
    pub fn getChild(buf: []const u8, slot: u16) PageId {
        const start = INTERNAL_SLOTS_OFFSET + slot * INTERNAL_SLOT_SIZE + 2;
        return std.mem.readInt(u32, buf[start..][0..4], .little);
    }

    /// Set slot data (key offset and child pointer)
    fn setSlot(buf: []u8, slot: u16, key_offset: u16, child: PageId) void {
        const start = INTERNAL_SLOTS_OFFSET + slot * INTERNAL_SLOT_SIZE;
        std.mem.writeInt(u16, buf[start..][0..2], key_offset, .little);
        std.mem.writeInt(u32, buf[start + 2 ..][0..4], child, .little);
    }

    /// Get key at slot (returns slice into buffer)
    pub fn getKey(buf: []const u8, slot: u16) []const u8 {
        const offset = getKeyOffset(buf, slot);
        const key_len = std.mem.readInt(u16, buf[offset..][0..2], .little);
        return buf[offset + 2 ..][0..key_len];
    }

    /// Calculate free space in page
    fn getFreeSpace(buf: []const u8, page_size: u32) u16 {
        const num_keys = getNumKeys(buf);
        const slots_end = INTERNAL_SLOTS_OFFSET + num_keys * INTERNAL_SLOT_SIZE;

        // Find lowest key offset (keys grow from end of page backward)
        var min_offset: u16 = @intCast(page_size);
        for (0..num_keys) |i| {
            const offset = getKeyOffset(buf, @intCast(i));
            if (offset < min_offset) {
                min_offset = offset;
            }
        }

        if (min_offset <= slots_end) return 0;
        return @intCast(min_offset - slots_end);
    }

    /// Initialize an empty internal node
    fn init(buf: []u8, level: u16) void {
        const header: *PageHeader = @ptrCast(@alignCast(buf.ptr));
        header.* = PageHeader.init(.btree_internal);
        setNumKeys(buf, 0);
        setLevel(buf, level);
        setRightChild(buf, NULL_PAGE);
    }
};

pub const SearchSlotResult = struct { slot: u16, found: bool };

/// Leaf node helper functions
pub const LeafNode = struct {
    /// Get number of entries
    pub fn getNumEntries(buf: []const u8) u16 {
        return std.mem.readInt(u16, buf[@sizeOf(PageHeader)..][0..2], .little);
    }

    /// Set number of entries
    fn setNumEntries(buf: []u8, n: u16) void {
        std.mem.writeInt(u16, buf[@sizeOf(PageHeader)..][0..2], n, .little);
    }

    /// Get flags
    fn getFlags(buf: []const u8) u16 {
        return std.mem.readInt(u16, buf[@sizeOf(PageHeader) + 2 ..][0..2], .little);
    }

    /// Set flags
    fn setFlags(buf: []u8, flags: u16) void {
        std.mem.writeInt(u16, buf[@sizeOf(PageHeader) + 2 ..][0..2], flags, .little);
    }

    /// Get next leaf pointer
    pub fn getNextLeaf(buf: []const u8) PageId {
        return std.mem.readInt(u32, buf[@sizeOf(PageHeader) + 4 ..][0..4], .little);
    }

    /// Set next leaf pointer
    fn setNextLeaf(buf: []u8, next: PageId) void {
        std.mem.writeInt(u32, buf[@sizeOf(PageHeader) + 4 ..][0..4], next, .little);
    }

    /// Get previous leaf pointer
    pub fn getPrevLeaf(buf: []const u8) PageId {
        return std.mem.readInt(u32, buf[@sizeOf(PageHeader) + 8 ..][0..4], .little);
    }

    /// Set previous leaf pointer
    fn setPrevLeaf(buf: []u8, prev: PageId) void {
        std.mem.writeInt(u32, buf[@sizeOf(PageHeader) + 8 ..][0..4], prev, .little);
    }

    /// Get entry offset at slot index
    fn getEntryOffset(buf: []const u8, slot: u16) u16 {
        const start = LEAF_SLOTS_OFFSET + slot * LEAF_SLOT_SIZE;
        return std.mem.readInt(u16, buf[start..][0..2], .little);
    }

    /// Set entry offset at slot index
    fn setEntryOffset(buf: []u8, slot: u16, offset: u16) void {
        const start = LEAF_SLOTS_OFFSET + slot * LEAF_SLOT_SIZE;
        std.mem.writeInt(u16, buf[start..][0..2], offset, .little);
    }

    /// Get key at slot
    pub fn getKey(buf: []const u8, slot: u16) []const u8 {
        const offset = getEntryOffset(buf, slot);
        const key_len = std.mem.readInt(u16, buf[offset..][0..2], .little);
        return buf[offset + 4 ..][0..key_len];
    }

    /// Get value at slot
    fn getStoredValue(buf: []const u8, slot: u16) StoredValue {
        const offset = getEntryOffset(buf, slot);
        const key_len = std.mem.readInt(u16, buf[offset..][0..2], .little);
        const val_len = std.mem.readInt(u16, buf[offset + 2 ..][0..2], .little);
        const value_offset = offset + 4 + key_len;
        if (val_len == OVERFLOW_VALUE_LEN_SENTINEL) {
            const desc = parseOverflowDescriptor(buf[value_offset..]) catch {
                return .{ .value = &[_]u8{}, .overflow = true };
            };
            return .{
                .value = buf[value_offset..][0..desc.storedLen()],
                .overflow = true,
            };
        }
        return .{
            .value = buf[value_offset..][0..val_len],
            .overflow = false,
        };
    }

    /// Get both key and value at slot
    fn getStoredEntry(buf: []const u8, slot: u16) StoredEntry {
        const offset = getEntryOffset(buf, slot);
        const key_len = std.mem.readInt(u16, buf[offset..][0..2], .little);
        const val_len = std.mem.readInt(u16, buf[offset + 2 ..][0..2], .little);
        const value_offset = offset + 4 + key_len;
        if (val_len == OVERFLOW_VALUE_LEN_SENTINEL) {
            const desc = parseOverflowDescriptor(buf[value_offset..]) catch {
                return .{
                    .key = buf[offset + 4 ..][0..key_len],
                    .value = &[_]u8{},
                    .overflow = true,
                };
            };
            return .{
                .key = buf[offset + 4 ..][0..key_len],
                .value = buf[value_offset..][0..desc.storedLen()],
                .overflow = true,
            };
        }
        return .{
            .key = buf[offset + 4 ..][0..key_len],
            .value = buf[value_offset..][0..val_len],
            .overflow = false,
        };
    }

    /// Calculate free space in page
    fn getFreeSpace(buf: []const u8, page_size: u32) u16 {
        const num_entries = getNumEntries(buf);
        const slots_end = LEAF_SLOTS_OFFSET + num_entries * LEAF_SLOT_SIZE;

        var min_offset: u16 = @intCast(page_size);
        for (0..num_entries) |i| {
            const offset = getEntryOffset(buf, @intCast(i));
            if (offset < min_offset) {
                min_offset = offset;
            }
        }

        if (min_offset <= slots_end) return 0;
        return @intCast(min_offset - slots_end);
    }

    /// Initialize an empty leaf node
    fn init(buf: []u8) void {
        const header: *PageHeader = @ptrCast(@alignCast(buf.ptr));
        header.* = PageHeader.init(.btree_leaf);
        setNumEntries(buf, 0);
        setFlags(buf, 0);
        setNextLeaf(buf, NULL_PAGE);
        setPrevLeaf(buf, NULL_PAGE);
    }

    /// Binary search for key, returns slot where key is or should be inserted
    fn searchSlot(buf: []const u8, key: []const u8, cmp: KeyComparator) SearchSlotResult {
        const num_entries = getNumEntries(buf);
        if (num_entries == 0) return .{ .slot = 0, .found = false };

        var lo: u16 = 0;
        var hi: u16 = num_entries;

        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const mid_key = getKey(buf, mid);

            switch (cmp(mid_key, key)) {
                .lt => lo = mid + 1,
                .gt => hi = mid,
                .eq => return .{ .slot = mid, .found = true },
            }
        }

        return .{ .slot = lo, .found = false };
    }
};

fn overflowPagePayloadCapacity(page_size: u32) usize {
    if (page_size <= OVERFLOW_PAGE_HEADER_SIZE) return 0;
    return @as(usize, page_size) - OVERFLOW_PAGE_HEADER_SIZE;
}

fn parseOverflowDescriptor(bytes: []const u8) BTreeError!OverflowDescriptor {
    if (bytes.len < OVERFLOW_DESCRIPTOR_FIXED_SIZE) return BTreeError.InvalidPage;
    const magic = std.mem.readInt(u32, bytes[0..4], .little);
    if (magic != OVERFLOW_DESCRIPTOR_MAGIC) return BTreeError.InvalidPage;

    const total_len_u64 = std.mem.readInt(u64, bytes[4..12], .little);
    if (total_len_u64 > MAX_VALUE_SIZE) return BTreeError.ValueTooLarge;

    const first_page = std.mem.readInt(u32, bytes[12..16], .little);
    const page_count = std.mem.readInt(u32, bytes[16..20], .little);
    const local_prefix_len = std.mem.readInt(u16, bytes[20..22], .little);
    const flags = std.mem.readInt(u16, bytes[22..24], .little);
    const checksum = std.mem.readInt(u32, bytes[24..28], .little);
    const stored_len = OVERFLOW_DESCRIPTOR_FIXED_SIZE + @as(usize, local_prefix_len);
    if (bytes.len < stored_len) return BTreeError.InvalidPage;
    if (page_count == 0 and first_page != NULL_PAGE) return BTreeError.InvalidPage;
    if (page_count > 0 and first_page == NULL_PAGE) return BTreeError.InvalidPage;
    if (@as(u64, local_prefix_len) > total_len_u64) return BTreeError.InvalidPage;
    if ((flags & ~OVERFLOW_KNOWN_FLAGS) != 0) return BTreeError.InvalidPage;
    if ((flags & OVERFLOW_FLAG_LZ4) != 0 and page_count == 0) return BTreeError.InvalidPage;

    return .{
        .total_len = @intCast(total_len_u64),
        .first_page = first_page,
        .page_count = page_count,
        .local_prefix_len = local_prefix_len,
        .flags = flags,
        .checksum = checksum,
        .local_prefix = bytes[OVERFLOW_DESCRIPTOR_FIXED_SIZE..stored_len],
    };
}

fn writeOverflowDescriptor(
    buf: []u8,
    total_len: usize,
    first_page: PageId,
    page_count: u32,
    local_prefix: []const u8,
    flags: u16,
    checksum: u32,
) BTreeError!void {
    if (buf.len != OVERFLOW_DESCRIPTOR_FIXED_SIZE + local_prefix.len) return BTreeError.InvalidPage;
    if (total_len > MAX_VALUE_SIZE) return BTreeError.ValueTooLarge;
    if (local_prefix.len > std.math.maxInt(u16)) return BTreeError.PageFull;
    if ((flags & ~OVERFLOW_KNOWN_FLAGS) != 0) return BTreeError.InvalidPage;

    std.mem.writeInt(u32, buf[0..4], OVERFLOW_DESCRIPTOR_MAGIC, .little);
    std.mem.writeInt(u64, buf[4..12], @intCast(total_len), .little);
    std.mem.writeInt(u32, buf[12..16], first_page, .little);
    std.mem.writeInt(u32, buf[16..20], page_count, .little);
    std.mem.writeInt(u16, buf[20..22], @intCast(local_prefix.len), .little);
    std.mem.writeInt(u16, buf[22..24], flags, .little);
    std.mem.writeInt(u32, buf[24..28], checksum, .little);
    if (local_prefix.len > 0) {
        @memcpy(buf[OVERFLOW_DESCRIPTOR_FIXED_SIZE..], local_prefix);
    }
}

// ============================================================================
// B+Tree Structure
// ============================================================================

const RECENT_INSERTS = 16;

const RecentInsert = struct {
    leaf: PageId = NULL_PAGE,
    slot: u16 = 0,
};

/// B+Tree index structure
pub const BTree = struct {
    bp: *BufferPool,
    root_page: PageId,
    comparator: KeyComparator,
    page_size: u32,
    allocator: Allocator,
    /// Where recent inserts put their entries, one remembered slot per leaf
    /// for a few leaves, so a split can tell that inserts arrive in key
    /// order even when several ordered runs are being filled in turn (see
    /// `chooseInsertSplit`). Memory only; a stale entry costs at most one
    /// split in the wrong place.
    recent_inserts: [RECENT_INSERTS]RecentInsert = [_]RecentInsert{.{}} ** RECENT_INSERTS,
    /// Skip generic B+Tree overflow LZ4 compression when caller already manages
    /// per-chunk codecs (such as `BLOBS`).
    skip_overflow_lz4: bool = false,
    /// Fetch overflow chain pages via `BufferPool.fetchPageCold` so cold blob
    /// chunk reads do not sweep hot graph pages from the Clock pool.
    cold_overflow_reads: bool = false,

    const Self = @This();

    /// Create a new empty B+Tree
    pub fn init(allocator: Allocator, bp: *BufferPool) BTreeError!Self {
        // Allocate root page as a leaf
        const root_page = bp.pm.allocatePage() catch return BTreeError.IoError;

        // Initialize root as empty leaf
        const frame = bp.fetchPage(root_page, .exclusive) catch return BTreeError.BufferPoolFull;
        LeafNode.init(frame.data);
        bp.unpinPage(frame, true);

        return Self{
            .bp = bp,
            .root_page = root_page,
            .comparator = defaultComparator,
            .page_size = bp.pm.getPageSize(),
            .allocator = allocator,
        };
    }

    /// Open an existing B+Tree with known root page
    pub fn open(allocator: Allocator, bp: *BufferPool, root_page: PageId) Self {
        return Self{
            .bp = bp,
            .root_page = root_page,
            .comparator = defaultComparator,
            .page_size = bp.pm.getPageSize(),
            .allocator = allocator,
        };
    }

    /// Set a custom key comparator
    pub fn setComparator(self: *Self, cmp: KeyComparator) void {
        self.comparator = cmp;
    }

    /// Get the root page ID (for persistence)
    pub fn getRootPage(self: *const Self) PageId {
        return self.root_page;
    }

    // ========================================================================
    // Point Lookup
    // ========================================================================

    /// Look up a key and return an owned copy of its value (if found).
    /// Caller must free the returned slice with freeValue().
    pub fn get(self: *Self, key: []const u8) BTreeError!?[]const u8 {
        var page_id = self.root_page;

        // Traverse down to leaf
        while (true) {
            const frame = self.bp.fetchPage(page_id, .shared) catch return BTreeError.BufferPoolFull;
            defer self.bp.unpinPage(frame, false);

            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));

            if (header.page_type == .btree_leaf) {
                // Search in leaf
                const result = LeafNode.searchSlot(frame.data, key, self.comparator);
                if (result.found) {
                    const stored = LeafNode.getStoredValue(frame.data, result.slot);
                    return self.materializeStoredValue(stored) catch |err| return err;
                }
                return null;
            }

            // Internal node - find child to descend into
            page_id = self.findChild(frame.data, key);
        }
    }

    /// A value lent by `getBorrowed`. Call `release` when done with `bytes`.
    pub const BorrowedValue = struct {
        bytes: []const u8,
        tree: *BTree,
        frame: ?*BufferFrame,
        owned: ?[]u8,

        /// Unpin the leaf the value lives in, or free the materialized
        /// overflow value. `bytes` is invalid afterwards.
        pub fn release(self: *BorrowedValue) void {
            if (self.frame) |frame| self.tree.bp.unpinPage(frame, false);
            if (self.owned) |owned| self.tree.allocator.free(owned);
            self.frame = null;
            self.owned = null;
            self.bytes = &[_]u8{};
        }
    };

    /// Look up a key and lend its value instead of copying it, for callers
    /// that only read the value (decode it, or copy a few bytes out). An
    /// inline value is a slice of its leaf, which stays pinned with a shared
    /// latch until `release`; an overflow value is materialized as `get`
    /// would and freed by `release`.
    ///
    /// Release before inserting into or deleting from this tree: a write
    /// that reaches the pinned leaf waits for its latch, which never comes.
    pub fn getBorrowed(self: *Self, key: []const u8) BTreeError!?BorrowedValue {
        var page_id = self.root_page;
        while (true) {
            const frame = self.bp.fetchPage(page_id, .shared) catch return BTreeError.BufferPoolFull;
            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            if (header.page_type == .btree_leaf) {
                const result = LeafNode.searchSlot(frame.data, key, self.comparator);
                if (!result.found) {
                    self.bp.unpinPage(frame, false);
                    return null;
                }
                const stored = LeafNode.getStoredValue(frame.data, result.slot);
                if (!stored.overflow) {
                    return .{ .bytes = stored.value, .tree = self, .frame = frame, .owned = null };
                }
                const owned = self.materializeStoredValue(stored) catch |err| {
                    self.bp.unpinPage(frame, false);
                    return err;
                };
                self.bp.unpinPage(frame, false);
                return .{ .bytes = owned, .tree = self, .frame = null, .owned = owned };
            }
            page_id = self.findChild(frame.data, key);
            self.bp.unpinPage(frame, false);
        }
    }

    /// Check whether a key exists without materializing its value.
    pub fn contains(self: *Self, key: []const u8) BTreeError!bool {
        var page_id = self.root_page;

        while (true) {
            const frame = self.bp.fetchPage(page_id, .shared) catch return BTreeError.BufferPoolFull;
            defer self.bp.unpinPage(frame, false);

            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            if (header.page_type == .btree_leaf) {
                return LeafNode.searchSlot(frame.data, key, self.comparator).found;
            }

            page_id = self.findChild(frame.data, key);
        }
    }

    /// Free a value returned by get().
    pub fn freeValue(self: *Self, value: []const u8) void {
        self.allocator.free(@constCast(value));
    }

    fn materializeStoredValue(self: *Self, stored: StoredValue) BTreeError![]u8 {
        if (!stored.overflow) {
            return self.allocator.dupe(u8, stored.value) catch return BTreeError.OutOfMemory;
        }

        const desc = try parseOverflowDescriptor(stored.value);
        const result = self.allocator.alloc(u8, desc.total_len) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(result);

        if (desc.local_prefix_len > 0) {
            @memcpy(result[0..desc.local_prefix_len], desc.local_prefix);
        }

        var written: usize = desc.local_prefix_len;
        if (desc.page_count > 0) {
            if ((desc.flags & OVERFLOW_FLAG_LZ4) != 0) {
                const compressed = try self.readOverflowChainCompressed(desc.first_page, desc.page_count);
                defer self.allocator.free(compressed.buf);
                const expected_tail = desc.total_len - desc.local_prefix_len;
                const decompressed_len = lz4.decompress(compressed.buf[0..compressed.len], result[written..]) catch {
                    return BTreeError.InvalidPage;
                };
                if (decompressed_len != expected_tail) return BTreeError.InvalidPage;
                written += decompressed_len;
            } else {
                try self.readOverflowChain(desc.first_page, desc.page_count, result[written..]);
                written = desc.total_len;
            }
        }

        if (written != desc.total_len) return BTreeError.InvalidPage;
        if (page.calculateChecksum(result) != desc.checksum) return BTreeError.InvalidPage;
        return result;
    }

    const CompressedOverflowBytes = struct {
        buf: []u8,
        len: usize,
    };

    fn readOverflowChainCompressed(
        self: *Self,
        first_page: PageId,
        page_count: u32,
    ) BTreeError!CompressedOverflowBytes {
        if (page_count == 0) return BTreeError.InvalidPage;
        const capacity = overflowPagePayloadCapacity(self.page_size);
        if (capacity == 0) return BTreeError.InvalidPage;

        const max_chain_bytes = std.math.mul(usize, @as(usize, page_count), capacity) catch {
            return BTreeError.InvalidPage;
        };
        if (max_chain_bytes > MAX_VALUE_SIZE + capacity) return BTreeError.InvalidPage;

        const buf = self.allocator.alloc(u8, max_chain_bytes) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(buf);

        var page_id = first_page;
        var total_read: usize = 0;
        var pages_read: u32 = 0;
        while (pages_read < page_count) : (pages_read += 1) {
            if (page_id == NULL_PAGE) return BTreeError.InvalidPage;

            const frame = (if (self.cold_overflow_reads)
                self.bp.fetchPageCold(page_id, .shared)
            else
                self.bp.fetchPage(page_id, .shared)) catch return BTreeError.BufferPoolFull;

            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            if (header.page_type != .overflow) {
                self.bp.unpinPage(frame, false);
                return BTreeError.InvalidPage;
            }
            const magic = std.mem.readInt(u32, frame.data[@sizeOf(PageHeader)..][0..4], .little);
            if (magic != OVERFLOW_PAGE_MAGIC) {
                self.bp.unpinPage(frame, false);
                return BTreeError.InvalidPage;
            }

            const next_page = std.mem.readInt(u32, frame.data[@sizeOf(PageHeader) + 4 ..][0..4], .little);
            const chunk_len = std.mem.readInt(u16, frame.data[@sizeOf(PageHeader) + 8 ..][0..2], .little);
            const is_last = (pages_read + 1 == page_count);
            if (chunk_len == 0 or chunk_len > capacity or (!is_last and chunk_len != capacity)) {
                self.bp.unpinPage(frame, false);
                return BTreeError.InvalidPage;
            }

            @memcpy(buf[total_read..][0..chunk_len], frame.data[OVERFLOW_PAGE_HEADER_SIZE..][0..chunk_len]);
            total_read += chunk_len;
            page_id = next_page;
            self.bp.unpinPage(frame, false);
        }

        if (page_id != NULL_PAGE) return BTreeError.InvalidPage;
        return .{ .buf = buf, .len = total_read };
    }

    fn readOverflowChain(
        self: *Self,
        first_page: PageId,
        page_count: u32,
        dest: []u8,
    ) BTreeError!void {
        if (page_count == 0) {
            if (dest.len != 0) return BTreeError.InvalidPage;
            return;
        }

        const capacity = overflowPagePayloadCapacity(self.page_size);
        if (capacity == 0) return BTreeError.InvalidPage;

        var page_id = first_page;
        var remaining = dest;
        var pages_read: u32 = 0;
        while (pages_read < page_count) : (pages_read += 1) {
            if (page_id == NULL_PAGE) return BTreeError.InvalidPage;

            const frame = (if (self.cold_overflow_reads)
                self.bp.fetchPageCold(page_id, .shared)
            else
                self.bp.fetchPage(page_id, .shared)) catch return BTreeError.BufferPoolFull;

            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            if (header.page_type != .overflow) {
                self.bp.unpinPage(frame, false);
                return BTreeError.InvalidPage;
            }
            const magic = std.mem.readInt(u32, frame.data[@sizeOf(PageHeader)..][0..4], .little);
            if (magic != OVERFLOW_PAGE_MAGIC) {
                self.bp.unpinPage(frame, false);
                return BTreeError.InvalidPage;
            }

            const next_page = std.mem.readInt(u32, frame.data[@sizeOf(PageHeader) + 4 ..][0..4], .little);
            const chunk_len = std.mem.readInt(u16, frame.data[@sizeOf(PageHeader) + 8 ..][0..2], .little);
            if (chunk_len > capacity or chunk_len > remaining.len) {
                self.bp.unpinPage(frame, false);
                return BTreeError.InvalidPage;
            }

            if (chunk_len > 0) {
                @memcpy(remaining[0..chunk_len], frame.data[OVERFLOW_PAGE_HEADER_SIZE..][0..chunk_len]);
                remaining = remaining[chunk_len..];
            }

            page_id = next_page;
            self.bp.unpinPage(frame, false);
        }

        if (remaining.len != 0) return BTreeError.InvalidPage;
        if (page_id != NULL_PAGE) return BTreeError.InvalidPage;
    }

    fn prepareStoredValue(self: *Self, key: []const u8, value: []const u8) BTreeError!PreparedStoredValue {
        if (key.len > std.math.maxInt(u16)) return BTreeError.PageFull;
        if (value.len > MAX_VALUE_SIZE) return BTreeError.ValueTooLarge;

        if (value.len < OVERFLOW_VALUE_LEN_SENTINEL) {
            const inline_size = storedLeafEntrySize(key, value) orelse return BTreeError.PageFull;
            if (inline_size <= maxLeafEntrySize(self.page_size)) {
                const inline_space = storedLeafEntrySpace(key, value) orelse return BTreeError.PageFull;
                // Keep inline entries small enough that any full leaf plus
                // one new entry can always be split into two ordered leaves.
                const split_safe_inline_limit = leafPagePayloadCapacity(self.page_size) / 2;
                if (inline_space <= split_safe_inline_limit or self.chooseOverflowLocalPrefixLen(key, value.len) == null) {
                    return .{
                        .value = value,
                        .overflow = false,
                        .owns_value = false,
                        .first_overflow_page = NULL_PAGE,
                        .page_count = 0,
                    };
                }
            }
        }

        const prefix_len = self.chooseOverflowLocalPrefixLen(key, value.len) orelse {
            return BTreeError.PageFull;
        };
        const remaining = value[prefix_len..];
        const remaining_len = remaining.len;
        const capacity = overflowPagePayloadCapacity(self.page_size);
        if (remaining_len > 0 and capacity == 0) return BTreeError.PageFull;

        const raw_page_count_usize = if (remaining_len == 0)
            0
        else
            (remaining_len + capacity - 1) / capacity;
        if (raw_page_count_usize > std.math.maxInt(u32)) return BTreeError.ValueTooLarge;

        var flags: u16 = 0;
        var payload_to_write: []const u8 = remaining;
        var page_count_usize: usize = raw_page_count_usize;
        var comp_buf: ?[]u8 = null;
        defer if (comp_buf) |buf| self.allocator.free(buf);

        if (!self.skip_overflow_lz4 and remaining_len >= OVERFLOW_LZ4_MIN_LEN) {
            if (lz4.maxCompressedLen(remaining_len)) |max_comp| {
                const allocated = self.allocator.alloc(u8, max_comp) catch return BTreeError.OutOfMemory;
                comp_buf = allocated;
                if (lz4.compress(remaining, allocated)) |comp_len| {
                    if (comp_len > 0 and comp_len < remaining_len) {
                        const comp_pages = (comp_len + capacity - 1) / capacity;
                        const reduces_pages = comp_pages < raw_page_count_usize;
                        const saves_bytes = (remaining_len - comp_len) >= OVERFLOW_LZ4_MIN_SAVINGS;
                        if (reduces_pages or saves_bytes) {
                            payload_to_write = allocated[0..comp_len];
                            page_count_usize = comp_pages;
                            flags = OVERFLOW_FLAG_LZ4;
                        }
                    }
                } else |_| {}
            }
        }

        const chain = if (payload_to_write.len > 0)
            try self.writeOverflowChain(payload_to_write, @intCast(page_count_usize))
        else
            OverflowChain{ .first_page = NULL_PAGE, .page_count = 0 };
        errdefer if (chain.first_page != NULL_PAGE and chain.page_count > 0) {
            self.freeOverflowChain(chain.first_page, chain.page_count) catch {};
        };

        const desc_len = OVERFLOW_DESCRIPTOR_FIXED_SIZE + prefix_len;
        const desc = self.allocator.alloc(u8, desc_len) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(desc);

        try writeOverflowDescriptor(
            desc,
            value.len,
            chain.first_page,
            chain.page_count,
            value[0..prefix_len],
            flags,
            page.calculateChecksum(value),
        );

        return .{
            .value = desc,
            .overflow = true,
            .owns_value = true,
            .first_overflow_page = chain.first_page,
            .page_count = chain.page_count,
        };
    }

    fn chooseOverflowLocalPrefixLen(self: *const Self, key: []const u8, value_len: usize) ?usize {
        if (key.len > std.math.maxInt(u16)) return null;
        const fixed_entry_size = std.math.add(usize, 4 + OVERFLOW_DESCRIPTOR_FIXED_SIZE, key.len) catch return null;
        const max_entry = maxLeafEntrySize(self.page_size);
        if (fixed_entry_size > max_entry) return null;
        const available = max_entry - fixed_entry_size;
        return @min(@min(OVERFLOW_LOCAL_PREFIX_TARGET, value_len), available);
    }

    fn writeOverflowChain(
        self: *Self,
        bytes: []const u8,
        page_count: u32,
    ) BTreeError!OverflowChain {
        if (page_count == 0) return .{ .first_page = NULL_PAGE, .page_count = 0 };
        const capacity = overflowPagePayloadCapacity(self.page_size);
        if (capacity == 0) return BTreeError.PageFull;

        const pages = self.allocator.alloc(PageId, page_count) catch return BTreeError.OutOfMemory;
        defer self.allocator.free(pages);

        var allocated: usize = 0;
        errdefer {
            for (pages[0..allocated]) |page_id| {
                self.freeSingleOverflowPage(page_id) catch {};
            }
        }

        for (pages) |*page_id| {
            page_id.* = self.bp.pm.allocatePage() catch return BTreeError.IoError;
            allocated += 1;
        }

        var offset: usize = 0;
        for (pages, 0..) |page_id, i| {
            const next_page = if (i + 1 < pages.len) pages[i + 1] else NULL_PAGE;
            const chunk_len = @min(capacity, bytes.len - offset);

            const frame = self.bp.fetchPage(page_id, .exclusive) catch return BTreeError.BufferPoolFull;
            const header: *PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            header.* = PageHeader.init(.overflow);
            std.mem.writeInt(u32, frame.data[@sizeOf(PageHeader)..][0..4], OVERFLOW_PAGE_MAGIC, .little);
            std.mem.writeInt(u32, frame.data[@sizeOf(PageHeader) + 4 ..][0..4], next_page, .little);
            std.mem.writeInt(u16, frame.data[@sizeOf(PageHeader) + 8 ..][0..2], @intCast(chunk_len), .little);
            std.mem.writeInt(u16, frame.data[@sizeOf(PageHeader) + 10 ..][0..2], 0, .little);
            if (chunk_len > 0) {
                @memcpy(frame.data[OVERFLOW_PAGE_HEADER_SIZE..][0..chunk_len], bytes[offset..][0..chunk_len]);
            }
            if (OVERFLOW_PAGE_HEADER_SIZE + chunk_len < frame.data.len) {
                @memset(frame.data[OVERFLOW_PAGE_HEADER_SIZE + chunk_len ..], 0);
            }
            self.bp.unpinPage(frame, true);
            offset += chunk_len;
        }

        return .{ .first_page = pages[0], .page_count = page_count };
    }

    fn freeOverflowChain(self: *Self, first_page: PageId, page_count: u32) BTreeError!void {
        var page_id = first_page;
        var freed: u32 = 0;
        while (freed < page_count) : (freed += 1) {
            if (page_id == NULL_PAGE) return BTreeError.InvalidPage;

            const frame = self.bp.fetchPage(page_id, .exclusive) catch return BTreeError.BufferPoolFull;
            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            if (header.page_type != .overflow) {
                self.bp.unpinPage(frame, false);
                return BTreeError.InvalidPage;
            }

            const magic = std.mem.readInt(u32, frame.data[@sizeOf(PageHeader)..][0..4], .little);
            if (magic != OVERFLOW_PAGE_MAGIC) {
                self.bp.unpinPage(frame, false);
                return BTreeError.InvalidPage;
            }

            const next_page = std.mem.readInt(u32, frame.data[@sizeOf(PageHeader) + 4 ..][0..4], .little);
            try self.markPageFreeInPlace(frame);
            page_id = next_page;
        }
        if (page_id != NULL_PAGE) return BTreeError.InvalidPage;
    }

    fn freeSingleOverflowPage(self: *Self, page_id: PageId) BTreeError!void {
        const frame = self.bp.fetchPage(page_id, .exclusive) catch return BTreeError.BufferPoolFull;
        try self.markPageFreeInPlace(frame);
    }

    fn markPageFreeInPlace(self: *Self, frame: *BufferFrame) BTreeError!void {
        const page_id = frame.page_id;
        frame.dirty = false;
        self.bp.unpinPage(frame, false);
        self.bp.freePage(page_id) catch |err| switch (err) {
            // Already free. Freeing it again would link it to itself.
            error.InvalidPageId => {},
            else => return BTreeError.IoError,
        };
    }

    /// Index of the child to descend into for `key`: the first key greater
    /// than `key`, or num_keys for the right child. Binary search for that
    /// upper bound; keys in an internal node are sorted.
    fn findChildIndex(self: *Self, buf: []const u8, key: []const u8) u16 {
        var lo: u16 = 0;
        var hi: u16 = InternalNode.getNumKeys(buf);
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (self.comparator(key, InternalNode.getKey(buf, mid)) == .lt) {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        return lo;
    }

    /// Find the child page to descend into for a given key
    fn findChild(self: *Self, buf: []const u8, key: []const u8) PageId {
        return internalChildAt(buf, self.findChildIndex(buf, key));
    }

    // ========================================================================
    // Insert
    // ========================================================================

    /// Insert a key-value pair into the tree.
    ///
    /// Either the pair is inserted and the tree is consistent, or an error is
    /// returned and no page of the tree has changed. A split is planned in
    /// full first: the split points of the leaf and of every ancestor that
    /// overflows, the memory to rebuild them, and the new pages, are all
    /// obtained before the first page is modified. Only then is the plan
    /// applied, and applying it cannot fail.
    pub fn insert(self: *Self, key: []const u8, value: []const u8) BTreeError!void {
        if (key.len > maxKeySize(self.page_size)) return BTreeError.PageFull;

        var path = InsertPath{};
        defer path.release(self.bp);
        try self.descendForInsert(key, &path);

        const leaf = path.frames[path.len - 1];
        const search = searchInsertSlot(leaf.data, key, self.comparator);
        if (search.found) return BTreeError.DuplicateKey;

        var prepared = try self.prepareStoredValue(key, value);
        defer prepared.deinit(self);
        var overflow_published = false;
        errdefer if (!overflow_published) prepared.rollback(self);

        // A key/value pair that cannot physically fit in an empty page is
        // rejected with `PageFull` instead of panicking inside the write.
        const entry_size = storedLeafEntrySize(key, prepared.value) orelse return BTreeError.PageFull;
        if (entry_size > maxLeafEntrySize(self.page_size)) return BTreeError.PageFull;

        if (self.insertLeafEntryStored(leaf.data, search.slot, key, prepared.value, prepared.overflow)) |_| {
            overflow_published = true;
            path.dirty[path.len - 1] = true;
            self.noteInsert(leaf.page_id, search.slot);
            return;
        } else |err| switch (err) {
            BTreeError.PageFull => {}, // does not fit: split
            else => return err,
        }

        try self.splitAndInsert(
            &path,
            search.slot,
            false,
            .{ .key = key, .value = prepared.value, .overflow = prepared.overflow },
            &overflow_published,
        );
    }

    /// Replace the value stored under an existing key, or return
    /// `KeyNotFound`.
    ///
    /// One descent instead of the three of contains + delete + insert, and
    /// all or nothing like `insert`: on error the old value is still there.
    /// The new value, including any overflow chain, is written before the
    /// leaf changes; the old value's overflow chain is freed only after.
    pub fn replace(self: *Self, key: []const u8, value: []const u8) BTreeError!void {
        return self.store(key, value, .replace);
    }

    /// Insert the pair, or replace the value if the key is already present.
    /// Same guarantees as `replace`.
    pub fn put(self: *Self, key: []const u8, value: []const u8) BTreeError!void {
        return self.store(key, value, .upsert);
    }

    const StoreMode = enum { replace, upsert };

    fn store(self: *Self, key: []const u8, value: []const u8, mode: StoreMode) BTreeError!void {
        if (key.len > maxKeySize(self.page_size)) return BTreeError.PageFull;

        const old_chain = blk: {
            var path = InsertPath{};
            defer path.release(self.bp);
            try self.descendForInsert(key, &path);

            const leaf = path.frames[path.len - 1];
            const search = LeafNode.searchSlot(leaf.data, key, self.comparator);
            if (!search.found and mode == .replace) return BTreeError.KeyNotFound;

            var prepared = try self.prepareStoredValue(key, value);
            defer prepared.deinit(self);
            var overflow_published = false;
            errdefer if (!overflow_published) prepared.rollback(self);

            const entry_size = storedLeafEntrySize(key, prepared.value) orelse return BTreeError.PageFull;
            if (entry_size > maxLeafEntrySize(self.page_size)) return BTreeError.PageFull;
            const new_entry: StoredEntry = .{ .key = key, .value = prepared.value, .overflow = prepared.overflow };

            if (!search.found) {
                if (self.insertLeafEntryStored(leaf.data, search.slot, key, prepared.value, prepared.overflow)) |_| {
                    overflow_published = true;
                    path.dirty[path.len - 1] = true;
                    self.noteInsert(leaf.page_id, search.slot);
                    break :blk null;
                } else |err| switch (err) {
                    BTreeError.PageFull => {},
                    else => return err,
                }
                try self.splitAndInsert(&path, search.slot, false, new_entry, &overflow_published);
                break :blk null;
            }

            // Everything about the old entry is read and checked before the
            // leaf changes.
            const old = LeafNode.getStoredEntry(leaf.data, search.slot);
            var chain: ?OverflowChain = null;
            if (old.overflow) {
                const desc = try parseOverflowDescriptor(old.value);
                if (desc.page_count > 0) chain = .{ .first_page = desc.first_page, .page_count = desc.page_count };
            }
            const offset: usize = LeafNode.getEntryOffset(leaf.data, search.slot);
            const old_size: usize = 4 + old.key.len + old.value.len;
            const heap_top = leafHeapTop(leaf.data, self.page_size);
            if (offset < heap_top or offset + old_size > self.page_size) return BTreeError.InvalidPage;

            if (old.overflow == prepared.overflow and old.value.len == prepared.value.len) {
                // Same footprint: overwrite the value bytes where they are.
                @memcpy(leaf.data[offset + 4 + key.len ..][0..prepared.value.len], prepared.value);
                overflow_published = true;
                path.dirty[path.len - 1] = true;
                break :blk chain;
            }

            // Removing the old entry raises the heap top by its size and
            // frees its slot, which the new entry takes back.
            const num_entries: usize = LeafNode.getNumEntries(leaf.data);
            const slots_end = LEAF_SLOTS_OFFSET + num_entries * LEAF_SLOT_SIZE;
            if (heap_top + old_size >= slots_end + entry_size) {
                const removed = try self.deleteLeafEntry(leaf.data, search.slot);
                std.debug.assert(removed == null or chain != null);
                path.dirty[path.len - 1] = true;
                self.insertLeafEntryStored(leaf.data, search.slot, key, prepared.value, prepared.overflow) catch unreachable;
                overflow_published = true;
                break :blk chain;
            }

            try self.splitAndInsert(&path, search.slot, true, new_entry, &overflow_published);
            break :blk chain;
        };

        // As in `delete`: the old chain is freed once no leaf points at it,
        // and a failure part way leaks the rest rather than freeing pages
        // that are still in use.
        if (old_chain) |chain| {
            self.freeOverflowChain(chain.first_page, chain.page_count) catch {};
        }
    }

    /// The pages from the root to a leaf, pinned exclusive for an insert.
    const InsertPath = struct {
        frames: [MAX_TREE_HEIGHT]*BufferFrame = undefined,
        /// child_index[i] is the child of frames[i] that leads to frames[i + 1].
        child_index: [MAX_TREE_HEIGHT]u16 = undefined,
        dirty: [MAX_TREE_HEIGHT]bool = [_]bool{false} ** MAX_TREE_HEIGHT,
        len: usize = 0,

        fn release(self: *InsertPath, bp: *BufferPool) void {
            var i = self.len;
            while (i > 0) {
                i -= 1;
                const was_dirty = self.dirty[i];
                self.dirty[i] = false;
                bp.unpinPage(self.frames[i], was_dirty);
            }
            self.len = 0;
        }
    };

    fn searchInsertSlot(buf: []const u8, key: []const u8, cmp: KeyComparator) SearchSlotResult {
        const num_entries = LeafNode.getNumEntries(buf);
        if (num_entries == 0) return .{ .slot = 0, .found = false };
        const last_key = LeafNode.getKey(buf, num_entries - 1);
        return switch (cmp(last_key, key)) {
            .lt => .{ .slot = num_entries, .found = false },
            .eq => .{ .slot = num_entries - 1, .found = true },
            .gt => LeafNode.searchSlot(buf, key, cmp),
        };
    }

    /// Cursor that keeps a root-to-leaf path pinned across a run of inserts,
    /// avoiding repeated root-to-leaf descents, buffer-pool latch traffic, and
    /// O(K) `leafHeapTop` slot scans on every entry.
    pub const BatchInsertCursor = struct {
        tree: *Self,
        path: InsertPath = .{},
        heap_top: usize = 0,
        lower_bound: ?[]const u8 = null,
        upper_bound: ?[]const u8 = null,

        pub fn init(tree: *Self) BatchInsertCursor {
            return .{ .tree = tree };
        }

        pub fn release(self: *BatchInsertCursor) void {
            self.path.release(self.tree.bp);
            self.lower_bound = null;
            self.upper_bound = null;
            self.heap_top = 0;
        }

        fn keyInPinnedLeaf(self: *const BatchInsertCursor, key: []const u8) bool {
            if (self.path.len == 0) return false;
            const cmp = self.tree.comparator;
            if (self.lower_bound) |lo| {
                if (cmp(key, lo) == .lt) return false;
            }
            if (self.upper_bound) |hi| {
                if (cmp(key, hi) != .lt) return false;
            }
            return true;
        }

        fn pinForKey(self: *BatchInsertCursor, key: []const u8) BTreeError!void {
            self.release();
            errdefer self.release();

            var page_id = self.tree.root_page;
            while (true) {
                if (self.path.len == MAX_TREE_HEIGHT) return BTreeError.InvalidPage;
                const frame = self.tree.bp.fetchPage(page_id, .exclusive) catch return BTreeError.BufferPoolFull;
                self.path.frames[self.path.len] = frame;
                self.path.dirty[self.path.len] = false;
                self.path.len += 1;

                const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
                switch (header.page_type) {
                    .btree_leaf => {
                        self.heap_top = leafHeapTop(frame.data, self.tree.page_size);
                        return;
                    },
                    .btree_internal => {
                        const num_keys = InternalNode.getNumKeys(frame.data);
                        const index = self.tree.findChildIndex(frame.data, key);
                        self.path.child_index[self.path.len - 1] = index;
                        if (index > 0) {
                            self.lower_bound = InternalNode.getKey(frame.data, index - 1);
                        }
                        if (index < num_keys) {
                            self.upper_bound = InternalNode.getKey(frame.data, index);
                        }
                        page_id = internalChildAt(frame.data, index);
                    },
                    else => return BTreeError.InvalidPage,
                }
            }
        }

        pub fn insert(self: *BatchInsertCursor, key: []const u8, value: []const u8) BTreeError!void {
            if (key.len > maxKeySize(self.tree.page_size)) return BTreeError.PageFull;

            if (!self.keyInPinnedLeaf(key)) {
                try self.pinForKey(key);
            }

            const leaf_depth = self.path.len - 1;
            const leaf = self.path.frames[leaf_depth];
            const search = searchInsertSlot(leaf.data, key, self.tree.comparator);
            if (search.found) return BTreeError.DuplicateKey;

            var prepared = try self.tree.prepareStoredValue(key, value);
            defer prepared.deinit(self.tree);
            var overflow_published = false;
            errdefer if (!overflow_published) prepared.rollback(self.tree);

            const entry_size = storedLeafEntrySize(key, prepared.value) orelse return BTreeError.PageFull;
            if (entry_size > maxLeafEntrySize(self.tree.page_size)) return BTreeError.PageFull;

            if (writeLeafEntryBelow(leaf.data, self.heap_top, search.slot, key, prepared.value, prepared.overflow)) |new_heap_top| {
                self.heap_top = new_heap_top;
                overflow_published = true;
                self.path.dirty[leaf_depth] = true;
                self.tree.noteInsert(leaf.page_id, search.slot);
                return;
            } else |err| switch (err) {
                BTreeError.PageFull => {},
                else => return err,
            }

            defer self.release();
            try self.tree.splitAndInsert(
                &self.path,
                search.slot,
                false,
                .{ .key = key, .value = prepared.value, .overflow = prepared.overflow },
                &overflow_published,
            );
        }
    };

    fn descendForInsert(self: *Self, key: []const u8, path: *InsertPath) BTreeError!void {
        var page_id = self.root_page;
        while (true) {
            if (path.len == MAX_TREE_HEIGHT) return BTreeError.InvalidPage;
            const frame = self.bp.fetchPage(page_id, .exclusive) catch return BTreeError.BufferPoolFull;
            path.frames[path.len] = frame;
            path.len += 1;

            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            switch (header.page_type) {
                .btree_leaf => return,
                .btree_internal => {
                    const index = self.findChildIndex(frame.data, key);
                    path.child_index[path.len - 1] = index;
                    page_id = internalChildAt(frame.data, index);
                },
                else => return BTreeError.InvalidPage,
            }
        }
    }

    /// Split the leaf at the end of `path` to insert `new_entry` at `slot`
    /// (or, when `replacing`, to put it in place of the entry at `slot`),
    /// splitting ancestors as far up as needed. See `insert` for the
    /// all-or-nothing contract.
    fn splitAndInsert(
        self: *Self,
        path: *InsertPath,
        slot: u16,
        replacing: bool,
        new_entry: StoredEntry,
        overflow_published: *bool,
    ) BTreeError!void {
        const leaf_depth = path.len - 1;
        const leaf = path.frames[leaf_depth];

        // ---- Plan. Nothing below modifies a page until "Apply". ----

        const fast_append = self.canFastAppendSplit(leaf, slot, replacing, new_entry);
        var maybe_leaf_image: ?LeafImage = if (fast_append)
            null
        else
            try self.leafImageInserting(leaf.data, slot, replacing, new_entry);
        defer if (maybe_leaf_image) |*img| img.deinit(self.allocator);

        const choice: InsertSplit = if (fast_append)
            .{ .split = slot, .edge = .append }
        else
            try self.chooseInsertSplit(leaf, slot, replacing, maybe_leaf_image.?.entries);
        const leaf_split = choice.split;
        const edge = choice.edge;
        const leaf_separator: []const u8 = if (fast_append)
            new_entry.key
        else
            maybe_leaf_image.?.entries[leaf_split].key;

        // Walk up while the separator does not fit its parent, choosing each
        // ancestor's split by bytes. images[s] is the s-th ancestor above the
        // leaf that splits.
        var images: [MAX_TREE_HEIGHT]InternalImage = undefined;
        var promotions: [MAX_TREE_HEIGHT]usize = undefined;
        var split_count: usize = 0;
        defer for (images[0..split_count]) |*image| image.deinit(self.allocator);

        var separator: []const u8 = leaf_separator;
        var depth = leaf_depth; // depth of the node whose split produced `separator`
        var absorbed = false;
        while (depth > 0) {
            const parent = path.frames[depth - 1];
            const need = INTERNAL_SLOT_SIZE + 2 + separator.len;
            if (InternalNode.getFreeSpace(parent.data, self.page_size) >= need) {
                absorbed = true;
                break;
            }
            images[split_count] = try self.internalImageInserting(
                parent.data,
                path.child_index[depth - 1],
                separator,
                NULL_PAGE, // filled in once the new right sibling exists
            );
            split_count += 1;
            const promotion = edgeInternalPromotion(
                edge,
                path.child_index[depth - 1],
                images[split_count - 1].keys.len,
            ) orelse self.chooseInternalPromotion(images[split_count - 1].keys) orelse
                return BTreeError.PageFull;
            promotions[split_count - 1] = promotion;
            separator = images[split_count - 1].keys[promotion];
            depth -= 1;
        }
        const new_root = !absorbed;

        // The right sibling's back pointer changes too, so pin it now.
        const old_next = LeafNode.getNextLeaf(leaf.data);
        var next_frame: ?*BufferFrame = null;
        if (old_next != NULL_PAGE) {
            next_frame = self.bp.fetchPage(old_next, .exclusive) catch return BTreeError.BufferPoolFull;
        }
        var next_dirty = false;
        defer if (next_frame) |frame| self.bp.unpinPage(frame, next_dirty);

        // Reserve every page the split needs: the new leaf, one per splitting
        // ancestor, and a new root if the old one splits.
        const pages_needed = 1 + split_count + @intFromBool(new_root);
        var new_frames: [MAX_TREE_HEIGHT + 2]*BufferFrame = undefined;
        var reserved: usize = 0;
        var applied = false;
        defer for (new_frames[0..reserved]) |frame| {
            if (applied) {
                self.bp.unpinPage(frame, true);
            } else {
                self.markPageFreeInPlace(frame) catch {};
            }
        };
        while (reserved < pages_needed) {
            const page_id = self.bp.pm.allocatePage() catch return BTreeError.IoError;
            new_frames[reserved] = self.bp.fetchPage(page_id, .exclusive) catch {
                self.bp.freePage(page_id) catch {};
                return BTreeError.BufferPoolFull;
            };
            reserved += 1;
        }

        // ---- Apply. Every size and page was checked above. ----
        applied = true;

        const new_leaf = new_frames[0];
        if (fast_append) {
            LeafNode.init(new_leaf.data);
            _ = try writeLeafEntryBelow(new_leaf.data, self.page_size, 0, new_entry.key, new_entry.value, new_entry.overflow);
            path.dirty[leaf_depth] = true;
            overflow_published.* = true;

            LeafNode.setNextLeaf(leaf.data, new_leaf.page_id);
            LeafNode.setPrevLeaf(new_leaf.data, leaf.page_id);
            LeafNode.setNextLeaf(new_leaf.data, old_next);
            self.noteInsert(new_leaf.page_id, 0);
        } else {
            const leaf_image = &maybe_leaf_image.?;
            const old_prev = LeafNode.getPrevLeaf(leaf.data);
            LeafNode.init(new_leaf.data);
            LeafNode.init(leaf.data);
            path.dirty[leaf_depth] = true;
            try self.appendLeafEntries(leaf.data, leaf_image.entries[0..leaf_split]);
            try self.appendLeafEntries(new_leaf.data, leaf_image.entries[leaf_split..]);
            overflow_published.* = true;

            LeafNode.setPrevLeaf(leaf.data, old_prev);
            LeafNode.setNextLeaf(leaf.data, new_leaf.page_id);
            LeafNode.setPrevLeaf(new_leaf.data, leaf.page_id);
            LeafNode.setNextLeaf(new_leaf.data, old_next);
            if (!replacing) {
                if (slot < leaf_split) {
                    self.noteInsert(leaf.page_id, slot);
                } else {
                    self.noteInsert(new_leaf.page_id, slot - leaf_split);
                }
            }
        }
        if (next_frame) |frame| {
            LeafNode.setPrevLeaf(frame.data, new_leaf.page_id);
            next_dirty = true;
        }

        var right_page = new_leaf.page_id;
        separator = leaf_separator;
        depth = leaf_depth;
        for (images[0..split_count], promotions[0..split_count], 1..) |*image, promotion, frame_index| {
            const parent = path.frames[depth - 1];
            const sibling = new_frames[frame_index];
            image.children[path.child_index[depth - 1] + 1] = right_page;

            path.dirty[depth - 1] = true;
            try self.writeInternalParts(
                parent.data,
                image.level,
                image.keys[0..promotion],
                image.children[0 .. promotion + 1],
            );
            try self.writeInternalParts(
                sibling.data,
                image.level,
                image.keys[promotion + 1 ..],
                image.children[promotion + 1 ..],
            );

            right_page = sibling.page_id;
            separator = image.keys[promotion];
            depth -= 1;
        }

        if (!new_root) {
            path.dirty[depth - 1] = true;
            try self.insertInternalEntry(path.frames[depth - 1].data, path.child_index[depth - 1], separator, right_page);
            return;
        }

        const old_root = path.frames[0];
        const old_root_header: *const PageHeader = @ptrCast(@alignCast(old_root.data.ptr));
        const level: u16 = if (old_root_header.page_type == .btree_leaf) 1 else InternalNode.getLevel(old_root.data) + 1;
        const root_frame = new_frames[pages_needed - 1];
        InternalNode.init(root_frame.data, level);
        // slot[0] = (separator, old root), right child = its new sibling.
        InternalNode.setRightChild(root_frame.data, old_root.page_id);
        try self.insertInternalEntry(root_frame.data, 0, separator, right_page);
        self.root_page = root_frame.page_id;
    }

    /// Copy of a leaf's entries with `new_entry` inserted at `slot`, or in
    /// place of the entry at `slot` when `replacing`. Keys and values of
    /// existing entries are copied out of the page so the page can be
    /// rebuilt; `new_entry` is referenced, not copied.
    fn leafImageInserting(self: *Self, buf: []const u8, slot: u16, replacing: bool, new_entry: StoredEntry) BTreeError!LeafImage {
        const num_entries = LeafNode.getNumEntries(buf);
        var data_len: usize = 0;
        for (0..num_entries) |i| {
            if (replacing and i == slot) continue;
            const entry = LeafNode.getStoredEntry(buf, @intCast(i));
            data_len += entry.key.len + entry.value.len;
        }

        const data = self.allocator.alloc(u8, data_len) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(data);
        const entry_count = @as(usize, num_entries) + @intFromBool(!replacing);
        const entries = self.allocator.alloc(StoredEntry, entry_count) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(entries);

        var data_offset: usize = 0;
        var out: usize = 0;
        for (0..num_entries) |i| {
            if (i == slot) {
                entries[out] = new_entry;
                out += 1;
                if (replacing) continue;
            }
            const source = LeafNode.getStoredEntry(buf, @intCast(i));
            const key_copy = data[data_offset..][0..source.key.len];
            @memcpy(key_copy, source.key);
            data_offset += source.key.len;
            const value_copy = data[data_offset..][0..source.value.len];
            @memcpy(value_copy, source.value);
            data_offset += source.value.len;
            entries[out] = .{ .key = key_copy, .value = value_copy, .overflow = source.overflow };
            out += 1;
        }
        if (slot == num_entries) {
            entries[out] = new_entry;
            out += 1;
        }

        std.debug.assert(out == entry_count);
        return .{ .data = data, .entries = entries };
    }

    /// Maximum (key_len + value_len + per-entry framing) that a leaf page
    /// can hold. An entry larger than this cannot fit even into a freshly
    /// initialized leaf, so it must be rejected up-front. Per-entry
    /// framing = key_len(2) + val_len(2) = 4 bytes, already included here.
    fn maxLeafEntrySize(page_size: u32) usize {
        const reserved = @sizeOf(PageHeader) + LEAF_HEADER_SIZE + LEAF_SLOT_SIZE;
        if (page_size <= reserved) return 0;
        return @as(usize, page_size) - reserved;
    }

    fn leafPagePayloadCapacity(page_size: u32) usize {
        if (page_size <= LEAF_SLOTS_OFFSET) return 0;
        return @as(usize, page_size) - LEAF_SLOTS_OFFSET;
    }

    fn storedLeafEntrySize(key: []const u8, value: []const u8) ?usize {
        if (key.len > std.math.maxInt(u16)) return null;
        if (value.len > std.math.maxInt(u16)) return null;
        const with_key = std.math.add(usize, 4, key.len) catch return null;
        return std.math.add(usize, with_key, value.len) catch null;
    }

    fn storedLeafEntrySpace(key: []const u8, value: []const u8) ?usize {
        const entry_size = storedLeafEntrySize(key, value) orelse return null;
        return std.math.add(usize, LEAF_SLOT_SIZE, entry_size) catch null;
    }

    /// Check whether a (key, value) pair could theoretically fit into a
    /// single empty leaf page of the tree. Callers perform this before a
    /// delete+insert sequence so they can bail out with a clean error
    /// instead of leaving the tree missing an entry.
    pub fn canFitLeafEntry(self: *const Self, key: []const u8, value_len: usize) bool {
        if (key.len > maxKeySize(self.page_size) or value_len > MAX_VALUE_SIZE) return false;
        if (value_len < OVERFLOW_VALUE_LEN_SENTINEL) {
            const entry_size = std.math.add(usize, 4, key.len) catch return false;
            const entry_size_with_value = std.math.add(usize, entry_size, value_len) catch return false;
            if (entry_size_with_value <= maxLeafEntrySize(self.page_size)) return true;
        }
        return self.chooseOverflowLocalPrefixLen(key, value_len) != null;
    }

    /// Lowest entry offset in a leaf, i.e. the top of its entry heap, which
    /// grows down from the end of the page. One pass over the slots.
    fn leafHeapTop(buf: []const u8, page_size: u32) usize {
        const num_entries = LeafNode.getNumEntries(buf);
        var min_offset: usize = page_size;
        for (0..num_entries) |i| {
            const offset = LeafNode.getEntryOffset(buf, @intCast(i));
            if (offset < min_offset) min_offset = offset;
        }
        return min_offset;
    }

    fn insertLeafEntryStored(
        self: *Self,
        buf: []u8,
        slot: u16,
        key: []const u8,
        value: []const u8,
        overflow: bool,
    ) BTreeError!void {
        _ = try writeLeafEntryBelow(buf, leafHeapTop(buf, self.page_size), slot, key, value, overflow);
    }

    /// Write an entry just below `heap_top` and give it slot `slot`,
    /// shifting later slots up. Returns the new heap top, or PageFull if the
    /// entry and its slot do not fit between the slot array and `heap_top`.
    fn writeLeafEntryBelow(
        buf: []u8,
        heap_top: usize,
        slot: u16,
        key: []const u8,
        value: []const u8,
        overflow: bool,
    ) BTreeError!usize {
        const num_entries = LeafNode.getNumEntries(buf);
        const entry_size = storedLeafEntrySize(key, value) orelse return BTreeError.PageFull;
        const grown_slots_end = LEAF_SLOTS_OFFSET + (@as(usize, num_entries) + 1) * LEAF_SLOT_SIZE;
        if (heap_top < grown_slots_end or heap_top - grown_slots_end < entry_size) {
            return BTreeError.PageFull;
        }

        // Write entry at new position
        const new_offset: u16 = @intCast(heap_top - entry_size);
        std.mem.writeInt(u16, buf[new_offset..][0..2], @intCast(key.len), .little);
        std.mem.writeInt(
            u16,
            buf[new_offset + 2 ..][0..2],
            if (overflow) OVERFLOW_VALUE_LEN_SENTINEL else @as(u16, @intCast(value.len)),
            .little,
        );
        @memcpy(buf[new_offset + 4 ..][0..key.len], key);
        @memcpy(buf[new_offset + 4 + key.len ..][0..value.len], value);

        // Shift slots to make room
        if (slot < num_entries) {
            const slots_start = LEAF_SLOTS_OFFSET + slot * LEAF_SLOT_SIZE;
            const slots_end = LEAF_SLOTS_OFFSET + num_entries * LEAF_SLOT_SIZE;
            std.mem.copyBackwards(u8, buf[slots_start + LEAF_SLOT_SIZE .. slots_end + LEAF_SLOT_SIZE], buf[slots_start..slots_end]);
        }

        // Set the new slot
        LeafNode.setEntryOffset(buf, slot, new_offset);
        LeafNode.setNumEntries(buf, num_entries + 1);
        return new_offset;
    }

    /// Append `entries`, in order, after the existing entries of a leaf. One
    /// scan for the heap top, then one write per entry, instead of a scan per
    /// entry.
    fn appendLeafEntries(self: *Self, buf: []u8, entries: []const StoredEntry) BTreeError!void {
        var heap_top = leafHeapTop(buf, self.page_size);
        for (entries) |entry| {
            heap_top = try writeLeafEntryBelow(buf, heap_top, LeafNode.getNumEntries(buf), entry.key, entry.value, entry.overflow);
        }
    }

    pub const SplitEdge = enum { middle, append, prepend };

    pub const EdgeSplitRule = enum {
        /// Always split by bytes down the middle.
        never,
        /// Only at the ends of the tree: an insert after the last entry of
        /// the rightmost leaf, or before the first entry of the leftmost.
        tree_ends,
        /// At the end of any leaf: an insert after a leaf's last entry, or
        /// before its first.
        leaf_ends,
        /// At the tree's ends, and wherever an insert lands right after (or
        /// right before) the previous insert into the same leaf.
        last_insert,
    };

    /// Which edge rule splits use. A variable only so the storage benchmark
    /// can compare the rules; nothing else sets it.
    pub var edge_split_rule: EdgeSplitRule = .last_insert;

    fn noteInsert(self: *Self, leaf_page: PageId, slot: u16) void {
        self.recent_inserts[leaf_page % RECENT_INSERTS] = .{ .leaf = leaf_page, .slot = slot };
    }

    /// The slot the last insert into `leaf_page` took, if it is remembered.
    fn lastInsertSlot(self: *const Self, leaf_page: PageId) ?u16 {
        const recent = self.recent_inserts[leaf_page % RECENT_INSERTS];
        return if (recent.leaf == leaf_page) recent.slot else null;
    }

    const InsertSplit = struct { split: u16, edge: SplitEdge };

    /// Where a full leaf splits for an insert at `slot`. `entries` is the
    /// leaf's entries with the new one at `slot`.
    ///
    /// A tree filled in key order inserts past the last entry every time,
    /// and a split down the middle then leaves each leaf half empty for
    /// good, because nothing is ever inserted into the left half again.
    /// When inserts are seen to arrive in order, the leaf splits next to
    /// the insert instead, so the pages an ordered run fills end full.
    ///
    /// "In order" means the insert lands right after the previous insert
    /// into the same leaf, or past the last entry of the rightmost leaf
    /// (which needs no history, so a tree reopened for appending fills
    /// densely from its first split). Then:
    /// - past the last entry: everything stays, and the new entry starts
    ///   the new leaf alone;
    /// - before other keys (an ordered run filling in front of keys that
    ///   are already there): the new entry ends this leaf and the keys after
    ///   it move to the new one, so the run goes on filling this leaf. Moving
    ///   them with the new entry instead would leave one entry behind per
    ///   split and carry the block along with every insert.
    /// Descending order, right before the previous insert or before the
    /// first entry of the leftmost leaf, is the mirror image.
    ///
    /// Random inserts meet these conditions about once per leaf's worth of
    /// inserts, and a leaf so split splits by bytes the next time. A side
    /// that would not fit a page falls back to the other side of the new
    /// entry, then to a split by bytes.
    fn canFastAppendSplit(
        self: *const Self,
        leaf: *const BufferFrame,
        slot: u16,
        replacing: bool,
        new_entry: StoredEntry,
    ) bool {
        const rule = edge_split_rule;
        if (replacing or rule == .never) return false;
        const num_entries = LeafNode.getNumEntries(leaf.data);
        if (num_entries == 0 or slot != num_entries) return false;

        const last: ?u16 = if (rule == .last_insert) self.lastInsertSlot(leaf.page_id) else null;
        const ascending = (rule == .leaf_ends or LeafNode.getNextLeaf(leaf.data) == NULL_PAGE) or
            (last != null and slot == last.? + 1);
        if (!ascending) return false;

        const right_space = storedLeafEntrySpace(new_entry.key, new_entry.value) orelse return false;
        return right_space <= leafPagePayloadCapacity(self.page_size);
    }

    fn chooseInsertSplit(
        self: *Self,
        leaf: *const BufferFrame,
        slot: u16,
        replacing: bool,
        entries: []const StoredEntry,
    ) BTreeError!InsertSplit {
        const middle = InsertSplit{ .split = try self.chooseLeafSplitPoint(entries), .edge = .middle };
        const rule = edge_split_rule;
        if (replacing or rule == .never) return middle;
        const num_entries = LeafNode.getNumEntries(leaf.data);
        if (num_entries == 0) return middle;

        const last: ?u16 = if (rule == .last_insert) self.lastInsertSlot(leaf.page_id) else null;
        const ascending = slot == num_entries and (rule == .leaf_ends or LeafNode.getNextLeaf(leaf.data) == NULL_PAGE) or
            (last != null and slot == last.? + 1);
        const descending = !ascending and (slot == 0 and (rule == .leaf_ends or LeafNode.getPrevLeaf(leaf.data) == NULL_PAGE) or
            (last != null and slot == last.?));

        // `before` puts the new entry first in the new leaf, `after` last
        // in this one.
        const before: usize = slot;
        const after: usize = @as(usize, slot) + 1;
        const candidates: [2]usize = if (ascending)
            (if (slot == num_entries) .{ before, before } else .{ after, before })
        else if (descending)
            (if (slot == 0) .{ after, after } else .{ before, after })
        else
            return middle;

        for (candidates) |split| {
            if (split == 0 or split >= entries.len) continue;
            if (!self.leafSplitFits(entries, split)) continue;
            const edge: SplitEdge = if (split == entries.len - 1 and slot == num_entries)
                .append
            else if (split == 1 and slot == 0)
                .prepend
            else
                .middle;
            return .{ .split = @intCast(split), .edge = edge };
        }
        return middle;
    }

    fn leafSplitFits(self: *const Self, entries: []const StoredEntry, split: usize) bool {
        const capacity = leafPagePayloadCapacity(self.page_size);
        var left: usize = 0;
        for (entries[0..split]) |entry| left += storedLeafEntrySpace(entry.key, entry.value) orelse return false;
        if (left > capacity) return false;
        var right: usize = 0;
        for (entries[split..]) |entry| right += storedLeafEntrySpace(entry.key, entry.value) orelse return false;
        return right <= capacity;
    }

    /// The key an internal node promotes when a leaf below split at an edge
    /// and the new separator lands at the same edge of this node: the key
    /// next to it, so this node keeps all but one of its keys and the new
    /// sibling starts with one. Null means "split by bytes".
    ///
    /// `keys_len` counts the keys with the separator inserted at
    /// `separator_slot`. Both halves keep at least one key, and each is a
    /// subset of what fitted before plus at most one key below the key size
    /// cap, so both fit.
    fn edgeInternalPromotion(edge: SplitEdge, separator_slot: u16, keys_len: usize) ?usize {
        if (keys_len < 3) return null;
        return switch (edge) {
            .middle => null,
            .append => if (separator_slot + 1 == keys_len) keys_len - 2 else null,
            .prepend => if (separator_slot == 0) 1 else null,
        };
    }

    fn chooseLeafSplitPoint(self: *Self, entries: []const StoredEntry) BTreeError!u16 {
        if (entries.len < 2 or entries.len > std.math.maxInt(u16)) {
            return BTreeError.PageFull;
        }

        const capacity = leafPagePayloadCapacity(self.page_size);
        var total_space: usize = 0;
        for (entries) |entry| {
            const entry_space = storedLeafEntrySpace(entry.key, entry.value) orelse return BTreeError.PageFull;
            if (entry_space > capacity) return BTreeError.PageFull;
            total_space = std.math.add(usize, total_space, entry_space) catch return BTreeError.PageFull;
        }

        var left_space: usize = 0;
        var best_split: ?usize = null;
        var best_imbalance: usize = std.math.maxInt(usize);
        for (entries[0 .. entries.len - 1], 0..) |entry, i| {
            const entry_space = storedLeafEntrySpace(entry.key, entry.value) orelse return BTreeError.PageFull;
            left_space += entry_space;
            const right_space = total_space - left_space;
            if (left_space <= capacity and right_space <= capacity) {
                const imbalance = if (left_space >= right_space)
                    left_space - right_space
                else
                    right_space - left_space;
                if (imbalance < best_imbalance) {
                    best_imbalance = imbalance;
                    best_split = i + 1;
                }
            }
        }

        return @intCast(best_split orelse return BTreeError.PageFull);
    }

    fn insertInternalEntry(self: *Self, buf: []u8, slot: u16, key: []const u8, child: PageId) BTreeError!void {
        const num_keys = InternalNode.getNumKeys(buf);

        // Find where to write key data
        var min_offset: usize = self.page_size;
        for (0..num_keys) |i| {
            const offset = InternalNode.getKeyOffset(buf, @intCast(i));
            if (offset < min_offset) {
                min_offset = offset;
            }
        }

        // Refuse rather than write outside the page or over the slot array.
        const key_size = 2 + key.len;
        const grown_slots_end = INTERNAL_SLOTS_OFFSET + (@as(usize, num_keys) + 1) * INTERNAL_SLOT_SIZE;
        if (key.len > std.math.maxInt(u16) or min_offset < grown_slots_end + key_size) return BTreeError.PageFull;

        // Write key
        const new_offset: u16 = @intCast(min_offset - key_size);
        std.mem.writeInt(u16, buf[new_offset..][0..2], @intCast(key.len), .little);
        @memcpy(buf[new_offset + 2 ..][0..key.len], key);

        // Shift slots
        if (slot < num_keys) {
            const slots_start = INTERNAL_SLOTS_OFFSET + slot * INTERNAL_SLOT_SIZE;
            const slots_end = INTERNAL_SLOTS_OFFSET + num_keys * INTERNAL_SLOT_SIZE;
            std.mem.copyBackwards(u8, buf[slots_start + INTERNAL_SLOT_SIZE .. slots_end + INTERNAL_SLOT_SIZE], buf[slots_start..slots_end]);
        }

        // The child at slot position becomes the left child of the new key
        // The new_child becomes the right child (takes over what was at slot)
        if (slot < num_keys) {
            // Existing child at slot moves to be pointed by new key
            const old_child = InternalNode.getChild(buf, slot);
            InternalNode.setSlot(buf, slot, new_offset, old_child);
            // Update the slot after to point to new_child... actually this is complex

            // Simpler approach: new key's left child is what was at slot, right child is new_child
            // For B+tree internals: key[i] separates child[i] and child[i+1]
            // When inserting, the new_child goes to the right of the key
        }

        // Actually for internal nodes:
        // children[0] key[0] children[1] key[1] children[2] ... key[n-1] right_child
        // When we insert a new key at position `slot`, we need to:
        // 1. The key separates the child that was at `slot` (now left) from new_child (now right)
        // 2. Shift all slots from `slot` onwards

        // For the slot we're inserting:
        // - Left child of key is the old child at this position
        // - new_child becomes the new child pointer stored in this slot? No...

        // Let me reconsider: internal node stores (child_ptr, key) pairs
        // child[0] points to subtree with keys < key[0]
        // child[i] points to subtree with key[i-1] <= keys < key[i]
        // right_child points to subtree with keys >= key[n-1]

        // When we split a child and get split_key and new_child:
        // - new_child contains keys >= split_key
        // - original child (at some position) contains keys < split_key
        // We insert split_key at position `slot`, with new_child to its right

        // So the slot stores: (key_offset, child_to_left_of_key)
        // Actually looking at my struct: slot = offset(2) + child_page(4)
        // The child in slot[i] is the child to the LEFT of key[i]

        // So when inserting at slot:
        // - slot.child = old child that was there (left of new key)
        // - new_child needs to be... either in slot[slot+1].child or if slot==num_keys, it's the new right_child

        // This is getting complex. Let me simplify:
        // The new key goes at `slot`, its left child is whatever was the child at slot
        // If we're inserting at the end (slot == num_keys), new_child becomes right_child

        if (slot == num_keys) {
            // Inserting at end: old right_child becomes left child of new key, new_child becomes right_child
            const old_right = InternalNode.getRightChild(buf);
            InternalNode.setSlot(buf, slot, new_offset, old_right);
            InternalNode.setRightChild(buf, child);
        } else {
            // Inserting in middle after a child split:
            // - The original child (with keys < split_key) should remain as left child of new key
            // - The new_child (with keys >= split_key) goes to the RIGHT of the new key
            //
            // After shifting, slot[slot+1] contains the old slot[slot] data.
            // old_child = what was at slot[slot] before shift = now at slot[slot+1]
            // We need:
            // - slot[slot] = (new_key, old_child) -- old_child is for keys < new_key
            // - slot[slot+1].child = new_child   -- new_child is for keys >= new_key and < slot[slot+1].key
            const old_child = InternalNode.getChild(buf, slot + 1);
            InternalNode.setSlot(buf, slot, new_offset, old_child);

            // Now update slot[slot+1]'s child to new_child while preserving its key
            const next_key_offset = InternalNode.getKeyOffset(buf, slot + 1);
            InternalNode.setSlot(buf, slot + 1, next_key_offset, child);
        }

        InternalNode.setNumKeys(buf, num_keys + 1);
    }

    // ========================================================================
    // Delete
    // ========================================================================

    /// Delete a key from the tree
    /// Returns KeyNotFound if the key doesn't exist
    pub fn delete(self: *Self, key: []const u8) BTreeError!void {
        const path = try self.findDeletePath(key);
        const leaf_page = path.leaf;

        // Fetch the leaf with exclusive latch
        const frame = self.bp.fetchPage(leaf_page, .exclusive) catch return BTreeError.BufferPoolFull;
        var frame_pinned = true;
        errdefer if (frame_pinned) self.bp.unpinPage(frame, false);

        // Find the key in the leaf
        const search = LeafNode.searchSlot(frame.data, key, self.comparator);
        if (!search.found) {
            self.bp.unpinPage(frame, false);
            frame_pinned = false;
            return BTreeError.KeyNotFound;
        }

        // Remove the entry from the leaf
        const orphaned_chain = try self.deleteLeafEntry(frame.data, search.slot);
        const underfull = storedLeafSpace(frame.data) < leafPagePayloadCapacity(self.page_size) / REBALANCE_OCCUPANCY_DIVISOR;

        self.bp.unpinPage(frame, true);
        frame_pinned = false;

        // Free the overflow chain only once no leaf points at it. If freeing
        // fails part way, the rest of the chain is leaked: unreachable pages
        // that waste space, rather than freed pages a live entry still
        // points at and that a later allocation would hand to a second owner.
        if (orphaned_chain) |chain| {
            self.freeOverflowChain(chain.first_page, chain.page_count) catch {};
        }

        // Only a leaf that has fallen below a third full looks at its
        // siblings. Probing after every delete cost three page fetches, and
        // merging whenever two leaves fitted on one page undid every fresh
        // split on the next delete, only for the next insert to split again.
        //
        // A failed merge is only a missed space-reclamation opportunity: the
        // key has already been removed and the tree remains valid. Keep delete
        // semantics deterministic even under temporary memory or cache pressure.
        if (underfull) self.rebalanceAfterDelete(leaf_page, &path) catch {};
    }

    const MAX_TREE_HEIGHT = 64;

    const DeletePath = struct {
        leaf: PageId,
        ancestors: [MAX_TREE_HEIGHT]PageId,
        len: usize,
    };

    fn findDeletePath(self: *Self, key: []const u8) BTreeError!DeletePath {
        var page_id = self.root_page;
        var path = DeletePath{
            .leaf = NULL_PAGE,
            .ancestors = undefined,
            .len = 0,
        };

        while (true) {
            const frame = self.bp.fetchPage(page_id, .shared) catch return BTreeError.BufferPoolFull;
            defer self.bp.unpinPage(frame, false);

            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            if (header.page_type == .btree_leaf) {
                path.leaf = page_id;
                return path;
            }
            if (header.page_type != .btree_internal) return BTreeError.InvalidPage;
            if (path.len == MAX_TREE_HEIGHT) return BTreeError.InvalidPage;

            path.ancestors[path.len] = page_id;
            path.len += 1;
            page_id = self.findChild(frame.data, key);
        }
    }

    fn internalChildAt(buf: []const u8, index: u16) PageId {
        const num_keys = InternalNode.getNumKeys(buf);
        return if (index < num_keys)
            InternalNode.getChild(buf, index)
        else
            InternalNode.getRightChild(buf);
    }

    fn storedLeafSpace(buf: []const u8) usize {
        var total: usize = 0;
        const count = LeafNode.getNumEntries(buf);
        for (0..count) |i| {
            const entry = LeafNode.getStoredEntry(buf, @intCast(i));
            total += storedLeafEntrySpace(entry.key, entry.value) orelse return std.math.maxInt(usize);
        }
        return total;
    }

    const InternalImage = struct {
        key_data: []u8,
        keys: [][]const u8,
        children: []PageId,
        level: u16,

        fn deinit(self: *InternalImage, allocator: Allocator) void {
            allocator.free(self.children);
            allocator.free(self.keys);
            allocator.free(self.key_data);
        }
    };

    fn copyKeyIntoImage(
        source: []const u8,
        key_data: []u8,
        key_offset: *usize,
        keys: [][]const u8,
        key_index: *usize,
    ) void {
        const copy = key_data[key_offset.*..][0..source.len];
        @memcpy(copy, source);
        keys[key_index.*] = copy;
        key_offset.* += source.len;
        key_index.* += 1;
    }

    fn internalImageWithoutSeparator(
        self: *Self,
        buf: []const u8,
        separator_index: u16,
    ) BTreeError!InternalImage {
        const num_keys = InternalNode.getNumKeys(buf);
        if (separator_index >= num_keys) return BTreeError.InvalidPage;

        const new_key_count = num_keys - 1;
        var key_bytes_len: usize = 0;
        for (0..num_keys) |key_index| {
            if (key_index == separator_index) continue;
            key_bytes_len += InternalNode.getKey(buf, @intCast(key_index)).len;
        }

        const key_data = self.allocator.alloc(u8, key_bytes_len) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(key_data);
        const keys = self.allocator.alloc([]const u8, new_key_count) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(keys);
        const children = self.allocator.alloc(PageId, @as(usize, new_key_count) + 1) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(children);

        var key_offset: usize = 0;
        var key_out: usize = 0;
        for (0..num_keys) |key_index| {
            if (key_index == separator_index) continue;
            copyKeyIntoImage(
                InternalNode.getKey(buf, @intCast(key_index)),
                key_data,
                &key_offset,
                keys,
                &key_out,
            );
        }

        var child_out: usize = 0;
        var child_index: u16 = 0;
        while (child_index <= num_keys) : (child_index += 1) {
            if (child_index == separator_index + 1) continue;
            children[child_out] = internalChildAt(buf, child_index);
            child_out += 1;
        }

        return .{
            .key_data = key_data,
            .keys = keys,
            .children = children,
            .level = InternalNode.getLevel(buf),
        };
    }

    fn internalImageReplacingKey(
        self: *Self,
        buf: []const u8,
        key_index: u16,
        replacement: []const u8,
    ) BTreeError!InternalImage {
        const num_keys = InternalNode.getNumKeys(buf);
        if (key_index >= num_keys) return BTreeError.InvalidPage;

        var key_bytes_len: usize = replacement.len;
        for (0..num_keys) |i| {
            if (i == key_index) continue;
            key_bytes_len += InternalNode.getKey(buf, @intCast(i)).len;
        }

        const key_data = self.allocator.alloc(u8, key_bytes_len) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(key_data);
        const keys = self.allocator.alloc([]const u8, num_keys) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(keys);
        const children = self.allocator.alloc(PageId, @as(usize, num_keys) + 1) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(children);

        var key_offset: usize = 0;
        var key_out: usize = 0;
        for (0..num_keys) |i| {
            const source = if (i == key_index) replacement else InternalNode.getKey(buf, @intCast(i));
            copyKeyIntoImage(source, key_data, &key_offset, keys, &key_out);
        }
        var i: u16 = 0;
        while (i <= num_keys) : (i += 1) {
            children[i] = internalChildAt(buf, i);
        }

        return .{
            .key_data = key_data,
            .keys = keys,
            .children = children,
            .level = InternalNode.getLevel(buf),
        };
    }

    /// Image of an internal node with `key` inserted at `slot` and
    /// `new_child` as the child to its right, as when the child at `slot`
    /// has just split.
    fn internalImageInserting(
        self: *Self,
        buf: []const u8,
        slot: u16,
        key: []const u8,
        new_child: PageId,
    ) BTreeError!InternalImage {
        const num_keys = InternalNode.getNumKeys(buf);
        if (slot > num_keys) return BTreeError.InvalidPage;

        var key_bytes_len: usize = key.len;
        for (0..num_keys) |i| key_bytes_len += InternalNode.getKey(buf, @intCast(i)).len;

        const key_data = self.allocator.alloc(u8, key_bytes_len) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(key_data);
        const keys = self.allocator.alloc([]const u8, @as(usize, num_keys) + 1) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(keys);
        const children = self.allocator.alloc(PageId, @as(usize, num_keys) + 2) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(children);

        var key_offset: usize = 0;
        var key_out: usize = 0;
        var child_out: usize = 0;
        var i: u16 = 0;
        while (i <= num_keys) : (i += 1) {
            children[child_out] = internalChildAt(buf, i);
            child_out += 1;
            if (i == slot) {
                copyKeyIntoImage(key, key_data, &key_offset, keys, &key_out);
                children[child_out] = new_child;
                child_out += 1;
            }
            if (i < num_keys) {
                copyKeyIntoImage(InternalNode.getKey(buf, i), key_data, &key_offset, keys, &key_out);
            }
        }

        return .{
            .key_data = key_data,
            .keys = keys,
            .children = children,
            .level = InternalNode.getLevel(buf),
        };
    }

    fn mergedInternalImage(
        self: *Self,
        left: []const u8,
        separator: []const u8,
        right: []const u8,
    ) BTreeError!InternalImage {
        const left_count = InternalNode.getNumKeys(left);
        const right_count = InternalNode.getNumKeys(right);
        if (InternalNode.getLevel(left) != InternalNode.getLevel(right)) return BTreeError.InvalidPage;

        const total_keys: usize = @as(usize, left_count) + 1 + right_count;
        var key_bytes_len: usize = separator.len;
        for (0..left_count) |i| key_bytes_len += InternalNode.getKey(left, @intCast(i)).len;
        for (0..right_count) |i| key_bytes_len += InternalNode.getKey(right, @intCast(i)).len;

        const key_data = self.allocator.alloc(u8, key_bytes_len) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(key_data);
        const keys = self.allocator.alloc([]const u8, total_keys) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(keys);
        const children = self.allocator.alloc(PageId, total_keys + 1) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(children);

        var key_offset: usize = 0;
        var key_out: usize = 0;
        for (0..left_count) |i| {
            copyKeyIntoImage(InternalNode.getKey(left, @intCast(i)), key_data, &key_offset, keys, &key_out);
        }
        copyKeyIntoImage(separator, key_data, &key_offset, keys, &key_out);
        for (0..right_count) |i| {
            copyKeyIntoImage(InternalNode.getKey(right, @intCast(i)), key_data, &key_offset, keys, &key_out);
        }

        var child_out: usize = 0;
        var i: u16 = 0;
        while (i <= left_count) : (i += 1) {
            children[child_out] = internalChildAt(left, i);
            child_out += 1;
        }
        i = 0;
        while (i <= right_count) : (i += 1) {
            children[child_out] = internalChildAt(right, i);
            child_out += 1;
        }

        return .{
            .key_data = key_data,
            .keys = keys,
            .children = children,
            .level = InternalNode.getLevel(left),
        };
    }

    fn internalImageFits(self: *const Self, image: *const InternalImage) bool {
        return self.internalKeysFit(image.keys);
    }

    fn internalKeysFit(self: *const Self, keys: []const []const u8) bool {
        var required: usize = 0;
        for (keys) |key| {
            required += INTERNAL_SLOT_SIZE + 2 + key.len;
        }
        return required <= @as(usize, self.page_size) - INTERNAL_SLOTS_OFFSET;
    }

    fn storedInternalSpace(buf: []const u8) usize {
        var required: usize = 0;
        const count = InternalNode.getNumKeys(buf);
        for (0..count) |i| {
            required += INTERNAL_SLOT_SIZE + 2 + InternalNode.getKey(buf, @intCast(i)).len;
        }
        return required;
    }

    fn writeInternalParts(
        self: *Self,
        buf: []u8,
        level: u16,
        keys: []const []const u8,
        children: []const PageId,
    ) BTreeError!void {
        InternalNode.init(buf, level);
        // Keys are written in order below a running heap top, so building a
        // node is one pass rather than a scan for the heap top per key.
        var heap_top: usize = self.page_size;
        const slots_end = INTERNAL_SLOTS_OFFSET + keys.len * INTERNAL_SLOT_SIZE;
        for (keys, 0..) |key, i| {
            const key_size = 2 + key.len;
            if (key.len > std.math.maxInt(u16) or heap_top < slots_end + key_size) return BTreeError.PageFull;
            heap_top -= key_size;
            std.mem.writeInt(u16, buf[heap_top..][0..2], @intCast(key.len), .little);
            @memcpy(buf[heap_top + 2 ..][0..key.len], key);
            InternalNode.setSlot(buf, @intCast(i), @intCast(heap_top), children[i]);
            InternalNode.setNumKeys(buf, @intCast(i + 1));
        }
        InternalNode.setRightChild(buf, children[keys.len]);
    }

    fn writeInternalImage(self: *Self, buf: []u8, image: *const InternalImage) BTreeError!void {
        try self.writeInternalParts(buf, image.level, image.keys, image.children);
    }

    fn findInternalChildIndex(buf: []const u8, child_page: PageId) ?u16 {
        const num_keys = InternalNode.getNumKeys(buf);
        var i: u16 = 0;
        while (i <= num_keys) : (i += 1) {
            if (internalChildAt(buf, i) == child_page) return i;
        }
        return null;
    }

    fn collapseRootIfEmpty(self: *Self) BTreeError!bool {
        const root_id = self.root_page;
        const root_frame = self.bp.fetchPage(root_id, .exclusive) catch return BTreeError.BufferPoolFull;
        const header: *const PageHeader = @ptrCast(@alignCast(root_frame.data.ptr));
        if (header.page_type != .btree_internal or InternalNode.getNumKeys(root_frame.data) != 0) {
            self.bp.unpinPage(root_frame, false);
            return false;
        }

        const new_root = InternalNode.getRightChild(root_frame.data);
        if (new_root == NULL_PAGE) {
            self.bp.unpinPage(root_frame, false);
            return BTreeError.InvalidPage;
        }
        self.root_page = new_root;
        self.bp.unpinPage(root_frame, false);

        const freed_root = self.bp.fetchPage(root_id, .exclusive) catch return BTreeError.BufferPoolFull;
        try self.markPageFreeInPlace(freed_root);
        return true;
    }

    fn rebalanceAfterDelete(self: *Self, leaf_page: PageId, path: *const DeletePath) BTreeError!void {
        if (path.len == 0) return;

        const parent_index = path.len - 1;
        const parent_id = path.ancestors[parent_index];
        if (!(try self.tryMergeLeaf(leaf_page, parent_id))) return;

        var node_id = parent_id;
        var ancestor_index = parent_index;
        while (true) {
            if (node_id == self.root_page) {
                _ = try self.collapseRootIfEmpty();
                return;
            }
            if (ancestor_index == 0) return BTreeError.InvalidPage;

            const grandparent_id = path.ancestors[ancestor_index - 1];
            if (!(try self.tryMergeInternal(node_id, grandparent_id))) return;

            node_id = grandparent_id;
            ancestor_index -= 1;
        }
    }

    const LeafImage = struct {
        data: []u8,
        entries: []StoredEntry,

        fn deinit(self: *LeafImage, allocator: Allocator) void {
            allocator.free(self.entries);
            allocator.free(self.data);
        }
    };

    fn combinedLeafImage(self: *Self, left: []const u8, right: []const u8) BTreeError!LeafImage {
        const left_count = LeafNode.getNumEntries(left);
        const right_count = LeafNode.getNumEntries(right);
        const total_count: usize = @as(usize, left_count) + right_count;

        var data_len: usize = 0;
        for (0..left_count) |i| {
            const entry = LeafNode.getStoredEntry(left, @intCast(i));
            data_len += entry.key.len + entry.value.len;
        }
        for (0..right_count) |i| {
            const entry = LeafNode.getStoredEntry(right, @intCast(i));
            data_len += entry.key.len + entry.value.len;
        }

        const data = self.allocator.alloc(u8, data_len) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(data);
        const entries = self.allocator.alloc(StoredEntry, total_count) catch return BTreeError.OutOfMemory;
        errdefer self.allocator.free(entries);

        var data_offset: usize = 0;
        var entry_out: usize = 0;
        for ([_][]const u8{ left, right }) |page_buf| {
            const count = LeafNode.getNumEntries(page_buf);
            for (0..count) |i| {
                const source = LeafNode.getStoredEntry(page_buf, @intCast(i));
                const key_copy = data[data_offset..][0..source.key.len];
                @memcpy(key_copy, source.key);
                data_offset += source.key.len;
                const value_copy = data[data_offset..][0..source.value.len];
                @memcpy(value_copy, source.value);
                data_offset += source.value.len;
                entries[entry_out] = .{
                    .key = key_copy,
                    .value = value_copy,
                    .overflow = source.overflow,
                };
                entry_out += 1;
            }
        }

        return .{ .data = data, .entries = entries };
    }

    fn redistributeLeaves(
        self: *Self,
        parent_frame: *BufferFrame,
        separator_index: u16,
        left_frame: *BufferFrame,
        right_frame: *BufferFrame,
    ) BTreeError!bool {
        var image = try self.combinedLeafImage(left_frame.data, right_frame.data);
        defer image.deinit(self.allocator);
        if (image.entries.len < 2) return false;

        const split_point = try self.chooseLeafSplitPoint(image.entries);
        if (split_point == 0 or split_point >= image.entries.len) return false;

        const new_separator = image.entries[split_point].key;
        var parent_image = try self.internalImageReplacingKey(parent_frame.data, separator_index, new_separator);
        defer parent_image.deinit(self.allocator);
        if (!self.internalImageFits(&parent_image)) return false;

        const left_prev = LeafNode.getPrevLeaf(left_frame.data);
        const right_next = LeafNode.getNextLeaf(right_frame.data);
        LeafNode.init(left_frame.data);
        LeafNode.init(right_frame.data);

        try self.appendLeafEntries(left_frame.data, image.entries[0..split_point]);
        try self.appendLeafEntries(right_frame.data, image.entries[split_point..]);

        LeafNode.setPrevLeaf(left_frame.data, left_prev);
        LeafNode.setNextLeaf(left_frame.data, right_frame.page_id);
        LeafNode.setPrevLeaf(right_frame.data, left_frame.page_id);
        LeafNode.setNextLeaf(right_frame.data, right_next);
        try self.writeInternalImage(parent_frame.data, &parent_image);
        return true;
    }

    /// Called for a leaf that has fallen below a third full. Merge it with an
    /// adjacent sibling when both payloads fit on one page, returning a page
    /// to the freelist; otherwise even out the pair. A pair that can do
    /// neither remains a valid (possibly uneven) pair of leaves.
    fn tryMergeLeaf(self: *Self, leaf_page: PageId, parent_id: PageId) BTreeError!bool {
        const parent_frame = self.bp.fetchPage(parent_id, .exclusive) catch return BTreeError.BufferPoolFull;
        var parent_pinned = true;
        var parent_dirty = false;
        defer if (parent_pinned) self.bp.unpinPage(parent_frame, parent_dirty);

        const parent_header: *const PageHeader = @ptrCast(@alignCast(parent_frame.data.ptr));
        if (parent_header.page_type != .btree_internal) return BTreeError.InvalidPage;

        const num_keys = InternalNode.getNumKeys(parent_frame.data);
        if (num_keys == 0) return false;
        const current_index = findInternalChildIndex(parent_frame.data, leaf_page) orelse return BTreeError.InvalidPage;

        // Prefer the right sibling. If the leaf is already rightmost, merge it
        // into its left sibling instead. In both cases the surviving page is
        // `left_id`, and separator_index names the parent key to remove.
        const separator_index: u16 = if (current_index < num_keys) current_index else current_index - 1;
        const left_id = internalChildAt(parent_frame.data, separator_index);
        const right_id = internalChildAt(parent_frame.data, separator_index + 1);

        const left_frame = self.bp.fetchPage(left_id, .exclusive) catch return BTreeError.BufferPoolFull;
        var left_pinned = true;
        var left_dirty = false;
        defer if (left_pinned) self.bp.unpinPage(left_frame, left_dirty);

        const right_frame = self.bp.fetchPage(right_id, .exclusive) catch return BTreeError.BufferPoolFull;
        var right_pinned = true;
        defer if (right_pinned) self.bp.unpinPage(right_frame, false);

        const left_header: *const PageHeader = @ptrCast(@alignCast(left_frame.data.ptr));
        const right_header: *const PageHeader = @ptrCast(@alignCast(right_frame.data.ptr));
        if (left_header.page_type != .btree_leaf or right_header.page_type != .btree_leaf) return false;

        const combined_space = storedLeafSpace(left_frame.data) + storedLeafSpace(right_frame.data);
        if (combined_space > leafPagePayloadCapacity(self.page_size)) {
            const current_space = if (leaf_page == left_id)
                storedLeafSpace(left_frame.data)
            else
                storedLeafSpace(right_frame.data);
            if (current_space >= leafPagePayloadCapacity(self.page_size) / REBALANCE_OCCUPANCY_DIVISOR) {
                return false;
            }
            if (try self.redistributeLeaves(parent_frame, separator_index, left_frame, right_frame)) {
                self.bp.unpinPage(right_frame, true);
                right_pinned = false;
                self.bp.unpinPage(left_frame, true);
                left_pinned = false;
                self.bp.unpinPage(parent_frame, true);
                parent_pinned = false;
            }
            return false;
        }

        var parent_image = try self.internalImageWithoutSeparator(parent_frame.data, separator_index);
        defer parent_image.deinit(self.allocator);

        const next_id = LeafNode.getNextLeaf(right_frame.data);
        var next_frame: ?*BufferFrame = null;
        if (next_id != NULL_PAGE) {
            next_frame = self.bp.fetchPage(next_id, .exclusive) catch return BTreeError.BufferPoolFull;
        }
        defer if (next_frame) |frame| self.bp.unpinPage(frame, false);

        const right_count = LeafNode.getNumEntries(right_frame.data);
        var heap_top = leafHeapTop(left_frame.data, self.page_size);
        for (0..right_count) |right_index| {
            const entry = LeafNode.getStoredEntry(right_frame.data, @intCast(right_index));
            heap_top = try writeLeafEntryBelow(
                left_frame.data,
                heap_top,
                LeafNode.getNumEntries(left_frame.data),
                entry.key,
                entry.value,
                entry.overflow,
            );
        }
        LeafNode.setNextLeaf(left_frame.data, next_id);
        if (next_frame) |frame| {
            LeafNode.setPrevLeaf(frame.data, left_id);
            self.bp.unpinPage(frame, true);
            next_frame = null;
        }
        left_dirty = true;

        try self.writeInternalImage(parent_frame.data, &parent_image);
        parent_dirty = true;

        self.bp.unpinPage(right_frame, false);
        right_pinned = false;
        self.bp.unpinPage(left_frame, true);
        left_pinned = false;
        self.bp.unpinPage(parent_frame, true);
        parent_pinned = false;

        const freed_right = self.bp.fetchPage(right_id, .exclusive) catch return BTreeError.BufferPoolFull;
        try self.markPageFreeInPlace(freed_right);
        return true;
    }

    fn tryMergeInternal(self: *Self, node_page: PageId, grandparent_id: PageId) BTreeError!bool {
        const grandparent_frame = self.bp.fetchPage(grandparent_id, .exclusive) catch return BTreeError.BufferPoolFull;
        var grandparent_pinned = true;
        var grandparent_dirty = false;
        defer if (grandparent_pinned) self.bp.unpinPage(grandparent_frame, grandparent_dirty);

        const grandparent_header: *const PageHeader = @ptrCast(@alignCast(grandparent_frame.data.ptr));
        if (grandparent_header.page_type != .btree_internal) return BTreeError.InvalidPage;

        const num_keys = InternalNode.getNumKeys(grandparent_frame.data);
        if (num_keys == 0) return false;
        const current_index = findInternalChildIndex(grandparent_frame.data, node_page) orelse return BTreeError.InvalidPage;
        const separator_index: u16 = if (current_index < num_keys) current_index else current_index - 1;
        const left_id = internalChildAt(grandparent_frame.data, separator_index);
        const right_id = internalChildAt(grandparent_frame.data, separator_index + 1);

        const left_frame = self.bp.fetchPage(left_id, .exclusive) catch return BTreeError.BufferPoolFull;
        var left_pinned = true;
        defer if (left_pinned) self.bp.unpinPage(left_frame, false);
        const right_frame = self.bp.fetchPage(right_id, .exclusive) catch return BTreeError.BufferPoolFull;
        var right_pinned = true;
        defer if (right_pinned) self.bp.unpinPage(right_frame, false);

        const left_header: *const PageHeader = @ptrCast(@alignCast(left_frame.data.ptr));
        const right_header: *const PageHeader = @ptrCast(@alignCast(right_frame.data.ptr));
        if (left_header.page_type != .btree_internal or right_header.page_type != .btree_internal) return false;

        var merged_image = try self.mergedInternalImage(
            left_frame.data,
            InternalNode.getKey(grandparent_frame.data, separator_index),
            right_frame.data,
        );
        defer merged_image.deinit(self.allocator);
        if (!self.internalImageFits(&merged_image)) {
            const current_space = if (node_page == left_id)
                storedInternalSpace(left_frame.data)
            else
                storedInternalSpace(right_frame.data);
            const capacity = @as(usize, self.page_size) - INTERNAL_SLOTS_OFFSET;
            if (current_space >= capacity / REBALANCE_OCCUPANCY_DIVISOR) return false;

            const promotion_index = self.chooseInternalPromotion(merged_image.keys) orelse return false;
            const promoted_key = merged_image.keys[promotion_index];
            var grandparent_image = try self.internalImageReplacingKey(
                grandparent_frame.data,
                separator_index,
                promoted_key,
            );
            defer grandparent_image.deinit(self.allocator);
            if (!self.internalImageFits(&grandparent_image)) return false;

            try self.writeInternalParts(
                left_frame.data,
                merged_image.level,
                merged_image.keys[0..promotion_index],
                merged_image.children[0 .. promotion_index + 1],
            );
            try self.writeInternalParts(
                right_frame.data,
                merged_image.level,
                merged_image.keys[promotion_index + 1 ..],
                merged_image.children[promotion_index + 1 ..],
            );
            try self.writeInternalImage(grandparent_frame.data, &grandparent_image);

            self.bp.unpinPage(right_frame, true);
            right_pinned = false;
            self.bp.unpinPage(left_frame, true);
            left_pinned = false;
            self.bp.unpinPage(grandparent_frame, true);
            grandparent_pinned = false;
            return false;
        }

        var grandparent_image = try self.internalImageWithoutSeparator(grandparent_frame.data, separator_index);
        defer grandparent_image.deinit(self.allocator);

        try self.writeInternalImage(left_frame.data, &merged_image);
        try self.writeInternalImage(grandparent_frame.data, &grandparent_image);
        grandparent_dirty = true;

        self.bp.unpinPage(right_frame, false);
        right_pinned = false;
        self.bp.unpinPage(left_frame, true);
        left_pinned = false;
        self.bp.unpinPage(grandparent_frame, true);
        grandparent_pinned = false;

        const freed_right = self.bp.fetchPage(right_id, .exclusive) catch return BTreeError.BufferPoolFull;
        try self.markPageFreeInPlace(freed_right);
        return true;
    }

    /// Choose the key to promote when an internal node splits so that both
    /// halves fit on a page and their byte sizes are as even as possible.
    /// Returns null when no such key exists. Both halves keep at least one
    /// key.
    fn chooseInternalPromotion(self: *const Self, keys: []const []const u8) ?usize {
        if (keys.len < 3) return null;

        const capacity = @as(usize, self.page_size) - INTERNAL_SLOTS_OFFSET;
        var total: usize = 0;
        for (keys) |key| total += internalEntrySpace(key);

        var best_index: ?usize = null;
        var best_imbalance: usize = std.math.maxInt(usize);
        var left_space: usize = internalEntrySpace(keys[0]);
        var promotion_index: usize = 1;
        while (promotion_index + 1 < keys.len) : (promotion_index += 1) {
            const promoted_space = internalEntrySpace(keys[promotion_index]);
            const right_space = total - left_space - promoted_space;
            if (left_space <= capacity and right_space <= capacity) {
                const imbalance = if (left_space >= right_space)
                    left_space - right_space
                else
                    right_space - left_space;
                if (imbalance < best_imbalance) {
                    best_imbalance = imbalance;
                    best_index = promotion_index;
                }
            }
            left_space += promoted_space;
        }
        return best_index;
    }

    fn internalEntrySpace(key: []const u8) usize {
        return INTERNAL_SLOT_SIZE + 2 + key.len;
    }

    /// Remove an entry from a leaf node and compact surviving entries.
    /// Remove the entry at `slot` from a leaf, in place. Whatever lies below
    /// it in the entry heap moves up by its size, so the heap stays
    /// contiguous (the layout every reader, 0.16.0 included, relies on), and
    /// its slot is removed. No allocation, and one pass over the slots.
    ///
    /// If its value lived in an overflow chain, the chain is returned for
    /// the caller to free once the leaf change is in place; it is not freed
    /// here.
    fn deleteLeafEntry(self: *Self, buf: []u8, slot: u16) BTreeError!?OverflowChain {
        const num_entries = LeafNode.getNumEntries(buf);
        const stored = LeafNode.getStoredEntry(buf, slot);

        // Parse the descriptor while it is still on the page. A corrupt one
        // fails the delete before anything changes.
        var orphaned_chain: ?OverflowChain = null;
        if (stored.overflow) {
            const desc = try parseOverflowDescriptor(stored.value);
            if (desc.page_count > 0) {
                orphaned_chain = .{ .first_page = desc.first_page, .page_count = desc.page_count };
            }
        }

        const offset: usize = LeafNode.getEntryOffset(buf, slot);
        const size: usize = 4 + stored.key.len + stored.value.len;
        const heap_top = leafHeapTop(buf, self.page_size);
        if (offset < heap_top or offset + size > self.page_size) return BTreeError.InvalidPage;

        if (offset > heap_top) {
            std.mem.copyBackwards(u8, buf[heap_top + size .. offset + size], buf[heap_top..offset]);
        }
        for (0..num_entries) |i| {
            const entry_offset = LeafNode.getEntryOffset(buf, @intCast(i));
            if (entry_offset < offset) LeafNode.setEntryOffset(buf, @intCast(i), @intCast(entry_offset + size));
        }

        const slots_start = LEAF_SLOTS_OFFSET + @as(usize, slot) * LEAF_SLOT_SIZE;
        const slots_end = LEAF_SLOTS_OFFSET + @as(usize, num_entries) * LEAF_SLOT_SIZE;
        std.mem.copyForwards(u8, buf[slots_start .. slots_end - LEAF_SLOT_SIZE], buf[slots_start + LEAF_SLOT_SIZE .. slots_end]);
        LeafNode.setNumEntries(buf, num_entries - 1);
        return orphaned_chain;
    }

    // ========================================================================
    // Range Scan
    // ========================================================================

    /// How a tree uses its pages, from one walk of every page.
    pub const SpaceStats = struct {
        leaf_pages: u64 = 0,
        internal_pages: u64 = 0,
        overflow_pages: u64 = 0,
        entries: u64 = 0,
        key_bytes: u64 = 0,
        /// Value bytes on leaf pages (an overflowed value's descriptor).
        value_bytes: u64 = 0,
        /// Bytes a leaf can hold for slots and entries, summed over leaves.
        leaf_capacity: u64 = 0,
        /// Bytes of that taken by slots, entry framing, keys and values.
        leaf_used: u64 = 0,
        internal_capacity: u64 = 0,
        internal_used: u64 = 0,
        height: u32 = 0,

        pub fn pages(self: SpaceStats) u64 {
            return self.leaf_pages + self.internal_pages + self.overflow_pages;
        }

        /// Fraction of leaf space in use, 0..1.
        pub fn leafFill(self: SpaceStats) f64 {
            if (self.leaf_capacity == 0) return 0;
            return @as(f64, @floatFromInt(self.leaf_used)) / @as(f64, @floatFromInt(self.leaf_capacity));
        }

        pub fn internalFill(self: SpaceStats) f64 {
            if (self.internal_capacity == 0) return 0;
            return @as(f64, @floatFromInt(self.internal_used)) / @as(f64, @floatFromInt(self.internal_capacity));
        }
    };

    /// Walk every page of the tree and report how full it is. Reads only;
    /// cost is one fetch per page, so it is for tools and reports, not for
    /// anything on a request path.
    pub fn spaceStats(self: *Self) BTreeError!SpaceStats {
        var stats = SpaceStats{};
        try self.addSpaceStats(self.root_page, 1, &stats);
        return stats;
    }

    fn addSpaceStats(self: *Self, page_id: PageId, depth: u32, stats: *SpaceStats) BTreeError!void {
        if (depth > MAX_TREE_HEIGHT) return BTreeError.InvalidPage;
        if (depth > stats.height) stats.height = depth;
        const frame = self.bp.fetchPage(page_id, .shared) catch return BTreeError.BufferPoolFull;
        defer self.bp.unpinPage(frame, false);
        const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
        switch (header.page_type) {
            .btree_leaf => {
                stats.leaf_pages += 1;
                stats.leaf_capacity += leafPagePayloadCapacity(self.page_size);
                const count = LeafNode.getNumEntries(frame.data);
                for (0..count) |i| {
                    const entry = LeafNode.getStoredEntry(frame.data, @intCast(i));
                    stats.entries += 1;
                    stats.key_bytes += entry.key.len;
                    stats.value_bytes += entry.value.len;
                    stats.leaf_used += LEAF_SLOT_SIZE + 4 + entry.key.len + entry.value.len;
                    if (entry.overflow) {
                        const desc = try parseOverflowDescriptor(entry.value);
                        stats.overflow_pages += desc.page_count;
                    }
                }
            },
            .btree_internal => {
                stats.internal_pages += 1;
                stats.internal_capacity += @as(usize, self.page_size) - INTERNAL_SLOTS_OFFSET;
                stats.internal_used += storedInternalSpace(frame.data);
                const num_keys = InternalNode.getNumKeys(frame.data);
                var i: u16 = 0;
                while (i <= num_keys) : (i += 1) {
                    try self.addSpaceStats(internalChildAt(frame.data, i), depth + 1, stats);
                }
            },
            else => return BTreeError.InvalidPage,
        }
    }

    /// What a page is to the tree that owns it.
    pub const PageKind = enum { internal, leaf, overflow };

    /// Call `visitor.visit(page_id, kind)` once for every page the tree owns:
    /// its internal pages, its leaves, and every page of every overflow chain
    /// a leaf points to. Reads only.
    ///
    /// Every page is checked to be the kind its parent says it is, and every
    /// overflow chain to be as long as its descriptor says, so a walk that
    /// meets a page another structure owns, or a freed page, fails with
    /// `InvalidPage` rather than reporting it as the tree's. `visit` returns
    /// a `BTreeError`; an error ends the walk and is returned as it is.
    pub fn forEachPage(self: *Self, visitor: anytype) BTreeError!void {
        try self.visitPages(self.root_page, 1, visitor);
    }

    fn visitPages(self: *Self, page_id: PageId, depth: u32, visitor: anytype) BTreeError!void {
        if (depth > MAX_TREE_HEIGHT) return BTreeError.InvalidPage;
        if (page_id == NULL_PAGE) return BTreeError.InvalidPage;
        const frame = self.bp.fetchPage(page_id, .shared) catch return BTreeError.BufferPoolFull;
        defer self.bp.unpinPage(frame, false);
        const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
        switch (header.page_type) {
            .btree_leaf => {
                try visitor.visit(page_id, .leaf);
                const count = LeafNode.getNumEntries(frame.data);
                for (0..count) |i| {
                    const entry = LeafNode.getStoredEntry(frame.data, @intCast(i));
                    if (!entry.overflow) continue;
                    const desc = try parseOverflowDescriptor(entry.value);
                    try self.visitOverflowChain(desc.first_page, desc.page_count, visitor);
                }
            },
            .btree_internal => {
                try visitor.visit(page_id, .internal);
                const num_keys = InternalNode.getNumKeys(frame.data);
                var i: u16 = 0;
                while (i <= num_keys) : (i += 1) {
                    try self.visitPages(internalChildAt(frame.data, i), depth + 1, visitor);
                }
            },
            else => return BTreeError.InvalidPage,
        }
    }

    fn visitOverflowChain(self: *Self, first_page: PageId, page_count: u32, visitor: anytype) BTreeError!void {
        var page_id = first_page;
        var seen: u32 = 0;
        while (seen < page_count) : (seen += 1) {
            if (page_id == NULL_PAGE) return BTreeError.InvalidPage;
            const frame = (if (self.cold_overflow_reads)
                self.bp.fetchPageCold(page_id, .shared)
            else
                self.bp.fetchPage(page_id, .shared)) catch return BTreeError.BufferPoolFull;
            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            const magic = std.mem.readInt(u32, frame.data[@sizeOf(PageHeader)..][0..4], .little);
            const next_page = std.mem.readInt(u32, frame.data[@sizeOf(PageHeader) + 4 ..][0..4], .little);
            const is_overflow = header.page_type == .overflow and magic == OVERFLOW_PAGE_MAGIC;
            self.bp.unpinPage(frame, false);
            if (!is_overflow) return BTreeError.InvalidPage;
            try visitor.visit(page_id, .overflow);
            page_id = next_page;
        }
        if (page_id != NULL_PAGE) return BTreeError.InvalidPage;
    }

    /// Create an iterator for range scanning
    pub fn range(self: *Self, start_key: ?[]const u8, end_key: ?[]const u8) BTreeError!Iterator {
        // Find the starting leaf
        const leaf_page = if (start_key) |key|
            try self.findLeafForKey(key)
        else
            try self.findFirstLeaf();

        const frame = self.bp.fetchPage(leaf_page, .shared) catch return BTreeError.BufferPoolFull;

        // Find starting slot
        const start_slot: u16 = if (start_key) |key| blk: {
            const result = LeafNode.searchSlot(frame.data, key, self.comparator);
            break :blk result.slot;
        } else 0;

        return Iterator{
            .tree = self,
            .current_frame = frame,
            .current_slot = start_slot,
            .end_key = end_key,
            .scratch_value = null,
        };
    }

    /// Iterate the keys in [start_key, end_key) from the last down.
    ///
    /// Every key in the leaves before the one `end_key` leads to is below
    /// it, so the walk starts at that leaf, below `end_key`'s slot, and
    /// follows the links each leaf keeps to the one before it.
    pub fn rangeBackward(self: *Self, start_key: ?[]const u8, end_key: []const u8) BTreeError!BackwardIterator {
        const leaf_page = try self.findLeafForKey(end_key);
        const frame = self.bp.fetchPage(leaf_page, .shared) catch return BTreeError.BufferPoolFull;
        const result = LeafNode.searchSlot(frame.data, end_key, self.comparator);
        return .{
            .tree = self,
            .current_frame = frame,
            .remaining = result.slot,
            .start_key = start_key,
            .scratch_value = null,
        };
    }

    fn findLeafForKey(self: *Self, key: []const u8) BTreeError!PageId {
        var page_id = self.root_page;

        while (true) {
            const frame = self.bp.fetchPage(page_id, .shared) catch return BTreeError.BufferPoolFull;
            defer self.bp.unpinPage(frame, false);

            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            if (header.page_type == .btree_leaf) {
                return page_id;
            }

            page_id = self.findChild(frame.data, key);
        }
    }

    fn findFirstLeaf(self: *Self) BTreeError!PageId {
        var page_id = self.root_page;

        while (true) {
            const frame = self.bp.fetchPage(page_id, .shared) catch return BTreeError.BufferPoolFull;
            defer self.bp.unpinPage(frame, false);

            const header: *const PageHeader = @ptrCast(@alignCast(frame.data.ptr));
            if (header.page_type == .btree_leaf) {
                return page_id;
            }

            // Go to leftmost child
            if (InternalNode.getNumKeys(frame.data) > 0) {
                page_id = InternalNode.getChild(frame.data, 0);
            } else {
                page_id = InternalNode.getRightChild(frame.data);
            }
        }
    }

    /// Iterator for range scans
    pub const Iterator = struct {
        tree: *BTree,
        current_frame: ?*BufferFrame,
        current_slot: u16,
        end_key: ?[]const u8,
        scratch_value: ?[]u8,

        /// Get the next key-value pair
        pub fn next(self: *Iterator) BTreeError!?Entry {
            if (self.scratch_value) |scratch| {
                self.tree.allocator.free(scratch);
                self.scratch_value = null;
            }

            const frame = self.current_frame orelse return null;

            const num_entries = LeafNode.getNumEntries(frame.data);

            // Check if we've exhausted current page
            if (self.current_slot >= num_entries) {
                // Move to next leaf
                const next_page = LeafNode.getNextLeaf(frame.data);
                self.tree.bp.unpinPage(frame, false);
                self.current_frame = null;

                if (next_page == NULL_PAGE) {
                    return null;
                }

                self.current_frame = self.tree.bp.fetchPage(next_page, .shared) catch return BTreeError.BufferPoolFull;
                self.current_slot = 0;
                return self.next();
            }

            const stored_entry = LeafNode.getStoredEntry(frame.data, self.current_slot);

            // Check end key
            if (self.end_key) |end| {
                if (self.tree.comparator(stored_entry.key, end) != .lt) {
                    self.tree.bp.unpinPage(frame, false);
                    self.current_frame = null;
                    return null;
                }
            }

            self.current_slot += 1;
            if (stored_entry.overflow) {
                const materialized = try self.tree.materializeStoredValue(.{
                    .value = stored_entry.value,
                    .overflow = true,
                });
                self.scratch_value = materialized;
                return .{
                    .key = stored_entry.key,
                    .value = materialized,
                };
            }

            return .{
                .key = stored_entry.key,
                .value = stored_entry.value,
            };
        }

        /// Reposition the iterator to the first entry >= key.
        /// Optimized for forward seeks: if key is on the current leaf page,
        /// avoids root-to-leaf traversal entirely.
        pub fn seekForward(self: *Iterator, key: []const u8) BTreeError!void {
            if (self.current_frame) |frame| {
                // Fast path: check if key is within current leaf's range
                const num_entries = LeafNode.getNumEntries(frame.data);
                if (num_entries > 0) {
                    const last_key = LeafNode.getKey(frame.data, num_entries - 1);
                    if (self.tree.comparator(key, last_key) != .gt) {
                        // Key is within this page - binary search for slot
                        const result = LeafNode.searchSlot(frame.data, key, self.tree.comparator);
                        self.current_slot = result.slot;
                        return;
                    }
                }
                // Key is beyond current page - unpin and do full traversal
                self.tree.bp.unpinPage(frame, false);
                self.current_frame = null;
            }

            // Fall back to full tree traversal
            const leaf_page = try self.tree.findLeafForKey(key);
            const new_frame = self.tree.bp.fetchPage(leaf_page, .shared) catch return BTreeError.BufferPoolFull;
            const result = LeafNode.searchSlot(new_frame.data, key, self.tree.comparator);
            self.current_frame = new_frame;
            self.current_slot = result.slot;
        }

        /// Clean up the iterator
        pub fn deinit(self: *Iterator) void {
            if (self.scratch_value) |scratch| {
                self.tree.allocator.free(scratch);
                self.scratch_value = null;
            }
            if (self.current_frame) |frame| {
                self.tree.bp.unpinPage(frame, false);
                self.current_frame = null;
            }
        }
    };

    /// Iterator over a range from its last key down (`rangeBackward`).
    pub const BackwardIterator = struct {
        tree: *BTree,
        current_frame: ?*BufferFrame,
        /// The entries of the current leaf not yet returned: slots below this.
        remaining: u16,
        start_key: ?[]const u8,
        scratch_value: ?[]u8,

        /// Get the previous key-value pair
        pub fn next(self: *BackwardIterator) BTreeError!?Entry {
            if (self.scratch_value) |scratch| {
                self.tree.allocator.free(scratch);
                self.scratch_value = null;
            }
            while (true) {
                const frame = self.current_frame orelse return null;
                if (self.remaining == 0) {
                    const prev_page = LeafNode.getPrevLeaf(frame.data);
                    self.tree.bp.unpinPage(frame, false);
                    self.current_frame = null;
                    if (prev_page == NULL_PAGE) return null;
                    const prev = self.tree.bp.fetchPage(prev_page, .shared) catch return BTreeError.BufferPoolFull;
                    self.current_frame = prev;
                    const header: *const PageHeader = @ptrCast(@alignCast(prev.data.ptr));
                    if (header.page_type != .btree_leaf) return BTreeError.InvalidPage;
                    self.remaining = LeafNode.getNumEntries(prev.data);
                    continue;
                }
                self.remaining -= 1;
                const stored_entry = LeafNode.getStoredEntry(frame.data, self.remaining);
                if (self.start_key) |start| {
                    if (self.tree.comparator(stored_entry.key, start) == .lt) {
                        self.tree.bp.unpinPage(frame, false);
                        self.current_frame = null;
                        return null;
                    }
                }
                if (stored_entry.overflow) {
                    const materialized = try self.tree.materializeStoredValue(.{
                        .value = stored_entry.value,
                        .overflow = true,
                    });
                    self.scratch_value = materialized;
                    return .{ .key = stored_entry.key, .value = materialized };
                }
                return .{ .key = stored_entry.key, .value = stored_entry.value };
            }
        }

        pub fn deinit(self: *BackwardIterator) void {
            if (self.scratch_value) |scratch| {
                self.tree.allocator.free(scratch);
                self.scratch_value = null;
            }
            if (self.current_frame) |frame| {
                self.tree.bp.unpinPage(frame, false);
                self.current_frame = null;
            }
        }
    };
};

// ============================================================================
// Tests
// ============================================================================

test "btree create empty" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_create.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    const tree = try BTree.init(allocator, &bp);
    _ = tree;
}

test "btree insert and get" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_insert.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    // Insert a key-value pair
    try tree.insert("hello", "world");

    // Look it up
    const value = try tree.get("hello");
    try std.testing.expect(value != null);
    defer if (value) |owned| tree.freeValue(owned);
    try std.testing.expectEqualStrings("world", value.?);

    // Look up non-existent key
    const missing = try tree.get("missing");
    try std.testing.expect(missing == null);
}

test "btree get returns owned value outside page buffer" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_owned_get.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    try tree.insert("key", "value");

    const value = (try tree.get("key")).?;
    defer tree.freeValue(value);

    const leaf_page = try tree.findLeafForKey("key");
    const frame = try bp.fetchPage(leaf_page, .shared);
    defer bp.unpinPage(frame, false);

    const page_start = @intFromPtr(frame.data.ptr);
    const page_end = page_start + frame.data.len;
    const value_start = @intFromPtr(value.ptr);

    try std.testing.expect(value_start < page_start or value_start >= page_end);
    try std.testing.expectEqualStrings("value", value);
}

test "btree multiple inserts" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_multi.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    // Insert multiple key-value pairs
    try tree.insert("apple", "red");
    try tree.insert("banana", "yellow");
    try tree.insert("cherry", "red");
    try tree.insert("date", "brown");

    // Verify all
    const apple = (try tree.get("apple")).?;
    defer tree.freeValue(apple);
    try std.testing.expectEqualStrings("red", apple);

    const banana = (try tree.get("banana")).?;
    defer tree.freeValue(banana);
    try std.testing.expectEqualStrings("yellow", banana);

    const cherry = (try tree.get("cherry")).?;
    defer tree.freeValue(cherry);
    try std.testing.expectEqualStrings("red", cherry);

    const date = (try tree.get("date")).?;
    defer tree.freeValue(date);
    try std.testing.expectEqualStrings("brown", date);
}

test "btree duplicate key error" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_dup.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    try tree.insert("key", "value1");
    try std.testing.expectError(BTreeError.DuplicateKey, tree.insert("key", "value2"));
}

test "btree range scan" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_range.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    try tree.insert("a", "1");
    try tree.insert("b", "2");
    try tree.insert("c", "3");
    try tree.insert("d", "4");

    // Scan all
    var iter = try tree.range(null, null);
    defer iter.deinit();

    var count: usize = 0;
    while (try iter.next()) |_| {
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 4), count);
}

test "btree leaf split" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_split.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    // Insert enough keys to trigger a split
    // With 4KB pages, we can fit ~100-200 small entries before split
    var buf: [32]u8 = undefined;
    for (0..100) |i| {
        const key = std.fmt.bufPrint(&buf, "key{d:05}", .{i}) catch unreachable;
        try tree.insert(key, "value");
    }

    // Verify all keys still accessible
    for (0..100) |i| {
        const key = std.fmt.bufPrint(&buf, "key{d:05}", .{i}) catch unreachable;
        const val = try tree.get(key);
        try std.testing.expect(val != null);
        if (val) |owned| tree.freeValue(owned);
    }
}

test "btree delete merges leaves and returns pages to freelist" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_delete_merge.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    const value = [_]u8{'v'} ** 96;

    var key_buf: [32]u8 = undefined;
    for (0..160) |i| {
        const key = std.fmt.bufPrint(&key_buf, "key{d:05}", .{i}) catch unreachable;
        try tree.insert(key, &value);
    }

    const page_count_before: u32 = @intCast((try pm.file.size()) / pm.getPageSize());
    try std.testing.expect(page_count_before > 2);

    for (0..150) |i| {
        const key = std.fmt.bufPrint(&key_buf, "key{d:05}", .{i}) catch unreachable;
        try tree.delete(key);
    }

    // Freed pages join the freelist at the next flush; until then they are
    // held for reuse.
    try std.testing.expect(pm.freelistHeadAfterFlush() != NULL_PAGE);

    var iter = try tree.range(null, null);
    defer iter.deinit();
    var remaining: usize = 0;
    while (try iter.next()) |entry| {
        const expected = std.fmt.bufPrint(&key_buf, "key{d:05}", .{150 + remaining}) catch unreachable;
        try std.testing.expectEqualStrings(expected, entry.key);
        try std.testing.expectEqualSlices(u8, &value, entry.value);
        remaining += 1;
    }
    try std.testing.expectEqual(@as(usize, 10), remaining);

    // New allocations consume reclaimed pages before extending the file.
    const reused_page = try pm.allocatePage();
    try std.testing.expect(reused_page < page_count_before);
    try std.testing.expectEqual(@as(u64, page_count_before) * pm.getPageSize(), try pm.file.size());
    try pm.freePage(reused_page);
}

test "btree delete merges internal levels and collapses a deep root" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_delete_internal_merge.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 1024 * 1024);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var key_buf: [400]u8 = undefined;

    for (0..240) |i| {
        @memset(&key_buf, 'x');
        _ = std.fmt.bufPrint(&key_buf, "key{d:05}-", .{i}) catch unreachable;
        try tree.insert(&key_buf, "value");
    }

    const deep_root = tree.getRootPage();
    const root_frame = try bp.fetchPage(deep_root, .shared);
    const root_header: *const PageHeader = @ptrCast(@alignCast(root_frame.data.ptr));
    try std.testing.expectEqual(PageType.btree_internal, root_header.page_type);
    try std.testing.expect(InternalNode.getLevel(root_frame.data) >= 2);
    bp.unpinPage(root_frame, false);

    for (0..232) |i| {
        @memset(&key_buf, 'x');
        _ = std.fmt.bufPrint(&key_buf, "key{d:05}-", .{i}) catch unreachable;
        try tree.delete(&key_buf);
    }

    const collapsed_root = tree.getRootPage();
    try std.testing.expect(collapsed_root != deep_root);
    const collapsed_frame = try bp.fetchPage(collapsed_root, .shared);
    const collapsed_header: *const PageHeader = @ptrCast(@alignCast(collapsed_frame.data.ptr));
    try std.testing.expectEqual(PageType.btree_leaf, collapsed_header.page_type);
    bp.unpinPage(collapsed_frame, false);

    var iter = try tree.range(null, null);
    defer iter.deinit();
    var remaining: usize = 0;
    while (try iter.next()) |entry| {
        @memset(&key_buf, 'x');
        _ = std.fmt.bufPrint(&key_buf, "key{d:05}-", .{232 + remaining}) catch unreachable;
        try std.testing.expectEqualSlices(u8, &key_buf, entry.key);
        try std.testing.expectEqualStrings("value", entry.value);
        remaining += 1;
    }
    try std.testing.expectEqual(@as(usize, 8), remaining);
}

test "btree leaf split accounts for variable-sized entries" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_variable_split.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    const small_value = [_]u8{'s'} ** 20;
    const large_value = [_]u8{'l'} ** 3600;

    var key_buf: [16]u8 = undefined;
    for (0..127) |i| {
        const key = std.fmt.bufPrint(&key_buf, "m{d:05}", .{i}) catch unreachable;
        try tree.insert(key, &small_value);
    }

    try tree.insert("a-large", &large_value);

    const large_read = (try tree.get("a-large")).?;
    defer tree.freeValue(large_read);
    try std.testing.expectEqualSlices(u8, &large_value, large_read);

    for (0..127) |i| {
        const key = std.fmt.bufPrint(&key_buf, "m{d:05}", .{i}) catch unreachable;
        const small_read = (try tree.get(key)).?;
        defer tree.freeValue(small_read);
        try std.testing.expectEqualSlices(u8, &small_value, small_read);
    }
}

test "btree uses overflow for large inline-capable values to preserve split boundaries" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_large_inline_split_boundary.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true, .page_size = 4096 });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    const left = [_]u8{'l'} ** 1500;
    const middle = [_]u8{'m'} ** 3000;
    const right = [_]u8{'r'} ** 1494;

    try tree.insert("a", &left);
    try tree.insert("c", &right);
    try tree.insert("b", &middle);

    const got_left = (try tree.get("a")).?;
    defer tree.freeValue(got_left);
    try std.testing.expectEqualSlices(u8, &left, got_left);

    const got_middle = (try tree.get("b")).?;
    defer tree.freeValue(got_middle);
    try std.testing.expectEqualSlices(u8, &middle, got_middle);

    const got_right = (try tree.get("c")).?;
    defer tree.freeValue(got_right);
    try std.testing.expectEqualSlices(u8, &right, got_right);
}

test "btree overflow values round-trip, scan, delete, and reinsert" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_overflow_values.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true, .page_size = 4096 });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 16 * 1024 * 1024);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    const small = "inline-value";
    const medium = try allocator.alloc(u8, 100 * 1024);
    defer allocator.free(medium);
    @memset(medium, 'm');
    const large = try allocator.alloc(u8, 1024 * 1024);
    defer allocator.free(large);
    @memset(large, 'l');

    try tree.insert("a-inline", small);
    try tree.insert("b-100kb", medium);
    try tree.insert("c-1mb", large);

    const got_small = (try tree.get("a-inline")).?;
    defer tree.freeValue(got_small);
    try std.testing.expectEqualStrings(small, got_small);

    const got_medium = (try tree.get("b-100kb")).?;
    defer tree.freeValue(got_medium);
    try std.testing.expectEqualSlices(u8, medium, got_medium);

    const got_large = (try tree.get("c-1mb")).?;
    defer tree.freeValue(got_large);
    try std.testing.expectEqualSlices(u8, large, got_large);

    var iter = try tree.range(null, null);
    defer iter.deinit();
    var seen: usize = 0;
    while (try iter.next()) |entry| {
        if (std.mem.eql(u8, entry.key, "a-inline")) {
            try std.testing.expectEqualStrings(small, entry.value);
        } else if (std.mem.eql(u8, entry.key, "b-100kb")) {
            try std.testing.expectEqualSlices(u8, medium, entry.value);
        } else if (std.mem.eql(u8, entry.key, "c-1mb")) {
            try std.testing.expectEqualSlices(u8, large, entry.value);
        }
        seen += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), seen);

    try tree.delete("b-100kb");
    try std.testing.expect((try tree.get("b-100kb")) == null);
    try tree.insert("b-100kb", small);
    const got_reinsert = (try tree.get("b-100kb")).?;
    defer tree.freeValue(got_reinsert);
    try std.testing.expectEqualStrings(small, got_reinsert);

    try std.testing.expect(!tree.canFitLeafEntry("too-big", MAX_VALUE_SIZE + 1));
}

test "btree delete single key" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_delete.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    // Insert keys
    try tree.insert("key1", "value1");
    try tree.insert("key2", "value2");
    try tree.insert("key3", "value3");

    // Verify key2 exists
    const val = try tree.get("key2");
    try std.testing.expect(val != null);
    if (val) |owned| tree.freeValue(owned);

    // Delete key2
    try tree.delete("key2");

    // Verify key2 no longer exists
    const val_after = try tree.get("key2");
    try std.testing.expect(val_after == null);

    // Verify other keys still exist
    try std.testing.expect(try tree.contains("key1"));
    try std.testing.expect(try tree.contains("key3"));
}

test "btree delete non-existent key" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_delete_notfound.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    // Insert a key
    try tree.insert("key1", "value1");

    // Try to delete non-existent key
    try std.testing.expectError(BTreeError.KeyNotFound, tree.delete("nonexistent"));

    // Original key should still exist
    try std.testing.expect(try tree.contains("key1"));
}

test "btree delete multiple keys" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_delete_multi.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    // Insert 20 keys
    var buf: [32]u8 = undefined;
    for (0..20) |i| {
        const key = std.fmt.bufPrint(&buf, "key{d:03}", .{i}) catch unreachable;
        try tree.insert(key, "value");
    }

    // Delete every other key
    for (0..10) |i| {
        const key = std.fmt.bufPrint(&buf, "key{d:03}", .{i * 2}) catch unreachable;
        try tree.delete(key);
    }

    // Verify deleted keys are gone
    for (0..10) |i| {
        const key = std.fmt.bufPrint(&buf, "key{d:03}", .{i * 2}) catch unreachable;
        const val = try tree.get(key);
        try std.testing.expect(val == null);
    }

    // Verify remaining keys still exist
    for (0..10) |i| {
        const key = std.fmt.bufPrint(&buf, "key{d:03}", .{i * 2 + 1}) catch unreachable;
        const val = try tree.get(key);
        try std.testing.expect(val != null);
        if (val) |owned| tree.freeValue(owned);
    }
}

test "btree delete and reinsert" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_delete_reinsert.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    // Insert key
    try tree.insert("key1", "value1");
    try std.testing.expect(try tree.contains("key1"));

    // Delete key
    try tree.delete("key1");
    try std.testing.expect(!(try tree.contains("key1")));

    // Reinsert with different value
    try tree.insert("key1", "value2");
    const val = try tree.get("key1");
    try std.testing.expect(val != null);
    defer if (val) |owned| tree.freeValue(owned);
    try std.testing.expectEqualStrings("value2", val.?);
}

test "btree delete compacts leaf payload space before reinsert" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_delete_compacts_leaf.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true, .page_size = 4096 });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 65536);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);

    const first = [_]u8{'a'} ** 1800;
    const second = [_]u8{'b'} ** 1800;
    const replacement = [_]u8{'c'} ** 1800;

    try tree.insert("a", &first);
    try tree.insert("b", &second);
    try tree.delete("a");
    try tree.insert("c", &replacement);

    const root = try tree.bp.fetchPage(tree.root_page, .shared);
    defer tree.bp.unpinPage(root, false);
    const header: *const PageHeader = @ptrCast(@alignCast(root.data.ptr));
    try std.testing.expectEqual(PageType.btree_leaf, header.page_type);
    try std.testing.expectEqual(@as(u16, 2), LeafNode.getNumEntries(root.data));

    const got_second = (try tree.get("b")).?;
    defer tree.freeValue(got_second);
    try std.testing.expectEqualSlices(u8, &second, got_second);

    const got_replacement = (try tree.get("c")).?;
    defer tree.freeValue(got_replacement);
    try std.testing.expectEqualSlices(u8, &replacement, got_replacement);
}

test "findChildIndex binary search matches a linear scan" {
    var tree = BTree{
        .bp = undefined,
        .root_page = NULL_PAGE,
        .comparator = defaultComparator,
        .page_size = 4096,
        .allocator = std.testing.allocator,
    };
    var buf: [4096]u8 align(8) = undefined;
    var prng = std.Random.DefaultPrng.init(99);
    const random = prng.random();

    for (0..200) |round| {
        // Sorted distinct 3-byte keys, from 0 up to ~200 of them.
        const count = random.uintLessThan(u16, 200);
        var key_bytes: [200][3]u8 = undefined;
        var keys: [200][]const u8 = undefined;
        var children: [201]PageId = undefined;
        var value: u32 = 0;
        for (0..count) |i| {
            value += 1 + random.uintLessThan(u32, 300);
            std.mem.writeInt(u24, &key_bytes[i], @intCast(value), .big);
            keys[i] = &key_bytes[i];
            children[i] = @intCast(i + 10);
        }
        children[count] = 9999;
        try tree.writeInternalParts(&buf, 1, keys[0..count], children[0 .. count + 1]);

        for (0..300) |_| {
            var probe: [3]u8 = undefined;
            std.mem.writeInt(u24, &probe, random.uintLessThan(u24, @intCast(value + 2)), .big);
            const probe_key = if (round % 3 == 0) probe[0..2] else probe[0..];
            var expected: u16 = count;
            for (0..count) |i| {
                if (defaultComparator(probe_key, InternalNode.getKey(&buf, @intCast(i))) == .lt) {
                    expected = @intCast(i);
                    break;
                }
            }
            try std.testing.expectEqual(expected, tree.findChildIndex(&buf, probe_key));
        }
        // Exact matches go right of the equal key.
        for (0..count) |i| {
            const key = InternalNode.getKey(&buf, @intCast(i));
            try std.testing.expectEqual(@as(u16, @intCast(i + 1)), tree.findChildIndex(&buf, key));
        }
    }
}

test "single-pass leaf and internal builders refuse to overrun the page" {
    var tree = BTree{
        .bp = undefined,
        .root_page = NULL_PAGE,
        .comparator = defaultComparator,
        .page_size = 4096,
        .allocator = std.testing.allocator,
    };
    var buf: [4096]u8 align(8) = undefined;

    // 100-byte keys with 50-byte values: 154 bytes of entry + 2 of slot, so
    // 26 fit in the 4076-byte leaf payload and the 27th does not.
    var key_store: [40][100]u8 = undefined;
    var entries: [40]StoredEntry = undefined;
    for (&key_store, &entries, 0..) |*key, *entry, i| {
        @memset(key, @intCast('A' + i));
        entry.* = .{ .key = key, .value = "v" ** 50, .overflow = false };
    }
    LeafNode.init(&buf);
    try tree.appendLeafEntries(&buf, entries[0..26]);
    try std.testing.expectError(BTreeError.PageFull, tree.appendLeafEntries(&buf, entries[26..27]));
    try std.testing.expectEqual(@as(u16, 26), LeafNode.getNumEntries(&buf));
    for (0..26) |i| {
        try std.testing.expectEqualSlices(u8, &key_store[i], LeafNode.getKey(&buf, @intCast(i)));
    }
    try std.testing.expectEqual(@as(usize, 4096 - 26 * 154), BTree.leafHeapTop(&buf, 4096));

    // Same for internal nodes: 108 bytes per entry, 37 fit in 4080.
    var keys: [40][]const u8 = undefined;
    var children: [41]PageId = undefined;
    for (&keys, 0..) |*key, i| key.* = &key_store[i];
    for (&children, 0..) |*child, i| child.* = @intCast(i + 1);
    try tree.writeInternalParts(&buf, 1, keys[0..37], children[0..38]);
    try std.testing.expectEqual(@as(u16, 37), InternalNode.getNumKeys(&buf));
    try std.testing.expectEqualSlices(u8, &key_store[36], InternalNode.getKey(&buf, 36));
    try std.testing.expectError(BTreeError.PageFull, tree.writeInternalParts(&buf, 1, keys[0..38], children[0..39]));
}

test "in-place leaf delete keeps the entry heap contiguous" {
    var tree = BTree{
        .bp = undefined,
        .root_page = NULL_PAGE,
        .comparator = defaultComparator,
        .page_size = 4096,
        .allocator = std.testing.allocator,
    };
    var buf: [4096]u8 align(8) = undefined;
    var prng = std.Random.DefaultPrng.init(7);
    const random = prng.random();

    for (0..50) |_| {
        // Entries of varying sizes, keys "k" ++ index ++ padding.
        var key_store: [30][24]u8 = undefined;
        var value_store: [30][60]u8 = undefined;
        var entries: [30]StoredEntry = undefined;
        var live: [30]usize = undefined;
        for (0..30) |i| {
            const key_len = 3 + random.uintLessThan(usize, 22);
            @memset(&key_store[i], 'p');
            _ = std.fmt.bufPrint(&key_store[i], "k{d:02}", .{i}) catch unreachable;
            const value_len = random.uintLessThan(usize, 61);
            random.bytes(&value_store[i]);
            entries[i] = .{ .key = key_store[i][0..key_len], .value = value_store[i][0..value_len], .overflow = false };
            live[i] = i;
        }
        LeafNode.init(&buf);
        try tree.appendLeafEntries(&buf, &entries);

        var remaining: usize = 30;
        while (remaining > 0) {
            const slot = random.uintLessThan(usize, remaining);
            const removed = try tree.deleteLeafEntry(&buf, @intCast(slot));
            try std.testing.expect(removed == null);
            std.mem.copyForwards(usize, live[slot .. remaining - 1], live[slot + 1 .. remaining]);
            remaining -= 1;

            try std.testing.expectEqual(@as(u16, @intCast(remaining)), LeafNode.getNumEntries(&buf));
            var used: usize = 0;
            for (live[0..remaining], 0..) |entry_index, s| {
                const stored = LeafNode.getStoredEntry(&buf, @intCast(s));
                try std.testing.expectEqualSlices(u8, entries[entry_index].key, stored.key);
                try std.testing.expectEqualSlices(u8, entries[entry_index].value, stored.value);
                used += 4 + stored.key.len + stored.value.len;
            }
            // Contiguous: the heap holds exactly the live entries.
            try std.testing.expectEqual(@as(usize, 4096) - used, BTree.leafHeapTop(&buf, 4096));
        }
    }
}

test "btree backward range returns the forward range reversed, after splits and merges" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;
    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_btree_test_lgr_backward_range.db";
    vfs_impl.delete(path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 4 * 1024 * 1024);
    defer bp.deinit();

    var tree = try BTree.init(allocator, &bp);
    var prng = std.Random.DefaultPrng.init(0x1a77);
    const random = prng.random();
    var present = [_]bool{false} ** 4000;
    var key_buf: [16]u8 = undefined;
    const value = [_]u8{'v'} ** 200;

    // Inserts in random order with values of varying size split leaves
    // unevenly; deleting most of a stretch merges and redistributes them.
    for (0..3) |round| {
        for (0..6000) |_| {
            const i = random.uintLessThan(usize, present.len);
            const key = std.fmt.bufPrint(&key_buf, "k{d:06}", .{i}) catch unreachable;
            if (present[i]) continue;
            try tree.insert(key, value[0..random.uintLessThan(usize, value.len)]);
            present[i] = true;
        }
        const from = random.uintLessThan(usize, present.len / 2);
        for (from..from + present.len / 3) |i| {
            if (!present[i] or (round == 1 and i % 7 == 0)) continue;
            const key = std.fmt.bufPrint(&key_buf, "k{d:06}", .{i}) catch unreachable;
            try tree.delete(key);
            present[i] = false;
        }
    }

    const bounds = [_][2][]const u8{
        .{ "k", "l" },
        .{ "k000000", "k004000" },
        .{ "k001000", "k001500" },
        .{ "k0012345", "k002" },
        .{ "k003999", "k0040" },
        .{ "a", "b" },
        .{ "k0020", "k0020" },
    };
    for (bounds) |bound| {
        var forward: std.ArrayList([]u8) = .empty;
        defer {
            for (forward.items) |k| allocator.free(k);
            forward.deinit(allocator);
        }
        var iter = try tree.range(bound[0], bound[1]);
        while (try iter.next()) |entry| try forward.append(allocator, try allocator.dupe(u8, entry.key));
        iter.deinit();

        var expected: usize = 0;
        for (present, 0..) |p, i| {
            const key = std.fmt.bufPrint(&key_buf, "k{d:06}", .{i}) catch unreachable;
            if (p and std.mem.order(u8, key, bound[0]) != .lt and std.mem.order(u8, key, bound[1]) == .lt) expected += 1;
        }
        try std.testing.expectEqual(expected, forward.items.len);

        var back = try tree.rangeBackward(bound[0], bound[1]);
        defer back.deinit();
        var n: usize = forward.items.len;
        while (try back.next()) |entry| {
            try std.testing.expect(n > 0);
            n -= 1;
            try std.testing.expectEqualStrings(forward.items[n], entry.key);
        }
        try std.testing.expectEqual(@as(usize, 0), n);
    }
}

test {
    _ = lz4;
}

test "btree transparent LZ4 overflow compression round-trip and EncryptedVfs vault space savings" {
    const allocator = std.testing.allocator;
    const memory_vfs_mod = lattice.storage.memory_vfs;
    const encrypted_vfs_mod = lattice.storage.encrypted_vfs;
    const page_manager_mod = lattice.storage.page_manager;

    // Build realistic 16 KiB Markdown + Zig source + JSON RAG document chunks.
    const num_chunks = 16;
    const chunk_target_len = 16 * 1024;
    var chunks: [num_chunks][]u8 = undefined;
    var allocated_chunks: usize = 0;
    defer for (chunks[0..allocated_chunks]) |c| allocator.free(c);

    for (&chunks, 0..) |*slot, idx| {
        var buf: std.ArrayListUnmanaged(u8) = .empty;
        errdefer buf.deinit(allocator);
        var line_no: usize = 0;
        while (buf.items.len < chunk_target_len) : (line_no += 1) {
            var tmp: [256]u8 = undefined;
            const s = try std.fmt.bufPrint(
                &tmp,
                "### Chunk {d} Paragraph {d}\nLatticeDB encrypts every 4 KiB page via XChaCha20-Poly1305 AEAD.\n```zig\nconst val = try tree.getBorrowed(key);\ndefer val.release();\n```\n{{\"doc\":{d},\"seq\":{d},\"tag\":\"graph-rag-knowledge-node\"}}\n",
                .{ idx, line_no, idx, line_no },
            );
            try buf.appendSlice(allocator, s);
        }
        slot.* = try buf.toOwnedSlice(allocator);
        allocated_chunks += 1;
    }

    var raw_payload_bytes: u64 = 0;
    for (chunks) |c| raw_payload_bytes += c.len;

    var mem_vfs = memory_vfs_mod.MemoryVfs.init(allocator);
    defer mem_vfs.deinit();
    var enc_vfs = try encrypted_vfs_mod.EncryptedVfs.init(allocator, mem_vfs.vfs(), "vault-lz4-pre-encryption-key");
    defer enc_vfs.deinit();

    const vault_path = "compressed_vault.ltdb";
    var tree_root: PageId = NULL_PAGE;

    {
        var pm = try page_manager_mod.PageManager.init(allocator, enc_vfs.vfs(), vault_path, .{
            .create = true,
            .page_size = 4096,
        });
        defer pm.deinit();

        var bp = try BufferPool.init(allocator, &pm, 2 * 1024 * 1024);
        defer bp.deinit();

        var tree = try BTree.init(allocator, &bp);
        var key_buf: [32]u8 = undefined;
        for (chunks, 0..) |chunk, i| {
            const key = try std.fmt.bufPrint(&key_buf, "doc:{d:04}", .{i});
            try tree.insert(key, chunk);
        }

        // Also store an incompressible random 12 KiB blob to verify mixed compressed + raw chains.
        const random_blob = try allocator.alloc(u8, 12 * 1024);
        defer allocator.free(random_blob);
        var prng = std.Random.DefaultPrng.init(0xABCD_9876);
        prng.random().bytes(random_blob);
        try tree.insert("doc:random", random_blob);

        // Verify SpaceStats: 16 * ~16 KiB = >256 KiB (>64 raw 4KB pages), compressed down to <= 20 overflow pages total!
        const stats = try tree.spaceStats();
        try std.testing.expect(stats.overflow_pages <= 24);

        // Verify OVERFLOW_FLAG_LZ4 is set on the stored descriptor for doc:0000
        // and cleared for incompressible doc:random.
        {
            const leaf_pid = try tree.findLeafForKey("doc:0000");
            const leaf_frame = try bp.fetchPage(leaf_pid, .shared);
            defer bp.unpinPage(leaf_frame, false);
            const search = LeafNode.searchSlot(leaf_frame.data, "doc:0000", tree.comparator);
            try std.testing.expect(search.found);
            const sv = LeafNode.getStoredValue(leaf_frame.data, search.slot);
            try std.testing.expect(sv.overflow);
            const desc = try parseOverflowDescriptor(sv.value);
            try std.testing.expect((desc.flags & OVERFLOW_FLAG_LZ4) != 0);
            try std.testing.expect(desc.page_count <= 2);
        }
        {
            const leaf_pid = try tree.findLeafForKey("doc:random");
            const leaf_frame = try bp.fetchPage(leaf_pid, .shared);
            defer bp.unpinPage(leaf_frame, false);
            const search = LeafNode.searchSlot(leaf_frame.data, "doc:random", tree.comparator);
            try std.testing.expect(search.found);
            const sv = LeafNode.getStoredValue(leaf_frame.data, search.slot);
            const desc = try parseOverflowDescriptor(sv.value);
            try std.testing.expectEqual(@as(u16, 0), desc.flags & OVERFLOW_FLAG_LZ4);
        }

        // Verify getBorrowed, replace, delete, and forEachPage visitor.
        {
            var borrowed = (try tree.getBorrowed("doc:0003")).?;
            defer borrowed.release();
            try std.testing.expectEqualSlices(u8, chunks[3], borrowed.bytes);
        }
        try tree.replace("doc:0005", chunks[0]);
        try tree.replace("doc:0005", chunks[5]);
        try tree.delete("doc:random");

        const PageCounter = struct {
            overflow_seen: usize = 0,
            pub fn visit(ctx: *@This(), _: PageId, kind: BTree.PageKind) BTreeError!void {
                if (kind == .overflow) ctx.overflow_seen += 1;
            }
        };
        var counter = PageCounter{};
        try tree.forEachPage(&counter);
        try std.testing.expect(counter.overflow_seen > 0 and counter.overflow_seen <= 20);

        tree_root = tree.getRootPage();
        _ = try bp.flushAll();
        _ = try bp.truncateFreeTail();
    }

    // Inspect raw backing ciphertext file size on MemoryVfs: pre-encryption LZ4
    // must cut the encrypted .ltdb vault file size by >2.5x vs raw payload bytes!
    {
        const raw_file = try mem_vfs.vfs().open(vault_path, .{ .read = true });
        defer raw_file.close();
        const encrypted_file_bytes = try raw_file.size();
        try std.testing.expect(encrypted_file_bytes * 5 < raw_payload_bytes * 2); // >2.5x smaller!
    }

    // Reopen the encrypted vault from cold storage and verify every chunk via get, forward scan, and backward scan.
    {
        var enc_reopen = try encrypted_vfs_mod.EncryptedVfs.init(allocator, mem_vfs.vfs(), "vault-lz4-pre-encryption-key");
        defer enc_reopen.deinit();
        var pm = try page_manager_mod.PageManager.init(allocator, enc_reopen.vfs(), vault_path, .{
            .read_only = true,
        });
        defer pm.deinit();
        var bp = try BufferPool.init(allocator, &pm, 512 * 1024);
        defer bp.deinit();
        var tree = BTree.open(allocator, &bp, tree_root);

        var key_buf: [32]u8 = undefined;
        for (chunks, 0..) |chunk, i| {
            const key = try std.fmt.bufPrint(&key_buf, "doc:{d:04}", .{i});
            const got = (try tree.get(key)).?;
            defer tree.freeValue(got);
            try std.testing.expectEqualSlices(u8, chunk, got);
        }

        var fwd = try tree.range(null, null);
        defer fwd.deinit();
        var idx: usize = 0;
        while (try fwd.next()) |entry| : (idx += 1) {
            try std.testing.expectEqualSlices(u8, chunks[idx], entry.value);
        }
        try std.testing.expectEqual(num_chunks, idx);

        var bwd = try tree.rangeBackward(null, "doc:9999");
        defer bwd.deinit();
        var rev_idx: usize = num_chunks;
        while (try bwd.next()) |entry| {
            rev_idx -= 1;
            try std.testing.expectEqualSlices(u8, chunks[rev_idx], entry.value);
        }
        try std.testing.expectEqual(@as(usize, 0), rev_idx);
    }

    // Unknown descriptor flag bits must be rejected cleanly with InvalidPage.
    var bad_desc: [OVERFLOW_DESCRIPTOR_FIXED_SIZE]u8 = [_]u8{0} ** OVERFLOW_DESCRIPTOR_FIXED_SIZE;
    std.mem.writeInt(u32, bad_desc[0..4], OVERFLOW_DESCRIPTOR_MAGIC, .little);
    std.mem.writeInt(u64, bad_desc[4..12], 512, .little);
    std.mem.writeInt(u32, bad_desc[12..16], 2, .little);
    std.mem.writeInt(u32, bad_desc[16..20], 1, .little);
    std.mem.writeInt(u16, bad_desc[22..24], 0x0002, .little);
    try std.testing.expectError(BTreeError.InvalidPage, parseOverflowDescriptor(&bad_desc));
}
