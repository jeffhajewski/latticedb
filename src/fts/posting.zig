//! Posting List Storage for Full-Text Search.
//!
//! Stores document IDs with term frequencies.
//! Features:
//! - Each entry is varints: the document id itself (not a delta from the one
//!   before), the term frequency, and, when the list has positions, a count
//!   followed by each position, again as itself
//! - Entries are not kept in doc id order: an update removes a document's
//!   entries and appends its new ones
//! - Optional position lists for phrase queries
//! - A skip-pointer area between the header and the entries, which releases
//!   up to 0.16 filled every 128 entries. Nothing reads it: skip pointers
//!   assume doc id order, which these lists do not have. Pages written now
//!   leave it empty, and a page rewritten by a removal has it cleared.

const std = @import("std");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const ArrayList = std.ArrayList;

const buffer_pool = lattice.storage.buffer_pool;
const page = lattice.storage.page;
const locking = lattice.concurrency.locking;
const BufferPool = buffer_pool.BufferPool;
const BufferFrame = buffer_pool.BufferFrame;
const LatchMode = locking.LatchMode;
const PageId = lattice.core.types.PageId;
const NodeId = lattice.core.types.NodeId;
const PageHeader = page.PageHeader;
const PageType = page.PageType;

const dictionary = @import("dictionary.zig");
const TokenId = dictionary.TokenId;

/// Document ID (alias for NodeId)
pub const DocId = NodeId;

/// Bytes of one skip pointer (max doc id, byte offset, entry count) in the
/// area earlier releases filled. Kept only to size that area, which fixes
/// where entries start.
const SKIP_POINTER_SIZE: usize = 16;

/// Posting page flag in the shared PageHeader indicating the v2 on-disk layout.
const POSTING_PAGE_FLAG_V2_LAYOUT: u8 = 0x01;

/// Posting entry flags stored inside posting-page headers.
const POSTING_ENTRY_FLAG_HAS_POSITIONS: u16 = 0x01;

/// File format version required for v2 posting pages.
const POSTING_PAGE_FORMAT_VERSION_V2: u16 = 2;

/// The part of a page this code lays out, which is not the database's page
/// size. Databases can use pages of 4096 to 65535 bytes; these pages use
/// their first 4096 bytes whatever the page size and leave the rest unused.
/// That is the layout files are written with, so it is a format constant:
/// sizing the layout from the real page size would misread every page an
/// existing large-page database already holds.
const PAGE_SIZE: usize = 4096;

/// Posting list errors
pub const PostingError = error{
    /// Page is full
    PageFull,
    /// Entry not found
    NotFound,
    /// I/O error
    IoError,
    /// Out of memory
    OutOfMemory,
    /// Invalid data
    InvalidData,
    /// Buffer pool error
    BufferPoolError,
};

/// Posting entry in memory
pub const PostingEntry = struct {
    doc_id: DocId,
    term_freq: u32,
    positions: ?[]const u32, // Optional position list for phrase queries
};

/// Legacy posting page header (follows base PageHeader).
pub const PostingPageHeaderV1 = extern struct {
    /// Which token this posting list belongs to
    token_id: TokenId,
    /// Number of posting entries in this page
    num_entries: u32,
    /// Next overflow page (0 = none)
    next_page: PageId,
    /// Number of skip pointers (for fast seeking)
    num_skip_pointers: u16,
    /// Flags: 0x01 = has positions for phrase queries
    flags: u16,
    /// Byte offset where posting data starts (after skip pointers)
    data_start: u32,

    pub const OFFSET: usize = @sizeOf(PageHeader);

    comptime {
        std.debug.assert(@sizeOf(PostingPageHeaderV1) == 20);
    }

    pub fn read(data: []const u8) PostingPageHeaderV1 {
        return std.mem.bytesAsValue(
            PostingPageHeaderV1,
            data[OFFSET..][0..@sizeOf(PostingPageHeaderV1)],
        ).*;
    }

    pub fn write(self: *const PostingPageHeaderV1, data: []u8) void {
        const dest = data[OFFSET..][0..@sizeOf(PostingPageHeaderV1)];
        @memcpy(dest, std.mem.asBytes(self));
    }
};

/// Posting page header v2 (follows base PageHeader).
pub const PostingPageHeaderV2 = extern struct {
    /// Which token this posting list belongs to
    token_id: TokenId,
    /// Number of posting entries in this page
    num_entries: u32,
    /// Next overflow page (0 = none)
    next_page: PageId,
    /// Number of skip pointers (for fast seeking)
    num_skip_pointers: u16,
    /// Flags: 0x01 = has positions for phrase queries
    flags: u16,
    /// Byte offset where posting data starts (after skip pointers)
    data_start: u32,
    /// Byte offset where posting data currently ends
    data_end: u32,

    pub const OFFSET: usize = @sizeOf(PageHeader);

    comptime {
        std.debug.assert(@sizeOf(PostingPageHeaderV2) == 24);
    }

    pub fn read(data: []const u8) PostingPageHeaderV2 {
        return std.mem.bytesAsValue(
            PostingPageHeaderV2,
            data[OFFSET..][0..@sizeOf(PostingPageHeaderV2)],
        ).*;
    }

    pub fn write(self: *const PostingPageHeaderV2, data: []u8) void {
        const dest = data[OFFSET..][0..@sizeOf(PostingPageHeaderV2)];
        @memcpy(dest, std.mem.asBytes(self));
    }
};

/// Public posting-page header alias now points at the v2 layout.
pub const PostingPageHeader = PostingPageHeaderV2;

const PostingPageLayout = enum {
    v1,
    v2,
};

const PostingPageMeta = struct {
    layout: PostingPageLayout,
    token_id: TokenId,
    num_entries: u32,
    next_page: PageId,
    num_skip_pointers: u16,
    flags: u16,
    data_start: u32,
    data_end: u32,

    fn hasPositions(self: PostingPageMeta) bool {
        return (self.flags & POSTING_ENTRY_FLAG_HAS_POSITIONS) != 0;
    }

    fn headerEnd(self: PostingPageMeta) usize {
        return switch (self.layout) {
            .v1 => HEADER_END_V1,
            .v2 => HEADER_END_V2,
        };
    }

    fn write(self: PostingPageMeta, data: []u8) void {
        setPostingPageLayout(data, self.layout);
        switch (self.layout) {
            .v1 => {
                (PostingPageHeaderV1{
                    .token_id = self.token_id,
                    .num_entries = self.num_entries,
                    .next_page = self.next_page,
                    .num_skip_pointers = self.num_skip_pointers,
                    .flags = self.flags,
                    .data_start = self.data_start,
                }).write(data);
            },
            .v2 => {
                (PostingPageHeaderV2{
                    .token_id = self.token_id,
                    .num_entries = self.num_entries,
                    .next_page = self.next_page,
                    .num_skip_pointers = self.num_skip_pointers,
                    .flags = self.flags,
                    .data_start = self.data_start,
                    .data_end = self.data_end,
                }).write(data);
            },
        }
    }
};

fn pageHeader(data: []u8) *PageHeader {
    return @ptrCast(@alignCast(data.ptr));
}

fn pageHeaderConst(data: []const u8) *const PageHeader {
    return @ptrCast(@alignCast(data.ptr));
}

fn getPostingPageLayout(data: []const u8) PostingPageLayout {
    return if ((pageHeaderConst(data).flags & POSTING_PAGE_FLAG_V2_LAYOUT) != 0) .v2 else .v1;
}

fn setPostingPageLayout(data: []u8, layout: PostingPageLayout) void {
    const header = pageHeader(data);
    switch (layout) {
        .v1 => header.flags &= ~POSTING_PAGE_FLAG_V2_LAYOUT,
        .v2 => header.flags |= POSTING_PAGE_FLAG_V2_LAYOUT,
    }
}

/// Data offset after headers (before skip pointers).
const HEADER_END_V1: usize = @sizeOf(PageHeader) + @sizeOf(PostingPageHeaderV1);
const HEADER_END_V2: usize = @sizeOf(PageHeader) + @sizeOf(PostingPageHeaderV2);

/// Maximum skip pointers reserved in the v1 layout (256 bytes).
const MAX_SKIP_POINTERS_V1: usize = 16;

/// Reserved space for skip pointers in the v1 layout.
const SKIP_POINTER_AREA_SIZE_V1: usize = MAX_SKIP_POINTERS_V1 * SKIP_POINTER_SIZE;

/// Data offset after headers and skip pointer area. This remains stable across
/// v1 and v2 so lazy page upgrades do not need to move posting payload bytes.
const DATA_OFFSET: usize = HEADER_END_V1 + SKIP_POINTER_AREA_SIZE_V1;

/// Reserved space for skip pointers in the v2 layout. The v2 header is 4 bytes
/// larger, so the skip reserve shrinks by 4 bytes while keeping DATA_OFFSET
/// unchanged.
const SKIP_POINTER_AREA_SIZE_V2: usize = DATA_OFFSET - HEADER_END_V2;

comptime {
    std.debug.assert(DATA_OFFSET == HEADER_END_V2 + SKIP_POINTER_AREA_SIZE_V2);
}

// ============================================================================
// Self-Validating Block-Max WAND (`BMW1`) Summary in Reserved v2 Skip Area
// ============================================================================
//
// `fts_posting` v2 pages reserve 252 unused bytes at `data[40..292]`
// (`HEADER_END_V2..DATA_OFFSET`). Older releases ignore those bytes on read,
// clear them on `removeEntry`, and increment `header.num_entries` without
// touching `tracked_entries` on append. Storing `(tracked_entries,
// tracked_data_end)` beside 64-posting `(start_offset, entry_count, max_tf,
// min_dl)` block summaries makes the metadata 100% self-validating, +0 bytes on
// disk, and backwards/forwards compatible without raising `min_reader_version`.

pub const BMW_MAGIC: u32 = 0x424D5731; // "BMW1"
pub const BMW_BLOCK_ENTRIES: u16 = 64;
pub const MAX_BMW_BLOCKS: usize = 28;
const BMW_HEADER_OFFSET: usize = HEADER_END_V2; // 40
const BMW_HEADER_SIZE: usize = 20;
const BMW_BLOCKS_OFFSET: usize = BMW_HEADER_OFFSET + BMW_HEADER_SIZE; // 60
const BMW_BLOCK_SIZE: usize = 8;

comptime {
    std.debug.assert(BMW_BLOCKS_OFFSET + MAX_BMW_BLOCKS * BMW_BLOCK_SIZE <= DATA_OFFSET);
}

pub const BlockMaxEntry = struct {
    start_offset: u16,
    entry_count: u16,
    /// `0xFFFF` means saturated `u16`; callers fall back to `page_max_tf`.
    max_tf: u16,
    /// Conservative lower bound (`<= actual doc_length`, minimum `1`).
    min_dl: u16,
};

pub const BmwPageSummary = struct {
    tracked_entries: u32,
    tracked_data_end: u16,
    block_count: u16,
    page_max_tf: u32,
    page_min_dl: u32,

    pub fn readValid(data: []const u8, meta: PostingPageMeta) ?BmwPageSummary {
        if (meta.layout != .v2 or meta.data_start != DATA_OFFSET or meta.num_entries == 0) return null;
        const magic = std.mem.readInt(u32, data[BMW_HEADER_OFFSET..][0..4], .little);
        if (magic != BMW_MAGIC) return null;
        const tracked_entries = std.mem.readInt(u32, data[BMW_HEADER_OFFSET + 4 ..][0..4], .little);
        const tracked_data_end = std.mem.readInt(u16, data[BMW_HEADER_OFFSET + 8 ..][0..2], .little);
        const block_count = std.mem.readInt(u16, data[BMW_HEADER_OFFSET + 10 ..][0..2], .little);
        if (tracked_entries != meta.num_entries or
            @as(u32, tracked_data_end) != meta.data_end or
            block_count == 0 or
            block_count > MAX_BMW_BLOCKS)
        {
            return null;
        }
        const page_max_tf = std.mem.readInt(u32, data[BMW_HEADER_OFFSET + 12 ..][0..4], .little);
        const page_min_dl = std.mem.readInt(u32, data[BMW_HEADER_OFFSET + 16 ..][0..4], .little);
        if (page_max_tf == 0 or page_min_dl == 0) return null;
        return .{
            .tracked_entries = tracked_entries,
            .tracked_data_end = tracked_data_end,
            .block_count = block_count,
            .page_max_tf = page_max_tf,
            .page_min_dl = page_min_dl,
        };
    }

    pub fn readBlock(data: []const u8, idx: usize) BlockMaxEntry {
        const off = BMW_BLOCKS_OFFSET + idx * BMW_BLOCK_SIZE;
        return .{
            .start_offset = std.mem.readInt(u16, data[off..][0..2], .little),
            .entry_count = std.mem.readInt(u16, data[off + 2 ..][0..2], .little),
            .max_tf = std.mem.readInt(u16, data[off + 4 ..][0..2], .little),
            .min_dl = std.mem.readInt(u16, data[off + 6 ..][0..2], .little),
        };
    }

    fn writeBlock(data: []u8, idx: usize, blk: BlockMaxEntry) void {
        const off = BMW_BLOCKS_OFFSET + idx * BMW_BLOCK_SIZE;
        std.mem.writeInt(u16, data[off..][0..2], blk.start_offset, .little);
        std.mem.writeInt(u16, data[off + 2 ..][0..2], blk.entry_count, .little);
        std.mem.writeInt(u16, data[off + 4 ..][0..2], blk.max_tf, .little);
        std.mem.writeInt(u16, data[off + 6 ..][0..2], blk.min_dl, .little);
    }

    fn writeHeader(self: BmwPageSummary, data: []u8) void {
        std.mem.writeInt(u32, data[BMW_HEADER_OFFSET..][0..4], BMW_MAGIC, .little);
        std.mem.writeInt(u32, data[BMW_HEADER_OFFSET + 4 ..][0..4], self.tracked_entries, .little);
        std.mem.writeInt(u16, data[BMW_HEADER_OFFSET + 8 ..][0..2], self.tracked_data_end, .little);
        std.mem.writeInt(u16, data[BMW_HEADER_OFFSET + 10 ..][0..2], self.block_count, .little);
        std.mem.writeInt(u32, data[BMW_HEADER_OFFSET + 12 ..][0..4], self.page_max_tf, .little);
        std.mem.writeInt(u32, data[BMW_HEADER_OFFSET + 16 ..][0..4], self.page_min_dl, .little);
    }

    fn initSingleBlock(
        data: []u8,
        num_entries: u32,
        data_end: u32,
        max_tf: u32,
        min_dl: u32,
    ) void {
        if (num_entries == 0 or num_entries > std.math.maxInt(u16) or data_end > PAGE_SIZE) return;
        const safe_tf = @max(max_tf, 1);
        const safe_dl = @max(min_dl, 1);
        writeBlock(data, 0, .{
            .start_offset = @intCast(DATA_OFFSET),
            .entry_count = @intCast(num_entries),
            .max_tf = @intCast(@min(safe_tf, std.math.maxInt(u16))),
            .min_dl = @intCast(@min(safe_dl, std.math.maxInt(u16))),
        });
        (BmwPageSummary{
            .tracked_entries = num_entries,
            .tracked_data_end = @intCast(data_end),
            .block_count = 1,
            .page_max_tf = safe_tf,
            .page_min_dl = safe_dl,
        }).writeHeader(data);
    }

    fn recordAppend(
        data: []u8,
        meta_before: PostingPageMeta,
        entry_offset: usize,
        new_data_end: u32,
        term_freq: u32,
        doc_length_hint: u32,
    ) void {
        if (meta_before.layout != .v2 or meta_before.data_start != DATA_OFFSET or new_data_end > PAGE_SIZE) return;
        const safe_tf: u32 = @max(term_freq, 1);
        const safe_dl: u32 = if (doc_length_hint > 0) doc_length_hint else 1;
        const tf_u16: u16 = @intCast(@min(safe_tf, std.math.maxInt(u16)));
        const dl_u16: u16 = @intCast(@min(safe_dl, std.math.maxInt(u16)));

        if (meta_before.num_entries == 0) {
            @memset(data[HEADER_END_V2..DATA_OFFSET], 0);
            initSingleBlock(data, 1, new_data_end, safe_tf, safe_dl);
            return;
        }

        var summary = readValid(data, meta_before) orelse return;
        const last_idx: usize = summary.block_count - 1;
        var last_blk = readBlock(data, last_idx);

        if (last_blk.entry_count < BMW_BLOCK_ENTRIES or summary.block_count == MAX_BMW_BLOCKS) {
            if (last_blk.entry_count == std.math.maxInt(u16)) {
                // Overflowed u16 block entry count (unreachable on 4 KB pages); invalidate summary.
                std.mem.writeInt(u32, data[BMW_HEADER_OFFSET..][0..4], 0, .little);
                return;
            }
            last_blk.entry_count += 1;
            if (tf_u16 > last_blk.max_tf) last_blk.max_tf = tf_u16;
            if (dl_u16 < last_blk.min_dl) last_blk.min_dl = dl_u16;
            writeBlock(data, last_idx, last_blk);
        } else {
            const new_idx: usize = summary.block_count;
            writeBlock(data, new_idx, .{
                .start_offset = @intCast(entry_offset),
                .entry_count = 1,
                .max_tf = tf_u16,
                .min_dl = dl_u16,
            });
            summary.block_count += 1;
        }

        summary.tracked_entries = meta_before.num_entries + 1;
        summary.tracked_data_end = @intCast(new_data_end);
        if (safe_tf > summary.page_max_tf) summary.page_max_tf = safe_tf;
        if (safe_dl < summary.page_min_dl) summary.page_min_dl = safe_dl;
        summary.writeHeader(data);
    }
};

/// Posting list storage manager
pub const PostingStore = struct {
    allocator: Allocator,
    bp: *BufferPool,

    const Self = @This();

    /// Initialize posting store
    pub fn init(allocator: Allocator, bp: *BufferPool) Self {
        return Self{
            .allocator = allocator,
            .bp = bp,
        };
    }

    fn ensureFormatV2(self: *Self) PostingError!void {
        var header = self.bp.pm.getHeader().*;
        if (header.format_version >= POSTING_PAGE_FORMAT_VERSION_V2 and
            header.min_reader_version >= POSTING_PAGE_FORMAT_VERSION_V2)
        {
            return;
        }

        header.format_version = POSTING_PAGE_FORMAT_VERSION_V2;
        header.min_reader_version = POSTING_PAGE_FORMAT_VERSION_V2;
        self.bp.pm.updateHeader(&header) catch {
            return PostingError.IoError;
        };
    }

    fn scanDataEnd(self: *Self, data: []const u8, num_entries: u32, data_start: u32, has_positions: bool) usize {
        _ = self;

        var offset: usize = data_start;
        var entries_read: u32 = 0;

        while (entries_read < num_entries and offset < PAGE_SIZE) {
            const doc_result = decodeVarint(data[offset..]);
            offset += doc_result.bytes;

            const freq_result = decodeVarint(data[offset..]);
            offset += freq_result.bytes;

            if (has_positions) {
                const pos_count_result = decodeVarint(data[offset..]);
                offset += pos_count_result.bytes;
                var pos_idx: usize = 0;
                while (pos_idx < pos_count_result.value) : (pos_idx += 1) {
                    const pos_result = decodeVarint(data[offset..]);
                    offset += pos_result.bytes;
                }
            }

            entries_read += 1;
        }

        return offset;
    }

    fn readPageMeta(self: *Self, data: []const u8, include_data_end: bool) PostingPageMeta {
        return switch (getPostingPageLayout(data)) {
            .v1 => blk: {
                const header = PostingPageHeaderV1.read(data);
                break :blk .{
                    .layout = .v1,
                    .token_id = header.token_id,
                    .num_entries = header.num_entries,
                    .next_page = header.next_page,
                    .num_skip_pointers = header.num_skip_pointers,
                    .flags = header.flags,
                    .data_start = header.data_start,
                    .data_end = if (include_data_end)
                        @intCast(self.scanDataEnd(data, header.num_entries, header.data_start, (header.flags & POSTING_ENTRY_FLAG_HAS_POSITIONS) != 0))
                    else
                        header.data_start,
                };
            },
            .v2 => blk: {
                const header = PostingPageHeaderV2.read(data);
                break :blk .{
                    .layout = .v2,
                    .token_id = header.token_id,
                    .num_entries = header.num_entries,
                    .next_page = header.next_page,
                    .num_skip_pointers = header.num_skip_pointers,
                    .flags = header.flags,
                    .data_start = header.data_start,
                    .data_end = header.data_end,
                };
            },
        };
    }

    fn clearSkipPointers(self: *Self, data: []u8, meta: PostingPageMeta) void {
        _ = self;
        @memset(data[meta.headerEnd()..@as(usize, meta.data_start)], 0);
    }

    fn upgradePageToV2(self: *Self, data: []u8, meta: *PostingPageMeta) PostingError!void {
        if (meta.layout == .v2) return;

        try self.ensureFormatV2();

        var upgraded = meta.*;
        upgraded.layout = .v2;
        upgraded.data_start = @intCast(DATA_OFFSET);
        if (upgraded.data_end < upgraded.data_start) {
            upgraded.data_end = upgraded.data_start;
        }

        self.clearSkipPointers(data, upgraded);
        upgraded.num_skip_pointers = 0;
        upgraded.write(data);
        meta.* = upgraded;
    }

    /// Create a new posting list, returns first page ID
    pub fn create(self: *Self, token_id: TokenId) PostingError!PageId {
        try self.ensureFormatV2();

        const page_id = self.bp.pm.allocatePage() catch {
            return PostingError.BufferPoolError;
        };

        const frame = self.bp.fetchPage(page_id, .exclusive) catch {
            return PostingError.BufferPoolError;
        };
        errdefer self.bp.unpinPage(frame, false);

        const data = frame.data;

        // Initialize page header
        var header = PageHeader.init(.fts_posting);
        header.flags |= POSTING_PAGE_FLAG_V2_LAYOUT;
        @memcpy(data[0..@sizeOf(PageHeader)], std.mem.asBytes(&header));

        // Initialize posting page header and clear v2 skip/BMW area
        @memset(data[HEADER_END_V2..DATA_OFFSET], 0);
        const posting_header = PostingPageHeader{
            .token_id = token_id,
            .num_entries = 0,
            .next_page = 0,
            .num_skip_pointers = 0,
            .flags = 0,
            .data_start = @intCast(DATA_OFFSET),
            .data_end = @intCast(DATA_OFFSET),
        };
        posting_header.write(data);

        self.bp.unpinPage(frame, true);

        return page_id;
    }

    /// Create the first page of a new list, carrying its own page id as the
    /// list's identity (see `appendAt`).
    pub fn createList(self: *Self) PostingError!PageId {
        const page_id = try self.create(0);
        const frame = self.bp.fetchPage(page_id, .exclusive) catch {
            return PostingError.BufferPoolError;
        };
        var meta = self.readPageMeta(frame.data, false);
        meta.token_id = page_id;
        meta.write(frame.data);
        self.bp.unpinPage(frame, true);
        return page_id;
    }

    /// Spill an inline posting slice (`inline_bytes` holding `inline_entries`
    /// varint postings encoded with `inline_has_positions`) into a newly
    /// allocated v2 posting page, then append `new_entry`, returning both
    /// `head` and `tail`.
    pub fn spillInlineAndAppend(
        self: *Self,
        inline_bytes: []const u8,
        inline_entries: u32,
        inline_has_positions: bool,
        new_entry: PostingEntry,
        store_positions: bool,
    ) PostingError!struct { head: PageId, tail: PageId } {
        return self.spillInlineAndAppendWithDocLen(
            inline_bytes,
            inline_entries,
            inline_has_positions,
            new_entry,
            store_positions,
            0,
        );
    }

    pub fn spillInlineAndAppendWithDocLen(
        self: *Self,
        inline_bytes: []const u8,
        inline_entries: u32,
        inline_has_positions: bool,
        new_entry: PostingEntry,
        store_positions: bool,
        new_doc_length: u32,
    ) PostingError!struct { head: PageId, tail: PageId } {
        if (inline_bytes.len > PAGE_DATA_CAPACITY) return PostingError.InvalidData;
        const head = try self.createList();
        errdefer self.freeList(head) catch {};

        {
            const frame = self.bp.fetchPage(head, .exclusive) catch {
                return PostingError.BufferPoolError;
            };
            var meta = self.readPageMeta(frame.data, false);
            var inline_max_tf: u32 = 1;
            if (inline_bytes.len > 0) {
                @memcpy(frame.data[DATA_OFFSET..][0..inline_bytes.len], inline_bytes);
                var scan_it = InlinePostingIterator.init(inline_bytes, inline_entries, inline_has_positions);
                while (scan_it.next() catch null) |ie| {
                    if (ie.term_freq > inline_max_tf) inline_max_tf = ie.term_freq;
                }
            }
            meta.num_entries = inline_entries;
            meta.data_start = @intCast(DATA_OFFSET);
            meta.data_end = @intCast(DATA_OFFSET + inline_bytes.len);
            if (inline_has_positions) {
                meta.flags |= POSTING_ENTRY_FLAG_HAS_POSITIONS;
            } else {
                meta.flags &= ~POSTING_ENTRY_FLAG_HAS_POSITIONS;
            }
            meta.write(frame.data);
            if (inline_entries > 0) {
                BmwPageSummary.initSingleBlock(frame.data, inline_entries, meta.data_end, inline_max_tf, 1);
            }
            self.bp.unpinPage(frame, true);
        }

        const tail = try self.appendAtWithDocLen(head, head, head, new_entry, store_positions, new_doc_length);
        return .{ .head = head, .tail = tail };
    }

    /// Append a posting entry to a list
    /// Returns the page ID where the entry was stored (may be different if overflow)
    pub fn append(self: *Self, page_id: PageId, entry: PostingEntry) PostingError!PageId {
        return self.appendWithPositions(page_id, entry, false);
    }

    /// Append from the head of the list, with no remembered tail.
    pub fn appendWithPositions(self: *Self, page_id: PageId, entry: PostingEntry, store_positions: bool) PostingError!PageId {
        return self.appendAt(page_id, 0, 0, entry, store_positions);
    }

    /// Append a posting entry, optionally storing its positions, to the first
    /// page with room at or after where the walk starts, and return that page.
    ///
    /// The walk starts at `tail_hint` when the caller has one (0 for none),
    /// which should be the page the previous append returned: the list's last
    /// page, or one near it. Starting there makes an append cost a page or two
    /// however long the list is; starting at the head reads every page, which
    /// made indexing a document with a common term cost time in proportion to
    /// that term's list. The hint is trusted only if it is a posting page
    /// carrying `stamp`, the identity this list's pages carry in their
    /// header's token id field (the head page id, for lists `createList`
    /// made); otherwise the walk starts from the head. The page the entry goes
    /// on, and any page added to the list, is given `stamp`, so a list written
    /// by an earlier release, whose pages carry a counter value instead, takes
    /// it on from its first append. A `stamp` of 0 means none: no hint is
    /// trusted and nothing is stamped.
    ///
    /// Whether a page's entries carry positions is a property of the page, set by
    /// its first entry. An entry whose positions disagree with the page is written
    /// the page's way — with an empty position list, or without its positions —
    /// because one entry encoded differently would make every later entry on the
    /// page decode as garbage. That can happen when `store_positions` changes
    /// between opens of the same database.
    ///
    /// An entry always fits in an empty page: positions beyond what one page can
    /// hold are not stored (see `encodeEntry`).
    pub fn appendAt(
        self: *Self,
        head: PageId,
        stamp: TokenId,
        tail_hint: PageId,
        entry: PostingEntry,
        store_positions: bool,
    ) PostingError!PageId {
        return self.appendAtWithDocLen(head, stamp, tail_hint, entry, store_positions, 0);
    }

    pub fn appendAtWithDocLen(
        self: *Self,
        head: PageId,
        stamp: TokenId,
        tail_hint: PageId,
        entry: PostingEntry,
        store_positions: bool,
        doc_length_hint: u32,
    ) PostingError!PageId {
        const wants_positions = store_positions and entry.positions != null;
        var encode_buf: [PAGE_DATA_CAPACITY]u8 = undefined;

        var current_page = head;
        var checking_hint = false;
        if (stamp != 0 and tail_hint != 0 and tail_hint != head and self.bp.pm.isValidPage(tail_hint)) {
            current_page = tail_hint;
            checking_hint = true;
        }
        while (true) {
            const frame = self.bp.fetchPage(current_page, .exclusive) catch {
                if (checking_hint) {
                    checking_hint = false;
                    current_page = head;
                    continue;
                }
                return PostingError.BufferPoolError;
            };
            var frame_dirty = false;
            errdefer self.bp.unpinPage(frame, frame_dirty);

            const data = frame.data;
            if (checking_hint) {
                checking_hint = false;
                if (pageHeaderConst(data).page_type != .fts_posting or
                    self.readPageMeta(data, false).token_id != stamp)
                {
                    self.bp.unpinPage(frame, false);
                    current_page = head;
                    continue;
                }
            }
            var posting_header = self.readPageMeta(data, true);

            if (posting_header.layout == .v1) {
                try self.upgradePageToV2(data, &posting_header);
                frame_dirty = true;
            }

            const page_positions = if (posting_header.num_entries == 0)
                wants_positions
            else
                posting_header.hasPositions();
            const encode_len = encodeEntry(entry, page_positions, &encode_buf);

            // Check if there's space
            const current_end: usize = posting_header.data_end;
            if (current_end + encode_len > PAGE_SIZE) {
                if (posting_header.next_page != 0) {
                    const next_page = posting_header.next_page;
                    self.bp.unpinPage(frame, frame_dirty);
                    current_page = next_page;
                    continue;
                }

                // Need to allocate overflow page
                if (stamp != 0) posting_header.token_id = stamp;
                const new_page_id = try self.create(posting_header.token_id);
                posting_header.next_page = new_page_id;
                posting_header.write(data);
                self.bp.unpinPage(frame, true);
                current_page = new_page_id;
                continue;
            }

            if (page_positions) {
                posting_header.flags |= POSTING_ENTRY_FLAG_HAS_POSITIONS;
            } else {
                posting_header.flags &= ~POSTING_ENTRY_FLAG_HAS_POSITIONS;
            }
            if (stamp != 0) posting_header.token_id = stamp;

            // Write entry and update self-validating BMW1 summary
            const meta_before = posting_header;
            @memcpy(data[current_end..][0..encode_len], encode_buf[0..encode_len]);

            // Update header
            posting_header.num_entries += 1;
            posting_header.data_end = @intCast(current_end + encode_len);
            posting_header.write(data);
            BmwPageSummary.recordAppend(
                data,
                meta_before,
                current_end,
                posting_header.data_end,
                entry.term_freq,
                doc_length_hint,
            );

            self.bp.unpinPage(frame, true);
            return current_page;
        }
    }

    /// Get iterator for reading posting list
    pub fn iterate(self: *Self, page_id: PageId) PostingError!PostingIterator {
        return PostingIterator.init(self, page_id);
    }

    /// Result of removing an entry from posting list
    pub const RemovalResult = struct {
        found: bool,
        term_freq: u32,
        /// The list's last page, when the removal changed which page that
        /// is; 0 when it did not.
        tail: PageId = 0,
        /// The list holds no entries now and is down to its head page,
        /// which the caller should free along with the list's entry.
        list_empty: bool = false,
    };

    /// Remove an entry from a posting list by doc_id
    /// Returns the term frequency of the removed entry if found
    ///
    /// The page the entry leaves takes in the next page's entries when they
    /// fit, and the next page is freed; a last page left empty is unlinked
    /// and freed. So pages that removals empty go back to the file, and two
    /// neighbouring pages never stay together less than a page's worth.
    pub fn removeEntry(self: *Self, posting_page: PageId, target_doc_id: DocId) PostingError!RemovalResult {
        var current_page = posting_page;
        var prev_page: PageId = 0;

        while (current_page != 0) {
            const frame = self.bp.fetchPage(current_page, .exclusive) catch {
                return PostingError.BufferPoolError;
            };

            const data = frame.data;
            var header = self.readPageMeta(data, true);
            const has_positions = header.hasPositions();

            // Find the entry's bytes; the page's other entries stay as they
            // are encoded, so nothing is decoded into memory or re-encoded.
            var found: ?struct { start: usize, end: usize, term_freq: u32 } = null;
            var offset: usize = header.data_start;
            for (0..header.num_entries) |_| {
                const entry_start = offset;
                const doc_result = decodeVarint(data[offset..]);
                offset += doc_result.bytes;
                const freq_result = decodeVarint(data[offset..]);
                offset += freq_result.bytes;
                if (has_positions) {
                    const pos_count_result = decodeVarint(data[offset..]);
                    offset += pos_count_result.bytes;
                    for (0..@intCast(pos_count_result.value)) |_| {
                        offset += decodeVarint(data[offset..]).bytes;
                    }
                }
                if (doc_result.value == target_doc_id) {
                    found = .{ .start = entry_start, .end = offset, .term_freq = @intCast(freq_result.value) };
                    break;
                }
            }

            if (found) |removed| {
                if (header.layout == .v1) {
                    self.ensureFormatV2() catch |err| {
                        self.bp.unpinPage(frame, false);
                        return err;
                    };
                    header.layout = .v2;
                }

                // Close the gap the entry leaves.
                const old_end: usize = header.data_end;
                if (removed.end > old_end or old_end > PAGE_SIZE) {
                    self.bp.unpinPage(frame, false);
                    return PostingError.InvalidData;
                }
                const width = removed.end - removed.start;
                std.mem.copyForwards(u8, data[removed.start .. old_end - width], data[removed.end..old_end]);
                @memset(data[old_end - width .. old_end], 0);
                header.data_end = @intCast(old_end - width);
                header.num_entries -= 1;

                // Skip pointers, on a page an earlier release filled them
                // on, name byte offsets the rewrite has moved.
                self.clearSkipPointers(data, header);
                header.num_skip_pointers = 0;

                header.write(data);

                var result: RemovalResult = .{ .found = true, .term_freq = removed.term_freq };
                self.mergeNextPage(current_page, data, &header, &result) catch |err| {
                    self.bp.unpinPage(frame, true);
                    return err;
                };
                self.bp.unpinPage(frame, true);

                if (header.num_entries == 0 and header.next_page == 0) {
                    if (prev_page == 0) {
                        result.list_empty = true;
                    } else {
                        try self.unlinkLastPage(prev_page, current_page);
                        result.tail = prev_page;
                    }
                }
                return result;
            }

            // Entry not found in this page, try next
            const next_page = header.next_page;
            self.bp.unpinPage(frame, false);
            prev_page = current_page;
            current_page = next_page;
        }

        return .{ .found = false, .term_freq = 0 };
    }

    /// Move the entries of the page after `page_id` onto it, when they fit
    /// and are encoded the same way, and free that page. `data` and `header`
    /// are `page_id`'s, pinned exclusively by the caller.
    fn mergeNextPage(self: *Self, page_id: PageId, data: []u8, header: *PostingPageMeta, result: *RemovalResult) PostingError!void {
        const next_id = header.next_page;
        if (next_id == 0) return;
        const next = self.bp.fetchPage(next_id, .shared) catch return PostingError.BufferPoolError;
        const next_data = next.data;
        if (pageHeaderConst(next_data).page_type != .fts_posting) {
            self.bp.unpinPage(next, false);
            return;
        }
        const next_meta = self.readPageMeta(next_data, true);
        const used: usize = next_meta.data_end - next_meta.data_start;
        const same_encoding = header.num_entries == 0 or next_meta.num_entries == 0 or
            header.hasPositions() == next_meta.hasPositions();
        if (!same_encoding or @as(usize, header.data_end) + used > PAGE_SIZE) {
            self.bp.unpinPage(next, false);
            return;
        }

        @memcpy(data[header.data_end..][0..used], next_data[next_meta.data_start..][0..used]);
        if (header.num_entries == 0) {
            header.flags = (header.flags & ~POSTING_ENTRY_FLAG_HAS_POSITIONS) |
                (next_meta.flags & POSTING_ENTRY_FLAG_HAS_POSITIONS);
        }
        header.num_entries += next_meta.num_entries;
        header.data_end += @intCast(used);
        header.next_page = next_meta.next_page;
        header.write(data);
        self.bp.unpinPage(next, false);

        self.bp.freePage(next_id) catch return PostingError.BufferPoolError;
        if (header.next_page == 0) result.tail = page_id;
    }

    /// Unlink `page_id`, the empty last page of a list, from `prev_id`
    /// before it, and free it.
    fn unlinkLastPage(self: *Self, prev_id: PageId, page_id: PageId) PostingError!void {
        const frame = self.bp.fetchPage(prev_id, .exclusive) catch return PostingError.BufferPoolError;
        var meta = self.readPageMeta(frame.data, false);
        if (meta.next_page != page_id) {
            self.bp.unpinPage(frame, false);
            return;
        }
        meta.next_page = 0;
        meta.write(frame.data);
        self.bp.unpinPage(frame, true);
        self.bp.freePage(page_id) catch return PostingError.BufferPoolError;
    }

    /// Free every page of the list that starts at `head`.
    ///
    /// Stops at a page that is not a posting page, rather than freeing what
    /// a damaged link points at, and after as many pages as the file holds,
    /// so a chain that loops ends.
    pub fn freeList(self: *Self, head: PageId) PostingError!void {
        var current = head;
        var budget = self.bp.pm.pageCount();
        while (current != 0 and budget > 0) : (budget -= 1) {
            if (!self.bp.pm.isValidPage(current)) return;
            const frame = self.bp.fetchPage(current, .shared) catch return PostingError.BufferPoolError;
            if (pageHeaderConst(frame.data).page_type != .fts_posting) {
                self.bp.unpinPage(frame, false);
                return;
            }
            const next = self.readPageMeta(frame.data, false).next_page;
            self.bp.unpinPage(frame, false);
            self.bp.freePage(current) catch return PostingError.BufferPoolError;
            current = next;
        }
    }
};

/// Iterator for reading posting entries
pub const PostingIterator = struct {
    store: *PostingStore,
    current_page: PageId,
    current_offset: usize,
    entries_read: u32,
    total_entries: u32,
    data_start: usize, // Start of posting data (after the skip-pointer area)
    last_doc_id: DocId, // Never read: entries store whole doc ids, not deltas
    has_positions: bool,
    done: bool,
    page_budget: u32,
    /// Entries decoded ahead by `next`, so a page is pinned once per batch
    /// rather than once per entry. `entries_read` counts what was decoded,
    /// so it is ahead of what was returned while the batch is not drained.
    batch: [BATCH_SIZE]BatchEntry = undefined,
    batch_len: u16 = 0,
    batch_pos: u16 = 0,

    const Self = @This();
    const BATCH_SIZE = 128;
    const BatchEntry = struct { doc_id: DocId, term_freq: u32 };

    pub fn init(store: *PostingStore, page_id: PageId) PostingError!Self {
        // Read header to get entry count and flags
        const frame = store.bp.fetchPage(page_id, .shared) catch {
            return PostingError.BufferPoolError;
        };
        defer store.bp.unpinPage(frame, false);

        const header = store.readPageMeta(frame.data, false);
        if (header.data_start > PAGE_SIZE) return PostingError.InvalidData;

        return Self{
            .store = store,
            .current_page = page_id,
            .current_offset = header.data_start,
            .entries_read = 0,
            .total_entries = header.num_entries,
            .data_start = header.data_start,
            .last_doc_id = 0,
            .has_positions = header.hasPositions(),
            // Not `num_entries == 0`: removals can empty the head page while
            // later pages still hold entries. Reading follows the chain past
            // empty pages and decides when the list is finished.
            .done = false,
            .page_budget = store.bp.pm.pageCount(),
        };
    }

    /// Get the next posting entry (without positions)
    ///
    /// Decodes up to BATCH_SIZE entries per page pin. Do not mix with
    /// `nextWithPositions` on one iterator.
    pub fn next(self: *Self) PostingError!?PostingEntry {
        if (self.batch_pos == self.batch_len) {
            try self.refill();
            if (self.batch_len == 0) return null;
        }
        const e = self.batch[self.batch_pos];
        self.batch_pos += 1;
        return .{ .doc_id = e.doc_id, .term_freq = e.term_freq, .positions = null };
    }

    /// Decode the next run of entries, following the chain to the next page
    /// when this one is used up. Leaves an empty batch at the end of the list.
    fn refill(self: *Self) PostingError!void {
        self.batch_len = 0;
        self.batch_pos = 0;
        while (!self.done) {
            const frame = self.store.bp.fetchPage(self.current_page, .shared) catch {
                return PostingError.BufferPoolError;
            };
            const data = frame.data;
            const header = self.store.readPageMeta(data, false);

            if (self.entries_read >= header.num_entries) {
                const next_page = header.next_page;
                self.store.bp.unpinPage(frame, false);
                if (next_page == 0) {
                    self.done = true;
                    return;
                }
                if (self.page_budget == 0) return PostingError.InvalidData;
                self.page_budget -= 1;
                const next_frame = self.store.bp.fetchPage(next_page, .shared) catch {
                    return PostingError.BufferPoolError;
                };
                const next_header = self.store.readPageMeta(next_frame.data, false);
                self.store.bp.unpinPage(next_frame, false);
                if (next_header.data_start > PAGE_SIZE) return PostingError.InvalidData;
                self.current_page = next_page;
                self.entries_read = 0;
                self.current_offset = next_header.data_start;
                self.total_entries = next_header.num_entries;
                self.data_start = next_header.data_start;
                self.has_positions = next_header.hasPositions();
                continue;
            }

            const page_has_positions = header.hasPositions();
            var offset = self.current_offset;
            while (self.entries_read < header.num_entries and self.batch_len < BATCH_SIZE) {
                if (offset >= PAGE_SIZE) {
                    self.store.bp.unpinPage(frame, false);
                    return PostingError.InvalidData;
                }
                const doc_result = decodeVarint(data[offset..]);
                offset += doc_result.bytes;
                if (offset >= PAGE_SIZE) {
                    self.store.bp.unpinPage(frame, false);
                    return PostingError.InvalidData;
                }
                const freq_result = decodeVarint(data[offset..]);
                offset += freq_result.bytes;
                if (page_has_positions) {
                    if (offset >= PAGE_SIZE) {
                        self.store.bp.unpinPage(frame, false);
                        return PostingError.InvalidData;
                    }
                    const pos_count_result = decodeVarint(data[offset..]);
                    offset += pos_count_result.bytes;
                    for (0..@intCast(pos_count_result.value)) |_| {
                        if (offset >= PAGE_SIZE) {
                            self.store.bp.unpinPage(frame, false);
                            return PostingError.InvalidData;
                        }
                        offset += decodeVarint(data[offset..]).bytes;
                    }
                }
                self.batch[self.batch_len] = .{
                    .doc_id = doc_result.value,
                    .term_freq = @intCast(freq_result.value),
                };
                self.batch_len += 1;
                self.entries_read += 1;
            }
            self.current_offset = offset;
            self.store.bp.unpinPage(frame, false);
            return;
        }
    }

    /// Get the next posting entry whose BM25 upper bound can strictly exceed
    /// `threshold`, using self-validating `BMW1` page and 64-entry block summaries
    /// to skip entire 4 KB pages and 64-entry varint blocks without decoding them.
    ///
    /// `scorer` must provide `fn score(self, term_freq: u32, doc_length: u32) f32`
    /// where `score` increases with `term_freq` and decreases with `doc_length`.
    pub fn nextAboveThreshold(
        self: *Self,
        scorer: anytype,
        threshold: f32,
    ) PostingError!?PostingEntry {
        while (true) {
            if (self.batch_pos < self.batch_len) {
                const e = self.batch[self.batch_pos];
                self.batch_pos += 1;
                if (scorer.score(e.term_freq, @max(e.term_freq, 1)) <= threshold) continue;
                return .{ .doc_id = e.doc_id, .term_freq = e.term_freq, .positions = null };
            }
            try self.refillAboveThreshold(scorer, threshold);
            if (self.batch_len == 0) return null;
        }
    }

    fn refillAboveThreshold(
        self: *Self,
        scorer: anytype,
        threshold: f32,
    ) PostingError!void {
        self.batch_len = 0;
        self.batch_pos = 0;
        while (!self.done and self.batch_len == 0) {
            const frame = self.store.bp.fetchPage(self.current_page, .shared) catch {
                return PostingError.BufferPoolError;
            };
            const data = frame.data;
            const header = self.store.readPageMeta(data, true);

            // Fast whole-page BMW1 skip when at the start of a page (or whole-page upper bound <= threshold).
            const maybe_bmw = BmwPageSummary.readValid(data, header);
            if (maybe_bmw) |bmw| {
                if (self.entries_read < header.num_entries and
                    scorer.score(bmw.page_max_tf, bmw.page_min_dl) <= threshold)
                {
                    self.entries_read = header.num_entries;
                }
            }

            if (self.entries_read >= header.num_entries) {
                const next_page = header.next_page;
                self.store.bp.unpinPage(frame, false);
                if (next_page == 0) {
                    self.done = true;
                    return;
                }
                if (self.page_budget == 0) return PostingError.InvalidData;
                self.page_budget -= 1;
                const next_frame = self.store.bp.fetchPage(next_page, .shared) catch {
                    return PostingError.BufferPoolError;
                };
                const next_header = self.store.readPageMeta(next_frame.data, false);
                self.store.bp.unpinPage(next_frame, false);
                if (next_header.data_start > PAGE_SIZE) return PostingError.InvalidData;
                self.current_page = next_page;
                self.entries_read = 0;
                self.current_offset = next_header.data_start;
                self.total_entries = next_header.num_entries;
                self.data_start = next_header.data_start;
                self.has_positions = next_header.hasPositions();
                continue;
            }

            const page_has_positions = header.hasPositions();
            if (maybe_bmw) |bmw| {
                // Locate the 64-entry BMW1 block containing `self.entries_read`,
                // skipping any 64-entry blocks whose `score(max_tf, min_dl) <= threshold`!
                var cum_entries: u32 = 0;
                var b_idx: usize = 0;
                while (b_idx < bmw.block_count and self.batch_len < BATCH_SIZE) : (b_idx += 1) {
                    const blk = BmwPageSummary.readBlock(data, b_idx);
                    const blk_end_entries = cum_entries + blk.entry_count;
                    if (self.entries_read >= blk_end_entries) {
                        cum_entries = blk_end_entries;
                        continue;
                    }

                    const blk_max_tf: u32 = if (blk.max_tf == std.math.maxInt(u16))
                        bmw.page_max_tf
                    else
                        blk.max_tf;
                    const blk_min_dl: u32 = @max(@as(u32, blk.min_dl), 1);

                    if (scorer.score(blk_max_tf, blk_min_dl) <= threshold) {
                        // Jump straight past this entire block without decoding varints!
                        self.entries_read = blk_end_entries;
                        if (b_idx + 1 < bmw.block_count) {
                            const next_blk = BmwPageSummary.readBlock(data, b_idx + 1);
                            self.current_offset = next_blk.start_offset;
                        } else {
                            self.current_offset = header.data_end;
                        }
                        cum_entries = blk_end_entries;
                        continue;
                    }

                    // Decode remaining postings in this qualifying block.
                    var offset = self.current_offset;
                    while (self.entries_read < blk_end_entries and
                        self.entries_read < header.num_entries and
                        self.batch_len < BATCH_SIZE)
                    {
                        if (offset >= PAGE_SIZE) {
                            self.store.bp.unpinPage(frame, false);
                            return PostingError.InvalidData;
                        }
                        const doc_result = decodeVarint(data[offset..]);
                        offset += doc_result.bytes;
                        if (offset >= PAGE_SIZE) {
                            self.store.bp.unpinPage(frame, false);
                            return PostingError.InvalidData;
                        }
                        const freq_result = decodeVarint(data[offset..]);
                        offset += freq_result.bytes;
                        if (page_has_positions) {
                            if (offset >= PAGE_SIZE) {
                                self.store.bp.unpinPage(frame, false);
                                return PostingError.InvalidData;
                            }
                            const pos_count_result = decodeVarint(data[offset..]);
                            offset += pos_count_result.bytes;
                            for (0..@intCast(pos_count_result.value)) |_| {
                                if (offset >= PAGE_SIZE) {
                                    self.store.bp.unpinPage(frame, false);
                                    return PostingError.InvalidData;
                                }
                                offset += decodeVarint(data[offset..]).bytes;
                            }
                        }
                        self.entries_read += 1;
                        const tf: u32 = @intCast(freq_result.value);
                        const entry_min_dl = @max(blk_min_dl, @max(tf, 1));
                        if (scorer.score(tf, entry_min_dl) > threshold) {
                            self.batch[self.batch_len] = .{
                                .doc_id = doc_result.value,
                                .term_freq = tf,
                            };
                            self.batch_len += 1;
                        }
                    }
                    self.current_offset = offset;
                    cum_entries = blk_end_entries;
                    if (self.batch_len >= BATCH_SIZE) break;
                }
                self.store.bp.unpinPage(frame, false);
                continue;
            }

            // Fallback when page has no valid BMW1 summary (v1 page or post-delete page).
            var offset = self.current_offset;
            while (self.entries_read < header.num_entries and self.batch_len < BATCH_SIZE) {
                if (offset >= PAGE_SIZE) {
                    self.store.bp.unpinPage(frame, false);
                    return PostingError.InvalidData;
                }
                const doc_result = decodeVarint(data[offset..]);
                offset += doc_result.bytes;
                if (offset >= PAGE_SIZE) {
                    self.store.bp.unpinPage(frame, false);
                    return PostingError.InvalidData;
                }
                const freq_result = decodeVarint(data[offset..]);
                offset += freq_result.bytes;
                if (page_has_positions) {
                    if (offset >= PAGE_SIZE) {
                        self.store.bp.unpinPage(frame, false);
                        return PostingError.InvalidData;
                    }
                    const pos_count_result = decodeVarint(data[offset..]);
                    offset += pos_count_result.bytes;
                    for (0..@intCast(pos_count_result.value)) |_| {
                        if (offset >= PAGE_SIZE) {
                            self.store.bp.unpinPage(frame, false);
                            return PostingError.InvalidData;
                        }
                        offset += decodeVarint(data[offset..]).bytes;
                    }
                }
                self.entries_read += 1;
                const tf: u32 = @intCast(freq_result.value);
                if (scorer.score(tf, @max(tf, 1)) > threshold) {
                    self.batch[self.batch_len] = .{
                        .doc_id = doc_result.value,
                        .term_freq = tf,
                    };
                    self.batch_len += 1;
                }
            }
            self.current_offset = offset;
            self.store.bp.unpinPage(frame, false);
        }
    }

    /// Get the next posting entry whose `doc_id` is in `wanted` (with allocated
    /// `positions`), skipping all non-wanted entries inside each pinned page
    /// with zero heap allocations and minimal buffer-pool pin churn.
    pub fn nextFilteredPositions(
        self: *Self,
        allocator: Allocator,
        wanted: *const std.AutoHashMapUnmanaged(DocId, u32),
    ) PostingError!?PostingEntry {
        std.debug.assert(self.batch_pos == self.batch_len);
        while (!self.done) {
            const frame = self.store.bp.fetchPage(self.current_page, .shared) catch {
                return PostingError.BufferPoolError;
            };
            const data = frame.data;
            const header = self.store.readPageMeta(data, false);
            const page_has_positions = header.hasPositions();

            while (self.entries_read < header.num_entries) {
                if (self.current_offset >= PAGE_SIZE) {
                    self.store.bp.unpinPage(frame, false);
                    return PostingError.InvalidData;
                }
                const doc_result = decodeVarint(data[self.current_offset..]);
                self.current_offset += doc_result.bytes;

                if (self.current_offset >= PAGE_SIZE) {
                    self.store.bp.unpinPage(frame, false);
                    return PostingError.InvalidData;
                }
                const freq_result = decodeVarint(data[self.current_offset..]);
                self.current_offset += freq_result.bytes;

                const is_wanted = wanted.contains(doc_result.value);
                var positions: ?[]u32 = null;
                if (page_has_positions) {
                    if (self.current_offset >= PAGE_SIZE) {
                        self.store.bp.unpinPage(frame, false);
                        return PostingError.InvalidData;
                    }
                    const pos_count_result = decodeVarint(data[self.current_offset..]);
                    self.current_offset += pos_count_result.bytes;
                    const pos_count: usize = @intCast(pos_count_result.value);

                    if (is_wanted and pos_count > 0) {
                        const buf = allocator.alloc(u32, pos_count) catch {
                            self.store.bp.unpinPage(frame, false);
                            return PostingError.OutOfMemory;
                        };
                        for (0..pos_count) |i| {
                            if (self.current_offset >= PAGE_SIZE) {
                                allocator.free(buf);
                                self.store.bp.unpinPage(frame, false);
                                return PostingError.InvalidData;
                            }
                            const pos_result = decodeVarint(data[self.current_offset..]);
                            self.current_offset += pos_result.bytes;
                            buf[i] = @intCast(pos_result.value);
                        }
                        positions = buf;
                    } else {
                        for (0..pos_count) |_| {
                            if (self.current_offset >= PAGE_SIZE) {
                                self.store.bp.unpinPage(frame, false);
                                return PostingError.InvalidData;
                            }
                            const pos_result = decodeVarint(data[self.current_offset..]);
                            self.current_offset += pos_result.bytes;
                        }
                    }
                }

                self.entries_read += 1;
                if (is_wanted) {
                    self.store.bp.unpinPage(frame, false);
                    return PostingEntry{
                        .doc_id = doc_result.value,
                        .term_freq = @intCast(freq_result.value),
                        .positions = positions,
                    };
                }
            }

            const next_page_id = header.next_page;
            self.store.bp.unpinPage(frame, false);

            if (next_page_id != 0) {
                if (self.page_budget == 0) return PostingError.InvalidData;
                self.page_budget -= 1;
                self.current_page = next_page_id;
                self.entries_read = 0;

                const next_frame = self.store.bp.fetchPage(next_page_id, .shared) catch {
                    return PostingError.BufferPoolError;
                };
                const next_header = self.store.readPageMeta(next_frame.data, false);
                self.store.bp.unpinPage(next_frame, false);
                if (next_header.data_start > PAGE_SIZE) return PostingError.InvalidData;
                self.current_offset = next_header.data_start;
                self.total_entries = next_header.num_entries;
                self.data_start = next_header.data_start;
                self.has_positions = next_header.hasPositions();
            } else {
                self.done = true;
                return null;
            }
        }
        return null;
    }

    /// Get the next posting entry with positions (caller must free positions)
    pub fn nextWithPositions(self: *Self, allocator: Allocator) PostingError!?PostingEntry {
        std.debug.assert(self.batch_pos == self.batch_len); // do not mix with next()
        return self.nextInternal(allocator);
    }

    fn nextInternal(self: *Self, allocator: ?Allocator) PostingError!?PostingEntry {
        if (self.done) return null;

        const frame = self.store.bp.fetchPage(self.current_page, .shared) catch {
            return PostingError.BufferPoolError;
        };
        defer self.store.bp.unpinPage(frame, false);

        const data = frame.data;
        const header = self.store.readPageMeta(data, false);
        const page_has_positions = header.hasPositions();

        if (self.entries_read >= header.num_entries) {
            // Check for next page
            if (header.next_page != 0) {
                if (self.page_budget == 0) return PostingError.InvalidData;
                self.page_budget -= 1;
                self.current_page = header.next_page;
                self.entries_read = 0;

                // Update has_positions for new page
                const next_frame = self.store.bp.fetchPage(header.next_page, .shared) catch {
                    return PostingError.BufferPoolError;
                };
                defer self.store.bp.unpinPage(next_frame, false);
                const next_header = self.store.readPageMeta(next_frame.data, false);
                if (next_header.data_start > PAGE_SIZE) return PostingError.InvalidData;
                self.current_offset = next_header.data_start;
                self.total_entries = next_header.num_entries;
                self.data_start = next_header.data_start;
                self.has_positions = next_header.hasPositions();

                // Recursively get from next page
                return self.nextInternal(allocator);
            }
            self.done = true;
            return null;
        }

        // Decode entry
        if (self.current_offset >= PAGE_SIZE) return PostingError.InvalidData;
        const doc_result = decodeVarint(data[self.current_offset..]);
        self.current_offset += doc_result.bytes;

        if (self.current_offset >= PAGE_SIZE) return PostingError.InvalidData;
        const freq_result = decodeVarint(data[self.current_offset..]);
        self.current_offset += freq_result.bytes;

        // Decode positions if present
        var positions: ?[]u32 = null;
        errdefer if (positions) |p| allocator.?.free(p);
        if (page_has_positions) {
            if (self.current_offset >= PAGE_SIZE) return PostingError.InvalidData;
            const pos_count_result = decodeVarint(data[self.current_offset..]);
            self.current_offset += pos_count_result.bytes;
            const pos_count: usize = @intCast(pos_count_result.value);

            if (allocator != null and pos_count > 0) {
                // Allocate and read positions
                positions = allocator.?.alloc(u32, pos_count) catch {
                    return PostingError.OutOfMemory;
                };
                for (0..pos_count) |i| {
                    if (self.current_offset >= PAGE_SIZE) return PostingError.InvalidData;
                    const pos_result = decodeVarint(data[self.current_offset..]);
                    self.current_offset += pos_result.bytes;
                    positions.?[i] = @intCast(pos_result.value);
                }
            } else {
                // Skip positions
                for (0..pos_count) |_| {
                    if (self.current_offset >= PAGE_SIZE) return PostingError.InvalidData;
                    const pos_result = decodeVarint(data[self.current_offset..]);
                    self.current_offset += pos_result.bytes;
                }
            }
        }

        self.entries_read += 1;

        return PostingEntry{
            .doc_id = doc_result.value,
            .term_freq = @intCast(freq_result.value),
            .positions = if (positions) |p| p else null,
        };
    }

    /// Clean up iterator resources
    pub fn deinit(self: *Self) void {
        _ = self;
        // No resources to clean up currently
    }
};

/// Zero-I/O iterator over an inline posting slice stored inside an `fts_dict` leaf.
pub const InlinePostingIterator = struct {
    data: []const u8,
    offset: usize = 0,
    entries_read: u32 = 0,
    total_entries: u32,
    has_positions: bool,

    const Self = @This();

    pub fn init(data: []const u8, total_entries: u32, has_positions: bool) Self {
        return .{
            .data = data,
            .total_entries = total_entries,
            .has_positions = has_positions,
        };
    }

    pub fn next(self: *Self) PostingError!?PostingEntry {
        if (self.entries_read >= self.total_entries) return null;
        if (self.offset >= self.data.len) return PostingError.InvalidData;
        const doc_res = decodeVarint(self.data[self.offset..]);
        self.offset += doc_res.bytes;
        if (self.offset > self.data.len) return PostingError.InvalidData;
        const freq_res = decodeVarint(self.data[self.offset..]);
        self.offset += freq_res.bytes;
        if (self.has_positions) {
            if (self.offset >= self.data.len) return PostingError.InvalidData;
            const pos_cnt = decodeVarint(self.data[self.offset..]);
            self.offset += pos_cnt.bytes;
            for (0..@intCast(pos_cnt.value)) |_| {
                if (self.offset >= self.data.len) return PostingError.InvalidData;
                self.offset += decodeVarint(self.data[self.offset..]).bytes;
            }
        }
        self.entries_read += 1;
        return .{
            .doc_id = doc_res.value,
            .term_freq = @intCast(freq_res.value),
            .positions = null,
        };
    }

    pub fn nextWithPositions(self: *Self, allocator: Allocator) PostingError!?PostingEntry {
        if (self.entries_read >= self.total_entries) return null;
        if (self.offset >= self.data.len) return PostingError.InvalidData;
        const doc_res = decodeVarint(self.data[self.offset..]);
        self.offset += doc_res.bytes;
        if (self.offset > self.data.len) return PostingError.InvalidData;
        const freq_res = decodeVarint(self.data[self.offset..]);
        self.offset += freq_res.bytes;

        var positions: ?[]u32 = null;
        errdefer if (positions) |p| allocator.free(p);
        if (self.has_positions) {
            if (self.offset >= self.data.len) return PostingError.InvalidData;
            const pos_cnt_res = decodeVarint(self.data[self.offset..]);
            self.offset += pos_cnt_res.bytes;
            const pos_count: usize = @intCast(pos_cnt_res.value);
            if (pos_count > 0) {
                positions = allocator.alloc(u32, pos_count) catch return PostingError.OutOfMemory;
                for (0..pos_count) |i| {
                    if (self.offset >= self.data.len) return PostingError.InvalidData;
                    const p_res = decodeVarint(self.data[self.offset..]);
                    self.offset += p_res.bytes;
                    positions.?[i] = @intCast(p_res.value);
                }
            }
        }
        self.entries_read += 1;
        return .{
            .doc_id = doc_res.value,
            .term_freq = @intCast(freq_res.value),
            .positions = positions,
        };
    }

    pub fn nextFilteredPositions(
        self: *Self,
        allocator: Allocator,
        wanted: *const std.AutoHashMapUnmanaged(DocId, u32),
    ) PostingError!?PostingEntry {
        while (self.entries_read < self.total_entries) {
            if (self.offset >= self.data.len) return PostingError.InvalidData;
            const doc_res = decodeVarint(self.data[self.offset..]);
            self.offset += doc_res.bytes;
            if (self.offset > self.data.len) return PostingError.InvalidData;
            const freq_res = decodeVarint(self.data[self.offset..]);
            self.offset += freq_res.bytes;

            const is_wanted = wanted.contains(doc_res.value);
            var positions: ?[]u32 = null;
            if (self.has_positions) {
                if (self.offset >= self.data.len) return PostingError.InvalidData;
                const pos_cnt_res = decodeVarint(self.data[self.offset..]);
                self.offset += pos_cnt_res.bytes;
                const pos_count: usize = @intCast(pos_cnt_res.value);
                if (is_wanted and pos_count > 0) {
                    const buf = allocator.alloc(u32, pos_count) catch return PostingError.OutOfMemory;
                    for (0..pos_count) |i| {
                        if (self.offset >= self.data.len) {
                            allocator.free(buf);
                            return PostingError.InvalidData;
                        }
                        const p_res = decodeVarint(self.data[self.offset..]);
                        self.offset += p_res.bytes;
                        buf[i] = @intCast(p_res.value);
                    }
                    positions = buf;
                } else {
                    for (0..pos_count) |_| {
                        if (self.offset >= self.data.len) return PostingError.InvalidData;
                        self.offset += decodeVarint(self.data[self.offset..]).bytes;
                    }
                }
            }
            self.entries_read += 1;
            if (is_wanted) {
                return .{
                    .doc_id = doc_res.value,
                    .term_freq = @intCast(freq_res.value),
                    .positions = positions,
                };
            }
        }
        return null;
    }
};

/// Remove `target_doc_id` in place from an inline posting slice `buf[0..used_len]`.
pub fn removeInlineEntry(
    buf: []u8,
    used_len: usize,
    num_entries: u32,
    has_positions: bool,
    target_doc_id: DocId,
) PostingError!struct { found: bool, term_freq: u32, new_len: usize } {
    var offset: usize = 0;
    for (0..num_entries) |_| {
        if (offset >= used_len) return PostingError.InvalidData;
        const entry_start = offset;
        const doc_res = decodeVarint(buf[offset..used_len]);
        offset += doc_res.bytes;
        if (offset > used_len) return PostingError.InvalidData;
        const freq_res = decodeVarint(buf[offset..used_len]);
        offset += freq_res.bytes;
        if (has_positions) {
            if (offset >= used_len) return PostingError.InvalidData;
            const pos_cnt = decodeVarint(buf[offset..used_len]);
            offset += pos_cnt.bytes;
            for (0..@intCast(pos_cnt.value)) |_| {
                if (offset >= used_len) return PostingError.InvalidData;
                offset += decodeVarint(buf[offset..used_len]).bytes;
            }
        }
        if (offset > used_len) return PostingError.InvalidData;
        if (doc_res.value == target_doc_id) {
            const width = offset - entry_start;
            std.mem.copyForwards(u8, buf[entry_start .. used_len - width], buf[offset..used_len]);
            return .{
                .found = true,
                .term_freq = @intCast(freq_res.value),
                .new_len = used_len - width,
            };
        }
    }
    return .{ .found = false, .term_freq = 0, .new_len = used_len };
}

// ============================================================================
// Variable-Length Integer Encoding (Varint)
// ============================================================================

/// Bytes of posting data one page can hold.
pub const PAGE_DATA_CAPACITY: usize = PAGE_SIZE - DATA_OFFSET;

/// Number of bytes `encodeVarint` writes for a value.
pub fn varintLen(value: u64) usize {
    var v = value;
    var len: usize = 1;
    while (v >= 0x80) : (v >>= 7) len += 1;
    return len;
}

/// Encode one posting entry into `buf`, returning its length.
///
/// With `with_positions`, the position count and positions follow the doc id
/// and term frequency; an entry that has none records a count of zero. A term
/// can occur in one document more often than one page can record, and an entry
/// is never split across pages, so positions that would not fit are dropped from
/// the end. The term frequency still counts every occurrence, so scoring is
/// unaffected; only phrase matching past that point is lost. The alternative
/// was an entry no page could hold, which used to overrun a 512-byte stack
/// buffer long before reaching that size.
pub fn encodeEntry(entry: PostingEntry, with_positions: bool, buf: *[PAGE_DATA_CAPACITY]u8) usize {
    var len: usize = 0;
    len += encodeVarint(entry.doc_id, buf[len..]);
    len += encodeVarint(entry.term_freq, buf[len..]);
    if (!with_positions) return len;

    const positions = entry.positions orelse &[_]u32{};
    // The kept count is at most the full count, so its varint is no longer.
    const budget = PAGE_DATA_CAPACITY - len - varintLen(positions.len);
    var kept: usize = 0;
    var kept_bytes: usize = 0;
    while (kept < positions.len) : (kept += 1) {
        const size = varintLen(positions[kept]);
        if (kept_bytes + size > budget) break;
        kept_bytes += size;
    }

    len += encodeVarint(kept, buf[len..]);
    for (positions[0..kept]) |pos| {
        len += encodeVarint(pos, buf[len..]);
    }
    return len;
}

/// Encode a u64 as a varint
/// Returns the number of bytes written
pub fn encodeVarint(value: u64, buf: []u8) usize {
    var v = value;
    var i: usize = 0;

    while (v >= 0x80) {
        buf[i] = @as(u8, @truncate(v)) | 0x80;
        v >>= 7;
        i += 1;
    }
    buf[i] = @as(u8, @truncate(v));
    return i + 1;
}

/// Decode a varint from buffer
/// Returns the value and number of bytes read
pub fn decodeVarint(buf: []const u8) struct { value: u64, bytes: usize } {
    var value: u64 = 0;
    var i: usize = 0;

    while (i < buf.len and i < 10) {
        const byte = buf[i];
        if (i == 9) {
            value |= @as(u64, byte & 0x01) << 63;
            i += 1;
            break;
        }
        const shift: u6 = @intCast(i * 7);
        value |= @as(u64, byte & 0x7F) << shift;
        i += 1;

        if (byte & 0x80 == 0) {
            break;
        }
    }

    return .{ .value = value, .bytes = i };
}

// ============================================================================
// Tests
// ============================================================================

test "varint encoding small values" {
    var buf: [10]u8 = undefined;

    // Single byte values (0-127)
    try std.testing.expectEqual(@as(usize, 1), encodeVarint(0, &buf));
    try std.testing.expectEqual(@as(u8, 0), buf[0]);

    try std.testing.expectEqual(@as(usize, 1), encodeVarint(1, &buf));
    try std.testing.expectEqual(@as(u8, 1), buf[0]);

    try std.testing.expectEqual(@as(usize, 1), encodeVarint(127, &buf));
    try std.testing.expectEqual(@as(u8, 127), buf[0]);

    // Two byte values (128-16383)
    try std.testing.expectEqual(@as(usize, 2), encodeVarint(128, &buf));
    try std.testing.expectEqual(@as(usize, 2), encodeVarint(16383, &buf));
}

test "varint roundtrip" {
    var buf: [10]u8 = undefined;

    const test_values = [_]u64{ 0, 1, 127, 128, 255, 256, 16383, 16384, 1000000, 0xFFFFFFFF, 0xFFFFFFFFFFFFFFFF };

    for (test_values) |value| {
        const written = encodeVarint(value, &buf);
        const result = decodeVarint(&buf);

        try std.testing.expectEqual(value, result.value);
        try std.testing.expectEqual(written, result.bytes);
    }
}

test "posting store create and append" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_posting_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var store = PostingStore.init(allocator, &bp);

    // Create posting list for token 1
    const page_id = try store.create(1);

    // Append some entries
    _ = try store.append(page_id, .{ .doc_id = 100, .term_freq = 3, .positions = null });
    _ = try store.append(page_id, .{ .doc_id = 200, .term_freq = 1, .positions = null });
    _ = try store.append(page_id, .{ .doc_id = 350, .term_freq = 5, .positions = null });

    // Read back entries
    var iter = try store.iterate(page_id);
    defer iter.deinit();

    const entry1 = try iter.next();
    try std.testing.expect(entry1 != null);
    try std.testing.expectEqual(@as(DocId, 100), entry1.?.doc_id);
    try std.testing.expectEqual(@as(u32, 3), entry1.?.term_freq);

    const entry2 = try iter.next();
    try std.testing.expect(entry2 != null);
    try std.testing.expectEqual(@as(DocId, 200), entry2.?.doc_id);
    try std.testing.expectEqual(@as(u32, 1), entry2.?.term_freq);

    const entry3 = try iter.next();
    try std.testing.expect(entry3 != null);
    try std.testing.expectEqual(@as(DocId, 350), entry3.?.doc_id);
    try std.testing.expectEqual(@as(u32, 5), entry3.?.term_freq);

    // No more entries
    const entry4 = try iter.next();
    try std.testing.expect(entry4 == null);
}

test "posting pages keep no skip pointers and read pages that have them" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lse_posting_skip_area_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 128 * 4096);
    defer bp.deinit();

    var store = PostingStore.init(allocator, &bp);
    const page_id = try store.create(1);

    // 300 entries fit one page; releases up to 0.16 wrote two skip pointers
    // for them. None are written now.
    for (1..301) |i| {
        _ = try store.append(page_id, .{ .doc_id = @intCast(i * 10), .term_freq = 1, .positions = null });
    }
    {
        const frame = try bp.fetchPage(page_id, .exclusive);
        defer bp.unpinPage(frame, true);
        var header = PostingPageHeader.read(frame.data);
        try std.testing.expectEqual(@as(u32, 300), header.num_entries);
        try std.testing.expectEqual(@as(u16, 0), header.num_skip_pointers);
        // Make it look like a page 0.16.0 wrote: one skip pointer at entry 128.
        var offset: usize = header.data_start;
        for (0..128) |_| {
            offset += decodeVarint(frame.data[offset..]).bytes;
            offset += decodeVarint(frame.data[offset..]).bytes;
        }
        const area = frame.data[HEADER_END_V2..][0..SKIP_POINTER_SIZE];
        std.mem.writeInt(u64, area[0..8], 1290, .little);
        std.mem.writeInt(u32, area[8..12], @intCast(offset - header.data_start), .little);
        std.mem.writeInt(u32, area[12..16], 128, .little);
        header.num_skip_pointers = 1;
        header.write(frame.data);
    }

    // Appending leaves an earlier release's pointers as they are: they name
    // entries that do not move.
    _ = try store.append(page_id, .{ .doc_id = 5, .term_freq = 2, .positions = null });
    {
        const frame = try bp.fetchPage(page_id, .shared);
        defer bp.unpinPage(frame, false);
        try std.testing.expectEqual(@as(u16, 1), PostingPageHeader.read(frame.data).num_skip_pointers);
    }

    var iter = try store.iterate(page_id);
    var count: usize = 0;
    while (try iter.next()) |entry| {
        count += 1;
        if (count <= 300) try std.testing.expectEqual(@as(DocId, count * 10), entry.doc_id);
    }
    try std.testing.expectEqual(@as(usize, 301), count);

    // A removal moves entries, so it clears the area.
    try std.testing.expect((try store.removeEntry(page_id, 10)).found);
    {
        const frame = try bp.fetchPage(page_id, .shared);
        defer bp.unpinPage(frame, false);
        const header = PostingPageHeader.read(frame.data);
        try std.testing.expectEqual(@as(u16, 0), header.num_skip_pointers);
        try std.testing.expectEqual(@as(u32, 300), header.num_entries);
        for (frame.data[HEADER_END_V2..header.data_start]) |byte| try std.testing.expectEqual(@as(u8, 0), byte);
    }
    var after = try store.iterate(page_id);
    count = 0;
    while (try after.next()) |entry| {
        try std.testing.expect(entry.doc_id != 10);
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 300), count);
}

test "posting store lazily upgrades legacy v1 pages on append" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_posting_upgrade_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var store = PostingStore.init(allocator, &bp);

    var file_header = pm.getHeader().*;
    file_header.format_version = 1;
    file_header.min_reader_version = 1;
    try pm.updateHeader(&file_header);

    const page_id = try pm.allocatePage();
    const frame = try bp.fetchPage(page_id, .exclusive);
    {
        const data = frame.data;
        const header = PageHeader.init(.fts_posting);
        @memcpy(data[0..@sizeOf(PageHeader)], std.mem.asBytes(&header));

        var legacy_header = PostingPageHeaderV1{
            .token_id = 1,
            .num_entries = 0,
            .next_page = 0,
            .num_skip_pointers = 0,
            .flags = 0,
            .data_start = @intCast(DATA_OFFSET),
        };

        var offset: usize = DATA_OFFSET;
        offset += encodeVarint(10, data[offset..]);
        offset += encodeVarint(1, data[offset..]);
        offset += encodeVarint(20, data[offset..]);
        offset += encodeVarint(2, data[offset..]);
        legacy_header.num_entries = 2;
        legacy_header.write(data);
    }
    bp.unpinPage(frame, true);

    _ = try store.append(page_id, .{ .doc_id = 30, .term_freq = 3, .positions = null });

    const upgraded_file_header = pm.getHeader().*;
    try std.testing.expectEqual(@as(u16, 2), upgraded_file_header.format_version);
    try std.testing.expectEqual(@as(u16, 2), upgraded_file_header.min_reader_version);

    const upgraded_frame = try bp.fetchPage(page_id, .shared);
    defer bp.unpinPage(upgraded_frame, false);

    try std.testing.expect((pageHeaderConst(upgraded_frame.data).flags & POSTING_PAGE_FLAG_V2_LAYOUT) != 0);

    const upgraded_header = PostingPageHeader.read(upgraded_frame.data);
    try std.testing.expectEqual(@as(u32, 3), upgraded_header.num_entries);
    try std.testing.expectEqual(@as(u32, DATA_OFFSET), upgraded_header.data_start);
    try std.testing.expect(upgraded_header.data_end > upgraded_header.data_start);

    var iter = try store.iterate(page_id);
    defer iter.deinit();

    const e1 = try iter.next();
    try std.testing.expect(e1 != null);
    try std.testing.expectEqual(@as(DocId, 10), e1.?.doc_id);
    try std.testing.expectEqual(@as(u32, 1), e1.?.term_freq);

    const e2 = try iter.next();
    try std.testing.expect(e2 != null);
    try std.testing.expectEqual(@as(DocId, 20), e2.?.doc_id);
    try std.testing.expectEqual(@as(u32, 2), e2.?.term_freq);

    const e3 = try iter.next();
    try std.testing.expect(e3 != null);
    try std.testing.expectEqual(@as(DocId, 30), e3.?.doc_id);
    try std.testing.expectEqual(@as(u32, 3), e3.?.term_freq);
}

test "posting removal closes the entry's gap, on a legacy v1 page too" {
    const allocator = std.testing.allocator;
    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const db_path = "/tmp/lattice_posting_v1_removal_test.db";
    vfs_impl.delete(db_path) catch {};
    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }
    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();
    var store = PostingStore.init(allocator, &bp);

    var file_header = pm.getHeader().*;
    file_header.format_version = 1;
    file_header.min_reader_version = 1;
    try pm.updateHeader(&file_header);

    // A v1 page has no data_end; removal has to find where its entries end.
    // Entries carry positions, so each is more than two bytes.
    const page_id = try pm.allocatePage();
    const frame = try bp.fetchPage(page_id, .exclusive);
    {
        const data = frame.data;
        const header = PageHeader.init(.fts_posting);
        @memcpy(data[0..@sizeOf(PageHeader)], std.mem.asBytes(&header));
        var offset: usize = DATA_OFFSET;
        for ([_]DocId{ 10, 20, 300 }) |doc| {
            offset += encodeVarint(doc, data[offset..]);
            offset += encodeVarint(2, data[offset..]);
            offset += encodeVarint(2, data[offset..]);
            offset += encodeVarint(doc, data[offset..]);
            offset += encodeVarint(doc + 1, data[offset..]);
        }
        var legacy_header = PostingPageHeaderV1{
            .token_id = 1,
            .num_entries = 3,
            .next_page = 0,
            .num_skip_pointers = 0,
            .flags = POSTING_ENTRY_FLAG_HAS_POSITIONS,
            .data_start = @intCast(DATA_OFFSET),
        };
        legacy_header.write(data);
    }
    bp.unpinPage(frame, true);

    const removed = try store.removeEntry(page_id, 20);
    try std.testing.expect(removed.found);
    try std.testing.expectEqual(@as(u32, 2), removed.term_freq);
    try std.testing.expect(!(try store.removeEntry(page_id, 20)).found);

    var iter = try store.iterate(page_id);
    defer iter.deinit();
    for ([_]DocId{ 10, 300 }) |doc| {
        const entry = (try iter.nextWithPositions(allocator)).?;
        defer if (entry.positions) |p| allocator.free(p);
        try std.testing.expectEqual(doc, entry.doc_id);
        try std.testing.expectEqualSlices(u32, &[_]u32{ @intCast(doc), @intCast(doc + 1) }, entry.positions.?);
    }
    try std.testing.expect((try iter.next()) == null);

    // An append lands after the remaining entries, not over them.
    _ = try store.appendWithPositions(page_id, .{ .doc_id = 40, .term_freq = 1, .positions = &[_]u32{7} }, true);
    var again = try store.iterate(page_id);
    defer again.deinit();
    var seen: [3]DocId = undefined;
    for (&seen) |*d| d.* = (try again.next()).?.doc_id;
    try std.testing.expectEqualSlices(DocId, &[_]DocId{ 10, 300, 40 }, &seen);
}

test "posting store appends thousands of entries without stalling" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_posting_stress_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 128 * 4096);
    defer bp.deinit();

    var store = PostingStore.init(allocator, &bp);
    const page_id = try store.create(1);

    for (1..3001) |i| {
        _ = try store.append(page_id, .{
            .doc_id = @intCast(i),
            .term_freq = 1,
            .positions = null,
        });
    }

    var iter = try store.iterate(page_id);
    defer iter.deinit();

    var count: usize = 0;
    var last_doc: DocId = 0;
    while (try iter.next()) |entry| {
        count += 1;
        last_doc = entry.doc_id;
    }

    try std.testing.expectEqual(@as(usize, 3000), count);
    try std.testing.expectEqual(@as(DocId, 3000), last_doc);
}

test "posting iterator reads past a head page that removals emptied" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/s3_lattice_posting_empty_head_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var store = PostingStore.init(allocator, &bp);
    const head = try store.create(1);

    // Three pages, so that both the head and a page in the middle of the chain
    // can be emptied.
    const total: DocId = 4000;
    for (1..total + 1) |i| {
        _ = try store.append(head, .{ .doc_id = @intCast(i), .term_freq = 1, .positions = null });
    }

    var emptied: u32 = 0;
    var page_id = head;
    for (0..2) |_| {
        const frame = try bp.fetchPage(page_id, .shared);
        const header = PostingPageHeader.read(frame.data);
        bp.unpinPage(frame, false);
        try std.testing.expect(header.next_page != 0);
        emptied += header.num_entries;
        page_id = header.next_page;
    }
    const head_count = emptied;

    // Remove everything the first two pages hold.
    for (1..head_count + 1) |i| {
        const removed = try store.removeEntry(head, @intCast(i));
        try std.testing.expect(removed.found);
    }

    var iter = try store.iterate(head);
    defer iter.deinit();
    var count: usize = 0;
    var expected: DocId = head_count + 1;
    while (try iter.next()) |entry| {
        try std.testing.expectEqual(expected, entry.doc_id);
        expected += 1;
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, total - head_count), count);

    // The position-reading path walks the chain on its own.
    var pos_iter = try store.iterate(head);
    defer pos_iter.deinit();
    const first = try pos_iter.nextWithPositions(allocator);
    try std.testing.expect(first != null);
    try std.testing.expectEqual(@as(DocId, head_count + 1), first.?.doc_id);
    if (first.?.positions) |p| allocator.free(p);
}

test "posting store releases full pages before appending to overflow tail" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_posting_overflow_pin_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 2 * 4096);
    defer bp.deinit();

    var store = PostingStore.init(allocator, &bp);
    const page_id = try store.create(1);

    var positions: [256]u32 = undefined;
    for (&positions, 0..) |*position, i| {
        position.* = @intCast(i);
    }

    for (1..41) |i| {
        _ = try store.appendWithPositions(page_id, .{
            .doc_id = @intCast(i),
            .term_freq = 1,
            .positions = positions[0..],
        }, true);

        try std.testing.expectEqual(@as(usize, 0), bp.getStats().pinned_frames);
    }
}

test "posting append trusts a tail hint only on a page of its own list" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lse_posting_tail_hint_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 128 * 4096);
    defer bp.deinit();

    var store = PostingStore.init(allocator, &bp);

    // A list as 0.16.0 made it: its pages carry a counter value, not the head.
    const legacy = try store.create(7);
    for (1..1501) |i| {
        _ = try store.append(legacy, .{ .doc_id = @intCast(i), .term_freq = 1, .positions = null });
    }
    // Another list, made here, several pages long.
    const other = try store.createList();
    var other_tail = other;
    for (1..1501) |i| {
        other_tail = try store.appendAt(other, other, other_tail, .{ .doc_id = @intCast(i), .term_freq = 1, .positions = null }, false);
    }
    try std.testing.expect(other_tail != other);

    // A hint at another list's page is ignored: the entry goes on the
    // legacy list's own last page, which takes on the list's head as its id.
    var tail = try store.appendAt(legacy, legacy, other_tail, .{ .doc_id = 5000, .term_freq = 1, .positions = null }, false);
    try std.testing.expect(tail != legacy and tail != other_tail);
    // A hint at a page that is not a posting page, or past the file, too.
    tail = try store.appendAt(legacy, legacy, pm.pageCount() + 10, .{ .doc_id = 5001, .term_freq = 1, .positions = null }, false);
    const freed = try store.createList();
    try bp.freePage(freed);
    try std.testing.expectEqual(tail, try store.appendAt(legacy, legacy, freed, .{ .doc_id = 5002, .term_freq = 1, .positions = null }, false));
    // The stamped tail is now trusted.
    try std.testing.expectEqual(tail, try store.appendAt(legacy, legacy, tail, .{ .doc_id = 5003, .term_freq = 1, .positions = null }, false));
    // And 0.16.0, appending from the head, still reaches the same tail.
    try std.testing.expectEqual(tail, try store.append(legacy, .{ .doc_id = 5004, .term_freq = 1, .positions = null }));

    for ([_]struct { head: PageId, want: usize, last: DocId }{
        .{ .head = legacy, .want = 1505, .last = 5004 },
        .{ .head = other, .want = 1500, .last = 1500 },
    }) |list| {
        var iter = try store.iterate(list.head);
        defer iter.deinit();
        var count: usize = 0;
        var last: DocId = 0;
        while (try iter.next()) |entry| {
            count += 1;
            last = entry.doc_id;
        }
        try std.testing.expectEqual(list.want, count);
        try std.testing.expectEqual(list.last, last);
    }
}

test "posting removals free emptied pages and merge pages that fit together" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lse_posting_free_pages_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try BufferPool.init(allocator, &pm, 128 * 4096);
    defer bp.deinit();

    var store = PostingStore.init(allocator, &bp);
    const head = try store.createList();
    var tail = head;
    const n: DocId = 4000;
    for (1..n + 1) |i| {
        tail = try store.appendAt(head, head, tail, .{ .doc_id = @intCast(i), .term_freq = 1, .positions = null }, false);
    }

    const Walk = struct {
        fn pages(s: *PostingStore, first: PageId, list: *[64]PageId) !usize {
            var count: usize = 0;
            var at = first;
            while (at != 0) : (count += 1) {
                list[count] = at;
                const frame = try s.bp.fetchPage(at, .shared);
                at = s.readPageMeta(frame.data, false).next_page;
                s.bp.unpinPage(frame, false);
            }
            return count;
        }
    };
    var pages: [64]PageId = undefined;
    const before = try Walk.pages(&store, head, &pages);
    try std.testing.expect(before >= 4);
    try std.testing.expectEqual(tail, pages[before - 1]);

    // Removing every other entry leaves each page half full, so each removal
    // that brings a page and its successor within one page merges them.
    var doc: DocId = 2;
    while (doc <= n) : (doc += 2) {
        const result = try store.removeEntry(head, doc);
        try std.testing.expect(result.found);
        try std.testing.expect(!result.list_empty);
        if (result.tail != 0) tail = result.tail;
    }
    const halved = try Walk.pages(&store, head, &pages);
    try std.testing.expect(halved <= before / 2 + 1);
    try std.testing.expect(pm.deferredFrees().len >= before - halved);
    try std.testing.expectEqual(tail, pages[halved - 1]);

    // What is left still reads in order, and a hinted append lands at the end.
    tail = try store.appendAt(head, head, tail, .{ .doc_id = n + 1, .term_freq = 1, .positions = null }, false);
    {
        var iter = try store.iterate(head);
        defer iter.deinit();
        var expect: DocId = 1;
        while (try iter.next()) |entry| : (expect += 2) {
            try std.testing.expectEqual(expect, entry.doc_id);
        }
        try std.testing.expectEqual(n + 3, expect);
    }

    // Emptying the list from the back frees each last page as it empties
    // and reports the page before it as the new last page.
    var remaining = n + 1;
    while (remaining >= 1) : (remaining -= 2) {
        const result = try store.removeEntry(head, remaining);
        try std.testing.expect(result.found);
        if (result.tail != 0) tail = result.tail;
        if (remaining == 1) {
            try std.testing.expect(result.list_empty);
            break;
        }
        try std.testing.expect(!result.list_empty);
        const count = try Walk.pages(&store, head, &pages);
        try std.testing.expectEqual(tail, pages[count - 1]);
    }
    try std.testing.expectEqual(@as(usize, 1), try Walk.pages(&store, head, &pages));

    try store.freeList(head);
    try std.testing.expect(pm.isDeferredFree(head));
    // A list already freed is not freed twice.
    try store.freeList(head);
}

test "decodeVarint handles maxInt(u64) and malformed 10-byte continuation without overflow" {
    var buf: [10]u8 = undefined;
    const written = encodeVarint(std.math.maxInt(u64), &buf);
    try std.testing.expectEqual(@as(usize, 10), written);
    const decoded = decodeVarint(&buf);
    try std.testing.expectEqual(std.math.maxInt(u64), decoded.value);
    try std.testing.expectEqual(@as(usize, 10), decoded.bytes);

    const malformed = [_]u8{0xFF} ** 12;
    const mal_decoded = decodeVarint(&malformed);
    try std.testing.expectEqual(std.math.maxInt(u64), mal_decoded.value);
    try std.testing.expectEqual(@as(usize, 10), mal_decoded.bytes);
}
