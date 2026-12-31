//! Page Manager for Lattice database.
//!
//! Manages page allocation, I/O, and the file header. All page access
//! goes through this module, which handles checksums and the freelist.

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const vfs = lattice.storage.vfs;
const page = lattice.storage.page;
const journal_mod = lattice.storage.journal;
const types = lattice.core.types;

const File = vfs.File;
const Vfs = vfs.Vfs;
const VfsError = vfs.VfsError;
const LockMode = vfs.LockMode;
const OpenFlags = vfs.OpenFlags;

const PageId = types.PageId;
const PageType = page.PageType;
const PageHeader = page.PageHeader;
const FileFlags = page.FileFlags;
const FileHeader = page.FileHeader;
const IdKeyOrder = lattice.core.id_key.IdKeyOrder;
const calculateChecksum = page.calculateChecksum;

const MAGIC_NUMBER = types.MAGIC_NUMBER;
const FORMAT_VERSION = types.FORMAT_VERSION;
const DEFAULT_PAGE_SIZE = types.DEFAULT_PAGE_SIZE;
const NULL_PAGE = types.NULL_PAGE;

pub fn isValidPageSize(page_size: u32) bool {
    return page_size >= DEFAULT_PAGE_SIZE and page_size <= std.math.maxInt(u16);
}

/// Page Manager errors
pub const PageManagerError = error{
    InvalidHeader,
    InvalidMagic,
    InvalidPageSize,
    VersionTooNew,
    /// The file may be read but needs a newer release to write it (its
    /// `min_writer_version` is above this build's format version).
    WriterVersionTooNew,
    ChecksumMismatch,
    InvalidPageId,
    PageNotAllocated,
    IoError,
    OutOfMemory,
    Unexpected,
    FileNotFound,
    PermissionDenied,
    DiskFull,
    /// Another process holds the database in a way that conflicts with how this
    /// one asked for it.
    DatabaseLocked,
};

/// Options for opening a database file
pub const OpenOptions = struct {
    /// Create the file if it doesn't exist
    create: bool = false,
    /// Open in read-only mode
    read_only: bool = false,
    /// Page size (only used when creating new file)
    page_size: u32 = DEFAULT_PAGE_SIZE,
    /// Take a lock on the file, so processes cannot tread on each other.
    ///
    /// On POSIX, a writer locks Byte 0 exclusively while readers share Byte 1,
    /// allowing concurrent snapshot readers alongside an active writer while
    /// serializing main-file flushes against active readers.
    lock: bool = true,
    /// Keep the checkpoint / main-file flush lock held when creating a brand
    /// new database file so the caller can finish initializing root pages
    /// before any concurrent reader observes the file.
    keep_checkpoint_lock_on_create: bool = false,
    /// The byte order of id keys in a file this open creates (see
    /// `id_key.zig`). An existing file keeps the order it was created with.
    new_file_id_keys: IdKeyOrder = .big,
};

pub const TruncateStats = struct {
    pages_before: u32,
    pages_after: u32,
    pages_removed: u32,
    bytes_reclaimed: u64,
};

/// Manages page allocation and I/O for the database file.
pub const PageManager = struct {
    allocator: Allocator,
    file: File,
    header: FileHeader,
    page_size: u32,
    read_only: bool,
    /// Whether this handle took the file lock, so it knows to let go.
    holds_lock: bool,
    /// Whether this handle currently holds the exclusive checkpoint / main-file
    /// flush lock (Byte 1 on POSIX).
    checkpoint_locked: bool = false,
    /// Pages in the file, header included.
    ///
    /// Kept here rather than asked of the file, because every HNSW neighbour
    /// list and every vector read checks its page id against it, and a syscall
    /// per check made vector search several times slower. It is right as long
    /// as every write goes through this struct, which the file lock guarantees
    /// across processes. Atomic because readers check pages while the writer
    /// allocates them.
    page_count: std.atomic.Value(u32),
    /// Pages freed since the last flush, most recent last.
    ///
    /// Freeing a page used to write a freelist link into it on the spot. But
    /// the database file between flushes is the image the last flush left,
    /// and in that image the page is still part of a tree. Overwriting it
    /// corrupted the one copy recovery starts from. A freed page is now only
    /// remembered here. It can be handed straight back out, and it joins the
    /// freelist in the file when the next flush writes everything together.
    deferred_frees: std.ArrayListUnmanaged(PageId) = .empty,
    deferred_free_set: std.AutoHashMapUnmanaged(PageId, void) = .empty,
    /// The header in memory differs from the one in the file. Like every
    /// other page, the header reaches the file only as part of a flush.
    header_dirty: bool = false,
    /// Optional double-write flush journal so in-place header version raises
    /// (`raiseMinReaderVersionNow`) stay atomic even on AEAD VFS layers where
    /// a 2-byte header update re-encrypts a 4,136-byte physical block across
    /// nine 512-byte disk sectors.
    journal: ?*journal_mod.Journal = null,

    // Lock-free I/O telemetry counters
    disk_reads: compat.Atomic(u64) = .init(0),
    disk_writes: compat.Atomic(u64) = .init(0),
    disk_syncs: compat.Atomic(u64) = .init(0),
    pages_allocated: compat.Atomic(u64) = .init(0),
    pages_freed: compat.Atomic(u64) = .init(0),

    const Self = @This();

    /// Open or create a database file.
    pub fn init(allocator: Allocator, vfs_impl: Vfs, path: []const u8, options: OpenOptions) PageManagerError!Self {
        if (!isValidPageSize(options.page_size)) return PageManagerError.InvalidPageSize;

        const flags = OpenFlags{
            .read = true,
            .write = !options.read_only,
            .create = options.create,
        };

        const file = vfs_impl.open(path, flags) catch |err| {
            return switch (err) {
                VfsError.FileNotFound => PageManagerError.FileNotFound,
                VfsError.PermissionDenied => PageManagerError.PermissionDenied,
                else => PageManagerError.IoError,
            };
        };
        errdefer file.close();

        // Locked before anything is read, because the point of the lock is that
        // nobody else is changing the main file image while this handle inspects it.
        //
        // On POSIX, a writer takes Byte 0 (`.writer`) so a second writer is
        // refused, while a reader takes Byte 1 shared (`.shared`) so readers
        // and a single writer can coexist across processes. Any write to the
        // main database file or journal acquires Byte 1 exclusively first.
        var holds_lock = false;
        if (options.lock) {
            const mode: LockMode = if (options.read_only) .shared else .writer;
            const acquired = file.tryLock(mode) catch return PageManagerError.IoError;
            if (!acquired) return PageManagerError.DatabaseLocked;
            holds_lock = true;
        }
        errdefer if (holds_lock) file.unlock();

        var self = Self{
            .allocator = allocator,
            .file = file,
            .header = undefined,
            .page_size = options.page_size,
            .read_only = options.read_only,
            .holds_lock = holds_lock,
            .checkpoint_locked = false,
            .page_count = .init(0),
        };
        errdefer self.releaseCheckpointLock();

        // A flush that a crash cut short is finished before anything is read
        // from the file: the header may be one of the pages half written.
        {
            const journal_path = std.fmt.allocPrint(allocator, "{s}-journal", .{path}) catch {
                return PageManagerError.OutOfMemory;
            };
            defer allocator.free(journal_path);
            if (vfs_impl.exists(journal_path)) {
                var locked_here = false;
                if (!options.read_only) {
                    if (!(try self.tryAcquireCheckpointLock(50))) {
                        return PageManagerError.DatabaseLocked;
                    }
                    locked_here = true;
                }
                defer if (locked_here) self.releaseCheckpointLock();

                _ = journal_mod.recover(allocator, vfs_impl, journal_path, file, options.read_only) catch |err| {
                    return switch (err) {
                        error.OutOfMemory => PageManagerError.OutOfMemory,
                        else => PageManagerError.IoError,
                    };
                };
            }
        }

        const file_size = file.size() catch return PageManagerError.IoError;

        if (file_size == 0) {
            // Empty file - initialize as new database (like SQLite behavior)
            if (options.read_only) {
                return PageManagerError.InvalidHeader;
            }
            if (!(try self.tryAcquireCheckpointLock(50))) {
                return PageManagerError.DatabaseLocked;
            }
            try self.initNewFile(options.new_file_id_keys);
            if (!options.keep_checkpoint_lock_on_create) {
                self.releaseCheckpointLock();
            }
        } else if (file_size >= DEFAULT_PAGE_SIZE) {
            try self.loadHeader();
        } else {
            return PageManagerError.InvalidHeader;
        }

        return self;
    }

    /// Close the database file.
    pub fn deinit(self: *Self) void {
        self.releaseCheckpointLock();
        // Closing the handle drops the lock on its own, and releasing it first
        // makes that explicit rather than incidental.
        if (self.holds_lock) {
            self.file.unlock();
            self.holds_lock = false;
        }
        self.file.close();
        self.deferred_frees.deinit(self.allocator);
        self.deferred_free_set.deinit(self.allocator);
    }

    /// Like `deinit`, but hand the file back open and still locked instead of
    /// closing it. The caller unlocks and closes it. For replacing a closed
    /// database's file without letting another process in between.
    pub fn deinitKeepingFile(self: *Self) File {
        self.holds_lock = false;
        self.checkpoint_locked = false;
        self.deferred_frees.deinit(self.allocator);
        self.deferred_free_set.deinit(self.allocator);
        return self.file;
    }

    /// Whether this handle holds the file's lock.
    pub fn holdsLock(self: *const Self) bool {
        return self.holds_lock;
    }

    /// Try to acquire the exclusive checkpoint / main-file flush lock (Byte 1),
    /// waiting up to `max_wait_ms` milliseconds if another handle currently
    /// holds a shared snapshot lock on Byte 1.
    pub fn tryAcquireCheckpointLock(self: *Self, max_wait_ms: u32) PageManagerError!bool {
        if (self.read_only or !self.holds_lock) return true;
        if (self.checkpoint_locked) return true;

        var waited_ms: u32 = 0;
        while (true) {
            const acquired = self.file.tryLockCheckpoint() catch return PageManagerError.IoError;
            if (acquired) {
                self.checkpoint_locked = true;
                return true;
            }
            if (waited_ms >= max_wait_ms) return false;
            compat.sleep(1 * std.time.ns_per_ms);
            waited_ms += 1;
        }
    }

    /// Release the exclusive checkpoint / main-file flush lock if held.
    pub fn releaseCheckpointLock(self: *Self) void {
        if (!self.checkpoint_locked) return;
        self.file.unlockCheckpoint();
        self.checkpoint_locked = false;
    }

    /// Initialize a new database file.
    fn initNewFile(self: *Self, id_keys: IdKeyOrder) PageManagerError!void {
        self.header = FileHeader.init(id_keys);
        self.header.page_size = self.page_size;
        self.header.created_timestamp = @intCast(@import("compat").timestamp());
        self.header.modified_timestamp = self.header.created_timestamp;

        // Generate random UUID
        @import("compat").randomBytes(&self.header.file_uuid);

        try self.writeHeader();
    }

    /// Load and validate the file header.
    fn loadHeader(self: *Self) PageManagerError!void {
        var buf: [4096]u8 = undefined;
        const n = self.file.read(0, &buf) catch return PageManagerError.IoError;
        if (n != 4096) return PageManagerError.InvalidHeader;
        _ = self.disk_reads.fetchAdd(1, .monotonic);

        // Copy header from buffer
        self.header = std.mem.bytesAsValue(FileHeader, buf[0..@sizeOf(FileHeader)]).*;

        // Validate magic number
        if (self.header.magic != MAGIC_NUMBER) {
            return PageManagerError.InvalidMagic;
        }

        // Validate version
        if (self.header.min_reader_version > FORMAT_VERSION) {
            return PageManagerError.VersionTooNew;
        }
        // Checked before anything below writes to the header. A file 0.16.0
        // wrote last has no extension, and zero here: no restriction.
        if (!self.read_only and self.header.hasExtension() and
            self.header.min_writer_version > FORMAT_VERSION)
        {
            return PageManagerError.WriterVersionTooNew;
        }

        // Use the page size from the file
        self.page_size = self.header.page_size;
        if (!isValidPageSize(self.page_size)) return PageManagerError.InvalidPageSize;

        // A file extended by a write that a crash cut short ends in part of a
        // page. Nothing refers to it yet, so it is not counted.
        const file_size = self.file.size() catch return PageManagerError.IoError;
        if (file_size < self.page_size) {
            return PageManagerError.InvalidHeader;
        }
        const page_count = std.math.cast(u32, file_size / self.page_size) orelse {
            return PageManagerError.InvalidHeader;
        };
        self.page_count.store(page_count, .release);

        // A header without the format-4 fields was written by 0.16.0 or
        // earlier, or rewritten by it since this release last wrote it; the
        // bytes past its end are zero or stale. Start them afresh. The
        // database fills them in from the file's contents as it opens.
        if (!self.read_only and !self.header.hasExtension()) {
            self.header.resetExtension();
            // 0.16.0 keeps this bit when it writes the header but does not
            // seal the pages it adds, so after it the file has unsealed
            // pages in use again.
            self.header.flags &= ~FileFlags.SEALED_PAGES;
            self.header_dirty = true;
        }

        // A file this release writes declares that releases older than its
        // format must not write it. Never lowered: the check above has
        // already refused a file that asks for a newer writer.
        if (!self.read_only and self.header.min_writer_version < FORMAT_VERSION) {
            self.header.min_writer_version = FORMAT_VERSION;
            self.header_dirty = true;
        }

        // Upgrading the version locks no older reader out: what formats 4
        // and 5 add to a file created before them it can ignore, so the
        // minimum reader stays where it was unless the file holds something
        // that reader would misread (see FileHeader.ReaderReason). Format 5's
        // id key order is fixed when a file is created, so a file created
        // before it keeps little-endian keys and its format-4 readers.
        if (!self.read_only and self.header.format_version < FORMAT_VERSION) {
            const locked_here = !self.checkpoint_locked;
            if (locked_here) {
                if (!(try self.tryAcquireCheckpointLock(50))) {
                    return PageManagerError.DatabaseLocked;
                }
            }
            defer if (locked_here) self.releaseCheckpointLock();

            self.header.format_version = FORMAT_VERSION;
            self.header.min_reader_version = @max(self.header.min_reader_version, types.MIN_READER_VERSION);
            try self.writeHeader();
        }
    }

    /// Write the file header to disk.
    fn writeHeader(self: *Self) PageManagerError!void {
        if (self.read_only) return PageManagerError.PermissionDenied;

        self.header.modified_timestamp = @intCast(@import("compat").timestamp());
        if (self.header.hasExtension() and self.header.vector_sq8_segment_page != NULL_PAGE) {
            self.header.vector_sq8_sync_tag = self.header.computeSq8SyncTag();
        }

        var stack_buf: [4096]u8 align(4096) = undefined;
        const page_alignment = comptime std.mem.Alignment.fromByteUnits(4096);
        const heap_buf: ?[]align(4096) u8 = if (self.page_size == stack_buf.len)
            null
        else
            (self.allocator.alignedAlloc(u8, page_alignment, self.page_size) catch {
                return PageManagerError.OutOfMemory;
            });
        defer if (heap_buf) |hb| self.allocator.free(hb);
        const buf: []align(4096) u8 = if (heap_buf) |hb| hb else &stack_buf;
        @memset(buf, 0);

        const header_bytes = std.mem.asBytes(&self.header);
        @memcpy(buf[0..header_bytes.len], header_bytes);

        self.file.write(0, buf) catch return PageManagerError.IoError;
        _ = self.disk_writes.fetchAdd(1, .monotonic);
        self.noteWritten(0);
    }

    /// Allocate a new page.
    pub fn allocatePage(self: *Self) PageManagerError!PageId {
        if (self.read_only) return PageManagerError.PermissionDenied;

        // A page freed since the last flush is the cheapest to reuse: the
        // file has not heard that it was freed.
        if (self.deferred_frees.pop()) |page_id| {
            _ = self.deferred_free_set.remove(page_id);
            _ = self.pages_allocated.fetchAdd(1, .monotonic);
            return page_id;
        }

        // Try to get from freelist first
        if (self.header.freelist_page != NULL_PAGE) {
            return self.allocateFromFreelist();
        }

        // Allocate new page at end of file. Writing it now only makes the
        // file longer; nothing in the file refers to the page until a flush.
        const page_id: PageId = self.pageCount();

        // Extend file with zeroed page (stack fast-path for standard 4KB pages)
        const offset = self.pageOffset(page_id);
        var stack_zeros: [4096]u8 align(4096) = undefined;
        const page_alignment = comptime std.mem.Alignment.fromByteUnits(4096);
        const heap_zeros: ?[]align(4096) u8 = if (self.page_size == stack_zeros.len)
            null
        else
            (self.allocator.alignedAlloc(u8, page_alignment, self.page_size) catch {
                return PageManagerError.OutOfMemory;
            });
        defer if (heap_zeros) |hz| self.allocator.free(hz);
        const zeros: []align(4096) u8 = if (heap_zeros) |hz| hz else &stack_zeros;
        @memset(zeros, 0);

        // Set up as free page initially, sealed where the file promises
        // that every page in use is.
        const header_ptr: *PageHeader = @ptrCast(@alignCast(zeros.ptr));
        header_ptr.* = PageHeader.init(.free);
        if (self.header.pagesSealed()) header_ptr.checksum = calculateChecksum(zeros[8..]);

        self.file.write(offset, zeros) catch return PageManagerError.IoError;
        _ = self.disk_writes.fetchAdd(1, .monotonic);
        _ = self.pages_allocated.fetchAdd(1, .monotonic);
        self.noteWritten(page_id);

        return page_id;
    }

    /// Allocate a page from the freelist.
    ///
    /// The head is checked before it is handed out: it must lie inside the
    /// file, read back with a valid checksum, and be a free page. A head that
    /// fails any of these is not trusted, because handing out a live page
    /// gives it two owners; the freelist is dropped instead, which leaks the
    /// pages on it (`truncateFreeTail` rebuilds the list from page types)
    /// but keeps the database able to grow. A next pointer that cannot be a
    /// free page ends the list the same way.
    fn allocateFromFreelist(self: *Self) PageManagerError!PageId {
        const page_id = self.header.freelist_page;
        const count = self.pageCount();
        if (page_id >= count) return self.dropFreelistAndExtend();

        var stack_buf: [4096]u8 align(4096) = undefined;
        const page_alignment = comptime std.mem.Alignment.fromByteUnits(4096);
        const heap_buf: ?[]align(4096) u8 = if (self.page_size == stack_buf.len)
            null
        else
            (self.allocator.alignedAlloc(u8, page_alignment, self.page_size) catch {
                return PageManagerError.OutOfMemory;
            });
        defer if (heap_buf) |hb| self.allocator.free(hb);
        const buf: []align(4096) u8 = if (heap_buf) |hb| hb else &stack_buf;
        self.readPage(page_id, buf) catch |err| switch (err) {
            PageManagerError.ChecksumMismatch => return self.dropFreelistAndExtend(),
            else => return err,
        };
        const header_ptr: *const PageHeader = @ptrCast(@alignCast(buf.ptr));
        if (header_ptr.page_type != .free) return self.dropFreelistAndExtend();

        // Next free page is stored at offset 8 (after PageHeader)
        var next_free = std.mem.readInt(u32, buf[8..12], .little);
        if (next_free == page_id or next_free >= count) next_free = NULL_PAGE;
        self.header.freelist_page = next_free;
        self.header_dirty = true;
        _ = self.pages_allocated.fetchAdd(1, .monotonic);

        return page_id;
    }

    fn dropFreelistAndExtend(self: *Self) PageManagerError!PageId {
        self.header.freelist_page = NULL_PAGE;
        self.header_dirty = true;
        return self.allocatePage();
    }

    /// Free a page (add to freelist).
    pub fn freePage(self: *Self, page_id: PageId) PageManagerError!void {
        if (self.read_only) return PageManagerError.PermissionDenied;
        if (page_id == 0) return PageManagerError.InvalidPageId; // Can't free header
        if (page_id >= self.pageCount()) return PageManagerError.InvalidPageId;
        // Freeing the head again would make it its own successor, and every
        // later allocation would return the same page.
        if (page_id == self.header.freelist_page) return PageManagerError.InvalidPageId;
        if (self.deferred_free_set.contains(page_id)) return PageManagerError.InvalidPageId;

        self.deferred_free_set.put(self.allocator, page_id, {}) catch return PageManagerError.OutOfMemory;
        self.deferred_frees.append(self.allocator, page_id) catch {
            _ = self.deferred_free_set.remove(page_id);
            return PageManagerError.OutOfMemory;
        };
        _ = self.pages_freed.fetchAdd(1, .monotonic);
    }

    /// Pages freed since the last flush, in the order they will be chained
    /// onto the freelist: each links to the next, the last to the current
    /// freelist head.
    pub fn deferredFrees(self: *const Self) []const PageId {
        return self.deferred_frees.items;
    }

    pub fn isDeferredFree(self: *const Self, page_id: PageId) bool {
        return self.deferred_free_set.contains(page_id);
    }

    /// The freelist head the file will have once the deferred frees are
    /// written.
    pub fn freelistHeadAfterFlush(self: *const Self) PageId {
        return if (self.deferred_frees.items.len > 0) self.deferred_frees.items[0] else self.header.freelist_page;
    }

    /// Fill `buf` with a free page that links to `next`. This is what a
    /// freed page looks like in the file.
    pub fn formatFreePage(buf: []u8, next: PageId) void {
        @memset(buf, 0);
        const header_ptr: *PageHeader = @ptrCast(@alignCast(buf.ptr));
        header_ptr.* = PageHeader.init(.free);
        std.mem.writeInt(u32, buf[8..12], next, .little);
    }

    /// The header page as a flush will write it.
    pub fn headerImage(self: *Self, buf: []u8) void {
        std.debug.assert(buf.len == self.page_size);
        var header = self.header;
        header.modified_timestamp = @intCast(@import("compat").timestamp());
        header.freelist_page = self.freelistHeadAfterFlush();
        if (header.hasExtension() and header.vector_sq8_segment_page != NULL_PAGE) {
            header.vector_sq8_sync_tag = header.computeSq8SyncTag();
        }
        self.header.modified_timestamp = header.modified_timestamp;
        self.header.vector_sq8_sync_tag = header.vector_sq8_sync_tag;
        @memset(buf, 0);
        const header_bytes = std.mem.asBytes(&header);
        @memcpy(buf[0..header_bytes.len], header_bytes);
    }

    /// Stamp a page's checksum, so the same bytes can go to the journal and
    /// then to the file.
    pub fn sealPage(self: *const Self, buf: []u8) void {
        std.debug.assert(buf.len == self.page_size);
        const header_ptr: *PageHeader = @ptrCast(@alignCast(buf.ptr));
        header_ptr.checksum = calculateChecksum(buf[8..]);
    }

    /// Write bytes that are already final, the header page included. For the
    /// in-place half of a flush.
    pub fn writeSealed(self: *Self, page_id: PageId, buf: []const u8) PageManagerError!void {
        if (self.read_only) return PageManagerError.PermissionDenied;
        if (buf.len != self.page_size) return PageManagerError.InvalidPageId;
        self.file.write(self.pageOffset(page_id), buf) catch return PageManagerError.IoError;
        _ = self.disk_writes.fetchAdd(1, .monotonic);
        self.noteWritten(page_id);
    }

    /// The flush that carried the header and the deferred frees is in the
    /// file and synced.
    pub fn completeFlush(self: *Self) void {
        self.header.freelist_page = self.freelistHeadAfterFlush();
        self.deferred_frees.clearRetainingCapacity();
        self.deferred_free_set.clearRetainingCapacity();
        self.header_dirty = false;
    }

    /// Whether a flush has anything of the page manager's to write.
    pub fn hasPendingChanges(self: *const Self) bool {
        return self.header_dirty or self.deferred_frees.items.len > 0;
    }

    /// Write the deferred frees and the header straight to the file.
    ///
    /// This is not atomic, and is for the page manager used on its own,
    /// without a buffer pool to flush through.
    pub fn persistDeferredFrees(self: *Self) PageManagerError!void {
        if (self.read_only) return PageManagerError.PermissionDenied;
        if (!self.hasPendingChanges()) return;

        const page_alignment = comptime std.mem.Alignment.fromByteUnits(4096);
        const buf = self.allocator.alignedAlloc(u8, page_alignment, self.page_size) catch {
            return PageManagerError.OutOfMemory;
        };
        defer self.allocator.free(buf);

        const frees = self.deferred_frees.items;
        for (frees, 0..) |page_id, i| {
            const next = if (i + 1 < frees.len) frees[i + 1] else self.header.freelist_page;
            formatFreePage(buf, next);
            try self.writePage(page_id, buf);
        }
        self.completeFlush();
        try self.writeHeader();
    }

    /// Read a page from disk (with checksum verification).
    pub fn readPage(self: *Self, page_id: PageId, buf: []u8) PageManagerError!void {
        if (buf.len != self.page_size) return PageManagerError.InvalidPageId;

        try self.readPageRaw(page_id, buf);

        // Verify checksum
        const header_ptr: *const PageHeader = @ptrCast(@alignCast(buf.ptr));
        const expected = calculateChecksum(buf[8..]);
        if (header_ptr.checksum != expected) {
            // A file whose pages are all sealed has no page without its
            // checksum in use: a zero one, whatever follows it, is damage.
            if (self.header.pagesSealed() or !isUnsealedFreePage(buf)) {
                return PageManagerError.ChecksumMismatch;
            }
        }
    }

    /// `readPage` for a scan over every page, which meets pages that are not
    /// in use: an all-zero page there is one the file was extended with and
    /// a crash kept from being written, whatever the file says about sealed
    /// pages, and it reads as an empty free page. A page that a tree or the
    /// freelist refers to is read with `readPage`. Returns whether the page
    /// was such a blank one.
    pub fn readPageForScan(self: *Self, page_id: PageId, buf: []u8) PageManagerError!bool {
        self.readPage(page_id, buf) catch |err| switch (err) {
            PageManagerError.ChecksumMismatch => {
                if (!isUnsealedFreePage(buf)) return err;
                return true;
            },
            else => return err,
        };
        return isUnsealedFreePage(buf);
    }

    /// Whether a page is one the file was extended with and nothing has
    /// written since: a free page with nothing in it, or zeroes. Those are the
    /// only pages written without a checksum (`allocatePage`), in this release
    /// and in 0.16.0.
    ///
    /// Any page whose stored checksum was zero used to pass, whatever it held,
    /// so damage that zeroed a page's first bytes and left the rest went
    /// unnoticed. A zero checksum now passes only with nothing behind it.
    fn isUnsealedFreePage(buf: []const u8) bool {
        // Byte 0 is the page type, 1 to 3 the flags and reserved bytes, 4 to
        // 7 the checksum. The type is read as a byte: a damaged page can hold
        // a value the enum does not have.
        if (buf[0] != @intFromEnum(PageType.free)) return false;
        return std.mem.allEqual(u8, buf[1..], 0);
    }

    /// Read a page without checksum verification.
    fn readPageRaw(self: *Self, page_id: PageId, buf: []u8) PageManagerError!void {
        const offset = self.pageOffset(page_id);
        const n = self.file.read(offset, buf) catch return PageManagerError.IoError;
        if (n != self.page_size) return PageManagerError.IoError;
        _ = self.disk_reads.fetchAdd(1, .monotonic);
    }

    /// Write a page to disk (calculates checksum automatically).
    pub fn writePage(self: *Self, page_id: PageId, buf: []u8) PageManagerError!void {
        if (self.read_only) return PageManagerError.PermissionDenied;
        if (buf.len != self.page_size) return PageManagerError.InvalidPageId;
        if (page_id == 0) return PageManagerError.InvalidPageId; // Can't overwrite header with writePage

        // Calculate and set checksum (covers bytes 8 to end)
        const header_ptr: *PageHeader = @ptrCast(@alignCast(buf.ptr));
        header_ptr.checksum = calculateChecksum(buf[8..]);

        const offset = self.pageOffset(page_id);
        self.file.write(offset, buf) catch return PageManagerError.IoError;
        _ = self.disk_writes.fetchAdd(1, .monotonic);
        // Recovery replays pages past the end of the file when the crash came
        // before the file's growth reached disk, and the write grows it.
        self.noteWritten(page_id);
    }

    /// Sync all changes to disk.
    pub fn sync(self: *Self) PageManagerError!void {
        self.file.sync() catch return PageManagerError.IoError;
        _ = self.disk_syncs.fetchAdd(1, .monotonic);
    }

    pub fn resetMetrics(self: *Self) void {
        self.disk_reads.store(0, .monotonic);
        self.disk_writes.store(0, .monotonic);
        self.disk_syncs.store(0, .monotonic);
        self.pages_allocated.store(0, .monotonic);
        self.pages_freed.store(0, .monotonic);
    }

    /// Remove contiguous free pages from the physical end of the database.
    ///
    /// Callers must first flush and evict the buffer pool so this method sees
    /// authoritative page contents and no cached frame can outlive truncation.
    /// The retained freelist and header are persisted before the file shrinks;
    /// a crash between those steps can leak tail pages temporarily but cannot
    /// leave a freelist pointer beyond EOF.
    pub fn truncateFreeTail(self: *Self) PageManagerError!TruncateStats {
        if (self.read_only) return PageManagerError.PermissionDenied;

        // The scan below reads page types from the file.
        try self.persistDeferredFrees();

        const pages_before = self.pageCount();
        if (pages_before <= 1) {
            return .{
                .pages_before = pages_before,
                .pages_after = pages_before,
                .pages_removed = 0,
                .bytes_reclaimed = 0,
            };
        }

        const page_alignment = comptime std.mem.Alignment.fromByteUnits(4096);
        const buf = self.allocator.alignedAlloc(u8, page_alignment, self.page_size) catch {
            return PageManagerError.OutOfMemory;
        };
        defer self.allocator.free(buf);

        var tail_start = pages_before;
        while (tail_start > 1) {
            const candidate = tail_start - 1;
            _ = try self.readPageForScan(candidate, buf);
            const header: *const PageHeader = @ptrCast(@alignCast(buf.ptr));
            if (header.page_type != .free) break;
            tail_start = candidate;
        }

        if (tail_start == pages_before) {
            return .{
                .pages_before = pages_before,
                .pages_after = pages_before,
                .pages_removed = 0,
                .bytes_reclaimed = 0,
            };
        }

        // Reconstruct the retained freelist from page types rather than
        // patching arbitrary links in place. This also heals leaked free pages
        // that were not reachable from the previous freelist head.
        var freelist_head = NULL_PAGE;
        var page_id: PageId = 1;
        while (page_id < tail_start) : (page_id += 1) {
            _ = try self.readPageForScan(page_id, buf);
            const header: *PageHeader = @ptrCast(@alignCast(buf.ptr));
            if (header.page_type != .free) continue;

            @memset(buf, 0);
            header.* = PageHeader.init(.free);
            std.mem.writeInt(u32, buf[8..12], freelist_head, .little);
            try self.writePage(page_id, buf);
            freelist_head = page_id;
        }

        self.header.freelist_page = freelist_head;
        try self.writeHeader();
        try self.sync();

        // The tail is gone as far as the database is concerned once the
        // freelist no longer reaches it, so the count drops before the file
        // does. If the truncate then fails, the next allocation reuses the
        // space, and the leftover pages are only as leaked as a crash here
        // would leave them.
        self.page_count.store(tail_start, .release);
        const new_size = @as(u64, tail_start) * self.page_size;
        self.file.truncate(new_size) catch return PageManagerError.IoError;
        try self.sync();

        const pages_removed = pages_before - tail_start;
        return .{
            .pages_before = pages_before,
            .pages_after = tail_start,
            .pages_removed = pages_removed,
            .bytes_reclaimed = @as(u64, pages_removed) * self.page_size,
        };
    }

    /// Get the file header (read-only).
    pub fn getHeader(self: *const Self) *const FileHeader {
        return &self.header;
    }

    /// Update the file header with new values.
    pub fn updateHeader(self: *Self, new_header: *const FileHeader) PageManagerError!void {
        if (self.read_only) return PageManagerError.PermissionDenied;
        self.header = new_header.*;
        self.header_dirty = true;
    }

    /// Record the vector index's configuration in the header, which reaches
    /// the file with the next flush. A no-op when it is already recorded.
    pub fn recordVectorConfig(self: *Self, config: FileHeader.VectorConfig) PageManagerError!bool {
        if (self.read_only) return PageManagerError.PermissionDenied;
        if (self.header.storedVectorConfig()) |stored| {
            if (std.meta.eql(stored, config)) return false;
        }
        self.header.setVectorConfig(config);
        self.header_dirty = true;
        return true;
    }

    /// Keep the releases that would misread or damage `reason` (a
    /// `FileHeader.ReaderReason` bit) from opening the file, now that it
    /// holds it. Reaches the file with the next flush; never lowered.
    pub fn requireReaderVersion(self: *Self, reason: u16) PageManagerError!void {
        if (self.read_only) return PageManagerError.PermissionDenied;
        self.raiseMinReaderVersion(reason);
    }

    /// Require a reader that understands `reason` (a
    /// `FileHeader.ReaderReason` bit), durably before this returns.
    ///
    /// For something about to be written that an older release would
    /// misread rather than refuse, raised ahead of it: once this returns, no
    /// later write, flush or crash can leave that thing in a file whose
    /// header still lets the older release in. Only `min_reader_version` and
    /// `min_reader_reasons` are written, in place, and synced; the rest of the
    /// header on disk is left as the last flush wrote it, since the header in
    /// memory runs ahead of the pages in the file. The next flush writes the
    /// whole header with the same values. Nothing is written when the version
    /// is already raised; a reason added then reaches the file with the next
    /// flush.
    pub fn raiseMinReaderVersionNow(self: *Self, reason: u16) PageManagerError!void {
        if (self.read_only) return PageManagerError.PermissionDenied;
        if (self.header.min_reader_version >= FileHeader.ReaderReason.version(reason)) {
            if (self.header.readerReasons() & reason != reason) {
                self.header.raiseMinReader(reason);
                self.header_dirty = true;
            }
            return;
        }
        self.header.raiseMinReader(reason);
        self.header_dirty = true;

        if (self.journal) |journal| {
            const page_alignment = comptime std.mem.Alignment.fromByteUnits(4096);
            const page0 = self.allocator.alignedAlloc(u8, page_alignment, self.page_size) catch {
                return PageManagerError.OutOfMemory;
            };
            defer self.allocator.free(page0);
            const got = self.file.read(0, page0) catch return PageManagerError.IoError;
            if (got != self.page_size) return PageManagerError.InvalidHeader;

            std.mem.writeInt(
                u16,
                page0[@offsetOf(FileHeader, "min_reader_version")..][0..2],
                self.header.min_reader_version,
                .little,
            );
            std.mem.writeInt(
                u16,
                page0[@offsetOf(FileHeader, "min_reader_reasons")..][0..2],
                self.header.min_reader_reasons,
                .little,
            );

            const images = [_]journal_mod.PageImage{.{ .page_id = 0, .data = page0 }};
            journal.write(self.header.file_uuid, self.page_size, &images) catch {
                return PageManagerError.IoError;
            };
            self.file.write(0, page0) catch return PageManagerError.IoError;
            self.file.sync() catch return PageManagerError.IoError;
            journal.clear() catch {};
            return;
        }

        var version: [2]u8 = undefined;
        std.mem.writeInt(u16, &version, self.header.min_reader_version, .little);
        self.file.write(@offsetOf(FileHeader, "min_reader_version"), &version) catch return PageManagerError.IoError;
        // The reasons land in the format-4 fields. If the file's own header
        // does not have them yet (0.16.0 wrote it last), they are ignored on
        // disk until the next flush writes the whole header.
        var reasons: [2]u8 = undefined;
        std.mem.writeInt(u16, &reasons, self.header.min_reader_reasons, .little);
        self.file.write(@offsetOf(FileHeader, "min_reader_reasons"), &reasons) catch return PageManagerError.IoError;
        self.file.sync() catch return PageManagerError.IoError;
    }

    /// Require a reader that understands `reason` in the header the next
    /// flush writes. For a replay, whose flushes carry the header with the
    /// pages.
    pub fn raiseMinReaderVersion(self: *Self, reason: u16) void {
        if (self.read_only) return;
        if (self.header.requiresReaderFor(reason)) return;
        self.header.raiseMinReader(reason);
        self.header_dirty = true;
    }

    /// Record that the write-ahead log is about to be reset.
    ///
    /// This has to reach disk before the log is actually truncated, which the
    /// checkpoint arranges by calling it ahead of its flush. A counter that
    /// lags the truncation would let a follower carry on believing it has
    /// frames it no longer has, whereas one that runs ahead only costs a
    /// follower an extra snapshot it did not strictly need.
    pub fn advanceCheckpointSeq(self: *Self) PageManagerError!void {
        if (self.read_only) return PageManagerError.PermissionDenied;
        self.header.checkpoint_seq +%= 1;
        self.header_dirty = true;
    }

    /// Get current page count.
    pub fn pageCount(self: *const Self) u32 {
        return self.page_count.load(.acquire);
    }

    /// Record that a page has been written, which grows the file to reach it.
    fn noteWritten(self: *Self, page_id: PageId) void {
        _ = self.page_count.fetchMax(page_id +| 1, .release);
    }

    /// Calculate file offset for a page.
    fn pageOffset(self: *const Self, page_id: PageId) u64 {
        return @as(u64, page_id) * @as(u64, self.page_size);
    }

    /// Get the page size.
    pub fn getPageSize(self: *const Self) u32 {
        return self.page_size;
    }

    /// Check if a page ID is valid (allocated).
    pub fn isValidPage(self: *const Self, page_id: PageId) bool {
        return page_id > 0 and page_id < self.pageCount();
    }
};

// ============================================================================
// Tests
// ============================================================================

test "create new database file" {
    const allocator = std.testing.allocator;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_pm_test_create.db";

    // Clean up any existing file
    vfs_impl.delete(path) catch {};

    // Create new database
    var pm = try PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    // Verify header
    const header = pm.getHeader();
    try std.testing.expectEqual(MAGIC_NUMBER, header.magic);
    try std.testing.expectEqual(FORMAT_VERSION, header.format_version);
    try std.testing.expectEqual(DEFAULT_PAGE_SIZE, header.page_size);
}

test "open existing database file" {
    const allocator = std.testing.allocator;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_pm_test_open.db";
    vfs_impl.delete(path) catch {};

    // Create database
    {
        var pm = try PageManager.init(allocator, vfs_impl, path, .{ .create = true });
        pm.deinit();
    }

    // Reopen database
    {
        var pm = try PageManager.init(allocator, vfs_impl, path, .{});
        defer pm.deinit();

        const header = pm.getHeader();
        try std.testing.expectEqual(MAGIC_NUMBER, header.magic);
    }

    vfs_impl.delete(path) catch {};
}

test "allocate and free pages" {
    const allocator = std.testing.allocator;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_pm_test_alloc.db";
    vfs_impl.delete(path) catch {};

    var pm = try PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    // Allocate some pages
    const page1 = try pm.allocatePage();
    const page2 = try pm.allocatePage();
    const page3 = try pm.allocatePage();

    try std.testing.expectEqual(@as(PageId, 1), page1);
    try std.testing.expectEqual(@as(PageId, 2), page2);
    try std.testing.expectEqual(@as(PageId, 3), page3);

    // Free middle page
    try pm.freePage(page2);

    // Next allocation should reuse freed page
    const page4 = try pm.allocatePage();
    try std.testing.expectEqual(@as(PageId, 2), page4);
}

test "truncate free tail rebuilds retained freelist and shrinks file" {
    const allocator = std.testing.allocator;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();
    const path = "/tmp/lattice_pm_test_truncate_free_tail.db";
    vfs_impl.delete(path) catch {};

    var pm = try PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    for (0..6) |_| _ = try pm.allocatePage();

    const page_alignment = comptime std.mem.Alignment.fromByteUnits(4096);
    const live_page = try allocator.alignedAlloc(u8, page_alignment, pm.getPageSize());
    defer allocator.free(live_page);
    @memset(live_page, 0);
    const live_header: *PageHeader = @ptrCast(@alignCast(live_page.ptr));
    live_header.* = PageHeader.init(.btree_leaf);
    for ([_]PageId{ 1, 3, 4 }) |page_id| try pm.writePage(page_id, live_page);

    try pm.freePage(2);
    try pm.freePage(5);
    try pm.freePage(6);

    const stats = try pm.truncateFreeTail();
    try std.testing.expectEqual(@as(u32, 7), stats.pages_before);
    try std.testing.expectEqual(@as(u32, 5), stats.pages_after);
    try std.testing.expectEqual(@as(u32, 2), stats.pages_removed);
    try std.testing.expectEqual(@as(u64, 2 * DEFAULT_PAGE_SIZE), stats.bytes_reclaimed);
    try std.testing.expectEqual(@as(u32, 5), pm.pageCount());

    // The non-tail free page survives reconstruction and is allocated first.
    try std.testing.expectEqual(@as(PageId, 2), try pm.allocatePage());
    // Once the retained freelist is empty, growth resumes at the new EOF.
    try std.testing.expectEqual(@as(PageId, 5), try pm.allocatePage());
}

test "read and write pages with checksum" {
    const allocator = std.testing.allocator;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_pm_test_rw.db";
    vfs_impl.delete(path) catch {};

    var pm = try PageManager.init(allocator, vfs_impl, path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(path) catch {};
    }

    // Allocate a page
    const page_id = try pm.allocatePage();

    // Write data
    var write_buf: [4096]u8 align(@alignOf(PageHeader)) = [_]u8{0} ** 4096;
    const header_ptr: *PageHeader = @ptrCast(&write_buf);
    header_ptr.* = PageHeader.init(.btree_leaf);

    // Write some test data after header
    const test_data = "Hello, Lattice!";
    @memcpy(write_buf[8..][0..test_data.len], test_data);

    try pm.writePage(page_id, &write_buf);

    // Read back
    var read_buf: [4096]u8 align(@alignOf(PageHeader)) = undefined;
    try pm.readPage(page_id, &read_buf);

    // Verify header
    const read_header: *const PageHeader = @ptrCast(&read_buf);
    try std.testing.expectEqual(PageType.btree_leaf, read_header.page_type);

    // Verify data
    try std.testing.expectEqualStrings(test_data, read_buf[8..][0..test_data.len]);
}

test "file not found error" {
    const allocator = std.testing.allocator;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const result = PageManager.init(allocator, vfs_impl, "/tmp/nonexistent_db_12345.db", .{});
    try std.testing.expectError(PageManagerError.FileNotFound, result);
}

test "invalid magic number" {
    const allocator = std.testing.allocator;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const path = "/tmp/lattice_pm_test_invalid.db";
    vfs_impl.delete(path) catch {};

    // Create a file with invalid header
    const file = try vfs_impl.open(path, .{ .read = true, .write = true, .create = true });
    var garbage: [4096]u8 = undefined;
    @memset(&garbage, 0xFF);
    try file.write(0, &garbage);
    file.close();

    // Try to open - should fail with InvalidMagic
    const result = PageManager.init(allocator, vfs_impl, path, .{});
    try std.testing.expectError(PageManagerError.InvalidMagic, result);

    vfs_impl.delete(path) catch {};
}
