//! A filesystem that lives in memory, with atomic Copy-on-Write (COW) sharing.
//!
//! Everything in the storage layer reaches disk through the `Vfs` interface, so
//! swapping in this one gives a database with no files behind it at all. That is
//! what `:memory:` opens, what a database deserialized from bytes runs on, and
//! what an instant `db.fork()` branch runs on.
//!
//! ## Reference-counted chunks and lazy disk COW
//!
//! A file is a list of 4 KB chunks (`CHUNK_SIZE`), where each chunk is one of:
//!   - `.borrowed`: slice pointing into caller-owned bytes (`deserialize` no-copy)
//!   - `.shared`: atomic reference-counted 4 KB `SharedChunk` shared across forks
//!   - `.cow_disk`: lazy reference to a 4 KB block of a `SharedCowFile` wrapping
//!     a live parent database's file handle; faulted in on read/write or pushed
//!     into memory before the parent overwrites, truncates, unlocks, or closes
//!     that block on disk.
//!
//! Lock ordering is strictly single-direction everywhere:
//!   `SharedCowFile.mutex` -> `MemoryVfs.mutex` -> `Contents.mutex`.

const std = @import("std");
const vfs_mod = @import("vfs.zig");
const compat = @import("compat");

const Allocator = std.mem.Allocator;
const VfsError = vfs_mod.VfsError;
const OpenFlags = vfs_mod.OpenFlags;
const LockMode = vfs_mod.LockMode;

/// Size of one chunk. Matches the default page size, so a page read or write
/// lands inside a single chunk rather than straddling two.
pub const CHUNK_SIZE: usize = 4096;

/// Reference-counted 4 KB page chunk shared across Copy-on-Write database forks.
pub const SharedChunk = struct {
    ref_count: std.atomic.Value(u32),
    allocator: Allocator,
    data: [CHUNK_SIZE]u8,

    pub fn createZeroed(allocator: Allocator) VfsError!*SharedChunk {
        const ptr = allocator.create(SharedChunk) catch return VfsError.Unexpected;
        ptr.ref_count = .init(1);
        ptr.allocator = allocator;
        @memset(&ptr.data, 0);
        return ptr;
    }

    pub fn createFromSlice(allocator: Allocator, src: []const u8) VfsError!*SharedChunk {
        const ptr = try createZeroed(allocator);
        @memcpy(ptr.data[0..src.len], src);
        return ptr;
    }

    pub fn retain(self: *SharedChunk) *SharedChunk {
        _ = self.ref_count.fetchAdd(1, .monotonic);
        return self;
    }

    pub fn release(self: *SharedChunk) void {
        if (self.ref_count.fetchSub(1, .acq_rel) == 1) {
            const alloc = self.allocator;
            alloc.destroy(self);
        }
    }
};

/// Reference-counted COW interceptor wrapping a parent database's `vfs_mod.File`.
///
/// Before the parent overwrites or truncates any 4 KB block on disk (or before
/// the parent unlocks/closes its underlying file), `SharedCowFile` reads the
/// pre-mutation 4 KB block once and installs a retained `*SharedChunk` into
/// every subscribed fork `Contents` that has not yet overridden that block.
pub const SharedCowFile = struct {
    allocator: Allocator,
    mutex: compat.Mutex = .{},
    ref_count: std.atomic.Value(u32),
    underlying: ?vfs_mod.File,
    subscribers: std.ArrayListUnmanaged(*Contents) = .empty,

    const Self = @This();

    pub fn isWrapped(f: vfs_mod.File) ?*Self {
        if (f.vtable == &file_vtable) {
            return @ptrCast(@alignCast(f.ptr));
        }
        return null;
    }

    /// Wrap `*file_slot` in place if not already wrapped, returning the `SharedCowFile`.
    pub fn wrapParentFile(allocator: Allocator, file_slot: *vfs_mod.File) VfsError!*Self {
        if (isWrapped(file_slot.*)) |existing| return existing;
        const self = allocator.create(Self) catch return VfsError.Unexpected;
        self.* = .{
            .allocator = allocator,
            .ref_count = .init(1),
            .underlying = file_slot.*,
        };
        file_slot.* = self.asFile();
        return self;
    }

    pub fn asFile(self: *Self) vfs_mod.File {
        return .{ .ptr = self, .vtable = &file_vtable };
    }

    pub fn retain(self: *Self) *Self {
        _ = self.ref_count.fetchAdd(1, .monotonic);
        return self;
    }

    pub fn release(self: *Self) void {
        if (self.ref_count.fetchSub(1, .acq_rel) == 1) {
            self.subscribers.deinit(self.allocator);
            const alloc = self.allocator;
            alloc.destroy(self);
        }
    }

    fn subscribeLocked(self: *Self, contents: *Contents) VfsError!void {
        self.subscribers.append(self.allocator, contents) catch return VfsError.Unexpected;
    }

    pub fn unsubscribe(self: *Self, contents: *Contents) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        var i: usize = 0;
        while (i < self.subscribers.items.len) {
            if (self.subscribers.items[i] == contents) {
                _ = self.subscribers.swapRemove(i);
                return;
            }
            i += 1;
        }
    }

    fn readRawBlockLocked(f: vfs_mod.File, block_index: u64, dst: *[CHUNK_SIZE]u8) VfsError!void {
        @memset(dst, 0);
        const start = block_index * CHUNK_SIZE;
        var done: usize = 0;
        while (done < CHUNK_SIZE) {
            const n = try f.read(start + done, dst[done..CHUNK_SIZE]);
            if (n == 0) break;
            done += n;
        }
    }

    fn preserveRangeLocked(self: *Self, start_block: u64, end_block_exclusive: u64) VfsError!void {
        if (self.subscribers.items.len == 0 or start_block >= end_block_exclusive) return;
        const f = self.underlying orelse return;
        const cur_size = try f.size();
        const max_blocks = (cur_size + CHUNK_SIZE - 1) / CHUNK_SIZE;
        const limit = @min(end_block_exclusive, max_blocks);
        if (start_block >= limit) return;

        var b = start_block;
        while (b < limit) : (b += 1) {
            const idx: usize = @intCast(b);
            var any_needs = false;
            for (self.subscribers.items) |sub| {
                sub.mutex.lock();
                if (idx < sub.chunks.items.len and sub.chunks.items[idx] == .cow_disk) {
                    any_needs = true;
                }
                sub.mutex.unlock();
                if (any_needs) break;
            }
            if (!any_needs) continue;

            const shared = try SharedChunk.createZeroed(self.allocator);
            errdefer shared.release();
            try readRawBlockLocked(f, b, &shared.data);

            for (self.subscribers.items) |sub| {
                sub.mutex.lock();
                if (idx < sub.chunks.items.len and sub.chunks.items[idx] == .cow_disk) {
                    sub.chunks.items[idx] = .{ .shared = shared.retain() };
                }
                sub.mutex.unlock();
            }
            shared.release();
        }
    }

    fn preserveAllAndDetachLocked(self: *Self) void {
        if (self.subscribers.items.len == 0) return;
        if (self.underlying) |f| {
            const cur_size = f.size() catch 0;
            const total_blocks = (cur_size + CHUNK_SIZE - 1) / CHUNK_SIZE;
            self.preserveRangeLocked(0, total_blocks) catch {};
        }
        self.subscribers.clearRetainingCapacity();
    }

    /// Used by `Database.closeKeepingLock`: materializes remaining fork blocks,
    /// detaches forks, and hands back the raw underlying file handle.
    pub fn unwrapKeepingUnderlying(self: *Self) vfs_mod.File {
        self.mutex.lock();
        self.preserveAllAndDetachLocked();
        const raw = self.underlying.?;
        self.underlying = null;
        self.mutex.unlock();
        self.release();
        return raw;
    }

    /// Fault a `.cow_disk` block into `contents` as a `.shared` chunk.
    /// Must be called WITHOUT `contents.mutex` held. Returns a retained `*SharedChunk`
    /// that the caller must `.release()`.
    pub fn faultInBlock(self: *Self, contents: *Contents, index: usize) VfsError!*SharedChunk {
        self.mutex.lock();
        defer self.mutex.unlock();

        contents.mutex.lock();
        if (index >= contents.chunks.items.len) {
            contents.mutex.unlock();
            return VfsError.Unexpected;
        }
        switch (contents.chunks.items[index]) {
            .shared => |s| {
                const kept = s.retain();
                contents.mutex.unlock();
                return kept;
            },
            .borrowed => |b| {
                const created = try SharedChunk.createFromSlice(contents.allocator, b);
                contents.chunks.items[index] = .{ .shared = created.retain() };
                contents.mutex.unlock();
                return created;
            },
            .cow_disk => {},
        }
        contents.mutex.unlock();

        const f = self.underlying orelse return VfsError.IoError;
        const fresh = try SharedChunk.createZeroed(self.allocator);
        errdefer fresh.release();
        try readRawBlockLocked(f, @intCast(index), &fresh.data);

        contents.mutex.lock();
        defer contents.mutex.unlock();
        if (index < contents.chunks.items.len and contents.chunks.items[index] == .cow_disk) {
            contents.chunks.items[index] = .{ .shared = fresh.retain() };
            return fresh;
        }
        if (index < contents.chunks.items.len and contents.chunks.items[index] == .shared) {
            const existing = contents.chunks.items[index].shared.retain();
            fresh.release();
            return existing;
        }
        fresh.release();
        return VfsError.Unexpected;
    }

    const file_vtable = vfs_mod.File.VTable{
        .read = cowRead,
        .write = cowWrite,
        .sync = cowSync,
        .truncate = cowTruncate,
        .size = cowSize,
        .close = cowClose,
        .lock = cowLock,
        .tryLock = cowTryLock,
        .unlock = cowUnlock,
        .tryLockCheckpoint = cowTryLockCheckpoint,
        .unlockCheckpoint = cowUnlockCheckpoint,
    };

    fn cowRead(ptr: *anyopaque, offset: u64, buf: []u8) VfsError!usize {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        defer self.mutex.unlock();
        const f = self.underlying orelse return VfsError.IoError;
        return f.read(offset, buf);
    }

    fn cowWrite(ptr: *anyopaque, offset: u64, data: []const u8) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        defer self.mutex.unlock();
        const f = self.underlying orelse return VfsError.IoError;
        if (data.len > 0 and self.subscribers.items.len > 0) {
            const start_block = offset / CHUNK_SIZE;
            const end_block = (offset + data.len + CHUNK_SIZE - 1) / CHUNK_SIZE;
            try self.preserveRangeLocked(start_block, end_block);
        }
        return f.write(offset, data);
    }

    fn cowSync(ptr: *anyopaque) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        defer self.mutex.unlock();
        const f = self.underlying orelse return VfsError.IoError;
        return f.sync();
    }

    fn cowTruncate(ptr: *anyopaque, new_size: u64) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        defer self.mutex.unlock();
        const f = self.underlying orelse return VfsError.IoError;
        if (self.subscribers.items.len > 0) {
            const cur_size = try f.size();
            if (new_size < cur_size) {
                const start_block = new_size / CHUNK_SIZE;
                const end_block = (cur_size + CHUNK_SIZE - 1) / CHUNK_SIZE;
                try self.preserveRangeLocked(start_block, end_block);
            }
        }
        return f.truncate(new_size);
    }

    fn cowSize(ptr: *anyopaque) VfsError!u64 {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        defer self.mutex.unlock();
        const f = self.underlying orelse return VfsError.IoError;
        return f.size();
    }

    fn cowClose(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        self.preserveAllAndDetachLocked();
        const maybe_f = self.underlying;
        self.underlying = null;
        self.mutex.unlock();
        if (maybe_f) |f| f.close();
        self.release();
    }

    fn cowLock(ptr: *anyopaque, mode: LockMode) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        defer self.mutex.unlock();
        const f = self.underlying orelse return VfsError.IoError;
        return f.lock(mode);
    }

    fn cowTryLock(ptr: *anyopaque, mode: LockMode) VfsError!bool {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        defer self.mutex.unlock();
        const f = self.underlying orelse return VfsError.IoError;
        return f.tryLock(mode);
    }

    fn cowUnlock(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        // Materialize remaining lazy fork blocks BEFORE releasing the OS file lock.
        self.preserveAllAndDetachLocked();
        const maybe_f = self.underlying;
        self.mutex.unlock();
        if (maybe_f) |f| f.unlock();
    }

    fn cowTryLockCheckpoint(ptr: *anyopaque) VfsError!bool {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        defer self.mutex.unlock();
        const f = self.underlying orelse return VfsError.IoError;
        return f.tryLockCheckpoint();
    }

    fn cowUnlockCheckpoint(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lock();
        const maybe_f = self.underlying;
        self.mutex.unlock();
        if (maybe_f) |f| f.unlockCheckpoint();
    }
};

/// One page-sized piece of a file.
const Chunk = union(enum) {
    borrowed: []const u8,
    shared: *SharedChunk,
    cow_disk: struct {
        source: *SharedCowFile,
        block_index: u64,
    },

    fn release(self: Chunk) void {
        switch (self) {
            .borrowed, .cow_disk => {},
            .shared => |s| s.release(),
        }
    }
};

/// The bytes of one file, held as page-sized pieces.
pub const Contents = struct {
    allocator: Allocator,
    mutex: compat.Mutex = .{},
    chunks: std.ArrayListUnmanaged(Chunk),
    /// Length of the file, which is not the same as the space its chunks
    /// provide: the last chunk is usually partly unused.
    len: u64,
    cow_source: ?*SharedCowFile = null,

    fn init(allocator: Allocator) Contents {
        return .{ .allocator = allocator, .chunks = .empty, .len = 0 };
    }

    fn deinit(self: *Contents) void {
        if (self.cow_source) |cow| {
            cow.unsubscribe(self);
            cow.release();
            self.cow_source = null;
        }
        for (self.chunks.items) |chunk| {
            chunk.release();
        }
        self.chunks.deinit(self.allocator);
        self.* = undefined;
    }

    /// Ensure `chunks[index]` is NOT `.cow_disk` before mutating under `self.mutex`.
    /// Must be called WITHOUT `self.mutex` held.
    fn materializeIfCowDisk(self: *Contents, index: usize) VfsError!void {
        self.mutex.lock();
        if (index >= self.chunks.items.len or self.chunks.items[index] != .cow_disk) {
            self.mutex.unlock();
            return;
        }
        const cow = self.chunks.items[index].cow_disk.source.retain();
        self.mutex.unlock();
        defer cow.release();

        const chunk = try cow.faultInBlock(self, index);
        chunk.release();
    }

    /// Turn a borrowed or multi-ref shared chunk into an exclusive writable chunk.
    /// Must be called WITH `self.mutex` held and after `materializeIfCowDisk`.
    fn makeWritableLocked(self: *Contents, index: usize) VfsError![]u8 {
        switch (self.chunks.items[index]) {
            .shared => |s| {
                if (s.ref_count.load(.acquire) == 1) {
                    return &s.data;
                }
                const copy = try SharedChunk.createFromSlice(self.allocator, &s.data);
                s.release();
                self.chunks.items[index] = .{ .shared = copy };
                return &copy.data;
            },
            .borrowed => |b| {
                const copy = try SharedChunk.createFromSlice(self.allocator, b);
                self.chunks.items[index] = .{ .shared = copy };
                return &copy.data;
            },
            .cow_disk => return VfsError.Unexpected,
        }
    }

    /// Make sure a chunk exists for every byte below `needed`.
    fn reserveLocked(self: *Contents, needed: u64) VfsError!void {
        const want = (needed + CHUNK_SIZE - 1) / CHUNK_SIZE;
        while (self.chunks.items.len < want) {
            const chunk = try SharedChunk.createZeroed(self.allocator);
            self.chunks.append(self.allocator, .{ .shared = chunk }) catch {
                chunk.release();
                return VfsError.Unexpected;
            };
        }
    }

    fn borrowWholeLocked(self: *Contents, data: []const u8) VfsError!void {
        var at: usize = 0;
        while (at < data.len) {
            const take = @min(CHUNK_SIZE, data.len - at);
            self.chunks.append(self.allocator, .{ .borrowed = data[at..][0..take] }) catch {
                return VfsError.Unexpected;
            };
            at += take;
        }
        self.len = data.len;
    }

    fn readAt(self: *Contents, offset: u64, buf: []u8) VfsError!usize {
        self.mutex.lock();
        if (offset >= self.len) {
            self.mutex.unlock();
            return 0;
        }
        const available = self.len - offset;
        const want = @min(@as(u64, buf.len), available);
        self.mutex.unlock();

        var done: u64 = 0;
        while (done < want) {
            const at = offset + done;
            const chunk_index: usize = @intCast(at / CHUNK_SIZE);
            const within: usize = @intCast(at % CHUNK_SIZE);

            self.mutex.lock();
            if (at >= self.len or chunk_index >= self.chunks.items.len) {
                self.mutex.unlock();
                break;
            }
            const rem_file = self.len - at;
            const step_limit = @min(@as(u64, CHUNK_SIZE - within), @min(want - done, rem_file));

            switch (self.chunks.items[chunk_index]) {
                .borrowed => |b| {
                    if (within >= b.len) {
                        self.mutex.unlock();
                        break;
                    }
                    const take = @min(b.len - within, @as(usize, @intCast(step_limit)));
                    @memcpy(buf[@intCast(done)..][0..take], b[within..][0..take]);
                    self.mutex.unlock();
                    done += take;
                },
                .shared => |s| {
                    const take: usize = @intCast(step_limit);
                    @memcpy(buf[@intCast(done)..][0..take], s.data[within..][0..take]);
                    self.mutex.unlock();
                    done += take;
                },
                .cow_disk => |cd| {
                    const cow = cd.source.retain();
                    self.mutex.unlock();
                    defer cow.release();

                    const faulted = try cow.faultInBlock(self, chunk_index);
                    defer faulted.release();
                    const take: usize = @intCast(step_limit);
                    @memcpy(buf[@intCast(done)..][0..take], faulted.data[within..][0..take]);
                    done += take;
                },
            }
        }
        return @intCast(done);
    }

    fn writeAt(self: *Contents, offset: u64, data: []const u8) VfsError!void {
        if (data.len == 0) return;

        // Materialize any lazy `.cow_disk` chunks touched by this write before locking `self.mutex`.
        const first_chunk: usize = @intCast(offset / CHUNK_SIZE);
        const last_chunk: usize = @intCast((offset + data.len - 1) / CHUNK_SIZE);
        var c = first_chunk;
        while (c <= last_chunk) : (c += 1) {
            try self.materializeIfCowDisk(c);
        }

        self.mutex.lock();
        defer self.mutex.unlock();
        try self.reserveLocked(offset + data.len);

        var done: usize = 0;
        while (done < data.len) {
            const at = offset + done;
            const chunk_index: usize = @intCast(at / CHUNK_SIZE);
            const within: usize = @intCast(at % CHUNK_SIZE);
            const put = @min(CHUNK_SIZE - within, data.len - done);
            const chunk = try self.makeWritableLocked(chunk_index);
            @memcpy(chunk[within..][0..put], data[done..][0..put]);
            done += put;
        }

        if (offset + data.len > self.len) self.len = offset + data.len;
    }

    fn truncate(self: *Contents, new_size: u64) VfsError!void {
        const keep: usize = @intCast((new_size + CHUNK_SIZE - 1) / CHUNK_SIZE);
        if (keep > 0 and new_size % CHUNK_SIZE != 0) {
            try self.materializeIfCowDisk(keep - 1);
        }

        self.mutex.lock();
        defer self.mutex.unlock();

        if (new_size > self.len) {
            try self.reserveLocked(new_size);
            self.len = new_size;
            return;
        }

        self.len = new_size;

        while (self.chunks.items.len > keep) {
            const chunk = self.chunks.pop() orelse break;
            chunk.release();
        }

        if (keep > 0 and new_size % CHUNK_SIZE != 0) {
            const within: usize = @intCast(new_size % CHUNK_SIZE);
            const chunk = try self.makeWritableLocked(keep - 1);
            @memset(chunk[within..], 0);
        }
    }
};

/// A filesystem held entirely in memory.
pub const MemoryVfs = struct {
    allocator: Allocator,
    files: std.StringHashMapUnmanaged(*Contents),
    mutex: compat.Mutex,

    const Self = @This();

    pub fn init(allocator: Allocator) Self {
        return .{ .allocator = allocator, .files = .empty, .mutex = .{} };
    }

    pub fn deinit(self: *Self) void {
        var it = self.files.iterator();
        while (it.next()) |entry| {
            entry.value_ptr.*.deinit();
            self.allocator.destroy(entry.value_ptr.*);
            self.allocator.free(entry.key_ptr.*);
        }
        self.files.deinit(self.allocator);
        self.* = undefined;
    }

    /// Instant zero-page-copy COW clone of a single database file from an existing `MemoryVfs`.
    pub fn cloneCowFromMemory(
        allocator: Allocator,
        src_vfs: *Self,
        src_path: []const u8,
        dst_path: []const u8,
    ) VfsError!Self {
        src_vfs.mutex.lock();
        const src_contents = src_vfs.files.get(src_path) orelse {
            src_vfs.mutex.unlock();
            return VfsError.FileNotFound;
        };
        const maybe_cow = if (src_contents.cow_source) |cow| cow.retain() else null;
        src_vfs.mutex.unlock();
        defer if (maybe_cow) |cow| cow.release();

        // Maintain strict lock order: SharedCowFile.mutex -> Contents.mutex.
        if (maybe_cow) |cow| cow.mutex.lock();
        defer if (maybe_cow) |cow| cow.mutex.unlock();

        src_contents.mutex.lock();
        defer src_contents.mutex.unlock();

        var dst_vfs = Self.init(allocator);
        errdefer dst_vfs.deinit();

        const dst_contents = try dst_vfs.createLocked(dst_path);
        dst_contents.chunks.ensureTotalCapacity(allocator, src_contents.chunks.items.len) catch {
            return VfsError.Unexpected;
        };

        var has_cow_disk = false;
        for (src_contents.chunks.items) |chunk| {
            switch (chunk) {
                .borrowed => |b| dst_contents.chunks.appendAssumeCapacity(.{ .borrowed = b }),
                .shared => |s| dst_contents.chunks.appendAssumeCapacity(.{ .shared = s.retain() }),
                .cow_disk => |cd| {
                    has_cow_disk = true;
                    dst_contents.chunks.appendAssumeCapacity(.{ .cow_disk = cd });
                },
            }
        }
        dst_contents.len = src_contents.len;

        if (has_cow_disk) {
            if (maybe_cow) |cow| {
                try cow.subscribeLocked(dst_contents);
                dst_contents.cow_source = cow.retain();
            }
        }

        return dst_vfs;
    }

    /// Instant zero-page-copy COW `MemoryVfs` backed lazily by `cow_file`.
    pub fn initCowFromSharedFile(
        allocator: Allocator,
        cow_file: *SharedCowFile,
        total_len: u64,
        dst_path: []const u8,
    ) VfsError!Self {
        cow_file.mutex.lock();
        defer cow_file.mutex.unlock();

        var dst_vfs = Self.init(allocator);
        errdefer dst_vfs.deinit();

        const dst_contents = try dst_vfs.createLocked(dst_path);
        const num_chunks: usize = @intCast((total_len + CHUNK_SIZE - 1) / CHUNK_SIZE);
        dst_contents.chunks.ensureTotalCapacity(allocator, num_chunks) catch {
            return VfsError.Unexpected;
        };
        for (0..num_chunks) |idx| {
            dst_contents.chunks.appendAssumeCapacity(.{
                .cow_disk = .{ .source = cow_file, .block_index = @intCast(idx) },
            });
        }
        dst_contents.len = total_len;

        if (num_chunks > 0) {
            try cow_file.subscribeLocked(dst_contents);
            dst_contents.cow_source = cow_file.retain();
        }

        return dst_vfs;
    }

    pub fn vfs(self: *Self) vfs_mod.Vfs {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = vfs_mod.Vfs.VTable{
        .open = vfsOpen,
        .delete = vfsDelete,
        .exists = vfsExists,
    };

    fn vfsOpen(ptr: *anyopaque, path: []const u8, flags: OpenFlags) VfsError!vfs_mod.File {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.openFile(path, flags);
    }

    fn vfsDelete(ptr: *anyopaque, path: []const u8) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.deleteFile(path);
    }

    fn vfsExists(ptr: *anyopaque, path: []const u8) bool {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.fileExists(path);
    }

    pub fn openFile(self: *Self, path: []const u8, flags: OpenFlags) VfsError!vfs_mod.File {
        var should_truncate = false;
        const contents = blk: {
            self.mutex.lock();
            defer self.mutex.unlock();

            var c = self.files.get(path);
            if (c == null) {
                if (!flags.create) return VfsError.FileNotFound;
                c = try self.createLocked(path);
            } else if (flags.exclusive) {
                return VfsError.AlreadyExists;
            } else if (flags.truncate) {
                should_truncate = true;
            }
            break :blk c.?;
        };

        if (should_truncate) {
            try contents.truncate(0);
        }

        const handle = self.allocator.create(MemoryFile) catch return VfsError.Unexpected;
        handle.* = .{
            .allocator = self.allocator,
            .contents = contents,
            .writable = flags.write,
        };
        return handle.file();
    }

    fn createLocked(self: *Self, path: []const u8) VfsError!*Contents {
        const key = self.allocator.dupe(u8, path) catch return VfsError.Unexpected;
        errdefer self.allocator.free(key);

        const contents = self.allocator.create(Contents) catch return VfsError.Unexpected;
        errdefer self.allocator.destroy(contents);
        contents.* = Contents.init(self.allocator);

        self.files.put(self.allocator, key, contents) catch return VfsError.Unexpected;
        return contents;
    }

    pub fn deleteFile(self: *Self, path: []const u8) VfsError!void {
        const entry = blk: {
            self.mutex.lock();
            defer self.mutex.unlock();
            break :blk self.files.fetchRemove(path) orelse return VfsError.FileNotFound;
        };

        entry.value.deinit();
        self.allocator.destroy(entry.value);
        self.allocator.free(entry.key);
    }

    pub fn fileExists(self: *Self, path: []const u8) bool {
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.files.contains(path);
    }

    /// Bytes exclusively owned by this filesystem (unshared 4 KB chunks).
    /// Borrowed chunks, unfaulted COW disk chunks, and shared fork chunks (`ref_count > 1`)
    /// are not counted as exclusive allocations.
    pub fn byteCount(self: *Self) u64 {
        self.mutex.lock();
        defer self.mutex.unlock();

        var total: u64 = 0;
        var it = self.files.valueIterator();
        while (it.next()) |contents_ptr| {
            const contents = contents_ptr.*;
            contents.mutex.lock();
            for (contents.chunks.items) |chunk| {
                switch (chunk) {
                    .shared => |s| {
                        if (s.ref_count.load(.acquire) == 1) {
                            total += CHUNK_SIZE;
                        }
                    },
                    .borrowed, .cow_disk => {},
                }
            }
            contents.mutex.unlock();
        }
        return total;
    }

    pub fn borrowWholeFile(self: *Self, path: []const u8, data: []const u8) VfsError!void {
        const contents = blk: {
            self.mutex.lock();
            defer self.mutex.unlock();
            var c = self.files.get(path);
            if (c == null) c = try self.createLocked(path);
            break :blk c.?;
        };
        try contents.truncate(0);
        contents.mutex.lock();
        defer contents.mutex.unlock();
        try contents.borrowWholeLocked(data);
    }

    pub fn writeWholeFile(self: *Self, path: []const u8, bytes: []const u8) VfsError!void {
        const contents = blk: {
            self.mutex.lock();
            defer self.mutex.unlock();
            var c = self.files.get(path);
            if (c == null) c = try self.createLocked(path);
            break :blk c.?;
        };
        try contents.truncate(0);
        try contents.writeAt(0, bytes);
    }
};

/// One open handle onto a file in a `MemoryVfs`.
pub const MemoryFile = struct {
    allocator: Allocator,
    contents: *Contents,
    writable: bool,

    const Self = @This();

    pub fn file(self: *Self) vfs_mod.File {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = vfs_mod.File.VTable{
        .read = fileRead,
        .write = fileWrite,
        .sync = fileSync,
        .truncate = fileTruncate,
        .size = fileSize,
        .close = fileClose,
        .lock = fileLock,
        .tryLock = fileTryLock,
        .unlock = fileUnlock,
    };

    fn fileRead(ptr: *anyopaque, offset: u64, buf: []u8) VfsError!usize {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.contents.readAt(offset, buf);
    }

    fn fileWrite(ptr: *anyopaque, offset: u64, data: []const u8) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        if (!self.writable) return VfsError.PermissionDenied;
        return self.contents.writeAt(offset, data);
    }

    fn fileSync(ptr: *anyopaque) VfsError!void {
        _ = ptr;
    }

    fn fileTruncate(ptr: *anyopaque, new_size: u64) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        if (!self.writable) return VfsError.PermissionDenied;
        return self.contents.truncate(new_size);
    }

    fn fileSize(ptr: *anyopaque) VfsError!u64 {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.contents.mutex.lock();
        defer self.contents.mutex.unlock();
        return self.contents.len;
    }

    fn fileClose(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.allocator.destroy(self);
    }

    fn fileLock(ptr: *anyopaque, mode: LockMode) VfsError!void {
        _ = ptr;
        _ = mode;
    }

    fn fileTryLock(ptr: *anyopaque, mode: LockMode) VfsError!bool {
        _ = ptr;
        _ = mode;
        return true;
    }

    fn fileUnlock(ptr: *anyopaque) void {
        _ = ptr;
    }
};
