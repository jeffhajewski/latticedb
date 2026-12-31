//! Virtual File System abstraction for Lattice database.
//!
//! Provides a platform-independent file I/O interface that enables:
//! - Testing with in-memory file systems
//! - Custom storage backends
//! - Portable file operations across platforms

const std = @import("std");
const builtin = @import("builtin");
const compat = @import("compat");
const Allocator = std.mem.Allocator;

/// Errors that can occur during VFS operations.
pub const VfsError = error{
    FileNotFound,
    PermissionDenied,
    DiskFull,
    IoError,
    FileLocked,
    InvalidPath,
    AlreadyExists,
    NotOpenForWriting,
    Unexpected,
};

/// Flags for opening files.
pub const OpenFlags = struct {
    read: bool = true,
    write: bool = false,
    create: bool = false,
    /// Fail if file exists when creating
    exclusive: bool = false,
    /// Truncate file to zero length
    truncate: bool = false,
};

/// Lock mode for database file locking.
///
/// On POSIX, locking is split across two independent byte slots on the main
/// database file so a single writer and multiple snapshot readers can run
/// concurrently across processes:
/// - Byte 0 (`[0, 1)`): exclusive writer slot (`.writer`).
/// - Byte 1 (`[1, 2)`): main-file image / checkpoint slot (`.shared` for
///   readers, exclusive via `tryLockCheckpoint` during main-file flushes and
///   WAL truncation).
/// - `.exclusive` locks both slots (`[0, 2)`), excluding writers and readers
///   alike (for operations such as atomic file replacement).
pub const LockMode = enum {
    /// Shared reader lock - multiple readers allowed alongside one writer
    shared,
    /// Single-writer lock - excludes other writers, allows concurrent readers
    writer,
    /// Whole-database exclusive lock - excludes both writers and readers
    exclusive,
};

/// Abstract file handle.
pub const File = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Read bytes from file at offset.
        read: *const fn (ptr: *anyopaque, offset: u64, buf: []u8) VfsError!usize,
        /// Write bytes to file at offset.
        write: *const fn (ptr: *anyopaque, offset: u64, data: []const u8) VfsError!void,
        /// Sync file to disk (fsync).
        sync: *const fn (ptr: *anyopaque) VfsError!void,
        /// Truncate or extend file to size.
        truncate: *const fn (ptr: *anyopaque, size: u64) VfsError!void,
        /// Get current file size.
        size: *const fn (ptr: *anyopaque) VfsError!u64,
        /// Close file handle.
        close: *const fn (ptr: *anyopaque) void,
        /// Acquire file lock, waiting if necessary.
        lock: *const fn (ptr: *anyopaque, mode: LockMode) VfsError!void,
        /// Acquire file lock if it is free, reporting whether it was taken.
        tryLock: *const fn (ptr: *anyopaque, mode: LockMode) VfsError!bool,
        /// Release file lock.
        unlock: *const fn (ptr: *anyopaque) void,
        /// Acquire exclusive checkpoint / main-file flush lock (Byte 1 on POSIX)
        /// without blocking. Returns false if any reader holds a shared snapshot lock.
        tryLockCheckpoint: ?*const fn (ptr: *anyopaque) VfsError!bool = null,
        /// Release the checkpoint / main-file flush lock while keeping any
        /// writer lock (Byte 0) held.
        unlockCheckpoint: ?*const fn (ptr: *anyopaque) void = null,
    };

    /// Read bytes from file at offset.
    pub fn read(self: File, offset: u64, buf: []u8) VfsError!usize {
        return self.vtable.read(self.ptr, offset, buf);
    }

    /// Write bytes to file at offset.
    pub fn write(self: File, offset: u64, data: []const u8) VfsError!void {
        return self.vtable.write(self.ptr, offset, data);
    }

    /// Sync file to disk.
    pub fn sync(self: File) VfsError!void {
        return self.vtable.sync(self.ptr);
    }

    /// Truncate or extend file to size.
    pub fn truncate(self: File, new_size: u64) VfsError!void {
        return self.vtable.truncate(self.ptr, new_size);
    }

    /// Get current file size.
    pub fn size(self: File) VfsError!u64 {
        return self.vtable.size(self.ptr);
    }

    /// Close file handle.
    pub fn close(self: File) void {
        return self.vtable.close(self.ptr);
    }

    /// Acquire file lock.
    pub fn lock(self: File, mode: LockMode) VfsError!void {
        return self.vtable.lock(self.ptr, mode);
    }

    /// Acquire file lock if it is free.
    ///
    /// Returns false when somebody else holds an incompatible lock, rather than
    /// waiting for them to let go.
    pub fn tryLock(self: File, mode: LockMode) VfsError!bool {
        return self.vtable.tryLock(self.ptr, mode);
    }

    /// Release file lock.
    pub fn unlock(self: File) void {
        return self.vtable.unlock(self.ptr);
    }

    /// Acquire exclusive checkpoint / main-file flush lock if no reader holds
    /// the main-file snapshot lock. Backends without byte-range locks return true.
    pub fn tryLockCheckpoint(self: File) VfsError!bool {
        if (self.vtable.tryLockCheckpoint) |fn_ptr| return fn_ptr(self.ptr);
        return true;
    }

    /// Release exclusive checkpoint / main-file flush lock while keeping any
    /// writer lock held.
    pub fn unlockCheckpoint(self: File) void {
        if (self.vtable.unlockCheckpoint) |fn_ptr| fn_ptr(self.ptr);
    }
};

/// Abstract virtual file system.
pub const Vfs = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Open a file.
        open: *const fn (ptr: *anyopaque, path: []const u8, flags: OpenFlags) VfsError!File,
        /// Delete a file.
        delete: *const fn (ptr: *anyopaque, path: []const u8) VfsError!void,
        /// Check if file exists.
        exists: *const fn (ptr: *anyopaque, path: []const u8) bool,
        /// Make the directory entries in the directory holding `path`
        /// durable: names created or removed there survive a power cut once
        /// this returns. Best effort, and optional: a backend with no
        /// directories to sync leaves it null.
        syncParentDir: ?*const fn (ptr: *anyopaque, path: []const u8) void = null,
        /// Query a file's size by path without opening and closing a file
        /// descriptor (important on POSIX where `close(fd)` drops `fcntl` locks
        /// for the inode). Optional; falls back to `open` + `size` + `close`.
        fileSize: ?*const fn (ptr: *anyopaque, path: []const u8) VfsError!u64 = null,
    };

    /// Open a file with the given flags.
    pub fn open(self: Vfs, path: []const u8, flags: OpenFlags) VfsError!File {
        return self.vtable.open(self.ptr, path, flags);
    }

    /// Delete a file.
    pub fn delete(self: Vfs, path: []const u8) VfsError!void {
        return self.vtable.delete(self.ptr, path);
    }

    /// Check if a file exists.
    pub fn exists(self: Vfs, path: []const u8) bool {
        return self.vtable.exists(self.ptr, path);
    }

    /// Make the names in the directory holding `path` durable.
    ///
    /// fsync on a file covers its contents, not the name that leads to it. A
    /// file created just before a power cut can be complete on disk and still
    /// missing from its directory. Best effort: a directory that cannot be
    /// synced is not a reason to fail the caller.
    pub fn syncParentDir(self: Vfs, path: []const u8) void {
        if (self.vtable.syncParentDir) |sync_dir| sync_dir(self.ptr, path);
    }

    /// Return a file's size in bytes, or 0 if it does not exist or cannot be read.
    pub fn fileSizeOrZero(self: Vfs, path: []const u8) u64 {
        if (self.vtable.fileSize) |size_fn| {
            return size_fn(self.ptr, path) catch 0;
        }
        if (!self.exists(path)) return 0;
        const f = self.open(path, .{ .read = true }) catch return 0;
        defer f.close();
        return f.size() catch 0;
    }
};

// ============================================================================
// POSIX Implementation
// ============================================================================

const is_posix_locking = builtin.os.tag != .windows and builtin.os.tag != .wasi;
const is_windows_locking = builtin.os.tag == .windows;

// Windows `NtLockFile` byte-range locks are mandatory on `ReadFile`/`WriteFile`.
// Placing the two 1-byte coordination slots near 8 EiB (`2^63 - 4 GiB`) keeps
// `[0, file_size)` unlocked so concurrent snapshot readers, hot backups, and
// key-free encrypted delta readers can read `.ltdb` bytes while a writer is open.
const win_lock_writer_off: i64 = 0x7FFF_FFFF_0000_0000;
const win_lock_checkpoint_off: i64 = 0x7FFF_FFFF_0000_0001;
const win_lock_byte_len: i64 = 1;
var win_inproc_checkpoint_locks = std.atomic.Value(u32).init(0);

fn winTryLockByte(handle: std.posix.fd_t, offset: i64, exclusive: bool) VfsError!bool {
    if (comptime !is_windows_locking) unreachable;
    const windows = std.os.windows;
    var io_status_block: windows.IO_STATUS_BLOCK = undefined;
    const off: windows.LARGE_INTEGER = offset;
    const len: windows.LARGE_INTEGER = win_lock_byte_len;
    while (true) {
        switch (windows.ntdll.NtLockFile(
            handle,
            null,
            null,
            null,
            &io_status_block,
            &off,
            &len,
            null,
            .TRUE,
            .fromBool(exclusive),
        )) {
            .SUCCESS => return true,
            .LOCK_NOT_GRANTED, .FILE_LOCK_CONFLICT => return false,
            .CANCELLED => continue,
            else => return VfsError.Unexpected,
        }
    }
}

fn winUnlockByte(handle: std.posix.fd_t, offset: i64) void {
    if (comptime !is_windows_locking) unreachable;
    const windows = std.os.windows;
    var io_status_block: windows.IO_STATUS_BLOCK = undefined;
    const off: windows.LARGE_INTEGER = offset;
    const len: windows.LARGE_INTEGER = win_lock_byte_len;
    while (true) {
        switch (windows.ntdll.NtUnlockFile(
            handle,
            &io_status_block,
            &off,
            &len,
            0,
        )) {
            .SUCCESS, .RANGE_NOT_LOCKED => return,
            .CANCELLED => continue,
            else => return,
        }
    }
}

/// Identifies an OS file across hardlinks, symlinks, and relative/absolute paths.
const InodeKey = struct {
    dev: u64,
    ino: u64,
};

const DeferredFd = struct {
    handle: compat.fs.File,
    writable: bool,
};

/// Process-wide per-inode lock state and delayed-close fd list.
///
/// POSIX `fcntl(F_SETLK)` record locks belong to `(pid, inode)` rather than an
/// open file description:
/// 1. A second `fcntl` call in the same process succeeds instead of reporting
///    a conflict with the first handle.
/// 2. Closing *any* file descriptor to that inode in the same process drops
///    *all* `fcntl` locks the process holds on that inode!
///
/// Just like SQLite's `unixInodeInfo`, we coordinate in-process handle locks
/// here before calling `fcntl`, and defer `close(fd)` onto `deferred_fds`
/// (reusing matching fds on subsequent opens) until the last lock on `(dev, ino)`
/// in this process is released.
const InodeEntry = struct {
    writer_held: bool = false,
    checkpoint_writer_held: bool = false,
    reader_count: u32 = 0,
    deferred_fds: std.ArrayListUnmanaged(DeferredFd) = .empty,

    fn hasAnyLock(self: *const InodeEntry) bool {
        return self.writer_held or self.checkpoint_writer_held or self.reader_count > 0;
    }
};

const InodeTable = struct {
    mutex: compat.Mutex = .{},
    entries: std.AutoHashMapUnmanaged(InodeKey, InodeEntry) = .empty,

    const backing_allocator = std.heap.page_allocator;

    fn popDeferredFdLocked(self: *InodeTable, key: InodeKey, writable: bool) ?compat.fs.File {
        const entry = self.entries.getPtr(key) orelse return null;
        var i: usize = entry.deferred_fds.items.len;
        while (i > 0) {
            i -= 1;
            if (entry.deferred_fds.items[i].writable == writable) {
                const popped = entry.deferred_fds.swapRemove(i);
                return popped.handle;
            }
        }
        return null;
    }

    fn cleanupIfUnlockedLocked(self: *InodeTable, key: InodeKey) void {
        const entry = self.entries.getPtr(key) orelse return;
        if (entry.hasAnyLock()) return;

        for (entry.deferred_fds.items) |dfd| {
            dfd.handle.close();
        }
        entry.deferred_fds.deinit(backing_allocator);
        _ = self.entries.remove(key);
        if (self.entries.count() == 0) {
            self.entries.deinit(backing_allocator);
            self.entries = .empty;
        }
    }
};

var global_inode_table: InodeTable = .{};

fn getFdInodeKey(fd: std.posix.fd_t) VfsError!InodeKey {
    if (comptime !is_posix_locking) unreachable;
    if (comptime builtin.os.tag == .linux) {
        var stx = std.mem.zeroes(std.os.linux.Statx);
        const mask: std.os.linux.STATX = .{ .INO = true };
        while (true) {
            const rc = std.os.linux.statx(fd, "", std.os.linux.AT.EMPTY_PATH, mask, &stx);
            switch (std.os.linux.errno(rc)) {
                .SUCCESS => {
                    const dev = (@as(u64, stx.dev_major) << 32) | @as(u64, stx.dev_minor);
                    return .{ .dev = dev, .ino = stx.ino };
                },
                .INTR => continue,
                else => return VfsError.IoError,
            }
        }
    } else {
        var st = std.mem.zeroes(std.c.Stat);
        while (true) {
            const rc = std.c.fstat(fd, &st);
            switch (std.c.errno(rc)) {
                .SUCCESS => {
                    const dev: u64 = @bitCast(@as(i64, @intCast(st.dev)));
                    const ino: u64 = @intCast(st.ino);
                    return .{ .dev = dev, .ino = ino };
                },
                .INTR => continue,
                else => return VfsError.IoError,
            }
        }
    }
}

fn getPathInodeKey(path: []const u8) ?InodeKey {
    if (comptime !is_posix_locking) return null;
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    if (path.len == 0 or path.len >= buf.len) return null;
    @memcpy(buf[0..path.len], path);
    buf[path.len] = 0;
    const zpath = buf[0..path.len :0];

    if (comptime builtin.os.tag == .linux) {
        var stx = std.mem.zeroes(std.os.linux.Statx);
        const mask: std.os.linux.STATX = .{ .INO = true };
        while (true) {
            const rc = std.os.linux.statx(std.os.linux.AT.FDCWD, zpath, 0, mask, &stx);
            switch (std.os.linux.errno(rc)) {
                .SUCCESS => {
                    const dev = (@as(u64, stx.dev_major) << 32) | @as(u64, stx.dev_minor);
                    return .{ .dev = dev, .ino = stx.ino };
                },
                .INTR => continue,
                else => return null,
            }
        }
    } else {
        var st = std.mem.zeroes(std.c.Stat);
        while (true) {
            const rc = std.c.fstatat(std.c.AT.FDCWD, zpath.ptr, &st, 0);
            switch (std.c.errno(rc)) {
                .SUCCESS => {
                    const dev: u64 = @bitCast(@as(i64, @intCast(st.dev)));
                    const ino: u64 = @intCast(st.ino);
                    return .{ .dev = dev, .ino = ino };
                },
                .INTR => continue,
                else => return null,
            }
        }
    }
}

fn posixFcntlLock(fd: std.posix.fd_t, start: i64, len: i64, lock_type: i16, wait: bool) VfsError!bool {
    if (comptime !is_posix_locking) unreachable;
    if (comptime builtin.os.tag == .linux) {
        // Work around Zig 0.16 stdlib `std.os.linux.F.GET_SET_LK`, which checks
        // `@sizeOf(usize) == 64` (bytes) instead of `@sizeOf(usize) == 8` and
        // returns 32-bit `F_SETLK64` (13, `EINVAL` on 64-bit kernels) instead of `F_SETLK` (6).
        var fl = std.mem.zeroes(std.os.linux.Flock);
        fl.type = @intCast(lock_type);
        fl.whence = @intCast(std.c.SEEK.SET);
        fl.start = @intCast(start);
        fl.len = @intCast(len);
        const is_mips = comptime builtin.cpu.arch.isMIPS();
        const is_sparc = comptime builtin.cpu.arch.isSPARC();
        const cmd: i32 = if (@sizeOf(usize) == 8)
            (if (wait)
                (if (is_mips) @as(i32, 7) else if (is_sparc) @as(i32, 9) else @as(i32, 7))
            else
                (if (is_mips) @as(i32, 6) else if (is_sparc) @as(i32, 8) else @as(i32, 6)))
        else
            (if (wait)
                (if (is_mips) @as(i32, 35) else @as(i32, 14))
            else
                (if (is_mips) @as(i32, 34) else @as(i32, 13)));
        while (true) {
            const rc = std.os.linux.fcntl(fd, cmd, @intFromPtr(&fl));
            switch (std.os.linux.errno(rc)) {
                .SUCCESS => return true,
                .INTR => continue,
                .ACCES, .AGAIN => return false,
                .NOLCK, .OPNOTSUPP, .NOSYS => return true,
                else => return VfsError.Unexpected,
            }
        }
    }
    var fl = std.mem.zeroes(std.c.Flock);
    fl.type = @intCast(lock_type);
    fl.whence = @intCast(std.c.SEEK.SET);
    fl.start = @intCast(start);
    fl.len = @intCast(len);
    const cmd: c_int = if (wait) std.c.F.SETLKW else std.c.F.SETLK;
    while (true) {
        const rc = std.c.fcntl(fd, cmd, &fl);
        switch (std.c.errno(rc)) {
            .SUCCESS => return true,
            .INTR => continue,
            .ACCES, .AGAIN => return false,
            // Filesystems without POSIX record locking behave like unlocked FS.
            .NOLCK, .OPNOTSUPP, .NOSYS => return true,
            else => return VfsError.Unexpected,
        }
    }
}

/// POSIX-based VFS implementation.
pub const PosixVfs = struct {
    allocator: Allocator,
    /// On macOS, sync files with F_FULLFSYNC instead of fsync. See
    /// `PosixFile.syncFile`. Applies to files opened after it is set.
    full_fsync: bool = false,

    const Self = @This();

    /// Initialize a POSIX VFS.
    pub fn init(allocator: Allocator) Self {
        return .{ .allocator = allocator };
    }

    /// Get the Vfs interface for this PosixVfs.
    pub fn vfs(self: *Self) Vfs {
        return .{
            .ptr = self,
            .vtable = &vtable,
        };
    }

    const vtable = Vfs.VTable{
        .open = vfsOpen,
        .delete = vfsDelete,
        .exists = vfsExists,
        .syncParentDir = vfsSyncParentDir,
        .fileSize = vfsFileSize,
    };

    fn vfsSyncParentDir(ptr: *anyopaque, path: []const u8) void {
        _ = ptr;
        syncParentDir(path);
    }

    fn vfsFileSize(ptr: *anyopaque, path: []const u8) VfsError!u64 {
        _ = ptr;
        const st = compat.fs.cwd().statFile(path) catch |err| {
            return switch (err) {
                error.FileNotFound => VfsError.FileNotFound,
                error.AccessDenied => VfsError.PermissionDenied,
                else => VfsError.IoError,
            };
        };
        return @intCast(st.size);
    }

    fn vfsOpen(ptr: *anyopaque, path: []const u8, flags: OpenFlags) VfsError!File {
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

    /// Open a file.
    pub fn openFile(self: *Self, path: []const u8, flags: OpenFlags) VfsError!File {
        var pre_inode: ?InodeKey = null;
        if (comptime is_posix_locking) {
            if (!flags.truncate and !flags.exclusive) {
                if (getPathInodeKey(path)) |key| {
                    pre_inode = key;
                    global_inode_table.mutex.lock();
                    const reused = global_inode_table.popDeferredFdLocked(key, flags.write);
                    global_inode_table.mutex.unlock();
                    if (reused) |reused_handle| {
                        const file = self.allocator.create(PosixFile) catch {
                            global_inode_table.mutex.lock();
                            if (global_inode_table.entries.getPtr(key)) |entry| {
                                if (entry.hasAnyLock()) {
                                    entry.deferred_fds.append(InodeTable.backing_allocator, .{
                                        .handle = reused_handle,
                                        .writable = flags.write,
                                    }) catch reused_handle.close();
                                    global_inode_table.mutex.unlock();
                                    return VfsError.Unexpected;
                                }
                            }
                            global_inode_table.mutex.unlock();
                            reused_handle.close();
                            return VfsError.Unexpected;
                        };
                        file.* = .{
                            .handle = reused_handle,
                            .allocator = self.allocator,
                            .writable = flags.write,
                            .full_fsync = self.full_fsync,
                            .inode_key = key,
                        };
                        return file.file();
                    }
                }
            }
        }

        const cwd = compat.fs.cwd();
        const should_open_existing = flags.create and !flags.truncate and !flags.exclusive and (pre_inode != null or self.fileExists(path));
        const file_handle = if (should_open_existing)
            cwd.openFile(path, .{
                .mode = if (flags.read and flags.write) .read_write else if (flags.write) .write_only else .read_only,
            })
        else if (flags.create)
            cwd.createFile(path, .{
                .read = flags.read,
                .truncate = flags.truncate,
                .exclusive = flags.exclusive,
            })
        else
            cwd.openFile(path, .{
                .mode = if (flags.read and flags.write) .read_write else if (flags.write) .write_only else .read_only,
            });

        const opened = file_handle catch |err| {
            return switch (err) {
                error.FileNotFound => VfsError.FileNotFound,
                error.AccessDenied => VfsError.PermissionDenied,
                error.PathAlreadyExists => VfsError.AlreadyExists,
                error.NoSpaceLeft => VfsError.DiskFull,
                else => VfsError.IoError,
            };
        };

        const file = self.allocator.create(PosixFile) catch {
            PosixFile.closeRawHandle(opened, flags.write, null);
            return VfsError.Unexpected;
        };
        file.* = .{
            .handle = opened,
            .allocator = self.allocator,
            .writable = flags.write,
            .full_fsync = self.full_fsync,
        };

        return file.file();
    }

    /// Make a newly created file's directory entry durable.
    ///
    /// fsync on a file covers its contents, not the name that leads to it. A
    /// database or log created just before a power cut can be complete on
    /// disk and still missing from its directory. Best effort: a directory
    /// that cannot be opened or synced is not a reason to fail the open.
    pub fn syncParentDir(path: []const u8) void {
        if (builtin.os.tag == .windows or builtin.os.tag == .wasi) return;
        const dir = std.fs.path.dirname(path) orelse ".";
        var buf: [std.fs.max_path_bytes:0]u8 = undefined;
        if (dir.len >= buf.len) return;
        @memcpy(buf[0..dir.len], dir);
        buf[dir.len] = 0;
        const fd = std.c.open(buf[0..dir.len :0].ptr, .{ .ACCMODE = .RDONLY });
        if (fd < 0) return;
        _ = std.c.fsync(fd);
        _ = std.c.close(fd);
    }

    /// Delete a file.
    pub fn deleteFile(self: *Self, path: []const u8) VfsError!void {
        _ = self;
        compat.fs.cwd().deleteFile(path) catch |err| {
            return switch (err) {
                error.FileNotFound => VfsError.FileNotFound,
                error.AccessDenied => VfsError.PermissionDenied,
                else => VfsError.IoError,
            };
        };
    }

    /// Check if a file exists.
    pub fn fileExists(self: *Self, path: []const u8) bool {
        _ = self;
        compat.fs.cwd().access(path, .{}) catch return false;
        return true;
    }
};

/// POSIX file handle.
pub const PosixFile = struct {
    handle: compat.fs.File,
    allocator: Allocator,
    writable: bool,
    full_fsync: bool = false,
    inode_key: ?InodeKey = null,
    held_writer: bool = false,
    held_reader: bool = false,
    held_checkpoint: bool = false,

    const Self = @This();

    /// Get the File interface for this PosixFile.
    pub fn file(self: *Self) File {
        return .{
            .ptr = self,
            .vtable = &vtable,
        };
    }

    const vtable = File.VTable{
        .read = fileRead,
        .write = fileWrite,
        .sync = fileSync,
        .truncate = fileTruncate,
        .size = fileSize,
        .close = fileClose,
        .lock = fileLock,
        .tryLock = fileTryLock,
        .unlock = fileUnlock,
        .tryLockCheckpoint = fileTryLockCheckpoint,
        .unlockCheckpoint = fileUnlockCheckpoint,
    };

    fn fileRead(ptr: *anyopaque, offset: u64, buf: []u8) VfsError!usize {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.readAt(offset, buf);
    }

    fn fileWrite(ptr: *anyopaque, offset: u64, data: []const u8) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.writeAt(offset, data);
    }

    fn fileSync(ptr: *anyopaque) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.syncFile();
    }

    fn fileTruncate(ptr: *anyopaque, new_size: u64) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.truncateFile(new_size);
    }

    fn fileSize(ptr: *anyopaque) VfsError!u64 {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.getSize();
    }

    fn fileClose(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.closeFile();
    }

    fn fileLock(ptr: *anyopaque, mode: LockMode) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.lockFile(mode);
    }

    fn fileTryLock(ptr: *anyopaque, mode: LockMode) VfsError!bool {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.tryLockFile(mode);
    }

    fn fileUnlock(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.unlockFile();
    }

    fn fileTryLockCheckpoint(ptr: *anyopaque) VfsError!bool {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.tryLockCheckpointFile();
    }

    fn fileUnlockCheckpoint(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.unlockCheckpointFile();
    }

    /// Read from file at offset.
    pub fn readAt(self: *Self, offset: u64, buf: []u8) VfsError!usize {
        const n = self.handle.preadAll(buf, offset) catch |err| {
            return switch (err) {
                error.InputOutput => VfsError.IoError,
                else => VfsError.Unexpected,
            };
        };
        return n;
    }

    /// Write to file at offset.
    pub fn writeAt(self: *Self, offset: u64, data: []const u8) VfsError!void {
        if (!self.writable) return VfsError.NotOpenForWriting;

        var written: usize = 0;
        while (written < data.len) {
            const before = written;
            self.handle.pwriteAll(data[written..], offset + written) catch |err| {
                return switch (err) {
                    error.InputOutput => VfsError.IoError,
                    error.NoSpaceLeft => VfsError.DiskFull,
                    else => VfsError.Unexpected,
                };
            };
            written = data.len;
            if (written == before) return VfsError.IoError;
        }
    }

    /// Sync file to disk.
    ///
    /// On macOS, fsync hands the data to the drive but does not ask the drive
    /// to write out its own cache, so a power cut can still lose it.
    /// F_FULLFSYNC does ask, and costs correspondingly more, which is why it
    /// is a setting. Filesystems that do not support it fall back to fsync.
    pub fn syncFile(self: *Self) VfsError!void {
        if (comptime builtin.os.tag.isDarwin()) {
            if (self.full_fsync) {
                if (std.c.fcntl(self.handle.handle(), std.c.F.FULLFSYNC, @as(c_int, 0)) != -1) return;
            }
        }
        self.handle.sync() catch |err| {
            return switch (err) {
                error.InputOutput => VfsError.IoError,
                else => VfsError.Unexpected,
            };
        };
    }

    /// Truncate file to size.
    pub fn truncateFile(self: *Self, new_size: u64) VfsError!void {
        if (!self.writable) return VfsError.NotOpenForWriting;

        self.handle.setLength(new_size) catch |err| {
            return switch (err) {
                error.AccessDenied, error.PermissionDenied => VfsError.PermissionDenied,
                else => VfsError.Unexpected,
            };
        };
    }

    /// Get file size.
    pub fn getSize(self: *Self) VfsError!u64 {
        const stat = self.handle.stat() catch return VfsError.IoError;
        return @intCast(stat.size);
    }

    fn ensureInodeKey(self: *Self) VfsError!InodeKey {
        if (self.inode_key) |k| return k;
        const k = try getFdInodeKey(self.handle.handle());
        self.inode_key = k;
        return k;
    }

    fn closeRawHandle(handle: compat.fs.File, writable: bool, known_key: ?InodeKey) void {
        if (comptime is_posix_locking) {
            const maybe_key = known_key orelse (getFdInodeKey(handle.handle()) catch null);
            if (maybe_key) |key| {
                global_inode_table.mutex.lock();
                if (global_inode_table.entries.getPtr(key)) |entry| {
                    if (entry.hasAnyLock()) {
                        entry.deferred_fds.append(InodeTable.backing_allocator, .{
                            .handle = handle,
                            .writable = writable,
                        }) catch {
                            global_inode_table.mutex.unlock();
                            handle.close();
                            return;
                        };
                        global_inode_table.mutex.unlock();
                        return;
                    }
                }
                global_inode_table.cleanupIfUnlockedLocked(key);
                global_inode_table.mutex.unlock();
            }
        }
        handle.close();
    }

    /// Close file.
    pub fn closeFile(self: *Self) void {
        self.unlockFile();
        closeRawHandle(self.handle, self.writable, self.inode_key);
        self.allocator.destroy(self);
    }

    /// Lock file (blocking).
    pub fn lockFile(self: *Self, mode: LockMode) VfsError!void {
        if (comptime is_windows_locking) {
            while (true) {
                if (try self.tryLockWindowsOnce(mode)) return;
                compat.sleep(1 * std.time.ns_per_ms);
            }
        }
        if (comptime !is_posix_locking) return;

        while (true) {
            if (try self.tryLockPosixOnce(mode, false)) return;
            compat.sleep(1 * std.time.ns_per_ms);
        }
    }

    /// Take the file lock if it is free.
    pub fn tryLockFile(self: *Self, mode: LockMode) VfsError!bool {
        if (comptime is_windows_locking) {
            if (mode == .shared) {
                const max_retries: u32 = 50;
                var attempt: u32 = 0;
                while (true) : (attempt += 1) {
                    if (try self.tryLockWindowsOnce(mode)) return true;
                    if (win_inproc_checkpoint_locks.load(.monotonic) > 0 or attempt >= max_retries) return false;
                    compat.sleep(1 * std.time.ns_per_ms);
                }
            }
            return self.tryLockWindowsOnce(mode);
        }
        if (comptime !is_posix_locking) return true;

        // For `.shared` (reader opening Byte 1), another OS process may hold
        // Byte 1 `F_WRLCK` for a few milliseconds while flushing a checkpoint.
        // Retry briefly ONLY when blocked by another process (never when blocked
        // in-process by e.g. `closeKeepingLock`).
        if (mode == .shared) {
            const max_retries: u32 = 50;
            var attempt: u32 = 0;
            while (true) : (attempt += 1) {
                var blocked_in_process = false;
                if (try self.tryLockPosixDetail(mode, false, &blocked_in_process)) return true;
                if (blocked_in_process or attempt >= max_retries) return false;
                compat.sleep(1 * std.time.ns_per_ms);
            }
        }

        return self.tryLockPosixOnce(mode, false);
    }

    fn tryLockWindowsOnce(self: *Self, mode: LockMode) VfsError!bool {
        if (comptime !is_windows_locking) unreachable;
        const h = self.handle.handle();
        switch (mode) {
            .shared => {
                if (self.held_reader or self.held_checkpoint) return true;
                if (try winTryLockByte(h, win_lock_checkpoint_off, false)) {
                    self.held_reader = true;
                    return true;
                }
                return false;
            },
            .writer => {
                if (!self.writable) return VfsError.NotOpenForWriting;
                if (self.held_writer) return true;
                if (try winTryLockByte(h, win_lock_writer_off, true)) {
                    self.held_writer = true;
                    return true;
                }
                return false;
            },
            .exclusive => {
                if (!self.writable) return VfsError.NotOpenForWriting;
                if (self.held_writer and self.held_checkpoint) return true;

                var acquired_b0 = false;
                if (!self.held_writer) {
                    if (!(try winTryLockByte(h, win_lock_writer_off, true))) return false;
                    acquired_b0 = true;
                }

                if (!self.held_checkpoint) {
                    const had_reader = self.held_reader;
                    if (had_reader) {
                        winUnlockByte(h, win_lock_checkpoint_off);
                        self.held_reader = false;
                    }
                    const ok1 = winTryLockByte(h, win_lock_checkpoint_off, true) catch |err| {
                        if (had_reader) {
                            if (winTryLockByte(h, win_lock_checkpoint_off, false) catch false) {
                                self.held_reader = true;
                            }
                        }
                        if (acquired_b0) winUnlockByte(h, win_lock_writer_off);
                        return err;
                    };
                    if (!ok1) {
                        if (had_reader) {
                            if (winTryLockByte(h, win_lock_checkpoint_off, false) catch false) {
                                self.held_reader = true;
                            }
                        }
                        if (acquired_b0) winUnlockByte(h, win_lock_writer_off);
                        return false;
                    }
                    self.held_checkpoint = true;
                    _ = win_inproc_checkpoint_locks.fetchAdd(1, .monotonic);
                }
                self.held_writer = true;
                return true;
            },
        }
    }

    fn tryLockPosixOnce(self: *Self, mode: LockMode, wait_kernel: bool) VfsError!bool {
        var blocked_in_process = false;
        return self.tryLockPosixDetail(mode, wait_kernel, &blocked_in_process);
    }

    fn tryLockPosixDetail(self: *Self, mode: LockMode, wait_kernel: bool, blocked_in_process: *bool) VfsError!bool {
        const key = try self.ensureInodeKey();
        const fd = self.handle.handle();

        global_inode_table.mutex.lock();
        defer global_inode_table.mutex.unlock();

        const gop = global_inode_table.entries.getOrPut(InodeTable.backing_allocator, key) catch return VfsError.Unexpected;
        if (!gop.found_existing) {
            gop.value_ptr.* = .{};
        }
        const entry = gop.value_ptr;

        switch (mode) {
            .shared => {
                if (self.held_reader) return true;
                if (entry.checkpoint_writer_held) {
                    blocked_in_process.* = true;
                    global_inode_table.cleanupIfUnlockedLocked(key);
                    return false;
                }
                if (entry.reader_count == 0) {
                    const ok = posixFcntlLock(fd, 1, 1, std.c.F.RDLCK, wait_kernel) catch |err| {
                        global_inode_table.cleanupIfUnlockedLocked(key);
                        return err;
                    };
                    if (!ok) {
                        global_inode_table.cleanupIfUnlockedLocked(key);
                        return false;
                    }
                }
                entry.reader_count += 1;
                self.held_reader = true;
                return true;
            },
            .writer => {
                if (!self.writable) {
                    global_inode_table.cleanupIfUnlockedLocked(key);
                    return VfsError.NotOpenForWriting;
                }
                if (self.held_writer) return true;
                if (entry.writer_held) {
                    blocked_in_process.* = true;
                    global_inode_table.cleanupIfUnlockedLocked(key);
                    return false;
                }
                const ok = posixFcntlLock(fd, 0, 1, std.c.F.WRLCK, wait_kernel) catch |err| {
                    global_inode_table.cleanupIfUnlockedLocked(key);
                    return err;
                };
                if (!ok) {
                    global_inode_table.cleanupIfUnlockedLocked(key);
                    return false;
                }
                entry.writer_held = true;
                self.held_writer = true;
                return true;
            },
            .exclusive => {
                if (!self.writable) {
                    global_inode_table.cleanupIfUnlockedLocked(key);
                    return VfsError.NotOpenForWriting;
                }
                const own_readers: u32 = if (self.held_reader) 1 else 0;
                if ((!self.held_writer and entry.writer_held) or
                    (!self.held_checkpoint and (entry.checkpoint_writer_held or entry.reader_count > own_readers)))
                {
                    blocked_in_process.* = true;
                    global_inode_table.cleanupIfUnlockedLocked(key);
                    return false;
                }
                var acquired_b0 = false;
                if (!self.held_writer) {
                    const ok0 = posixFcntlLock(fd, 0, 1, std.c.F.WRLCK, wait_kernel) catch |err| {
                        global_inode_table.cleanupIfUnlockedLocked(key);
                        return err;
                    };
                    if (!ok0) {
                        global_inode_table.cleanupIfUnlockedLocked(key);
                        return false;
                    }
                    acquired_b0 = true;
                }
                if (!self.held_checkpoint) {
                    const ok1 = posixFcntlLock(fd, 1, 1, std.c.F.WRLCK, wait_kernel) catch |err| {
                        if (acquired_b0) _ = posixFcntlLock(fd, 0, 1, std.c.F.UNLCK, false) catch {};
                        global_inode_table.cleanupIfUnlockedLocked(key);
                        return err;
                    };
                    if (!ok1) {
                        if (acquired_b0) _ = posixFcntlLock(fd, 0, 1, std.c.F.UNLCK, false) catch {};
                        global_inode_table.cleanupIfUnlockedLocked(key);
                        return false;
                    }
                }
                if (self.held_reader) {
                    self.held_reader = false;
                    entry.reader_count -= 1;
                }
                entry.writer_held = true;
                self.held_writer = true;
                entry.checkpoint_writer_held = true;
                self.held_checkpoint = true;
                return true;
            },
        }
    }

    /// Acquire exclusive lock on Byte 1 (checkpoint / main-file flush slot) without blocking.
    pub fn tryLockCheckpointFile(self: *Self) VfsError!bool {
        if (comptime is_windows_locking) {
            if (!self.writable) return VfsError.NotOpenForWriting;
            if (self.held_checkpoint) return true;
            if (self.held_reader) return false;
            if (try winTryLockByte(self.handle.handle(), win_lock_checkpoint_off, true)) {
                self.held_checkpoint = true;
                _ = win_inproc_checkpoint_locks.fetchAdd(1, .monotonic);
                return true;
            }
            return false;
        }
        if (comptime !is_posix_locking) return true;
        if (!self.writable) return VfsError.NotOpenForWriting;
        if (self.held_checkpoint) return true;

        const key = try self.ensureInodeKey();
        const fd = self.handle.handle();

        global_inode_table.mutex.lock();
        defer global_inode_table.mutex.unlock();

        const gop = global_inode_table.entries.getOrPut(InodeTable.backing_allocator, key) catch return VfsError.Unexpected;
        if (!gop.found_existing) {
            gop.value_ptr.* = .{};
        }
        const entry = gop.value_ptr;

        if (entry.checkpoint_writer_held or entry.reader_count > 0) {
            global_inode_table.cleanupIfUnlockedLocked(key);
            return false;
        }

        const ok = posixFcntlLock(fd, 1, 1, std.c.F.WRLCK, false) catch |err| {
            global_inode_table.cleanupIfUnlockedLocked(key);
            return err;
        };
        if (!ok) {
            global_inode_table.cleanupIfUnlockedLocked(key);
            return false;
        }

        entry.checkpoint_writer_held = true;
        self.held_checkpoint = true;
        return true;
    }

    /// Release exclusive lock on Byte 1 while keeping Byte 0 writer lock intact.
    pub fn unlockCheckpointFile(self: *Self) void {
        if (comptime is_windows_locking) {
            if (!self.held_checkpoint) return;
            self.held_checkpoint = false;
            _ = win_inproc_checkpoint_locks.fetchSub(1, .monotonic);
            winUnlockByte(self.handle.handle(), win_lock_checkpoint_off);
            return;
        }
        if (comptime !is_posix_locking) return;
        if (!self.held_checkpoint) return;

        const key = self.inode_key orelse return;
        const fd = self.handle.handle();

        global_inode_table.mutex.lock();
        defer global_inode_table.mutex.unlock();

        self.held_checkpoint = false;
        if (global_inode_table.entries.getPtr(key)) |entry| {
            entry.checkpoint_writer_held = false;
            if (entry.reader_count == 0) {
                _ = posixFcntlLock(fd, 1, 1, std.c.F.UNLCK, false) catch {};
            } else {
                _ = posixFcntlLock(fd, 1, 1, std.c.F.RDLCK, false) catch {};
            }
            global_inode_table.cleanupIfUnlockedLocked(key);
        }
    }

    /// Unlock file (all slots held by this handle).
    pub fn unlockFile(self: *Self) void {
        if (comptime is_windows_locking) {
            const h = self.handle.handle();
            if (self.held_checkpoint) {
                self.held_checkpoint = false;
                _ = win_inproc_checkpoint_locks.fetchSub(1, .monotonic);
                winUnlockByte(h, win_lock_checkpoint_off);
            }
            if (self.held_reader) {
                self.held_reader = false;
                winUnlockByte(h, win_lock_checkpoint_off);
            }
            if (self.held_writer) {
                self.held_writer = false;
                winUnlockByte(h, win_lock_writer_off);
            }
            return;
        }
        if (comptime !is_posix_locking) return;
        if (!self.held_writer and !self.held_reader and !self.held_checkpoint) return;

        const key = self.inode_key orelse return;
        const fd = self.handle.handle();

        global_inode_table.mutex.lock();
        defer global_inode_table.mutex.unlock();

        if (global_inode_table.entries.getPtr(key)) |entry| {
            if (self.held_checkpoint) {
                self.held_checkpoint = false;
                entry.checkpoint_writer_held = false;
                if (entry.reader_count == 0) {
                    _ = posixFcntlLock(fd, 1, 1, std.c.F.UNLCK, false) catch {};
                } else {
                    _ = posixFcntlLock(fd, 1, 1, std.c.F.RDLCK, false) catch {};
                }
            }
            if (self.held_reader) {
                self.held_reader = false;
                entry.reader_count -= 1;
                if (entry.reader_count == 0 and !entry.checkpoint_writer_held) {
                    _ = posixFcntlLock(fd, 1, 1, std.c.F.UNLCK, false) catch {};
                }
            }
            if (self.held_writer) {
                self.held_writer = false;
                entry.writer_held = false;
                _ = posixFcntlLock(fd, 0, 1, std.c.F.UNLCK, false) catch {};
            }
            global_inode_table.cleanupIfUnlockedLocked(key);
        } else {
            self.held_writer = false;
            self.held_reader = false;
            self.held_checkpoint = false;
        }
    }
};

/// Get the default VFS for the current platform.
pub fn defaultVfs(allocator: Allocator) PosixVfs {
    return PosixVfs.init(allocator);
}

// ============================================================================
// Tests
// ============================================================================

test "open and close file" {
    const allocator = std.testing.allocator;
    var posix_vfs = PosixVfs.init(allocator);
    var vfs_instance = posix_vfs.vfs();

    // Create a temp file
    const path = "/tmp/lattice_vfs_test.db";

    // Clean up any existing file
    vfs_instance.delete(path) catch {};

    // Open for write + create
    const file = try vfs_instance.open(path, .{ .read = true, .write = true, .create = true });
    defer {
        file.close();
        vfs_instance.delete(path) catch {};
    }

    try std.testing.expect(vfs_instance.exists(path));
}

test "read and write at offset" {
    const allocator = std.testing.allocator;
    var posix_vfs = PosixVfs.init(allocator);
    var vfs_instance = posix_vfs.vfs();

    const path = "/tmp/lattice_vfs_test_rw.db";
    vfs_instance.delete(path) catch {};

    const file = try vfs_instance.open(path, .{ .read = true, .write = true, .create = true });
    defer {
        file.close();
        vfs_instance.delete(path) catch {};
    }

    // Write at offset 0
    const data1 = "Hello, ";
    try file.write(0, data1);

    // Write at offset 7
    const data2 = "World!";
    try file.write(7, data2);

    // Read back
    var buf: [13]u8 = undefined;
    const n = try file.read(0, &buf);
    try std.testing.expectEqual(@as(usize, 13), n);
    try std.testing.expectEqualStrings("Hello, World!", buf[0..n]);
}

test "file size" {
    const allocator = std.testing.allocator;
    var posix_vfs = PosixVfs.init(allocator);
    var vfs_instance = posix_vfs.vfs();

    const path = "/tmp/lattice_vfs_test_size.db";
    vfs_instance.delete(path) catch {};

    const file = try vfs_instance.open(path, .{ .read = true, .write = true, .create = true });
    defer {
        file.close();
        vfs_instance.delete(path) catch {};
    }

    // Initial size should be 0
    try std.testing.expectEqual(@as(u64, 0), try file.size());

    // Write some data
    try file.write(0, "12345678901234567890");

    // Size should now be 20
    try std.testing.expectEqual(@as(u64, 20), try file.size());
}

test "truncate file" {
    const allocator = std.testing.allocator;
    var posix_vfs = PosixVfs.init(allocator);
    var vfs_instance = posix_vfs.vfs();

    const path = "/tmp/lattice_vfs_test_truncate.db";
    vfs_instance.delete(path) catch {};

    const file = try vfs_instance.open(path, .{ .read = true, .write = true, .create = true });
    defer {
        file.close();
        vfs_instance.delete(path) catch {};
    }

    // Write data
    try file.write(0, "Hello, World!");
    try std.testing.expectEqual(@as(u64, 13), try file.size());

    // Truncate to 5 bytes
    try file.truncate(5);
    try std.testing.expectEqual(@as(u64, 5), try file.size());

    // Read back
    var buf: [10]u8 = undefined;
    const n = try file.read(0, &buf);
    try std.testing.expectEqual(@as(usize, 5), n);
    try std.testing.expectEqualStrings("Hello", buf[0..n]);
}

test "file exists" {
    const allocator = std.testing.allocator;
    var posix_vfs = PosixVfs.init(allocator);
    var vfs_instance = posix_vfs.vfs();

    const path = "/tmp/lattice_vfs_test_exists.db";
    vfs_instance.delete(path) catch {};

    // Should not exist yet
    try std.testing.expect(!vfs_instance.exists(path));

    // Create file
    const file = try vfs_instance.open(path, .{ .read = true, .write = true, .create = true });
    file.close();

    // Now should exist
    try std.testing.expect(vfs_instance.exists(path));

    // Delete
    try vfs_instance.delete(path);

    // Should not exist again
    try std.testing.expect(!vfs_instance.exists(path));
}

test "exclusive create fails if exists" {
    const allocator = std.testing.allocator;
    var posix_vfs = PosixVfs.init(allocator);
    var vfs_instance = posix_vfs.vfs();

    const path = "/tmp/lattice_vfs_test_excl.db";
    vfs_instance.delete(path) catch {};

    // Create file first time
    const file1 = try vfs_instance.open(path, .{ .read = true, .write = true, .create = true, .exclusive = true });
    file1.close();

    // Try to create again with exclusive - should fail
    const result = vfs_instance.open(path, .{ .read = true, .write = true, .create = true, .exclusive = true });
    try std.testing.expectError(VfsError.AlreadyExists, result);

    vfs_instance.delete(path) catch {};
}

test "file not found" {
    const allocator = std.testing.allocator;
    var posix_vfs = PosixVfs.init(allocator);
    var vfs_instance = posix_vfs.vfs();

    const result = vfs_instance.open("/tmp/nonexistent_file_12345.db", .{ .read = true });
    try std.testing.expectError(VfsError.FileNotFound, result);
}

test "two-slot locks allow concurrent readers alongside one writer and coordinate checkpoint slot" {
    if (builtin.os.tag == .wasi) return error.SkipZigTest;

    const allocator = std.testing.allocator;
    var posix_vfs = PosixVfs.init(allocator);
    const vfs_instance = posix_vfs.vfs();

    const path = "/tmp/lattice_vfs_test_twoslot_locks.db";
    vfs_instance.delete(path) catch {};
    defer vfs_instance.delete(path) catch {};

    const writer1 = try vfs_instance.open(path, .{ .read = true, .write = true, .create = true });
    defer writer1.close();
    try writer1.write(0, "ab");
    try std.testing.expect(try writer1.tryLock(.writer));

    // A second writer is refused, and closing its rejected handle must NOT drop writer1's lock.
    {
        const writer2 = try vfs_instance.open(path, .{ .read = true, .write = true });
        try std.testing.expect(!(try writer2.tryLock(.writer)));
        writer2.close();
    }
    {
        const writer3 = try vfs_instance.open(path, .{ .read = true, .write = true });
        defer writer3.close();
        try std.testing.expect(!(try writer3.tryLock(.writer)));
    }

    // Multiple readers can acquire shared snapshot locks while writer1 holds `.writer`.
    const reader1 = try vfs_instance.open(path, .{ .read = true });
    var reader1_open = true;
    defer if (reader1_open) reader1.close();
    try std.testing.expect(try reader1.tryLock(.shared));

    const reader2 = try vfs_instance.open(path, .{ .read = true });
    var reader2_open = true;
    defer if (reader2_open) reader2.close();
    try std.testing.expect(try reader2.tryLock(.shared));

    // While any reader holds `.shared`, writer1 cannot acquire the checkpoint slot.
    try std.testing.expect(!(try writer1.tryLockCheckpoint()));

    reader1.unlock();
    reader1.close();
    reader1_open = false;
    // reader2 still holds `.shared`, so checkpoint slot stays busy.
    try std.testing.expect(!(try writer1.tryLockCheckpoint()));

    reader2.unlock();
    reader2.close();
    reader2_open = false;

    // Once all readers close, writer1 can lock and unlock the checkpoint slot.
    try std.testing.expect(try writer1.tryLockCheckpoint());
    {
        // Even while writer1 holds both `.writer` and checkpoint locks, external
        // callers reading `[0, file_size)` (e.g. backups or encrypted delta sync)
        // must not hit mandatory Windows byte-range lock conflicts on data bytes.
        const raw_reader = try compat.fs.cwd().openFile(path, .{});
        defer raw_reader.close();
        var raw_buf: [2]u8 = undefined;
        const n = try raw_reader.preadAll(&raw_buf, 0);
        try std.testing.expectEqual(@as(usize, 2), n);
        try std.testing.expectEqualStrings("ab", raw_buf[0..n]);
    }
    {
        const blocked_reader = try vfs_instance.open(path, .{ .read = true });
        defer blocked_reader.close();
        try std.testing.expect(!(try blocked_reader.tryLock(.shared)));
    }
    writer1.unlockCheckpoint();

    // After unlocking checkpoint slot, readers are admitted again while writer1 still holds `.writer`.
    {
        const reader3 = try vfs_instance.open(path, .{ .read = true });
        defer reader3.close();
        try std.testing.expect(try reader3.tryLock(.shared));
    }
}
