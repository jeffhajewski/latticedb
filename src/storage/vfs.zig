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

/// Lock mode for file locking.
pub const LockMode = enum {
    /// Shared lock - multiple readers allowed
    shared,
    /// Exclusive lock - single writer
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
};

// ============================================================================
// POSIX Implementation
// ============================================================================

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
    };

    fn vfsSyncParentDir(ptr: *anyopaque, path: []const u8) void {
        _ = ptr;
        syncParentDir(path);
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
        const cwd = compat.fs.cwd();
        const should_open_existing = flags.create and !flags.truncate and !flags.exclusive and self.fileExists(path);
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

        const file = self.allocator.create(PosixFile) catch return VfsError.Unexpected;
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

    /// Close file.
    pub fn closeFile(self: *Self) void {
        self.handle.close();
        self.allocator.destroy(self);
    }

    /// Lock file.
    pub fn lockFile(self: *Self, mode: LockMode) VfsError!void {
        self.handle.lock(switch (mode) {
            .shared => .shared,
            .exclusive => .exclusive,
        }) catch |err| {
            return switch (err) {
                else => VfsError.Unexpected,
            };
        };
    }

    /// Take the file lock if it is free.
    pub fn tryLockFile(self: *Self, mode: LockMode) VfsError!bool {
        return self.handle.tryLock(switch (mode) {
            .shared => .shared,
            .exclusive => .exclusive,
        }) catch |err| {
            return switch (err) {
                // A filesystem with no locking cannot report a conflict, so
                // there is nothing to report one about. Saying the lock was
                // taken is the honest answer: nothing is holding it.
                error.FileLocksUnsupported => true,
                else => VfsError.Unexpected,
            };
        };
    }

    /// Unlock file.
    pub fn unlockFile(self: *Self) void {
        self.handle.unlock();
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
