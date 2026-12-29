const std = @import("std");
const builtin = @import("builtin");
const is_wasi = builtin.os.tag == .wasi;

/// Portable atomic value wrapper: uses hardware `std.atomic.Value(T)` on
/// native multi-threaded builds and zero-cost single-threaded operations when
/// `builtin.single_threaded` is true and `@bitSizeOf(T) > @bitSizeOf(usize)`
/// (such as 64-bit telemetry counters on 32-bit `wasm32-wasi`).
pub fn Atomic(comptime T: type) type {
    if (!builtin.single_threaded or @bitSizeOf(T) <= @bitSizeOf(usize)) {
        return std.atomic.Value(T);
    }
    return struct {
        raw: T,

        const Self = @This();

        pub fn init(value: T) Self {
            return .{ .raw = value };
        }

        pub fn load(self: *const Self, comptime order: std.builtin.AtomicOrder) T {
            _ = order;
            return self.raw;
        }

        pub fn store(self: *Self, value: T, comptime order: std.builtin.AtomicOrder) void {
            _ = order;
            self.raw = value;
        }

        pub fn swap(self: *Self, operand: T, comptime order: std.builtin.AtomicOrder) T {
            _ = order;
            const prev = self.raw;
            self.raw = operand;
            return prev;
        }

        pub fn fetchAdd(self: *Self, operand: T, comptime order: std.builtin.AtomicOrder) T {
            _ = order;
            const prev = self.raw;
            self.raw +%= operand;
            return prev;
        }

        pub fn fetchSub(self: *Self, operand: T, comptime order: std.builtin.AtomicOrder) T {
            _ = order;
            const prev = self.raw;
            self.raw -%= operand;
            return prev;
        }

        pub fn cmpxchgWeak(
            self: *Self,
            expected_value: T,
            new_value: T,
            comptime success_order: std.builtin.AtomicOrder,
            comptime fail_order: std.builtin.AtomicOrder,
        ) ?T {
            _ = success_order;
            _ = fail_order;
            if (self.raw == expected_value) {
                self.raw = new_value;
                return null;
            }
            return self.raw;
        }

        pub fn cmpxchgStrong(
            self: *Self,
            expected_value: T,
            new_value: T,
            comptime success_order: std.builtin.AtomicOrder,
            comptime fail_order: std.builtin.AtomicOrder,
        ) ?T {
            return self.cmpxchgWeak(expected_value, new_value, success_order, fail_order);
        }
    };
}

pub const io = std.Options.debug_io;

const has_io_fs = @hasDecl(std.Io, "Dir");
const has_thread_condition = !is_wasi and @hasDecl(std.Thread, "Condition");
const has_io_mutex = !is_wasi and @hasDecl(std.Io, "Mutex");
const has_io_rwlock = !is_wasi and @hasDecl(std.Io, "RwLock");
const MutexState = if (is_wasi) void else if (has_io_mutex) std.Io.Mutex else std.Thread.Mutex;
const RwLockState = if (is_wasi) void else if (has_io_rwlock) std.Io.RwLock else std.Thread.RwLock;
const ConditionState = if (has_thread_condition) std.Thread.Condition else void;

/// A blocking mutex. Uncontended, lock and unlock are one atomic operation
/// each; a waiter sleeps on a futex instead of spinning, so a thread that
/// calls into a database another thread is using does not burn a core for
/// the length of the other thread's query.
pub const Mutex = struct {
    state: MutexState = if (is_wasi) {} else if (has_io_mutex) .init else .{},

    pub fn lock(self: *Mutex) void {
        if (is_wasi) return;
        if (has_io_mutex) {
            self.state.lockUncancelable(io);
        } else {
            self.state.lock();
        }
    }

    pub fn unlock(self: *Mutex) void {
        if (is_wasi) return;
        if (has_io_mutex) {
            self.state.unlock(io);
        } else {
            self.state.unlock();
        }
    }
};

/// A blocking writer-preferring reader-writer lock. Multiple readers execute
/// concurrently under `lockShared`; writers take exclusive access under `lock`
/// without starving behind continuous read traffic.
pub const RwLock = struct {
    state: RwLockState = if (is_wasi) {} else if (has_io_rwlock) .init else .{},

    pub fn lock(self: *RwLock) void {
        if (is_wasi) return;
        if (has_io_rwlock) {
            self.state.lockUncancelable(io);
        } else {
            self.state.lock();
        }
    }

    pub fn tryLock(self: *RwLock) bool {
        if (is_wasi) return true;
        if (has_io_rwlock) {
            return self.state.tryLock(io);
        } else {
            return self.state.tryLock();
        }
    }

    pub fn unlock(self: *RwLock) void {
        if (is_wasi) return;
        if (has_io_rwlock) {
            self.state.unlock(io);
        } else {
            self.state.unlock();
        }
    }

    pub fn lockShared(self: *RwLock) void {
        if (is_wasi) return;
        if (has_io_rwlock) {
            self.state.lockSharedUncancelable(io);
        } else {
            self.state.lockShared();
        }
    }

    pub fn tryLockShared(self: *RwLock) bool {
        if (is_wasi) return true;
        if (has_io_rwlock) {
            return self.state.tryLockShared(io);
        } else {
            return self.state.tryLockShared();
        }
    }

    pub fn unlockShared(self: *RwLock) void {
        if (is_wasi) return;
        if (has_io_rwlock) {
            self.state.unlockShared(io);
        } else {
            self.state.unlockShared();
        }
    }
};

pub const Condition = struct {
    state: ConditionState = if (has_thread_condition) .{} else {},

    pub fn broadcast(self: *Condition) void {
        if (has_thread_condition) {
            self.state.broadcast();
        }
    }

    pub fn wait(self: *Condition, mutex: *Mutex) void {
        if (has_thread_condition) {
            self.state.wait(&mutex.state);
            return;
        }
        self.timedWait(mutex, 2 * std.time.ns_per_ms) catch {};
    }

    pub fn timedWait(self: *Condition, mutex: *Mutex, ns: u64) !void {
        if (has_thread_condition) {
            return self.state.timedWait(&mutex.state, ns);
        }

        const poll_ns = @min(ns, 10 * std.time.ns_per_ms);
        mutex.unlock();
        sleep(poll_ns);
        mutex.lock();
    }
};

fn wasiRealtimeNs() u64 {
    var ts: std.os.wasi.timestamp_t = 0;
    _ = std.os.wasi.clock_time_get(.REALTIME, 1_000_000, &ts);
    return ts;
}

pub fn timestamp() i64 {
    if (is_wasi) {
        return @intCast(wasiRealtimeNs() / std.time.ns_per_s);
    }
    if (@hasDecl(std.Io, "Clock")) {
        return @intCast(std.Io.Clock.real.now(io).toSeconds());
    }
    return std.time.timestamp();
}

pub fn milliTimestamp() i64 {
    if (is_wasi) {
        return @intCast(wasiRealtimeNs() / std.time.ns_per_ms);
    }
    if (@hasDecl(std.Io, "Clock")) {
        return std.Io.Clock.real.now(io).toMilliseconds();
    }
    return std.time.milliTimestamp();
}

pub fn nanoTimestamp() i128 {
    if (is_wasi) {
        return @intCast(wasiRealtimeNs());
    }
    if (@hasDecl(std.Io, "Clock")) {
        return @intCast(std.Io.Clock.boot.now(io).toNanoseconds());
    }
    return std.time.nanoTimestamp();
}

pub fn sleep(ns: u64) void {
    if (is_wasi) {
        return;
    }
    if (@hasDecl(std.Io, "Clock")) {
        std.Io.Clock.Duration.sleep(.{
            .clock = .boot,
            .raw = .fromNanoseconds(@intCast(ns)),
        }, io) catch {};
    } else {
        std.Thread.sleep(ns);
    }
}

pub fn randomBytes(buf: []u8) void {
    var seed: u64 = @truncate(@as(u128, @bitCast(nanoTimestamp())));
    seed ^= @intFromPtr(buf.ptr);
    var prng = std.Random.DefaultPrng.init(seed);
    prng.random().bytes(buf);
}

/// Fill `buf` with cryptographically secure random bytes from the host OS / WASI CSPRNG.
pub fn cryptoRandomBytes(buf: []u8) void {
    if (buf.len == 0) return;
    if (is_wasi) {
        if (std.os.wasi.random_get(buf.ptr, buf.len) == .SUCCESS) return;
        randomBytes(buf);
        return;
    }
    io.random(buf);
}

pub fn randomInt(comptime T: type) T {
    var prng = std.Random.DefaultPrng.init(@truncate(@as(u128, @bitCast(nanoTimestamp()))));
    return prng.random().int(T);
}

/// Sets and clears variables in the C runtime's environment, the one
/// `std.c.getenv` reads and so the one the `LATTICE_*` settings come from.
/// POSIX has `setenv` and `unsetenv`; the Windows runtime has neither, and
/// `_putenv_s` with an empty value removes a variable there.
pub const env = struct {
    const is_windows = @import("builtin").os.tag == .windows;
    const posix = struct {
        extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
        extern "c" fn unsetenv(name: [*:0]const u8) c_int;
    };
    const windows = struct {
        extern "c" fn _putenv_s(name: [*:0]const u8, value: [*:0]const u8) c_int;
    };

    pub fn set(name: [*:0]const u8, value: [*:0]const u8) void {
        if (is_wasi) return;
        const rc = if (is_windows) windows._putenv_s(name, value) else posix.setenv(name, value, 1);
        std.debug.assert(rc == 0);
    }

    /// Clearing a variable that is not set is not an error.
    pub fn unset(name: [*:0]const u8) void {
        if (is_wasi) return;
        _ = if (is_windows) windows._putenv_s(name, "") else posix.unsetenv(name);
    }
};

pub fn httpClient(allocator: std.mem.Allocator) std.http.Client {
    if (@hasField(std.http.Client, "io")) {
        return .{ .allocator = allocator, .io = io };
    }
    return .{ .allocator = allocator };
}

pub fn fixedBufferStream(buffer: anytype) FixedBufferStream(@TypeOf(buffer)) {
    return .{ .buffer = buffer };
}

pub fn arrayListWriter(list: anytype) ArrayListWriter(@TypeOf(list)) {
    return .{ .list = list };
}

pub fn arrayListWriterWithAllocator(list: anytype, allocator: std.mem.Allocator) ArrayListWriterWithAllocator(@TypeOf(list)) {
    return .{ .list = list, .allocator = allocator };
}

fn ArrayListWriter(comptime ListPtr: type) type {
    return struct {
        list: ListPtr,

        const Self = @This();

        pub fn writeByte(self: Self, byte: u8) !void {
            try self.list.append(byte);
        }

        pub fn writeAll(self: Self, bytes: []const u8) !void {
            try self.list.appendSlice(bytes);
        }

        pub fn print(self: Self, comptime fmt: []const u8, args: anytype) !void {
            var buf: [128]u8 = undefined;
            const rendered = try std.fmt.bufPrint(&buf, fmt, args);
            try self.writeAll(rendered);
        }
    };
}

fn ArrayListWriterWithAllocator(comptime ListPtr: type) type {
    return struct {
        list: ListPtr,
        allocator: std.mem.Allocator,

        const Self = @This();

        pub fn writeByte(self: Self, byte: u8) !void {
            try self.list.append(self.allocator, byte);
        }

        pub fn writeAll(self: Self, bytes: []const u8) !void {
            try self.list.appendSlice(self.allocator, bytes);
        }

        pub fn print(self: Self, comptime fmt: []const u8, args: anytype) !void {
            var buf: [128]u8 = undefined;
            const rendered = try std.fmt.bufPrint(&buf, fmt, args);
            try self.writeAll(rendered);
        }
    };
}

pub fn FixedBufferStream(comptime Buffer: type) type {
    return struct {
        buffer: Buffer,
        pos: usize = 0,

        const Self = @This();

        pub fn writer(self: *Self) FixedWriter(*Self) {
            return .{ .stream = self };
        }

        pub fn reader(self: *Self) FixedReader(*Self) {
            return .{ .stream = self };
        }
    };
}

fn FixedWriter(comptime StreamPtr: type) type {
    return struct {
        stream: StreamPtr,

        const Self = @This();

        pub fn writeByte(self: Self, byte: u8) error{NoSpaceLeft}!void {
            try self.writeAll(&.{byte});
        }

        pub fn writeAll(self: Self, bytes: []const u8) error{NoSpaceLeft}!void {
            const end = self.stream.pos + bytes.len;
            if (end > self.stream.buffer.len) return error.NoSpaceLeft;
            @memcpy(self.stream.buffer[self.stream.pos..end], bytes);
            self.stream.pos = end;
        }

        pub fn writeInt(self: Self, comptime T: type, value: T, endian: std.builtin.Endian) error{NoSpaceLeft}!void {
            var bytes: [@sizeOf(T)]u8 = undefined;
            std.mem.writeInt(T, &bytes, value, endian);
            try self.writeAll(&bytes);
        }

        pub fn print(self: Self, comptime fmt: []const u8, args: anytype) error{NoSpaceLeft}!void {
            var buf: [128]u8 = undefined;
            const rendered = std.fmt.bufPrint(&buf, fmt, args) catch return error.NoSpaceLeft;
            try self.writeAll(rendered);
        }
    };
}

fn FixedReader(comptime StreamPtr: type) type {
    return struct {
        stream: StreamPtr,

        const Self = @This();

        pub fn readByte(self: Self) error{EndOfStream}!u8 {
            if (self.stream.pos >= self.stream.buffer.len) return error.EndOfStream;
            const byte = self.stream.buffer[self.stream.pos];
            self.stream.pos += 1;
            return byte;
        }

        pub fn readInt(self: Self, comptime T: type, endian: std.builtin.Endian) error{EndOfStream}!T {
            const end = self.stream.pos + @sizeOf(T);
            if (end > self.stream.buffer.len) return error.EndOfStream;
            const bytes: *const [@sizeOf(T)]u8 = @ptrCast(self.stream.buffer[self.stream.pos..end].ptr);
            const value = std.mem.readInt(T, bytes, endian);
            self.stream.pos = end;
            return value;
        }

        pub fn readAll(self: Self, dest: []u8) error{}!usize {
            const available = self.stream.buffer.len - self.stream.pos;
            const n = @min(dest.len, available);
            @memcpy(dest[0..n], self.stream.buffer[self.stream.pos..][0..n]);
            self.stream.pos += n;
            return n;
        }
    };
}

pub const fs = struct {
    const DirHandle = if (has_io_fs) std.Io.Dir else std.fs.Dir;
    const FileHandle = if (has_io_fs) std.Io.File else std.fs.File;
    const AccessOptions = if (has_io_fs) std.Io.Dir.AccessOptions else std.fs.File.OpenFlags;
    const OpenFileOptions = if (has_io_fs) std.Io.Dir.OpenFileOptions else std.fs.File.OpenFlags;
    const CreateFileOptions = if (has_io_fs) std.Io.Dir.CreateFileOptions else std.fs.File.CreateFlags;
    const FileStat = if (has_io_fs) std.Io.File.Stat else std.fs.File.Stat;
    const FileLock = if (has_io_fs) std.Io.File.Lock else std.fs.File.Lock;

    pub fn cwd() Cwd {
        return .{ .dir = if (has_io_fs) std.Io.Dir.cwd() else std.fs.cwd() };
    }

    /// Standard input, so callers do not have to know whether this Zig release
    /// routes file I/O through `std.Io`.
    pub fn stdin() File {
        return .{ .file = if (has_io_fs) std.Io.File.stdin() else std.fs.File.stdin() };
    }

    /// Standard output as a handle rather than a writer, for the console mode
    /// calls on Windows that have to name the underlying handle.
    pub fn stdoutFile() File {
        return .{ .file = if (has_io_fs) std.Io.File.stdout() else std.fs.File.stdout() };
    }

    pub const Cwd = struct {
        dir: DirHandle,

        pub fn deleteFile(self: Cwd, path: []const u8) !void {
            if (has_io_fs) {
                return self.dir.deleteFile(io, path);
            }
            return self.dir.deleteFile(path);
        }

        /// Create a directory and any missing parents. Already existing is fine.
        pub fn makePath(self: Cwd, sub_path: []const u8) !void {
            if (has_io_fs) {
                return self.dir.createDirPath(io, sub_path);
            }
            return self.dir.makePath(sub_path);
        }

        /// Remove a directory and everything inside it.
        pub fn deleteTree(self: Cwd, sub_path: []const u8) !void {
            if (has_io_fs) {
                return self.dir.deleteTree(io, sub_path);
            }
            return self.dir.deleteTree(sub_path);
        }

        pub fn rename(self: Cwd, old_path: []const u8, new_path: []const u8) !void {
            if (has_io_fs) {
                return self.dir.rename(old_path, self.dir, new_path, io);
            }
            return self.dir.rename(old_path, new_path);
        }

        pub fn access(self: Cwd, path: []const u8, options: AccessOptions) !void {
            if (has_io_fs) {
                return self.dir.access(io, path, options);
            }
            return self.dir.access(path, options);
        }

        pub fn statFile(self: Cwd, path: []const u8) !FileStat {
            if (has_io_fs) {
                return self.dir.statFile(io, path, .{});
            }
            return self.dir.statFile(path);
        }

        pub fn openFile(self: Cwd, path: []const u8, options: OpenFileOptions) !File {
            return .{ .file = if (has_io_fs) try self.dir.openFile(io, path, options) else try self.dir.openFile(path, options) };
        }

        pub fn createFile(self: Cwd, path: []const u8, options: CreateFileOptions) !File {
            return .{ .file = if (has_io_fs) try self.dir.createFile(io, path, options) else try self.dir.createFile(path, options) };
        }
    };

    pub const File = struct {
        file: FileHandle,

        pub fn close(self: File) void {
            if (has_io_fs) {
                self.file.close(io);
            } else {
                self.file.close();
            }
        }

        pub fn stat(self: File) !FileStat {
            if (has_io_fs) {
                return self.file.stat(io);
            }
            return self.file.stat();
        }

        pub fn preadAll(self: File, buf: []u8, offset: u64) !usize {
            if (has_io_fs) {
                return self.file.readPositionalAll(io, buf, offset);
            }
            return self.file.preadAll(buf, offset);
        }

        pub fn pwriteAll(self: File, bytes: []const u8, offset: u64) !void {
            if (has_io_fs) {
                return self.file.writePositionalAll(io, bytes, offset);
            }
            return self.file.pwriteAll(bytes, offset);
        }

        pub fn sync(self: File) !void {
            if (has_io_fs) {
                return self.file.sync(io);
            }
            return self.file.sync();
        }

        pub fn setLength(self: File, length: u64) !void {
            if (has_io_fs) {
                return self.file.setLength(io, length);
            }
            return self.file.setEndPos(length);
        }

        pub fn lock(self: File, lock_mode: FileLock) !void {
            if (has_io_fs) {
                return self.file.lock(io, lock_mode);
            }
            return self.file.lock(lock_mode);
        }

        /// Take a lock if it is free, rather than waiting for it.
        ///
        /// Returns false when somebody else holds an incompatible lock. Waiting
        /// is the wrong behaviour for opening a database: a caller who cannot
        /// have it wants to be told so, not to hang until the other process
        /// happens to exit.
        pub fn tryLock(self: File, lock_mode: FileLock) !bool {
            if (has_io_fs) {
                return self.file.tryLock(io, lock_mode);
            }
            return self.file.tryLock(lock_mode);
        }

        pub fn unlock(self: File) void {
            if (has_io_fs) {
                self.file.unlock(io);
            } else {
                self.file.unlock();
            }
        }

        pub fn readToEndAlloc(self: File, allocator: std.mem.Allocator, max_bytes: usize) ![]u8 {
            if (!has_io_fs) {
                return self.file.readToEndAlloc(allocator, max_bytes);
            }
            var buf: [4096]u8 = undefined;
            var reader = self.file.reader(io, &buf);
            return reader.interface.allocRemaining(allocator, .limited(max_bytes));
        }

        pub fn deprecatedWriter(self: File) FileWriter {
            return .{ .file = self.file };
        }

        /// The raw OS handle: a file descriptor on POSIX, a HANDLE on Windows.
        pub fn handle(self: File) std.posix.fd_t {
            return self.file.handle;
        }

        pub fn isTty(self: File) bool {
            if (has_io_fs) {
                return self.file.isTty(io) catch false;
            }
            return self.file.isTty();
        }

        /// Read whatever is available, reporting end of stream as an error
        /// rather than as a zero-length read.
        ///
        /// A zero-length read does not mean end of stream under `std.Io`, so a
        /// caller that took it for one would cut the stream short.
        pub fn readSome(self: File, buffer: []u8) !usize {
            if (has_io_fs) {
                return self.file.readStreaming(io, &.{buffer});
            }
            const n = try self.file.read(buffer);
            if (n == 0) return error.EndOfStream;
            return n;
        }
    };

    pub const FileWriter = struct {
        file: FileHandle,

        pub fn writeAll(self: FileWriter, bytes: []const u8) !void {
            if (has_io_fs) {
                return self.file.writeStreamingAll(io, bytes);
            }
            return self.file.writeAll(bytes);
        }

        pub fn writeByte(self: FileWriter, byte: u8) !void {
            return self.writeAll(&.{byte});
        }

        pub fn print(self: FileWriter, comptime fmt: []const u8, args: anytype) !void {
            var buf: [512]u8 = undefined;
            const rendered = try std.fmt.bufPrint(&buf, fmt, args);
            try self.writeAll(rendered);
        }
    };
};
