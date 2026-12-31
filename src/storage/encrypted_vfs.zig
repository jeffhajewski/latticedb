//! Zero-dependency Encrypted-at-Rest Virtual File System (`EncryptedVfs`).
//!
//! Wraps any inner `Vfs` (`PosixVfs`, `MemoryVfs`, `FaultVfs`, etc.) with
//! authenticated block encryption using Zig's standard-library
//! `XChaCha20-Poly1305` AEAD and iterated `HKDF-SHA256` key derivation.
//!
//! Physical file layout:
//!   - Bytes `0..64`: Fixed 64-byte file header:
//!       * `0..4`   : Magic `"LENC"`
//!       * `4..6`   : Format version `1` (`u16` little-endian)
//!       * `6..8`   : Logical block size `4096` (`u16` little-endian)
//!       * `8..24`  : Per-file 16-byte CSPRNG random salt
//!       * `24..48` : 24-byte CSPRNG verification nonce
//!       * `48..64` : 16-byte Poly1305 tag authenticating `header[0..48]`
//!                    under the derived 256-bit file master key
//!   - Bytes `64..`: Sequence of encrypted logical 4096-byte blocks. Each
//!     block `block_idx` with `plain_len` logical bytes (`1..4096`) occupies
//!     `24 + plain_len + 16` physical bytes (`41..4136`):
//!       * `0..24`                  : 24-byte CSPRNG block nonce
//!       * `24 .. 24 + plain_len`   : Ciphertext
//!       * `24 + plain_len .. +16`  : 16-byte Poly1305 tag with Associated Data
//!                                    binding `("LENC", version, plain_len, block_idx, salt)`
//!
//! Because every non-final block is a full 4096 logical bytes (`4136` physical
//! bytes) and a partial final block occupies `40 + rem_logical` physical bytes
//! (`41..4135`), physical EOF maps bijectively to logical EOF with zero mutable
//! header rewrites on append, page write, or WAL flush.

const std = @import("std");
const compat = @import("compat");
const vfs_mod = @import("vfs.zig");

const Allocator = std.mem.Allocator;
const Vfs = vfs_mod.Vfs;
const File = vfs_mod.File;
const VfsError = vfs_mod.VfsError;
const OpenFlags = vfs_mod.OpenFlags;
const LockMode = vfs_mod.LockMode;

const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
const HkdfSha256 = std.crypto.kdf.hkdf.HkdfSha256;
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const HEADER_MAGIC: [4]u8 = "LENC".*;
pub const FORMAT_VERSION: u16 = 1;
pub const LOGICAL_BLOCK_SIZE: usize = 4096;
pub const KEY_SIZE: usize = Aead.key_length; // 32
pub const NONCE_SIZE: usize = Aead.nonce_length; // 24
pub const TAG_SIZE: usize = Aead.tag_length; // 16
pub const SALT_SIZE: usize = 16;
pub const HEADER_SIZE: u64 = 64;
pub const BLOCK_OVERHEAD: usize = NONCE_SIZE + TAG_SIZE; // 40
pub const PHYSICAL_BLOCK_SIZE: usize = NONCE_SIZE + LOGICAL_BLOCK_SIZE + TAG_SIZE; // 4136
pub const KDF_ROUNDS: u32 = 1024;

const KDF_DOMAIN = "LatticeDB-EncryptedVfs-v1";

comptime {
    std.debug.assert(4 + 2 + 2 + SALT_SIZE + NONCE_SIZE + TAG_SIZE == HEADER_SIZE);
    std.debug.assert(PHYSICAL_BLOCK_SIZE == 4136);
}

pub const InitError = error{
    InvalidKey,
    OutOfMemory,
};

/// Derive a 256-bit per-file master key from an arbitrary user secret/passphrase
/// and the file's 16-byte random salt using HKDF-SHA256 + iterated SHA-256 stretching.
/// Zero-allocation and portable across all native and WASI targets.
pub fn deriveFileKey(user_key: []const u8, salt: [SALT_SIZE]u8) [KEY_SIZE]u8 {
    var prk = HkdfSha256.extract(&salt, user_key);
    defer std.crypto.secureZero(u8, &prk);

    var stretched: [KEY_SIZE]u8 = undefined;
    defer std.crypto.secureZero(u8, &stretched);
    HkdfSha256.expand(&stretched, KDF_DOMAIN, prk);

    var round: u32 = 0;
    while (round < KDF_ROUNDS) : (round += 1) {
        var round_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &round_le, round, .little);
        var hasher = Sha256.init(.{});
        hasher.update(&stretched);
        hasher.update(&salt);
        hasher.update(&round_le);
        hasher.final(&stretched);
    }

    var final_prk = HkdfSha256.extract(&salt, &stretched);
    defer std.crypto.secureZero(u8, &final_prk);

    var derived: [KEY_SIZE]u8 = undefined;
    HkdfSha256.expand(&derived, KDF_DOMAIN ++ "/file-master-key", final_prk);
    return derived;
}

/// Build 32-byte AEAD associated data binding format magic, version, block plaintext
/// byte length, logical block index, and per-file salt.
fn buildBlockAd(block_idx: u64, plain_len: u16, salt: [SALT_SIZE]u8) [32]u8 {
    var ad: [32]u8 = undefined;
    @memcpy(ad[0..4], &HEADER_MAGIC);
    std.mem.writeInt(u16, ad[4..6], FORMAT_VERSION, .little);
    std.mem.writeInt(u16, ad[6..8], plain_len, .little);
    std.mem.writeInt(u64, ad[8..16], block_idx, .little);
    @memcpy(ad[16..32], &salt);
    return ad;
}

/// Compute exact logical byte size from physical byte size, or return null if
/// the physical size cannot represent a valid `"LENC"` encrypted file.
pub fn logicalSizeFromPhysical(phys_size: u64) ?u64 {
    if (phys_size == 0) return 0;
    if (phys_size < HEADER_SIZE) return null;
    const payload_phys = phys_size - HEADER_SIZE;
    const full_blocks = payload_phys / PHYSICAL_BLOCK_SIZE;
    const rem_phys = payload_phys % PHYSICAL_BLOCK_SIZE;
    if (rem_phys != 0 and rem_phys <= BLOCK_OVERHEAD) return null;
    const rem_logical: u64 = if (rem_phys == 0) 0 else rem_phys - BLOCK_OVERHEAD;
    return full_blocks * LOGICAL_BLOCK_SIZE + rem_logical;
}

/// Compute physical byte size for an initialized encrypted file of `logical_size` bytes.
pub fn physicalSizeFromLogical(logical_size: u64) u64 {
    const full_blocks = logical_size / LOGICAL_BLOCK_SIZE;
    const rem_logical = logical_size % LOGICAL_BLOCK_SIZE;
    const tail_phys: u64 = if (rem_logical == 0) 0 else BLOCK_OVERHEAD + rem_logical;
    return HEADER_SIZE + full_blocks * PHYSICAL_BLOCK_SIZE + tail_phys;
}

/// Check whether a raw buffer begins with the `"LENC"` encrypted file magic.
pub fn hasEncryptedMagic(bytes: []const u8) bool {
    return bytes.len >= HEADER_MAGIC.len and std.mem.eql(u8, bytes[0..HEADER_MAGIC.len], &HEADER_MAGIC);
}

/// Virtual File System wrapper that transparently encrypts and authenticates all files.
pub const EncryptedVfs = struct {
    allocator: Allocator,
    inner: Vfs,
    /// Owned copy of the caller's secret/passphrase; securely zeroed on `deinit`.
    key: []u8,
    /// Set whenever an open or read fails due to header mismatch, wrong key, or
    /// AEAD authentication failure so higher layers (`Database.open`) can distinguish
    /// cryptographic/format rejection (`InvalidDatabase`) from raw disk I/O errors.
    auth_failed: compat.Atomic(bool) = .init(false),
    /// Optional external flag that outlives `EncryptedVfs` on failed opens.
    auth_failed_out: ?*bool = null,

    const Self = @This();

    /// Initialize an `EncryptedVfs` by value, duplicating `key` so the caller need not
    /// keep `key` alive. `key` must be non-empty.
    pub fn init(allocator: Allocator, inner: Vfs, key: []const u8) InitError!Self {
        if (key.len == 0) return InitError.InvalidKey;
        const owned_key = allocator.dupe(u8, key) catch return InitError.OutOfMemory;
        return .{
            .allocator = allocator,
            .inner = inner,
            .key = owned_key,
        };
    }

    /// Allocate and initialize an `EncryptedVfs` on the heap. Free with `destroy()`.
    pub fn create(allocator: Allocator, inner: Vfs, key: []const u8) InitError!*Self {
        if (key.len == 0) return InitError.InvalidKey;
        const self = allocator.create(Self) catch return InitError.OutOfMemory;
        errdefer allocator.destroy(self);
        self.* = try Self.init(allocator, inner, key);
        return self;
    }

    /// Zero key material and release owned memory.
    pub fn deinit(self: *Self) void {
        std.crypto.secureZero(u8, self.key);
        self.allocator.free(self.key);
        self.* = undefined;
    }

    /// Deinitialize and free a heap-allocated `EncryptedVfs` created via `create()`.
    pub fn destroy(self: *Self) void {
        const allocator = self.allocator;
        self.deinit();
        allocator.destroy(self);
    }

    pub fn keySlice(self: *const Self) []const u8 {
        return self.key;
    }

    pub fn hadAuthFailure(self: *const Self) bool {
        return self.auth_failed.load(.acquire);
    }

    pub fn clearAuthFailure(self: *Self) void {
        self.auth_failed.store(false, .release);
        if (self.auth_failed_out) |out| out.* = false;
    }

    fn noteAuthFailure(self: *Self) void {
        self.auth_failed.store(true, .release);
        if (self.auth_failed_out) |out| out.* = true;
    }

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

    fn vfsOpen(ptr: *anyopaque, path: []const u8, flags: OpenFlags) VfsError!File {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.openFile(path, flags);
    }

    fn vfsDelete(ptr: *anyopaque, path: []const u8) VfsError!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.inner.delete(path);
    }

    fn vfsExists(ptr: *anyopaque, path: []const u8) bool {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.inner.exists(path);
    }

    fn vfsSyncParentDir(ptr: *anyopaque, path: []const u8) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.inner.syncParentDir(path);
    }

    pub fn openFile(self: *Self, path: []const u8, flags: OpenFlags) VfsError!File {
        var inner_flags = flags;
        // Partial-block writes and non-aligned truncates require reading and
        // decrypting the existing block before re-encrypting it.
        if (flags.write) {
            inner_flags.read = true;
        }

        const inner_file = try self.inner.open(path, inner_flags);
        errdefer inner_file.close();

        const is_transient_log = std.mem.endsWith(u8, path, "-wal") or
            std.mem.endsWith(u8, path, "-journal");

        var phys_size = try inner_file.size();
        if (is_transient_log and phys_size > 0) {
            // If power cut reordered writes during initial `-wal` / `-journal` creation before
            // the first `sync()`, sector 0 (`0..64` LENC header) may read back as all-zeroes.
            var probe = [_]u8{0} ** HEADER_SIZE;
            const got = try innerReadExact(inner_file, 0, probe[0..@min(phys_size, HEADER_SIZE)]);
            var all_zero = true;
            for (probe[0..got]) |b| {
                if (b != 0) {
                    all_zero = false;
                    break;
                }
            }
            if (all_zero) {
                if (flags.write) {
                    try inner_file.truncate(0);
                }
                phys_size = 0;
            }
        }

        const handle = self.allocator.create(EncryptedFile) catch return VfsError.Unexpected;
        errdefer self.allocator.destroy(handle);

        handle.* = .{
            .owner = self,
            .inner = inner_file,
            .writable = flags.write,
            .is_transient_log = is_transient_log,
        };

        if (phys_size > 0) {
            try handle.loadAndVerifyHeaderLocked(phys_size);
        }

        return handle.file();
    }
};

fn innerReadExact(inner: File, offset: u64, dst: []u8) VfsError!usize {
    var done: usize = 0;
    while (done < dst.len) {
        const n = try inner.read(offset + done, dst[done..]);
        if (n == 0) break;
        done += n;
    }
    return done;
}

/// Encrypted file handle wrapping an inner `File`.
pub const EncryptedFile = struct {
    owner: *EncryptedVfs,
    inner: File,
    writable: bool,
    is_transient_log: bool = false,
    rwlock: compat.RwLock = .{},
    has_header: bool = false,
    salt: [SALT_SIZE]u8 = [_]u8{0} ** SALT_SIZE,
    file_key: [KEY_SIZE]u8 = [_]u8{0} ** KEY_SIZE,

    const Self = @This();

    pub fn file(self: *Self) File {
        return .{
            .ptr = self,
            .vtable = &file_vtable,
        };
    }

    pub fn fromFile(f: File) ?*Self {
        if (f.vtable == &file_vtable) {
            return @ptrCast(@alignCast(f.ptr));
        }
        return null;
    }

    const file_vtable = File.VTable{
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

    fn effectiveLogicalSize(self: *Self, phys_size: u64) ?u64 {
        if (logicalSizeFromPhysical(phys_size)) |sz| return sz;
        if (self.is_transient_log and phys_size >= HEADER_SIZE) {
            // A 512B sector-torn append at the unsynced tail of `-wal` or `-journal` can
            // leave `1..BLOCK_OVERHEAD` bytes past the last complete 4,136B physical block.
            const full_blocks = (phys_size - HEADER_SIZE) / PHYSICAL_BLOCK_SIZE;
            return full_blocks * LOGICAL_BLOCK_SIZE;
        }
        return null;
    }

    fn loadAndVerifyHeaderLocked(self: *Self, phys_size: u64) VfsError!void {
        if (self.effectiveLogicalSize(phys_size) == null) {
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        }

        var hdr: [HEADER_SIZE]u8 = undefined;
        const n = try innerReadExact(self.inner, 0, &hdr);
        if (n != HEADER_SIZE) {
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        }

        if (!std.mem.eql(u8, hdr[0..4], &HEADER_MAGIC)) {
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        }

        const version = std.mem.readInt(u16, hdr[4..6], .little);
        const block_size = std.mem.readInt(u16, hdr[6..8], .little);
        if (version != FORMAT_VERSION or block_size != LOGICAL_BLOCK_SIZE) {
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        }

        const salt = hdr[8..24].*;
        const verify_nonce = hdr[24..48].*;
        const verify_tag = hdr[48..64].*;

        var derived = deriveFileKey(self.owner.key, salt);
        Aead.decrypt(&.{}, &.{}, verify_tag, hdr[0..48], verify_nonce, derived) catch {
            std.crypto.secureZero(u8, &derived);
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        };

        self.salt = salt;
        self.file_key = derived;
        self.has_header = true;
    }

    fn ensureHeaderLoadedForRead(self: *Self) VfsError!u64 {
        const phys_size = try self.inner.size();
        if (phys_size == 0) return 0;

        if (!self.has_header) {
            try self.loadAndVerifyHeaderLocked(phys_size);
        }

        return self.effectiveLogicalSize(phys_size) orelse {
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        };
    }

    fn ensureHeaderInitializedLocked(self: *Self) VfsError!void {
        if (self.has_header) return;

        const phys_size = try self.inner.size();
        if (phys_size > 0) {
            try self.loadAndVerifyHeaderLocked(phys_size);
            return;
        }

        var salt: [SALT_SIZE]u8 = undefined;
        var verify_nonce: [NONCE_SIZE]u8 = undefined;
        compat.cryptoRandomBytes(&salt);
        compat.cryptoRandomBytes(&verify_nonce);

        const derived = deriveFileKey(self.owner.key, salt);

        var hdr: [HEADER_SIZE]u8 = undefined;
        @memcpy(hdr[0..4], &HEADER_MAGIC);
        std.mem.writeInt(u16, hdr[4..6], FORMAT_VERSION, .little);
        std.mem.writeInt(u16, hdr[6..8], @intCast(LOGICAL_BLOCK_SIZE), .little);
        @memcpy(hdr[8..24], &salt);
        @memcpy(hdr[24..48], &verify_nonce);

        var verify_tag: [TAG_SIZE]u8 = undefined;
        Aead.encrypt(&.{}, &verify_tag, &.{}, hdr[0..48], verify_nonce, derived);
        @memcpy(hdr[48..64], &verify_tag);

        try self.inner.write(0, &hdr);

        self.salt = salt;
        self.file_key = derived;
        self.has_header = true;
    }

    fn logicalSizeLocked(self: *Self) VfsError!u64 {
        const phys_size = try self.inner.size();
        if (phys_size == 0) return 0;
        if (!self.has_header) {
            try self.loadAndVerifyHeaderLocked(phys_size);
        }
        return self.effectiveLogicalSize(phys_size) orelse {
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        };
    }

    fn readBlockWithKey(
        self: *Self,
        block_idx: u64,
        expected_plain_len: usize,
        out_plain: []u8,
    ) VfsError!void {
        std.debug.assert(expected_plain_len >= 1 and expected_plain_len <= LOGICAL_BLOCK_SIZE);
        std.debug.assert(out_plain.len >= expected_plain_len);

        const phys_offset = HEADER_SIZE + block_idx * PHYSICAL_BLOCK_SIZE;
        const want_phys = BLOCK_OVERHEAD + expected_plain_len;

        var phys_buf: [PHYSICAL_BLOCK_SIZE]u8 = undefined;
        const got = try innerReadExact(self.inner, phys_offset, phys_buf[0..want_phys]);
        if (got != want_phys) {
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        }

        const nonce = phys_buf[0..NONCE_SIZE].*;
        const cipher = phys_buf[NONCE_SIZE .. NONCE_SIZE + expected_plain_len];
        const tag = phys_buf[NONCE_SIZE + expected_plain_len ..][0..TAG_SIZE].*;
        const ad = buildBlockAd(block_idx, @intCast(expected_plain_len), self.salt);

        Aead.decrypt(out_plain[0..expected_plain_len], cipher, tag, &ad, nonce, self.file_key) catch {
            @memset(out_plain[0..expected_plain_len], 0);
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        };
    }

    fn writeBlockLocked(self: *Self, block_idx: u64, plain: []const u8) VfsError!void {
        std.debug.assert(plain.len >= 1 and plain.len <= LOGICAL_BLOCK_SIZE);
        try self.ensureHeaderInitializedLocked();

        var phys_buf: [PHYSICAL_BLOCK_SIZE]u8 = undefined;
        var nonce: [NONCE_SIZE]u8 = undefined;
        compat.cryptoRandomBytes(&nonce);
        @memcpy(phys_buf[0..NONCE_SIZE], &nonce);

        var tag: [TAG_SIZE]u8 = undefined;
        const ad = buildBlockAd(block_idx, @intCast(plain.len), self.salt);
        Aead.encrypt(
            phys_buf[NONCE_SIZE .. NONCE_SIZE + plain.len],
            &tag,
            plain,
            &ad,
            nonce,
            self.file_key,
        );
        @memcpy(phys_buf[NONCE_SIZE + plain.len ..][0..TAG_SIZE], &tag);

        const phys_offset = HEADER_SIZE + block_idx * PHYSICAL_BLOCK_SIZE;
        try self.inner.write(phys_offset, phys_buf[0 .. BLOCK_OVERHEAD + plain.len]);
    }

    fn extendWithZerosLocked(self: *Self, cur_logical: u64, target_logical: u64) VfsError!void {
        if (target_logical <= cur_logical) return;
        try self.ensureHeaderInitializedLocked();

        var pos = cur_logical;
        if (pos % LOGICAL_BLOCK_SIZE != 0) {
            const tail_block = pos / LOGICAL_BLOCK_SIZE;
            const old_len: usize = @intCast(pos % LOGICAL_BLOCK_SIZE);
            const new_len: usize = @intCast(@min(
                @as(u64, LOGICAL_BLOCK_SIZE),
                target_logical - tail_block * LOGICAL_BLOCK_SIZE,
            ));
            var plain_buf = [_]u8{0} ** LOGICAL_BLOCK_SIZE;
            defer std.crypto.secureZero(u8, &plain_buf);
            try self.readBlockWithKey(tail_block, old_len, plain_buf[0..old_len]);
            try self.writeBlockLocked(tail_block, plain_buf[0..new_len]);
            pos = tail_block * LOGICAL_BLOCK_SIZE + new_len;
        }

        const zero_block = [_]u8{0} ** LOGICAL_BLOCK_SIZE;
        while (pos < target_logical) {
            const blk_idx = pos / LOGICAL_BLOCK_SIZE;
            const take: usize = @intCast(@min(@as(u64, LOGICAL_BLOCK_SIZE), target_logical - pos));
            try self.writeBlockLocked(blk_idx, zero_block[0..take]);
            pos += take;
        }
    }

    pub fn readAt(self: *Self, offset: u64, buf: []u8) VfsError!usize {
        if (buf.len == 0) return 0;

        // If header has not been loaded yet (e.g. file opened while 0 bytes and
        // possibly populated through another handle), upgrade to exclusive lock
        // once to check/load the header safely.
        var logical_size: u64 = 0;
        self.rwlock.lockShared();
        if (!self.has_header) {
            self.rwlock.unlockShared();
            self.rwlock.lock();
            logical_size = self.ensureHeaderLoadedForRead() catch |err| {
                self.rwlock.unlock();
                return err;
            };
            if (logical_size == 0) {
                self.rwlock.unlock();
                return 0;
            }
            self.rwlock.unlock();
            self.rwlock.lockShared();
        }
        defer self.rwlock.unlockShared();

        const phys_size = try self.inner.size();
        if (phys_size == 0) return 0;
        logical_size = self.effectiveLogicalSize(phys_size) orelse {
            if (!self.is_transient_log) self.owner.noteAuthFailure();
            return VfsError.IoError;
        };

        if (offset >= logical_size) return 0;
        const total_to_read: usize = @intCast(@min(@as(u64, buf.len), logical_size - offset));

        var done: usize = 0;
        var scratch_plain: [LOGICAL_BLOCK_SIZE]u8 = undefined;
        defer std.crypto.secureZero(u8, &scratch_plain);

        while (done < total_to_read) {
            const at = offset + done;
            const blk_idx = at / LOGICAL_BLOCK_SIZE;
            const blk_start = blk_idx * LOGICAL_BLOCK_SIZE;
            const within: usize = @intCast(at % LOGICAL_BLOCK_SIZE);
            const blk_plain_len: usize = @intCast(@min(
                @as(u64, LOGICAL_BLOCK_SIZE),
                logical_size - blk_start,
            ));
            const take = @min(total_to_read - done, blk_plain_len - within);

            if (within == 0 and take == blk_plain_len) {
                try self.readBlockWithKey(blk_idx, blk_plain_len, buf[done..][0..take]);
            } else {
                try self.readBlockWithKey(blk_idx, blk_plain_len, scratch_plain[0..blk_plain_len]);
                @memcpy(buf[done..][0..take], scratch_plain[within..][0..take]);
            }
            done += take;
        }

        return total_to_read;
    }

    pub fn writeAt(self: *Self, offset: u64, data: []const u8) VfsError!void {
        if (!self.writable) return VfsError.NotOpenForWriting;
        if (data.len == 0) return;

        self.rwlock.lock();
        defer self.rwlock.unlock();

        try self.ensureHeaderInitializedLocked();
        var cur_logical = try self.logicalSizeLocked();

        if (offset > cur_logical) {
            try self.extendWithZerosLocked(cur_logical, offset);
            cur_logical = offset;
        }

        var done: usize = 0;
        var plain_buf: [LOGICAL_BLOCK_SIZE]u8 = undefined;
        defer std.crypto.secureZero(u8, &plain_buf);

        while (done < data.len) {
            const at = offset + done;
            const blk_idx = at / LOGICAL_BLOCK_SIZE;
            const blk_start = blk_idx * LOGICAL_BLOCK_SIZE;
            const within: usize = @intCast(at % LOGICAL_BLOCK_SIZE);
            const take = @min(data.len - done, LOGICAL_BLOCK_SIZE - within);

            const existing_len: usize = if (cur_logical > blk_start)
                @intCast(@min(@as(u64, LOGICAL_BLOCK_SIZE), cur_logical - blk_start))
            else
                0;
            const new_len: usize = @max(existing_len, within + take);

            if (within == 0 and take == new_len) {
                try self.writeBlockLocked(blk_idx, data[done..][0..take]);
            } else {
                @memset(plain_buf[0..new_len], 0);
                if (existing_len > 0) {
                    try self.readBlockWithKey(blk_idx, existing_len, plain_buf[0..existing_len]);
                }
                @memcpy(plain_buf[within..][0..take], data[done..][0..take]);
                try self.writeBlockLocked(blk_idx, plain_buf[0..new_len]);
            }

            cur_logical = @max(cur_logical, blk_start + new_len);
            done += take;
        }
    }

    pub fn truncateFile(self: *Self, new_size: u64) VfsError!void {
        if (!self.writable) return VfsError.NotOpenForWriting;

        self.rwlock.lock();
        defer self.rwlock.unlock();

        const phys_size = try self.inner.size();
        if (phys_size == 0 and new_size == 0) {
            return;
        }
        if (new_size == 0 and self.is_transient_log) {
            // An unsynced `-journal` or `-wal` whose initial creation tore sector 0
            // (leaving an invalid/zeroed 64B LENC header while higher sectors extended
            // physical length) must still be truncatable back to an empty log.
            if (self.logicalSizeLocked()) |_| {
                try self.inner.truncate(HEADER_SIZE);
            } else |_| {
                self.has_header = false;
                std.crypto.secureZero(u8, &self.file_key);
                try self.inner.truncate(0);
            }
            return;
        }

        const cur_logical = try self.logicalSizeLocked();
        if (new_size == cur_logical) {
            const want_phys = if (new_size == 0) HEADER_SIZE else physicalSizeFromLogical(new_size);
            if (phys_size != want_phys) {
                try self.inner.truncate(want_phys);
            }
            return;
        }

        if (new_size > cur_logical) {
            try self.extendWithZerosLocked(cur_logical, new_size);
            return;
        }

        // Shrinking: new_size < cur_logical (so header is guaranteed present).
        if (new_size == 0) {
            try self.inner.truncate(HEADER_SIZE);
            return;
        }

        const rem = new_size % LOGICAL_BLOCK_SIZE;
        if (rem == 0) {
            try self.inner.truncate(physicalSizeFromLogical(new_size));
            return;
        }

        // Re-encrypt the new partial final block with its truncated plaintext length
        // before truncating the physical file so its AEAD tag matches `rem`.
        const last_block = new_size / LOGICAL_BLOCK_SIZE;
        const last_block_start = last_block * LOGICAL_BLOCK_SIZE;
        const old_len: usize = @intCast(@min(@as(u64, LOGICAL_BLOCK_SIZE), cur_logical - last_block_start));
        const rem_usize: usize = @intCast(rem);

        var plain_buf: [LOGICAL_BLOCK_SIZE]u8 = undefined;
        defer std.crypto.secureZero(u8, &plain_buf);
        try self.readBlockWithKey(last_block, old_len, plain_buf[0..old_len]);
        try self.writeBlockLocked(last_block, plain_buf[0..rem_usize]);
        try self.inner.truncate(physicalSizeFromLogical(new_size));
    }

    pub fn getSize(self: *Self) VfsError!u64 {
        self.rwlock.lockShared();
        if (self.has_header) {
            defer self.rwlock.unlockShared();
            const phys_size = try self.inner.size();
            return self.effectiveLogicalSize(phys_size) orelse {
                if (!self.is_transient_log) self.owner.noteAuthFailure();
                return VfsError.IoError;
            };
        }
        self.rwlock.unlockShared();

        self.rwlock.lock();
        defer self.rwlock.unlock();
        return self.logicalSizeLocked();
    }

    pub fn syncFile(self: *Self) VfsError!void {
        return self.inner.sync();
    }

    pub fn closeFile(self: *Self) void {
        std.crypto.secureZero(u8, &self.file_key);
        self.inner.close();
        self.owner.allocator.destroy(self);
    }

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
        return self.inner.lock(mode);
    }

    fn fileTryLock(ptr: *anyopaque, mode: LockMode) VfsError!bool {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.inner.tryLock(mode);
    }

    fn fileUnlock(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.inner.unlock();
    }

    fn fileTryLockCheckpoint(ptr: *anyopaque) VfsError!bool {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.inner.tryLockCheckpoint();
    }

    fn fileUnlockCheckpoint(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.inner.unlockCheckpoint();
    }
};

// ============================================================================
// Inline Tests
// ============================================================================

const MemoryVfs = @import("memory_vfs.zig").MemoryVfs;

test "physical <-> logical size bijection holds across all block boundaries" {
    try std.testing.expectEqual(@as(?u64, 0), logicalSizeFromPhysical(0));
    for (1..HEADER_SIZE) |bad| {
        try std.testing.expectEqual(@as(?u64, null), logicalSizeFromPhysical(bad));
    }
    try std.testing.expectEqual(@as(?u64, 0), logicalSizeFromPhysical(HEADER_SIZE));

    for (1..BLOCK_OVERHEAD + 1) |bad_rem| {
        try std.testing.expectEqual(@as(?u64, null), logicalSizeFromPhysical(HEADER_SIZE + bad_rem));
        try std.testing.expectEqual(
            @as(?u64, null),
            logicalSizeFromPhysical(HEADER_SIZE + PHYSICAL_BLOCK_SIZE + bad_rem),
        );
    }

    var logical: u64 = 0;
    while (logical <= 3 * LOGICAL_BLOCK_SIZE + 17) : (logical += 1) {
        const phys = physicalSizeFromLogical(logical);
        try std.testing.expectEqual(@as(?u64, logical), logicalSizeFromPhysical(phys));
    }
}

test "EncryptedVfs roundtrips unaligned reads, writes, sparse gaps, and truncates" {
    const allocator = std.testing.allocator;
    var mem = MemoryVfs.init(allocator);
    defer mem.deinit();

    var enc = try EncryptedVfs.init(allocator, mem.vfs(), "top-secret-vault-key");
    defer enc.deinit();

    const f = try enc.vfs().open("vault.bin", .{ .read = true, .write = true, .create = true });
    defer f.close();

    try std.testing.expectEqual(@as(u64, 0), try f.size());

    // Unaligned writes spanning 3 blocks + sparse write beyond EOF.
    try f.write(0, "Hello, ");
    try f.write(7, "Encrypted World!");
    try std.testing.expectEqual(@as(u64, 23), try f.size());

    var small: [23]u8 = undefined;
    try std.testing.expectEqual(@as(usize, 23), try f.read(0, &small));
    try std.testing.expectEqualStrings("Hello, Encrypted World!", &small);

    try f.write(9000, "TAIL");
    try std.testing.expectEqual(@as(u64, 9004), try f.size());

    var span_buf: [9004]u8 = undefined;
    try std.testing.expectEqual(@as(usize, 9004), try f.read(0, &span_buf));
    try std.testing.expectEqualStrings("Hello, Encrypted World!", span_buf[0..23]);
    try std.testing.expect(std.mem.allEqual(u8, span_buf[23..9000], 0));
    try std.testing.expectEqualStrings("TAIL", span_buf[9000..9004]);

    // Truncate shrink into middle of block 1, then extend again.
    try f.truncate(4100);
    try std.testing.expectEqual(@as(u64, 4100), try f.size());
    try f.truncate(5000);
    try std.testing.expectEqual(@as(u64, 5000), try f.size());

    // Verify underlying physical file begins with "LENC" and contains no plaintext.
    const raw = try mem.vfs().open("vault.bin", .{ .read = true });
    defer raw.close();
    const raw_sz = try raw.size();
    try std.testing.expectEqual(physicalSizeFromLogical(5000), raw_sz);
    const raw_bytes = try allocator.alloc(u8, @intCast(raw_sz));
    defer allocator.free(raw_bytes);
    _ = try raw.read(0, raw_bytes);
    try std.testing.expectEqualStrings("LENC", raw_bytes[0..4]);
    try std.testing.expect(std.mem.indexOf(u8, raw_bytes, "Encrypted World") == null);
}
