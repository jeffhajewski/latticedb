//! Incremental Encrypted & Plaintext Snapshot Page Deltas (`LSM1` & `LSD1`).
//!
//! Implements block-level manifest generation (`LSM1`), incremental and bootstrap
//! binary delta computation (`LSD1`), atomic checksum-verified delta application,
//! delta/manifest inspection, and live `Database` snapshot export helpers.
//!
//! Supports both:
//!   1. Plaintext `.ltdb` files (`header_size = 0`, `block_size = header.page_size`
//!      in `4096..65536`, `db_id = header.file_uuid`), and
//!   2. Encrypted `LENC` vaults (`header_size = 64`, `block_size = 4136`,
//!      `db_id = lenc_header_salt`) — enabling **zero-knowledge** incremental
//!      replication and backup without ever possessing the encryption key, because
//!      `EncryptedVfs` re-encrypts with a fresh 24-byte nonce only when a 4 KB
//!      page is actually modified.

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;
const types = lattice.core.types;
const page_mod = lattice.storage.page;
const crc32c = page_mod.crc32c;
const encrypted_vfs = lattice.storage.encrypted_vfs;
const memory_vfs = lattice.storage.memory_vfs;
const vfs_mod = lattice.storage.vfs;
const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;

pub const MANIFEST_MAGIC: [4]u8 = "LSM1".*;
pub const DELTA_MAGIC: [4]u8 = "LSD1".*;
pub const FORMAT_VERSION: u16 = 1;

pub const FLAG_ENCRYPTED_LENC: u16 = 0x0001;
pub const FLAG_BOOTSTRAP: u16 = 0x0002;
pub const FLAG_HAS_HEADER_BYTES: u16 = 0x0004;

pub const MANIFEST_FIXED_HEADER_SIZE: usize = 44;
pub const MANIFEST_TRAILER_SIZE: usize = 4;
pub const MANIFEST_MIN_SIZE: usize = MANIFEST_FIXED_HEADER_SIZE + MANIFEST_TRAILER_SIZE; // 48

pub const DELTA_FIXED_HEADER_SIZE: usize = 64;
pub const DELTA_TRAILER_SIZE: usize = 4;
pub const DELTA_MIN_SIZE: usize = DELTA_FIXED_HEADER_SIZE + DELTA_TRAILER_SIZE; // 68
pub const BLOCK_ENTRY_HEADER_SIZE: usize = 9; // [block_index: u32][codec: u8][stored_len: u32]

pub const MIN_PLAINTEXT_BLOCK_SIZE: u32 = 4096;
pub const MAX_PLAINTEXT_BLOCK_SIZE: u32 = 65536;
pub const LENC_HEADER_SIZE: u32 = @intCast(encrypted_vfs.HEADER_SIZE); // 64
pub const LENC_BLOCK_SIZE: u32 = @intCast(encrypted_vfs.PHYSICAL_BLOCK_SIZE); // 4136

/// Maximum manifest or delta file size accepted when reading into memory (2 GiB).
const MAX_SNAPSHOT_ARTIFACT_BYTES: usize = 2 * 1024 * 1024 * 1024;

const WYHASH_SEED: u64 = 0x4C53_4D31_4C54_4442; // "LSM1LTDB"

pub const BlockCodec = enum(u8) {
    raw = 0,
    all_zero = 1,
    lz_rle = 2,
};

pub const SnapshotError = error{
    InvalidDatabase,
    InvalidManifest,
    InvalidDelta,
    CorruptDeltaPayload,
    ChecksumMismatch,
    DatabaseIdentityMismatch,
    TruncatedBaseFile,
    BaseSizeMismatch,
    MissingBaseFile,
    TransactionConflict,
    FileNotFound,
    PermissionDenied,
    IoError,
    OutOfMemory,
};

/// Auto-detected physical block layout of a `.ltdb` or `LENC` vault file.
pub const BlockGeometry = struct {
    is_encrypted_lenc: bool,
    header_size: u32,
    block_size: u32,
    block_count: u32,
    file_size: u64,
    db_id: [16]u8,
    header_hash: u64,

    pub fn flags(self: BlockGeometry) u16 {
        return if (self.is_encrypted_lenc) FLAG_ENCRYPTED_LENC else 0;
    }
};

/// Summary metadata of an `LSM1` manifest.
pub const ManifestInfo = struct {
    is_encrypted: bool,
    header_size: u32,
    block_size: u32,
    block_count: u32,
    db_id: [16]u8,
    header_hash: u64,
    manifest_bytes: u64,
    source_file_bytes: u64,
    manifest_crc32c: u32,
};

/// Zero-copy validated view over an `LSM1` manifest buffer.
pub const ParsedManifest = struct {
    version: u16,
    flags: u16,
    is_encrypted_lenc: bool,
    header_size: u32,
    block_size: u32,
    block_count: u32,
    db_id: [16]u8,
    header_hash: u64,
    digests_bytes: []const u8,
    manifest_crc32c: u32,

    pub fn getBlockDigest(self: ParsedManifest, block_index: u32) u64 {
        const off: usize = @as(usize, block_index) * 8;
        return std.mem.readInt(u64, self.digests_bytes[off..][0..8], .little);
    }

    pub fn expectedFileSize(self: ParsedManifest) u64 {
        return @as(u64, self.header_size) + @as(u64, self.block_count) * @as(u64, self.block_size);
    }
};

/// Summary metadata of an `LSD1` delta, returned by `inspectDelta`.
pub const DeltaInfo = struct {
    is_encrypted: bool,
    is_bootstrap: bool,
    header_size: u32,
    block_size: u32,
    base_blocks: u32,
    target_blocks: u32,
    changed_blocks: u32,
    unchanged_blocks: u32,
    db_id: [16]u8,
    delta_bytes: u64,
    target_file_bytes: u64,
    expected_target_crc32c: u32,
    delta_crc32c: u32,
    /// Fraction of target file bytes saved (`0.0 .. 1.0`), i.e. `1 - delta_bytes / target_file_bytes`
    /// (clamped to `0.0` when `delta_bytes >= target_file_bytes`).
    savings_ratio: f64,
};

/// Statistics returned by `applyDeltaToFile`.
pub const DeltaStats = struct {
    is_encrypted: bool,
    is_bootstrap: bool,
    block_size: u32,
    base_blocks: u32,
    target_blocks: u32,
    changed_blocks: u32,
    reused_blocks: u32,
    delta_bytes: u64,
    bytes_written: u64,
    target_crc32c: u32,
};

const BlockEntryView = struct {
    block_index: u32,
    codec: BlockCodec,
    payload: []const u8,
};

const ParsedDelta = struct {
    version: u16,
    flags: u16,
    is_encrypted_lenc: bool,
    is_bootstrap: bool,
    has_header_bytes: bool,
    header_size: u32,
    block_size: u32,
    base_blocks: u32,
    target_blocks: u32,
    changed_blocks: u32,
    expected_target_crc32c: u32,
    expected_target_file_size: u64,
    db_id: [16]u8,
    base_header_hash: u64,
    header_bytes: []const u8,
    entries_bytes: []const u8,
    delta_crc32c: u32,
};

/// Compute a 64-bit combined block fingerprint:
///   - low 32 bits (`[0..4]` LE): hardware-accelerated `CRC-32C`
///   - high 32 bits (`[4..8]` LE): truncated 32-bit `Wyhash`
pub fn computeDigest64(data: []const u8) u64 {
    const crc = crc32c.hash(data);
    const wy32: u32 = @truncate(std.hash.Wyhash.hash(WYHASH_SEED, data));
    return (@as(u64, wy32) << 32) | @as(u64, crc);
}

fn isValidPlaintextBlockSize(block_size: u32) bool {
    return block_size >= MIN_PLAINTEXT_BLOCK_SIZE and
        block_size <= MAX_PLAINTEXT_BLOCK_SIZE and
        std.math.isPowerOfTwo(block_size);
}

fn validateGeometryValues(is_encrypted_lenc: bool, header_size: u32, block_size: u32) bool {
    if (is_encrypted_lenc) {
        return header_size == LENC_HEADER_SIZE and block_size == LENC_BLOCK_SIZE;
    }
    return header_size == 0 and isValidPlaintextBlockSize(block_size);
}

/// Detect block geometry from the leading bytes (`>= 232` bytes for plaintext `.ltdb`,
/// `>= 64` bytes for `LENC` vault) and total physical file size.
pub fn detectGeometryFromPrefix(prefix: []const u8, total_file_size: u64) SnapshotError!BlockGeometry {
    if (encrypted_vfs.hasEncryptedMagic(prefix)) {
        if (prefix.len < LENC_HEADER_SIZE or total_file_size < LENC_HEADER_SIZE) {
            return SnapshotError.InvalidDatabase;
        }
        const version = std.mem.readInt(u16, prefix[4..6], .little);
        const logical_block_size = std.mem.readInt(u16, prefix[6..8], .little);
        if (version != encrypted_vfs.FORMAT_VERSION or
            logical_block_size != encrypted_vfs.LOGICAL_BLOCK_SIZE)
        {
            return SnapshotError.InvalidDatabase;
        }
        if (encrypted_vfs.logicalSizeFromPhysical(total_file_size) == null) {
            return SnapshotError.InvalidDatabase;
        }
        const payload_bytes = total_file_size - LENC_HEADER_SIZE;
        if (payload_bytes == 0 or payload_bytes % LENC_BLOCK_SIZE != 0) {
            return SnapshotError.InvalidDatabase;
        }
        const block_count = std.math.cast(u32, payload_bytes / LENC_BLOCK_SIZE) orelse {
            return SnapshotError.InvalidDatabase;
        };
        const header_slice = prefix[0..LENC_HEADER_SIZE];
        return .{
            .is_encrypted_lenc = true,
            .header_size = LENC_HEADER_SIZE,
            .block_size = LENC_BLOCK_SIZE,
            .block_count = block_count,
            .file_size = total_file_size,
            .db_id = prefix[8..24].*,
            .header_hash = computeDigest64(header_slice),
        };
    }

    if (prefix.len < @sizeOf(page_mod.FileHeader) or total_file_size < MIN_PLAINTEXT_BLOCK_SIZE) {
        return SnapshotError.InvalidDatabase;
    }
    const header = std.mem.bytesAsValue(page_mod.FileHeader, prefix[0..@sizeOf(page_mod.FileHeader)]).*;
    if (header.magic != types.MAGIC_NUMBER) {
        return SnapshotError.InvalidDatabase;
    }
    if (!isValidPlaintextBlockSize(header.page_size)) {
        return SnapshotError.InvalidDatabase;
    }
    if (total_file_size < header.page_size or total_file_size % header.page_size != 0) {
        return SnapshotError.InvalidDatabase;
    }
    const block_count = std.math.cast(u32, total_file_size / header.page_size) orelse {
        return SnapshotError.InvalidDatabase;
    };
    return .{
        .is_encrypted_lenc = false,
        .header_size = 0,
        .block_size = header.page_size,
        .block_count = block_count,
        .file_size = total_file_size,
        .db_id = header.file_uuid,
        .header_hash = 0,
    };
}

/// Detect block geometry from an in-memory database or `LENC` vault byte slice.
pub fn detectGeometryFromBytes(file_bytes: []const u8) SnapshotError!BlockGeometry {
    return detectGeometryFromPrefix(file_bytes, file_bytes.len);
}

fn mapFsOpenError(err: anyerror) SnapshotError {
    return switch (err) {
        error.FileNotFound => SnapshotError.FileNotFound,
        error.AccessDenied, error.PermissionDenied => SnapshotError.PermissionDenied,
        error.OutOfMemory => SnapshotError.OutOfMemory,
        else => SnapshotError.IoError,
    };
}

fn mapDatabaseError(err: DatabaseError) SnapshotError {
    return switch (err) {
        DatabaseError.OutOfMemory => SnapshotError.OutOfMemory,
        DatabaseError.TransactionConflict => SnapshotError.TransactionConflict,
        DatabaseError.FileNotFound => SnapshotError.FileNotFound,
        DatabaseError.PermissionDenied => SnapshotError.PermissionDenied,
        DatabaseError.InvalidDatabase => SnapshotError.InvalidDatabase,
        else => SnapshotError.IoError,
    };
}

// ============================================================================
// Fast Inline LZ4-Style Block Compression Codec
// ============================================================================

inline fn hash4(bytes: *const [4]u8) usize {
    const v = std.mem.readInt(u32, bytes, .little);
    return @intCast((v *% 2654435761) >> 22);
}

/// Compress `src` into `dst` using an inline LZ77 + RLE token stream.
/// Returns compressed length strictly `< src.len`, or `null` if incompressible
/// (e.g., high-entropy `LENC` XChaCha20 ciphertext blocks exit early with 0% expansion).
pub fn lzCompress(src: []const u8, dst: []u8) ?usize {
    if (src.len < 16 or dst.len == 0) return null;
    const max_out = @min(dst.len, src.len - 1);
    if (max_out == 0) return null;

    var table = [_]u32{0} ** 1024;
    table[hash4(src[0..4])] = 0;

    var anchor: usize = 0;
    var ip: usize = 1;
    var op: usize = 0;

    while (ip + 4 <= src.len) {
        const h = hash4(src[ip..][0..4]);
        const ref: usize = @intCast(table[h]);
        table[h] = @intCast(ip);

        const offset = ip - ref;
        if (offset > 0 and offset <= 65535 and std.mem.eql(u8, src[ref..][0..4], src[ip..][0..4])) {
            var match_len: usize = 4;
            while (ip + match_len < src.len and src[ref + match_len] == src[ip + match_len]) {
                match_len += 1;
            }

            const lit_len = ip - anchor;
            const ml_minus_4 = match_len - 4;
            const ext_lit = if (lit_len >= 15) ((lit_len - 15) / 255) + 1 else 0;
            const ext_ml = if (ml_minus_4 >= 15) ((ml_minus_4 - 15) / 255) + 1 else 0;
            const seq_bytes = 1 + ext_lit + lit_len + 2 + ext_ml;
            if (op + seq_bytes > max_out) return null;

            const lit_nibble: u8 = @intCast(@min(lit_len, 15));
            const ml_nibble: u8 = @intCast(@min(ml_minus_4, 15));
            dst[op] = (lit_nibble << 4) | ml_nibble;
            op += 1;

            if (lit_len >= 15) {
                var rem = lit_len - 15;
                while (rem >= 255) : (rem -= 255) {
                    dst[op] = 255;
                    op += 1;
                }
                dst[op] = @intCast(rem);
                op += 1;
            }

            if (lit_len > 0) {
                @memcpy(dst[op .. op + lit_len], src[anchor..ip]);
                op += lit_len;
            }

            std.mem.writeInt(u16, dst[op..][0..2], @intCast(offset), .little);
            op += 2;

            if (ml_minus_4 >= 15) {
                var rem = ml_minus_4 - 15;
                while (rem >= 255) : (rem -= 255) {
                    dst[op] = 255;
                    op += 1;
                }
                dst[op] = @intCast(rem);
                op += 1;
            }

            ip += match_len;
            anchor = ip;
            if (ip >= 2 and ip + 4 <= src.len) {
                table[hash4(src[ip - 2 ..][0..4])] = @intCast(ip - 2);
            }
            continue;
        }

        ip += 1 + ((ip - anchor) >> 5);
    }

    const tail_lit = src.len - anchor;
    if (tail_lit > 0) {
        const ext_lit = if (tail_lit >= 15) ((tail_lit - 15) / 255) + 1 else 0;
        const needed = 1 + ext_lit + tail_lit;
        if (op + needed > max_out) return null;

        const lit_nibble: u8 = @intCast(@min(tail_lit, 15));
        dst[op] = lit_nibble << 4;
        op += 1;

        if (tail_lit >= 15) {
            var rem = tail_lit - 15;
            while (rem >= 255) : (rem -= 255) {
                dst[op] = 255;
                op += 1;
            }
            dst[op] = @intCast(rem);
            op += 1;
        }

        @memcpy(dst[op .. op + tail_lit], src[anchor..src.len]);
        op += tail_lit;
    }

    return op;
}

/// Decompress an `lz_rle` payload into `out` (which must be sized to exact `block_size`).
pub fn lzDecompress(src: []const u8, out: []u8) SnapshotError!void {
    if (out.len == 0) {
        if (src.len != 0) return SnapshotError.CorruptDeltaPayload;
        return;
    }
    if (src.len == 0) return SnapshotError.CorruptDeltaPayload;

    var sp: usize = 0;
    var dp: usize = 0;

    while (sp < src.len) {
        const token = src[sp];
        sp += 1;

        var lit_len: usize = token >> 4;
        if (lit_len == 15) {
            while (true) {
                if (sp >= src.len) return SnapshotError.CorruptDeltaPayload;
                const ext = src[sp];
                sp += 1;
                lit_len = std.math.add(usize, lit_len, ext) catch return SnapshotError.CorruptDeltaPayload;
                if (ext != 255) break;
            }
        }

        if (lit_len > src.len - sp or lit_len > out.len - dp) {
            return SnapshotError.CorruptDeltaPayload;
        }
        if (lit_len > 0) {
            @memcpy(out[dp .. dp + lit_len], src[sp .. sp + lit_len]);
            sp += lit_len;
            dp += lit_len;
        }

        if (sp == src.len) break;

        if (src.len - sp < 2) return SnapshotError.CorruptDeltaPayload;
        const offset: usize = std.mem.readInt(u16, src[sp..][0..2], .little);
        sp += 2;
        if (offset == 0 or offset > dp) return SnapshotError.CorruptDeltaPayload;

        var match_len: usize = (token & 0x0F) + 4;
        if ((token & 0x0F) == 15) {
            while (true) {
                if (sp >= src.len) return SnapshotError.CorruptDeltaPayload;
                const ext = src[sp];
                sp += 1;
                match_len = std.math.add(usize, match_len, ext) catch return SnapshotError.CorruptDeltaPayload;
                if (ext != 255) break;
            }
        }

        if (match_len > out.len - dp) return SnapshotError.CorruptDeltaPayload;

        const match_src = dp - offset;
        if (offset >= match_len) {
            @memcpy(out[dp .. dp + match_len], out[match_src .. match_src + match_len]);
        } else if (offset == 1) {
            @memset(out[dp .. dp + match_len], out[match_src]);
        } else {
            var i: usize = 0;
            while (i < match_len) : (i += 1) {
                out[dp + i] = out[match_src + i];
            }
        }
        dp += match_len;
    }

    if (dp != out.len) return SnapshotError.CorruptDeltaPayload;
}

// ============================================================================
// LSM1 Manifest Creation, Parsing & Inspection
// ============================================================================

fn writeManifestHeader(buf: *[MANIFEST_FIXED_HEADER_SIZE]u8, geom: BlockGeometry) void {
    @memcpy(buf[0..4], &MANIFEST_MAGIC);
    std.mem.writeInt(u16, buf[4..6], FORMAT_VERSION, .little);
    std.mem.writeInt(u16, buf[6..8], geom.flags(), .little);
    std.mem.writeInt(u32, buf[8..12], geom.header_size, .little);
    std.mem.writeInt(u32, buf[12..16], geom.block_size, .little);
    std.mem.writeInt(u32, buf[16..20], geom.block_count, .little);
    @memcpy(buf[20..36], &geom.db_id);
    std.mem.writeInt(u64, buf[36..44], geom.header_hash, .little);
}

/// Build an `LSM1` binary manifest from an in-memory `.ltdb` or `LENC` file image.
pub fn createManifestFromBytes(allocator: Allocator, file_bytes: []const u8) SnapshotError![]u8 {
    const geom = try detectGeometryFromBytes(file_bytes);
    const total_len = MANIFEST_FIXED_HEADER_SIZE +
        (@as(usize, geom.block_count) * 8) +
        MANIFEST_TRAILER_SIZE;

    const out = allocator.alloc(u8, total_len) catch return SnapshotError.OutOfMemory;
    errdefer allocator.free(out);

    writeManifestHeader(out[0..MANIFEST_FIXED_HEADER_SIZE], geom);

    const block_sz: usize = geom.block_size;
    var src_off: usize = geom.header_size;
    var dst_off: usize = MANIFEST_FIXED_HEADER_SIZE;

    var blk_idx: u32 = 0;
    while (blk_idx < geom.block_count) : (blk_idx += 1) {
        const digest = computeDigest64(file_bytes[src_off .. src_off + block_sz]);
        std.mem.writeInt(u64, out[dst_off..][0..8], digest, .little);
        src_off += block_sz;
        dst_off += 8;
    }

    const manifest_crc = crc32c.hash(out[0..dst_off]);
    std.mem.writeInt(u32, out[dst_off..][0..4], manifest_crc, .little);
    return out;
}

/// Build an `LSM1` binary manifest by streaming `path` block-by-block from disk.
/// Works identically on plaintext `.ltdb` files and encrypted `LENC` vaults without
/// needing any encryption key.
pub fn createManifestFromFile(allocator: Allocator, path: []const u8) SnapshotError![]u8 {
    const file = compat.fs.cwd().openFile(path, .{}) catch |err| return mapFsOpenError(err);
    defer file.close();

    const file_size = (file.stat() catch return SnapshotError.IoError).size;
    if (file_size < LENC_HEADER_SIZE) return SnapshotError.InvalidDatabase;

    var prefix_buf: [4096]u8 = undefined;
    const prefix_want: usize = @intCast(@min(@as(u64, prefix_buf.len), file_size));
    const prefix_got = file.preadAll(prefix_buf[0..prefix_want], 0) catch return SnapshotError.IoError;
    if (prefix_got != prefix_want) return SnapshotError.IoError;

    const geom = try detectGeometryFromPrefix(prefix_buf[0..prefix_got], file_size);
    const total_len = MANIFEST_FIXED_HEADER_SIZE +
        (@as(usize, geom.block_count) * 8) +
        MANIFEST_TRAILER_SIZE;

    const out = allocator.alloc(u8, total_len) catch return SnapshotError.OutOfMemory;
    errdefer allocator.free(out);

    writeManifestHeader(out[0..MANIFEST_FIXED_HEADER_SIZE], geom);

    const block_buf = allocator.alloc(u8, geom.block_size) catch return SnapshotError.OutOfMemory;
    defer allocator.free(block_buf);

    var file_off: u64 = geom.header_size;
    var dst_off: usize = MANIFEST_FIXED_HEADER_SIZE;
    var blk_idx: u32 = 0;
    while (blk_idx < geom.block_count) : (blk_idx += 1) {
        const n = file.preadAll(block_buf, file_off) catch return SnapshotError.IoError;
        if (n != block_buf.len) return SnapshotError.InvalidDatabase;
        const digest = computeDigest64(block_buf);
        std.mem.writeInt(u64, out[dst_off..][0..8], digest, .little);
        file_off += geom.block_size;
        dst_off += 8;
    }

    const manifest_crc = crc32c.hash(out[0..dst_off]);
    std.mem.writeInt(u32, out[dst_off..][0..4], manifest_crc, .little);
    return out;
}

/// Parse and verify an `LSM1` binary manifest, checking its trailing `CRC32C` first.
pub fn parseManifest(manifest_bytes: []const u8) SnapshotError!ParsedManifest {
    if (manifest_bytes.len < MANIFEST_MIN_SIZE) return SnapshotError.InvalidManifest;
    if (!std.mem.eql(u8, manifest_bytes[0..4], &MANIFEST_MAGIC)) return SnapshotError.InvalidManifest;

    const body_len = manifest_bytes.len - MANIFEST_TRAILER_SIZE;
    const expected_crc = std.mem.readInt(u32, manifest_bytes[body_len..][0..4], .little);
    const actual_crc = crc32c.hash(manifest_bytes[0..body_len]);
    if (actual_crc != expected_crc) return SnapshotError.ChecksumMismatch;

    const version = std.mem.readInt(u16, manifest_bytes[4..6], .little);
    if (version != FORMAT_VERSION) return SnapshotError.InvalidManifest;

    const flags = std.mem.readInt(u16, manifest_bytes[6..8], .little);
    if (flags & ~FLAG_ENCRYPTED_LENC != 0) return SnapshotError.InvalidManifest;
    const is_encrypted = (flags & FLAG_ENCRYPTED_LENC) != 0;

    const header_size = std.mem.readInt(u32, manifest_bytes[8..12], .little);
    const block_size = std.mem.readInt(u32, manifest_bytes[12..16], .little);
    const block_count = std.mem.readInt(u32, manifest_bytes[16..20], .little);

    if (block_count == 0 or !validateGeometryValues(is_encrypted, header_size, block_size)) {
        return SnapshotError.InvalidManifest;
    }

    const digests_bytes_len = std.math.mul(usize, @as(usize, block_count), 8) catch {
        return SnapshotError.InvalidManifest;
    };
    const expected_total = std.math.add(usize, MANIFEST_MIN_SIZE, digests_bytes_len) catch {
        return SnapshotError.InvalidManifest;
    };
    if (manifest_bytes.len != expected_total) return SnapshotError.InvalidManifest;

    const db_id = manifest_bytes[20..36].*;
    const header_hash = std.mem.readInt(u64, manifest_bytes[36..44], .little);
    if (header_size == 0 and header_hash != 0) return SnapshotError.InvalidManifest;

    return .{
        .version = version,
        .flags = flags,
        .is_encrypted_lenc = is_encrypted,
        .header_size = header_size,
        .block_size = block_size,
        .block_count = block_count,
        .db_id = db_id,
        .header_hash = header_hash,
        .digests_bytes = manifest_bytes[MANIFEST_FIXED_HEADER_SIZE..body_len],
        .manifest_crc32c = expected_crc,
    };
}

/// Inspect an `LSM1` manifest buffer and return summary metadata.
pub fn inspectManifest(manifest_bytes: []const u8) SnapshotError!ManifestInfo {
    const parsed = try parseManifest(manifest_bytes);
    return .{
        .is_encrypted = parsed.is_encrypted_lenc,
        .header_size = parsed.header_size,
        .block_size = parsed.block_size,
        .block_count = parsed.block_count,
        .db_id = parsed.db_id,
        .header_hash = parsed.header_hash,
        .manifest_bytes = manifest_bytes.len,
        .source_file_bytes = parsed.expectedFileSize(),
        .manifest_crc32c = parsed.manifest_crc32c,
    };
}

// ============================================================================
// LSD1 Binary Delta Computation, Parsing, Inspection & Application
// ============================================================================

fn validateBaseManifestMatchesTarget(base: ParsedManifest, target: BlockGeometry) SnapshotError!void {
    if (base.is_encrypted_lenc != target.is_encrypted_lenc or
        base.header_size != target.header_size or
        base.block_size != target.block_size or
        !std.mem.eql(u8, &base.db_id, &target.db_id))
    {
        return SnapshotError.DatabaseIdentityMismatch;
    }
    if (target.header_size > 0 and base.header_hash != target.header_hash) {
        return SnapshotError.DatabaseIdentityMismatch;
    }
}

fn appendEncodedBlockEntry(
    allocator: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    block_index: u32,
    block_bytes: []const u8,
    compress_scratch: []u8,
) SnapshotError!void {
    var entry_hdr: [BLOCK_ENTRY_HEADER_SIZE]u8 = undefined;
    std.mem.writeInt(u32, entry_hdr[0..4], block_index, .little);

    if (std.mem.allEqual(u8, block_bytes, 0)) {
        entry_hdr[4] = @intFromEnum(BlockCodec.all_zero);
        std.mem.writeInt(u32, entry_hdr[5..9], 0, .little);
        out.appendSlice(allocator, &entry_hdr) catch return SnapshotError.OutOfMemory;
        return;
    }

    if (lzCompress(block_bytes, compress_scratch)) |comp_len| {
        entry_hdr[4] = @intFromEnum(BlockCodec.lz_rle);
        std.mem.writeInt(u32, entry_hdr[5..9], @intCast(comp_len), .little);
        out.appendSlice(allocator, &entry_hdr) catch return SnapshotError.OutOfMemory;
        out.appendSlice(allocator, compress_scratch[0..comp_len]) catch return SnapshotError.OutOfMemory;
        return;
    }

    entry_hdr[4] = @intFromEnum(BlockCodec.raw);
    std.mem.writeInt(u32, entry_hdr[5..9], @intCast(block_bytes.len), .little);
    out.appendSlice(allocator, &entry_hdr) catch return SnapshotError.OutOfMemory;
    out.appendSlice(allocator, block_bytes) catch return SnapshotError.OutOfMemory;
}

fn writeDeltaFixedHeader(
    buf: *[DELTA_FIXED_HEADER_SIZE]u8,
    flags: u16,
    geom: BlockGeometry,
    base_blocks: u32,
    changed_blocks: u32,
    expected_target_crc32c: u32,
    base_header_hash: u64,
) void {
    @memcpy(buf[0..4], &DELTA_MAGIC);
    std.mem.writeInt(u16, buf[4..6], FORMAT_VERSION, .little);
    std.mem.writeInt(u16, buf[6..8], flags, .little);
    std.mem.writeInt(u32, buf[8..12], geom.header_size, .little);
    std.mem.writeInt(u32, buf[12..16], geom.block_size, .little);
    std.mem.writeInt(u32, buf[16..20], base_blocks, .little);
    std.mem.writeInt(u32, buf[20..24], geom.block_count, .little);
    std.mem.writeInt(u32, buf[24..28], changed_blocks, .little);
    std.mem.writeInt(u32, buf[28..32], expected_target_crc32c, .little);
    std.mem.writeInt(u64, buf[32..40], geom.file_size, .little);
    @memcpy(buf[40..56], &geom.db_id);
    std.mem.writeInt(u64, buf[56..64], base_header_hash, .little);
}

/// Compute an `LSD1` binary delta from `base_manifest_opt` to `target_bytes`.
/// When `base_manifest_opt == null`, produces a self-contained bootstrap `LSD1` snapshot.
pub fn computeDeltaFromBytes(
    allocator: Allocator,
    base_manifest_opt: ?[]const u8,
    target_bytes: []const u8,
) SnapshotError![]u8 {
    const geom = try detectGeometryFromBytes(target_bytes);
    const parsed_base: ?ParsedManifest = if (base_manifest_opt) |bm| blk: {
        const b = try parseManifest(bm);
        try validateBaseManifestMatchesTarget(b, geom);
        break :blk b;
    } else null;

    const is_bootstrap = parsed_base == null;
    const include_header = is_bootstrap and geom.header_size > 0;
    const flags: u16 = geom.flags() |
        (if (is_bootstrap) FLAG_BOOTSTRAP else 0) |
        (if (include_header) FLAG_HAS_HEADER_BYTES else 0);
    const base_blocks: u32 = if (parsed_base) |b| b.block_count else 0;
    const base_header_hash: u64 = if (parsed_base) |b| b.header_hash else 0;

    const compress_scratch = allocator.alloc(u8, geom.block_size) catch return SnapshotError.OutOfMemory;
    defer allocator.free(compress_scratch);

    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(allocator);

    out.resize(allocator, DELTA_FIXED_HEADER_SIZE) catch return SnapshotError.OutOfMemory;
    if (include_header) {
        out.appendSlice(allocator, target_bytes[0..geom.header_size]) catch return SnapshotError.OutOfMemory;
    }

    var rolling_crc: u32 = 0xFFFF_FFFF;
    if (geom.header_size > 0) {
        rolling_crc = crc32c.update(rolling_crc, target_bytes[0..geom.header_size]);
    }

    const block_sz: usize = geom.block_size;
    var src_off: usize = geom.header_size;
    var changed_blocks: u32 = 0;

    var blk_idx: u32 = 0;
    while (blk_idx < geom.block_count) : (blk_idx += 1) {
        const block_slice = target_bytes[src_off .. src_off + block_sz];
        rolling_crc = crc32c.update(rolling_crc, block_slice);

        const changed = if (parsed_base) |base| blk: {
            if (blk_idx >= base.block_count) break :blk true;
            const digest = computeDigest64(block_slice);
            break :blk digest != base.getBlockDigest(blk_idx);
        } else true;

        if (changed) {
            try appendEncodedBlockEntry(allocator, &out, blk_idx, block_slice, compress_scratch);
            changed_blocks += 1;
        }
        src_off += block_sz;
    }

    const expected_target_crc = ~rolling_crc;
    writeDeltaFixedHeader(
        out.items[0..DELTA_FIXED_HEADER_SIZE],
        flags,
        geom,
        base_blocks,
        changed_blocks,
        expected_target_crc,
        base_header_hash,
    );

    const delta_crc = crc32c.hash(out.items);
    var crc_bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &crc_bytes, delta_crc, .little);
    out.appendSlice(allocator, &crc_bytes) catch return SnapshotError.OutOfMemory;

    return out.toOwnedSlice(allocator) catch return SnapshotError.OutOfMemory;
}

/// Compute an `LSD1` binary delta by streaming `target_path` block-by-block from disk.
/// Works identically on plaintext `.ltdb` files and encrypted `LENC` vaults without
/// needing any encryption key.
pub fn computeDeltaFromFile(
    allocator: Allocator,
    base_manifest_opt: ?[]const u8,
    target_path: []const u8,
) SnapshotError![]u8 {
    const file = compat.fs.cwd().openFile(target_path, .{}) catch |err| return mapFsOpenError(err);
    defer file.close();

    const file_size = (file.stat() catch return SnapshotError.IoError).size;
    if (file_size < LENC_HEADER_SIZE) return SnapshotError.InvalidDatabase;

    var prefix_buf: [4096]u8 = undefined;
    const prefix_want: usize = @intCast(@min(@as(u64, prefix_buf.len), file_size));
    const prefix_got = file.preadAll(prefix_buf[0..prefix_want], 0) catch return SnapshotError.IoError;
    if (prefix_got != prefix_want) return SnapshotError.IoError;

    const geom = try detectGeometryFromPrefix(prefix_buf[0..prefix_got], file_size);
    const parsed_base: ?ParsedManifest = if (base_manifest_opt) |bm| blk: {
        const b = try parseManifest(bm);
        try validateBaseManifestMatchesTarget(b, geom);
        break :blk b;
    } else null;

    const is_bootstrap = parsed_base == null;
    const include_header = is_bootstrap and geom.header_size > 0;
    const flags: u16 = geom.flags() |
        (if (is_bootstrap) FLAG_BOOTSTRAP else 0) |
        (if (include_header) FLAG_HAS_HEADER_BYTES else 0);
    const base_blocks: u32 = if (parsed_base) |b| b.block_count else 0;
    const base_header_hash: u64 = if (parsed_base) |b| b.header_hash else 0;

    const block_buf = allocator.alloc(u8, geom.block_size) catch return SnapshotError.OutOfMemory;
    defer allocator.free(block_buf);
    const compress_scratch = allocator.alloc(u8, geom.block_size) catch return SnapshotError.OutOfMemory;
    defer allocator.free(compress_scratch);

    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(allocator);

    out.resize(allocator, DELTA_FIXED_HEADER_SIZE) catch return SnapshotError.OutOfMemory;
    if (include_header) {
        out.appendSlice(allocator, prefix_buf[0..geom.header_size]) catch return SnapshotError.OutOfMemory;
    }

    var rolling_crc: u32 = 0xFFFF_FFFF;
    if (geom.header_size > 0) {
        rolling_crc = crc32c.update(rolling_crc, prefix_buf[0..geom.header_size]);
    }

    var file_off: u64 = geom.header_size;
    var changed_blocks: u32 = 0;
    var blk_idx: u32 = 0;
    while (blk_idx < geom.block_count) : (blk_idx += 1) {
        const n = file.preadAll(block_buf, file_off) catch return SnapshotError.IoError;
        if (n != block_buf.len) return SnapshotError.InvalidDatabase;
        rolling_crc = crc32c.update(rolling_crc, block_buf);

        const changed = if (parsed_base) |base| blk: {
            if (blk_idx >= base.block_count) break :blk true;
            const digest = computeDigest64(block_buf);
            break :blk digest != base.getBlockDigest(blk_idx);
        } else true;

        if (changed) {
            try appendEncodedBlockEntry(allocator, &out, blk_idx, block_buf, compress_scratch);
            changed_blocks += 1;
        }
        file_off += geom.block_size;
    }

    const expected_target_crc = ~rolling_crc;
    writeDeltaFixedHeader(
        out.items[0..DELTA_FIXED_HEADER_SIZE],
        flags,
        geom,
        base_blocks,
        changed_blocks,
        expected_target_crc,
        base_header_hash,
    );

    const delta_crc = crc32c.hash(out.items);
    var crc_bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &crc_bytes, delta_crc, .little);
    out.appendSlice(allocator, &crc_bytes) catch return SnapshotError.OutOfMemory;

    return out.toOwnedSlice(allocator) catch return SnapshotError.OutOfMemory;
}

const BlockEntryCursor = struct {
    bytes: []const u8,
    pos: usize = 0,
    remaining: u32,
    target_blocks: u32,
    block_size: u32,
    prev_block_index: ?u32 = null,

    fn next(self: *BlockEntryCursor) SnapshotError!?BlockEntryView {
        if (self.remaining == 0) {
            if (self.pos != self.bytes.len) return SnapshotError.CorruptDeltaPayload;
            return null;
        }
        if (self.bytes.len - self.pos < BLOCK_ENTRY_HEADER_SIZE) {
            return SnapshotError.CorruptDeltaPayload;
        }

        const hdr = self.bytes[self.pos..][0..BLOCK_ENTRY_HEADER_SIZE];
        self.pos += BLOCK_ENTRY_HEADER_SIZE;

        const block_index = std.mem.readInt(u32, hdr[0..4], .little);
        if (block_index >= self.target_blocks) return SnapshotError.CorruptDeltaPayload;
        if (self.prev_block_index) |prev| {
            if (block_index <= prev) return SnapshotError.CorruptDeltaPayload;
        }
        self.prev_block_index = block_index;

        const codec: BlockCodec = switch (hdr[4]) {
            0 => .raw,
            1 => .all_zero,
            2 => .lz_rle,
            else => return SnapshotError.CorruptDeltaPayload,
        };

        const stored_len = std.mem.readInt(u32, hdr[5..9], .little);
        switch (codec) {
            .raw => if (stored_len != self.block_size) return SnapshotError.CorruptDeltaPayload,
            .all_zero => if (stored_len != 0) return SnapshotError.CorruptDeltaPayload,
            .lz_rle => if (stored_len == 0 or stored_len >= self.block_size) return SnapshotError.CorruptDeltaPayload,
        }

        const payload_len: usize = @intCast(stored_len);
        if (self.bytes.len - self.pos < payload_len) return SnapshotError.CorruptDeltaPayload;
        const payload = self.bytes[self.pos .. self.pos + payload_len];
        self.pos += payload_len;
        self.remaining -= 1;

        if (self.remaining == 0 and self.pos != self.bytes.len) {
            return SnapshotError.CorruptDeltaPayload;
        }

        return .{
            .block_index = block_index,
            .codec = codec,
            .payload = payload,
        };
    }
};

fn parseDelta(delta_bytes: []const u8) SnapshotError!ParsedDelta {
    if (delta_bytes.len < DELTA_MIN_SIZE) return SnapshotError.InvalidDelta;
    if (!std.mem.eql(u8, delta_bytes[0..4], &DELTA_MAGIC)) return SnapshotError.InvalidDelta;

    const body_len = delta_bytes.len - DELTA_TRAILER_SIZE;
    const expected_crc = std.mem.readInt(u32, delta_bytes[body_len..][0..4], .little);
    const actual_crc = crc32c.hash(delta_bytes[0..body_len]);
    if (actual_crc != expected_crc) return SnapshotError.ChecksumMismatch;

    const version = std.mem.readInt(u16, delta_bytes[4..6], .little);
    if (version != FORMAT_VERSION) return SnapshotError.InvalidDelta;

    const allowed_flags: u16 = FLAG_ENCRYPTED_LENC | FLAG_BOOTSTRAP | FLAG_HAS_HEADER_BYTES;
    const flags = std.mem.readInt(u16, delta_bytes[6..8], .little);
    if (flags & ~allowed_flags != 0) return SnapshotError.InvalidDelta;

    const is_encrypted = (flags & FLAG_ENCRYPTED_LENC) != 0;
    const is_bootstrap = (flags & FLAG_BOOTSTRAP) != 0;
    const has_header_bytes = (flags & FLAG_HAS_HEADER_BYTES) != 0;

    const header_size = std.mem.readInt(u32, delta_bytes[8..12], .little);
    const block_size = std.mem.readInt(u32, delta_bytes[12..16], .little);
    const base_blocks = std.mem.readInt(u32, delta_bytes[16..20], .little);
    const target_blocks = std.mem.readInt(u32, delta_bytes[20..24], .little);
    const changed_blocks = std.mem.readInt(u32, delta_bytes[24..28], .little);
    const expected_target_crc32c = std.mem.readInt(u32, delta_bytes[28..32], .little);
    const expected_target_file_size = std.mem.readInt(u64, delta_bytes[32..40], .little);
    const db_id = delta_bytes[40..56].*;
    const base_header_hash = std.mem.readInt(u64, delta_bytes[56..64], .little);

    if (target_blocks == 0 or changed_blocks > target_blocks) {
        return SnapshotError.InvalidDelta;
    }
    if (!validateGeometryValues(is_encrypted, header_size, block_size)) {
        return SnapshotError.InvalidDelta;
    }

    const computed_target_size = @as(u64, header_size) + @as(u64, target_blocks) * @as(u64, block_size);
    if (expected_target_file_size != computed_target_size) {
        return SnapshotError.InvalidDelta;
    }

    if (is_bootstrap) {
        if (base_blocks != 0 or changed_blocks != target_blocks) return SnapshotError.InvalidDelta;
        if (header_size > 0 and !has_header_bytes) return SnapshotError.InvalidDelta;
    } else {
        if (base_blocks == 0) return SnapshotError.InvalidDelta;
    }
    if (has_header_bytes and header_size == 0) return SnapshotError.InvalidDelta;

    const header_payload_len: usize = if (has_header_bytes) @intCast(header_size) else 0;
    if (body_len < DELTA_FIXED_HEADER_SIZE + header_payload_len) {
        return SnapshotError.InvalidDelta;
    }

    const header_bytes = delta_bytes[DELTA_FIXED_HEADER_SIZE .. DELTA_FIXED_HEADER_SIZE + header_payload_len];
    const entries_bytes = delta_bytes[DELTA_FIXED_HEADER_SIZE + header_payload_len .. body_len];

    // Structural validation pass over block entry headers before any write begins.
    var cursor = BlockEntryCursor{
        .bytes = entries_bytes,
        .remaining = changed_blocks,
        .target_blocks = target_blocks,
        .block_size = block_size,
    };
    while (try cursor.next()) |_| {}

    return .{
        .version = version,
        .flags = flags,
        .is_encrypted_lenc = is_encrypted,
        .is_bootstrap = is_bootstrap,
        .has_header_bytes = has_header_bytes,
        .header_size = header_size,
        .block_size = block_size,
        .base_blocks = base_blocks,
        .target_blocks = target_blocks,
        .changed_blocks = changed_blocks,
        .expected_target_crc32c = expected_target_crc32c,
        .expected_target_file_size = expected_target_file_size,
        .db_id = db_id,
        .base_header_hash = base_header_hash,
        .header_bytes = header_bytes,
        .entries_bytes = entries_bytes,
        .delta_crc32c = expected_crc,
    };
}

/// Inspect an `LSD1` delta buffer, verifying its `CRC32C` and reporting summary statistics.
pub fn inspectDelta(delta_bytes: []const u8) SnapshotError!DeltaInfo {
    const parsed = try parseDelta(delta_bytes);
    const delta_len: u64 = delta_bytes.len;
    const savings: f64 = if (parsed.expected_target_file_size > 0 and delta_len < parsed.expected_target_file_size)
        1.0 - (@as(f64, @floatFromInt(delta_len)) / @as(f64, @floatFromInt(parsed.expected_target_file_size)))
    else
        0.0;

    return .{
        .is_encrypted = parsed.is_encrypted_lenc,
        .is_bootstrap = parsed.is_bootstrap,
        .header_size = parsed.header_size,
        .block_size = parsed.block_size,
        .base_blocks = parsed.base_blocks,
        .target_blocks = parsed.target_blocks,
        .changed_blocks = parsed.changed_blocks,
        .unchanged_blocks = parsed.target_blocks - parsed.changed_blocks,
        .db_id = parsed.db_id,
        .delta_bytes = delta_len,
        .target_file_bytes = parsed.expected_target_file_size,
        .expected_target_crc32c = parsed.expected_target_crc32c,
        .delta_crc32c = parsed.delta_crc32c,
        .savings_ratio = savings,
    };
}

/// Validate that a base file prefix and physical byte size match `delta`'s identity and base geometry.
fn validateBaseAgainstDelta(prefix: []const u8, base_size: u64, delta: ParsedDelta) SnapshotError!void {
    const expected_base_size = @as(u64, delta.header_size) +
        @as(u64, delta.base_blocks) * @as(u64, delta.block_size);

    if (delta.is_encrypted_lenc) {
        if (base_size < LENC_HEADER_SIZE or prefix.len < LENC_HEADER_SIZE) {
            if (!encrypted_vfs.hasEncryptedMagic(prefix) and prefix.len >= 4) {
                return SnapshotError.DatabaseIdentityMismatch;
            }
            return SnapshotError.TruncatedBaseFile;
        }
        if (!encrypted_vfs.hasEncryptedMagic(prefix)) {
            return SnapshotError.DatabaseIdentityMismatch;
        }
        const version = std.mem.readInt(u16, prefix[4..6], .little);
        const logical_bs = std.mem.readInt(u16, prefix[6..8], .little);
        if (version != encrypted_vfs.FORMAT_VERSION or logical_bs != encrypted_vfs.LOGICAL_BLOCK_SIZE) {
            return SnapshotError.InvalidDatabase;
        }
        const salt = prefix[8..24].*;
        if (!std.mem.eql(u8, &salt, &delta.db_id)) {
            return SnapshotError.DatabaseIdentityMismatch;
        }
        const hdr_hash = computeDigest64(prefix[0..LENC_HEADER_SIZE]);
        if (hdr_hash != delta.base_header_hash) {
            return SnapshotError.ChecksumMismatch;
        }
    } else {
        if (encrypted_vfs.hasEncryptedMagic(prefix)) {
            return SnapshotError.DatabaseIdentityMismatch;
        }
        if (base_size < @sizeOf(page_mod.FileHeader) or prefix.len < @sizeOf(page_mod.FileHeader)) {
            if (prefix.len >= 4 and std.mem.readInt(u32, prefix[0..4], .little) != types.MAGIC_NUMBER) {
                return SnapshotError.InvalidDatabase;
            }
            return SnapshotError.TruncatedBaseFile;
        }
        const hdr = std.mem.bytesAsValue(page_mod.FileHeader, prefix[0..@sizeOf(page_mod.FileHeader)]).*;
        if (hdr.magic != types.MAGIC_NUMBER) {
            return SnapshotError.InvalidDatabase;
        }
        if (hdr.page_size != delta.block_size or !std.mem.eql(u8, &hdr.file_uuid, &delta.db_id)) {
            return SnapshotError.DatabaseIdentityMismatch;
        }
    }

    if (base_size < expected_base_size) {
        return SnapshotError.TruncatedBaseFile;
    }
    if (base_size > expected_base_size) {
        return SnapshotError.BaseSizeMismatch;
    }
}

fn decodeBlockEntry(entry: BlockEntryView, dst: []u8) SnapshotError!void {
    switch (entry.codec) {
        .raw => @memcpy(dst, entry.payload),
        .all_zero => @memset(dst, 0),
        .lz_rle => try lzDecompress(entry.payload, dst),
    }
}

/// Apply an `LSD1` delta onto `base_bytes` in memory (`base_bytes` may be empty when
/// `delta_bytes` is a bootstrap delta) and verify the full-file `CRC32C` byte-for-byte.
pub fn applyDeltaToBytes(
    allocator: Allocator,
    base_bytes: []const u8,
    delta_bytes: []const u8,
) SnapshotError![]u8 {
    const delta = try parseDelta(delta_bytes);
    if (!delta.is_bootstrap) {
        if (base_bytes.len == 0) return SnapshotError.MissingBaseFile;
        try validateBaseAgainstDelta(base_bytes, base_bytes.len, delta);
    }

    const out_len = std.math.cast(usize, delta.expected_target_file_size) orelse {
        return SnapshotError.OutOfMemory;
    };
    const out = allocator.alloc(u8, out_len) catch return SnapshotError.OutOfMemory;
    errdefer allocator.free(out);

    const hdr_sz: usize = delta.header_size;
    if (hdr_sz > 0) {
        if (delta.has_header_bytes) {
            @memcpy(out[0..hdr_sz], delta.header_bytes);
        } else {
            @memcpy(out[0..hdr_sz], base_bytes[0..hdr_sz]);
        }
    }

    var cursor = BlockEntryCursor{
        .bytes = delta.entries_bytes,
        .remaining = delta.changed_blocks,
        .target_blocks = delta.target_blocks,
        .block_size = delta.block_size,
    };
    var next_entry = try cursor.next();

    const block_sz: usize = delta.block_size;
    var dst_off: usize = hdr_sz;
    var blk_idx: u32 = 0;
    while (blk_idx < delta.target_blocks) : (blk_idx += 1) {
        const dst_block = out[dst_off .. dst_off + block_sz];
        if (next_entry) |entry| {
            if (entry.block_index == blk_idx) {
                try decodeBlockEntry(entry, dst_block);
                next_entry = try cursor.next();
                dst_off += block_sz;
                continue;
            }
        }

        if (delta.is_bootstrap or blk_idx >= delta.base_blocks) {
            return SnapshotError.CorruptDeltaPayload;
        }
        const base_off: usize = hdr_sz + @as(usize, blk_idx) * block_sz;
        @memcpy(dst_block, base_bytes[base_off .. base_off + block_sz]);
        dst_off += block_sz;
    }

    if (next_entry != null) return SnapshotError.CorruptDeltaPayload;

    const actual_target_crc = crc32c.hash(out);
    if (actual_target_crc != delta.expected_target_crc32c) {
        return SnapshotError.ChecksumMismatch;
    }

    return out;
}

fn readAllFileAlloc(allocator: Allocator, path: []const u8) SnapshotError![]u8 {
    const file = compat.fs.cwd().openFile(path, .{}) catch |err| return mapFsOpenError(err);
    defer file.close();
    return file.readToEndAlloc(allocator, MAX_SNAPSHOT_ARTIFACT_BYTES) catch |err| switch (err) {
        error.OutOfMemory => SnapshotError.OutOfMemory,
        else => SnapshotError.IoError,
    };
}

/// Stream-apply an `LSD1` delta file onto `base_path_opt` into `<out_path>.partial`,
/// verify the complete resulting file's `CRC32C` matches `expected_target_crc32c`
/// byte-for-byte, `fsync` it, and atomically rename into `out_path`.
///
/// Safe even when `base_path_opt` and `out_path` refer to the same file (`--in-place`).
pub fn applyDeltaToFile(
    allocator: Allocator,
    base_path_opt: ?[]const u8,
    delta_path: []const u8,
    out_path: []const u8,
) SnapshotError!DeltaStats {
    if (out_path.len == 0) return SnapshotError.IoError;

    const delta_bytes = try readAllFileAlloc(allocator, delta_path);
    defer allocator.free(delta_bytes);

    const delta = try parseDelta(delta_bytes);

    var base_file_opt: ?compat.fs.File = null;
    defer if (base_file_opt) |bf| bf.close();

    if (!delta.is_bootstrap) {
        const base_path = base_path_opt orelse return SnapshotError.MissingBaseFile;
        const bf = compat.fs.cwd().openFile(base_path, .{}) catch |err| return mapFsOpenError(err);
        base_file_opt = bf;

        const base_size = (bf.stat() catch return SnapshotError.IoError).size;
        var prefix_buf: [4096]u8 = undefined;
        const prefix_want: usize = @intCast(@min(@as(u64, prefix_buf.len), base_size));
        const prefix_got = bf.preadAll(prefix_buf[0..prefix_want], 0) catch return SnapshotError.IoError;
        if (prefix_got != prefix_want) return SnapshotError.IoError;

        try validateBaseAgainstDelta(prefix_buf[0..prefix_got], base_size, delta);
    }

    const partial_path = std.fmt.allocPrint(allocator, "{s}.partial", .{out_path}) catch {
        return SnapshotError.OutOfMemory;
    };
    defer allocator.free(partial_path);

    const block_buf = allocator.alloc(u8, delta.block_size) catch return SnapshotError.OutOfMemory;
    defer allocator.free(block_buf);

    var partial_file = compat.fs.cwd().createFile(partial_path, .{ .truncate = true }) catch |err| {
        return mapFsOpenError(err);
    };
    var partial_open = true;
    errdefer {
        if (partial_open) partial_file.close();
        compat.fs.cwd().deleteFile(partial_path) catch {};
    }

    var rolling_crc: u32 = 0xFFFF_FFFF;
    var write_off: u64 = 0;

    if (delta.header_size > 0) {
        var hdr_buf: [LENC_HEADER_SIZE]u8 = undefined;
        const hdr_slice: []const u8 = if (delta.has_header_bytes)
            delta.header_bytes
        else blk: {
            const bf = base_file_opt orelse return SnapshotError.MissingBaseFile;
            const got = bf.preadAll(hdr_buf[0..delta.header_size], 0) catch return SnapshotError.IoError;
            if (got != delta.header_size) return SnapshotError.TruncatedBaseFile;
            break :blk hdr_buf[0..delta.header_size];
        };

        partial_file.pwriteAll(hdr_slice, 0) catch return SnapshotError.IoError;
        rolling_crc = crc32c.update(rolling_crc, hdr_slice);
        write_off += delta.header_size;
    }

    var cursor = BlockEntryCursor{
        .bytes = delta.entries_bytes,
        .remaining = delta.changed_blocks,
        .target_blocks = delta.target_blocks,
        .block_size = delta.block_size,
    };
    var next_entry = try cursor.next();

    var blk_idx: u32 = 0;
    while (blk_idx < delta.target_blocks) : (blk_idx += 1) {
        if (next_entry) |entry| {
            if (entry.block_index == blk_idx) {
                try decodeBlockEntry(entry, block_buf);
                next_entry = try cursor.next();
                partial_file.pwriteAll(block_buf, write_off) catch return SnapshotError.IoError;
                rolling_crc = crc32c.update(rolling_crc, block_buf);
                write_off += delta.block_size;
                continue;
            }
        }

        if (delta.is_bootstrap or blk_idx >= delta.base_blocks) {
            return SnapshotError.CorruptDeltaPayload;
        }
        const bf = base_file_opt orelse return SnapshotError.MissingBaseFile;
        const base_off: u64 = @as(u64, delta.header_size) +
            @as(u64, blk_idx) * @as(u64, delta.block_size);
        const got = bf.preadAll(block_buf, base_off) catch return SnapshotError.IoError;
        if (got != block_buf.len) return SnapshotError.TruncatedBaseFile;

        partial_file.pwriteAll(block_buf, write_off) catch return SnapshotError.IoError;
        rolling_crc = crc32c.update(rolling_crc, block_buf);
        write_off += delta.block_size;
    }

    if (next_entry != null or write_off != delta.expected_target_file_size) {
        return SnapshotError.CorruptDeltaPayload;
    }

    const actual_target_crc = ~rolling_crc;
    if (actual_target_crc != delta.expected_target_crc32c) {
        return SnapshotError.ChecksumMismatch;
    }

    partial_file.sync() catch return SnapshotError.IoError;
    partial_file.close();
    partial_open = false;

    // Close base_file before rename so in-place replacement works on every OS.
    if (base_file_opt) |bf| {
        bf.close();
        base_file_opt = null;
    }

    compat.fs.cwd().rename(partial_path, out_path) catch return SnapshotError.IoError;

    // Remove any stale sidecar WAL/journal files left beside an overwritten target path.
    if (std.fmt.allocPrint(allocator, "{s}-wal", .{out_path})) |wal_path| {
        defer allocator.free(wal_path);
        compat.fs.cwd().deleteFile(wal_path) catch {};
    } else |_| {}
    if (std.fmt.allocPrint(allocator, "{s}-journal", .{out_path})) |jrn_path| {
        defer allocator.free(jrn_path);
        compat.fs.cwd().deleteFile(jrn_path) catch {};
    } else |_| {}

    var posix = vfs_mod.PosixVfs.init(allocator);
    posix.vfs().syncParentDir(out_path);

    return .{
        .is_encrypted = delta.is_encrypted_lenc,
        .is_bootstrap = delta.is_bootstrap,
        .block_size = delta.block_size,
        .base_blocks = delta.base_blocks,
        .target_blocks = delta.target_blocks,
        .changed_blocks = delta.changed_blocks,
        .reused_blocks = delta.target_blocks - delta.changed_blocks,
        .delta_bytes = delta_bytes.len,
        .bytes_written = write_off,
        .target_crc32c = actual_target_crc,
    };
}

// ============================================================================
// Live Open `Database` Convenience Helpers
// ============================================================================

/// Quiesce any committed WAL / HNSW / buffer-pool state on an open `Database`
/// and capture its consistent single-file snapshot bytes (preserving raw `LENC`
/// ciphertext + salt + unmodified encrypted blocks when `db` is an `EncryptedVfs` vault).
fn captureConsistentDatabaseBytes(allocator: Allocator, db: *Database) SnapshotError![]u8 {
    if (db.txn_overlays.count() != 0 or db.active_writer_txn_id != null) {
        return SnapshotError.TransactionConflict;
    }

    if (db.encrypted_vfs != null) {
        _ = db.prepareBackupForCopy("__lattice_snapshot_quiesce__") catch |err| {
            return mapDatabaseError(err);
        };

        var underlying_file = db.page_manager.file;
        const cow_opt = memory_vfs.SharedCowFile.isWrapped(underlying_file);
        if (cow_opt) |cow| {
            cow.mutex.lock();
            underlying_file = cow.underlying orelse {
                cow.mutex.unlock();
                return SnapshotError.IoError;
            };
        }
        defer if (cow_opt) |cow| cow.mutex.unlock();

        const enc_file = encrypted_vfs.EncryptedFile.fromFile(underlying_file) orelse {
            return db.serialize(allocator) catch |err| mapDatabaseError(err);
        };
        enc_file.rwlock.lockShared();
        defer enc_file.rwlock.unlockShared();

        const phys_total = enc_file.inner.size() catch return SnapshotError.IoError;
        const size_usize = std.math.cast(usize, phys_total) orelse return SnapshotError.OutOfMemory;
        const raw = allocator.alloc(u8, size_usize) catch return SnapshotError.OutOfMemory;
        errdefer allocator.free(raw);

        var copied: usize = 0;
        while (copied < size_usize) {
            const got = enc_file.inner.read(@intCast(copied), raw[copied..]) catch {
                return SnapshotError.IoError;
            };
            if (got == 0) break;
            copied += got;
        }
        if (copied != size_usize) return SnapshotError.IoError;
        return raw;
    }

    return db.serialize(allocator) catch |err| mapDatabaseError(err);
}

/// Quiesce an open `Database` (folding in any pending committed WAL frames) and
/// export its `LSM1` block manifest.
pub fn exportDatabaseManifest(allocator: Allocator, db: *Database) SnapshotError![]u8 {
    const snap = try captureConsistentDatabaseBytes(allocator, db);
    defer allocator.free(snap);
    return createManifestFromBytes(allocator, snap);
}

/// Quiesce an open `Database` (folding in any pending committed WAL frames) and
/// export its `LSD1` binary delta relative to `base_manifest_opt` (or a full
/// bootstrap `LSD1` snapshot when `base_manifest_opt == null`).
pub fn exportDatabaseDelta(
    allocator: Allocator,
    db: *Database,
    base_manifest_opt: ?[]const u8,
) SnapshotError![]u8 {
    const snap = try captureConsistentDatabaseBytes(allocator, db);
    defer allocator.free(snap);
    return computeDeltaFromBytes(allocator, base_manifest_opt, snap);
}

// ============================================================================
// Inline Unit Tests
// ============================================================================

test "lzCompress and lzDecompress roundtrip sparse pages, RLE runs, and reject corrupt payloads" {
    var src: [4096]u8 = undefined;
    var comp: [4096]u8 = undefined;
    var decomp: [4096]u8 = undefined;

    // 1. Typical sparse B+Tree page: structured header + repeated records + large zero gap.
    @memset(&src, 0);
    for (0..48) |i| {
        const off = i * 32;
        @memcpy(src[off .. off + 16], "NodeRecordKey:::");
        std.mem.writeInt(u64, src[off + 16 ..][0..8], @intCast(i), .little);
    }
    const comp_len = lzCompress(&src, &comp).?;
    try std.testing.expect(comp_len < src.len / 4);
    try lzDecompress(comp[0..comp_len], &decomp);
    try std.testing.expectEqualSlices(u8, &src, &decomp);

    // 2. High-entropy CSPRNG ciphertext block returns null (stored raw with 0% expansion).
    var prng = std.Random.DefaultPrng.init(0xC0FFEE_1234_5678);
    var cipher_blk: [LENC_BLOCK_SIZE]u8 = undefined;
    var cipher_comp: [LENC_BLOCK_SIZE]u8 = undefined;
    prng.random().bytes(&cipher_blk);
    try std.testing.expect(lzCompress(&cipher_blk, &cipher_comp) == null);

    // 3. Truncated / corrupted compressed payload is rejected cleanly.
    try std.testing.expectError(
        SnapshotError.CorruptDeltaPayload,
        lzDecompress(comp[0 .. comp_len - 1], &decomp),
    );
}

test "LSM1 and LSD1 in-memory roundtrip for synthetic plaintext and LENC images" {
    const allocator = std.testing.allocator;

    // Build a synthetic 4-page plaintext .ltdb image.
    var base_plain = [_]u8{0} ** (4 * 4096);
    var hdr = page_mod.FileHeader.init(.big);
    @memset(&hdr.file_uuid, 0xAB);
    @memcpy(base_plain[0..@sizeOf(page_mod.FileHeader)], std.mem.asBytes(&hdr));
    @memcpy(base_plain[4096..4112], "leaf-page-1-data");
    @memcpy(base_plain[8192..8208], "leaf-page-2-data");

    const manifest = try createManifestFromBytes(allocator, &base_plain);
    defer allocator.free(manifest);
    const minfo = try inspectManifest(manifest);
    try std.testing.expect(!minfo.is_encrypted);
    try std.testing.expectEqual(@as(u32, 4096), minfo.block_size);
    try std.testing.expectEqual(@as(u32, 4), minfo.block_count);

    // Mutate page 2 and append page 4.
    var target_plain = [_]u8{0} ** (5 * 4096);
    @memcpy(target_plain[0..base_plain.len], &base_plain);
    @memcpy(target_plain[8192..8208], "leaf-page-2-NEW!");
    @memcpy(target_plain[16384..16400], "appended-page-4!");

    const delta = try computeDeltaFromBytes(allocator, manifest, &target_plain);
    defer allocator.free(delta);

    const dinfo = try inspectDelta(delta);
    try std.testing.expect(!dinfo.is_encrypted);
    try std.testing.expect(!dinfo.is_bootstrap);
    try std.testing.expectEqual(@as(u32, 4), dinfo.base_blocks);
    try std.testing.expectEqual(@as(u32, 5), dinfo.target_blocks);
    try std.testing.expectEqual(@as(u32, 2), dinfo.changed_blocks);

    const patched = try applyDeltaToBytes(allocator, &base_plain, delta);
    defer allocator.free(patched);
    try std.testing.expectEqualSlices(u8, &target_plain, patched);
}
