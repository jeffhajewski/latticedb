//! Pure-Zig LZ4 Block Format compressor and bounds-checked decompressor.
//!
//! Implements the standard LZ4 block format (token byte `[lit_len:4][match_len-4:4]`,
//! 255-extended lengths, literal bytes, 16-bit little-endian back-reference offset,
//! and trailing literals rule) with zero external C dependencies.
//!
//! Used by the B+Tree overflow storage layer to transparently compress large
//! values (RAG text, Markdown, JSON, source code, stream payloads) *before*
//! page checksumming, journaling, and `EncryptedVfs` XChaCha20-Poly1305 AEAD
//! encryption — where post-encryption ciphertext has maximum entropy and
//! cannot be compressed by the filesystem.

const std = @import("std");

pub const CompressError = error{
    OutputBufferTooSmall,
};

pub const DecompressError = error{
    CorruptedCompressedData,
};

/// Minimum match length encoded by the LZ4 block format.
const MIN_MATCH: usize = 4;
/// The final 5 bytes of a block are always emitted as literals.
const LAST_LITERALS: usize = 5;
/// No match search begins within the final 12 bytes of input.
const MFLIMIT: usize = 12;
/// Maximum 16-bit back-reference offset.
const MAX_DISTANCE: usize = 65535;
/// Maximum input block size supported by standard LZ4 (~1.97 GiB).
pub const MAX_INPUT_SIZE: usize = 0x7E00_0000;

const HASH_LOG = 12;
const HASH_SIZE = 1 << HASH_LOG; // 4096 entries (16 KiB on stack)

inline fn hash4(src: []const u8, pos: usize) usize {
    const seq = std.mem.readInt(u32, src[pos..][0..4], .little);
    return @intCast((seq *% 2654435761) >> (32 - HASH_LOG));
}

/// Worst-case output buffer length required to compress `input_len` bytes in
/// LZ4 block format, or `null` if `input_len > MAX_INPUT_SIZE`.
pub fn maxCompressedLen(input_len: usize) ?usize {
    if (input_len > MAX_INPUT_SIZE) return null;
    return input_len + (input_len / 255) + 16;
}

fn writeExtendedLen(dst: []u8, pos_in: usize, remaining_in: usize) CompressError!usize {
    var pos = pos_in;
    var rem = remaining_in;
    while (rem >= 255) {
        if (pos >= dst.len) return error.OutputBufferTooSmall;
        dst[pos] = 255;
        pos += 1;
        rem -= 255;
    }
    if (pos >= dst.len) return error.OutputBufferTooSmall;
    dst[pos] = @intCast(rem);
    return pos + 1;
}

fn emitSequence(
    dst: []u8,
    op_in: usize,
    literals: []const u8,
    offset: u16,
    match_len: usize,
) CompressError!usize {
    std.debug.assert(offset > 0);
    std.debug.assert(match_len >= MIN_MATCH);

    var op = op_in;
    if (op >= dst.len) return error.OutputBufferTooSmall;
    const token_pos = op;
    op += 1;

    const lit_len = literals.len;
    const lit_token: u8 = if (lit_len >= 15) 15 else @intCast(lit_len);
    const ml_minus_4 = match_len - MIN_MATCH;
    const ml_token: u8 = if (ml_minus_4 >= 15) 15 else @intCast(ml_minus_4);
    dst[token_pos] = (lit_token << 4) | ml_token;

    if (lit_len >= 15) {
        op = try writeExtendedLen(dst, op, lit_len - 15);
    }

    if (dst.len - op < lit_len + 2) return error.OutputBufferTooSmall;
    if (lit_len > 0) {
        @memcpy(dst[op..][0..lit_len], literals);
        op += lit_len;
    }

    std.mem.writeInt(u16, dst[op..][0..2], offset, .little);
    op += 2;

    if (ml_minus_4 >= 15) {
        op = try writeExtendedLen(dst, op, ml_minus_4 - 15);
    }

    return op;
}

fn emitTrailingLiterals(dst: []u8, op_in: usize, literals: []const u8) CompressError!usize {
    var op = op_in;
    if (op >= dst.len) return error.OutputBufferTooSmall;
    const lit_len = literals.len;
    const lit_token: u8 = if (lit_len >= 15) 15 else @intCast(lit_len);
    dst[op] = lit_token << 4;
    op += 1;

    if (lit_len >= 15) {
        op = try writeExtendedLen(dst, op, lit_len - 15);
    }

    if (dst.len - op < lit_len) return error.OutputBufferTooSmall;
    if (lit_len > 0) {
        @memcpy(dst[op..][0..lit_len], literals);
        op += lit_len;
    }
    return op;
}

/// Compress `src` into `dst` using standard LZ4 block format.
/// Returns the number of compressed bytes written to `dst`.
pub fn compress(src: []const u8, dst: []u8) CompressError!usize {
    if (src.len == 0) return 0;
    if (src.len > MAX_INPUT_SIZE) return error.OutputBufferTooSmall;

    if (src.len < MFLIMIT) {
        return emitTrailingLiterals(dst, 0, src);
    }

    var hash_table = [_]u32{0} ** HASH_SIZE;
    const match_limit = src.len - LAST_LITERALS;
    const mf_limit = src.len - MFLIMIT;

    var anchor: usize = 0;
    var ip: usize = 0;
    var forward_ip: usize = 0;
    var op: usize = 0;

    outer: while (true) {
        var ref: usize = 0;
        var step_attempts: usize = 0;

        // Find next 4-byte match within the 64 KiB sliding window, accelerating
        // step stride over incompressible runs.
        while (true) {
            ip = forward_ip;
            const step = 1 + (step_attempts >> 5);
            step_attempts += 1;
            if (ip > mf_limit) break :outer;
            forward_ip = ip + step;

            const h = hash4(src, ip);
            ref = hash_table[h];
            hash_table[h] = @intCast(ip);

            const distance = ip - ref;
            if (distance > 0 and distance <= MAX_DISTANCE and
                std.mem.readInt(u32, src[ref..][0..4], .little) ==
                    std.mem.readInt(u32, src[ip..][0..4], .little))
            {
                break;
            }
        }

        // Extend match backward into pending literals when possible.
        while (ip > anchor and ref > 0 and src[ip - 1] == src[ref - 1]) {
            ip -= 1;
            ref -= 1;
        }

        // Extend match forward 8 bytes at a time up to match_limit.
        var match_len: usize = MIN_MATCH;
        while (ip + match_len + 8 <= match_limit and
            std.mem.readInt(u64, src[ref + match_len ..][0..8], .little) ==
                std.mem.readInt(u64, src[ip + match_len ..][0..8], .little))
        {
            match_len += 8;
        }
        while (ip + match_len < match_limit and src[ref + match_len] == src[ip + match_len]) {
            match_len += 1;
        }

        const offset: u16 = @intCast(ip - ref);
        op = try emitSequence(dst, op, src[anchor..ip], offset, match_len);

        ip += match_len;
        anchor = ip;
        if (ip > mf_limit) break;

        // Seed intermediate position near the match boundary for better ratio.
        hash_table[hash4(src, ip - 2)] = @intCast(ip - 2);
        forward_ip = ip;
    }

    return emitTrailingLiterals(dst, op, src[anchor..]);
}

/// Decompress an LZ4 block from `src` into `dst`, returning the number of
/// decompressed bytes written.
///
/// Every read, write, length varint, and back-reference offset is strictly
/// bounds-checked so corrupted or adversarial bytes never panic or access
/// out-of-bounds memory.
pub fn decompress(src: []const u8, dst: []u8) DecompressError!usize {
    if (src.len == 0) return 0;

    var ip: usize = 0;
    var op: usize = 0;

    while (true) {
        if (ip >= src.len) return error.CorruptedCompressedData;
        const token = src[ip];
        ip += 1;

        // 1. Decode literal length.
        var lit_len: usize = token >> 4;
        if (lit_len == 15) {
            while (true) {
                if (ip >= src.len) return error.CorruptedCompressedData;
                const extra = src[ip];
                ip += 1;
                lit_len = std.math.add(usize, lit_len, extra) catch return error.CorruptedCompressedData;
                if (extra != 255) break;
            }
        }

        // 2. Copy literals.
        const lit_end_ip = std.math.add(usize, ip, lit_len) catch return error.CorruptedCompressedData;
        if (lit_end_ip > src.len) return error.CorruptedCompressedData;
        const lit_end_op = std.math.add(usize, op, lit_len) catch return error.CorruptedCompressedData;
        if (lit_end_op > dst.len) return error.CorruptedCompressedData;

        if (lit_len > 0) {
            @memcpy(dst[op..lit_end_op], src[ip..lit_end_ip]);
        }
        ip = lit_end_ip;
        op = lit_end_op;

        // The final sequence in a valid LZ4 block always terminates immediately after literals.
        if (ip == src.len) return op;

        // 3. Decode 16-bit little-endian match offset.
        if (src.len - ip < 2) return error.CorruptedCompressedData;
        const offset: usize = std.mem.readInt(u16, src[ip..][0..2], .little);
        ip += 2;
        if (offset == 0 or offset > op) return error.CorruptedCompressedData;

        // 4. Decode match length.
        var match_len: usize = token & 0x0F;
        if (match_len == 15) {
            while (true) {
                if (ip >= src.len) return error.CorruptedCompressedData;
                const extra = src[ip];
                ip += 1;
                match_len = std.math.add(usize, match_len, extra) catch return error.CorruptedCompressedData;
                if (extra != 255) break;
            }
        }
        match_len = std.math.add(usize, match_len, MIN_MATCH) catch return error.CorruptedCompressedData;

        // 5. Copy match (handling RLE and overlapping Periodic copies safely).
        const match_end_op = std.math.add(usize, op, match_len) catch return error.CorruptedCompressedData;
        if (match_end_op > dst.len) return error.CorruptedCompressedData;

        const match_pos = op - offset;
        if (offset >= match_len) {
            @memcpy(dst[op..match_end_op], dst[match_pos..][0..match_len]);
        } else if (offset == 1) {
            @memset(dst[op..match_end_op], dst[match_pos]);
        } else {
            var k: usize = 0;
            while (k < match_len) : (k += 1) {
                dst[op + k] = dst[match_pos + k];
            }
        }
        op = match_end_op;
    }
}

// ============================================================================
// Tests
// ============================================================================

test "lz4 empty and boundary lengths round-trip" {
    const allocator = std.testing.allocator;

    var empty_dst: [16]u8 = undefined;
    try std.testing.expectEqual(@as(usize, 0), try compress("", &empty_dst));
    try std.testing.expectEqual(@as(usize, 0), try decompress("", &empty_dst));

    const lengths = [_]usize{
        1,    2,     3,     4,     5,   11,  12,  13,  14,  15,   16,   31,
        32,   64,    127,   128,   254, 255, 256, 270, 512, 4095, 4096, 4097,
        8192, 65535, 65536, 70000,
    };
    for (lengths) |len| {
        const src = try allocator.alloc(u8, len);
        defer allocator.free(src);
        for (src, 0..) |*b, i| {
            b.* = @intCast((i % 29) + 'a');
        }

        const comp_cap = maxCompressedLen(len).?;
        const comp = try allocator.alloc(u8, comp_cap);
        defer allocator.free(comp);
        const comp_len = try compress(src, comp);

        const decomp = try allocator.alloc(u8, len);
        defer allocator.free(decomp);
        const out_len = try decompress(comp[0..comp_len], decomp);
        try std.testing.expectEqual(len, out_len);
        try std.testing.expectEqualSlices(u8, src, decomp);
    }
}

test "lz4 wire format vector and overlapping RLE match decoding" {
    // Hand-crafted standard LZ4 block:
    // Sequence 1: 4 literals "ABCD", match offset=4, match_len=12 (token = (4<<4) | (12-4) = 0x48)
    // Sequence 2 (trailing): 5 literals "XYZ!\n" (token = 5<<4 = 0x50)
    const wire = [_]u8{
        0x48, 'A', 'B', 'C', 'D', 0x04, 0x00,
        0x50, 'X', 'Y', 'Z', '!', '\n',
    };
    var out: [32]u8 = undefined;
    const n = try decompress(&wire, &out);
    try std.testing.expectEqualStrings("ABCDABCDABCDABCDXYZ!\n", out[0..n]);

    // Single-byte RLE overlap (offset = 1, match_len = 20, trailing 5 literals)
    const rle_wire = [_]u8{
        0x1F, '#', 0x01, 0x00, 0x01, // 1 literal '#', offset=1, match_len = 15 + 1 + 4 = 20
        0x50, 'E', 'N',  'D',  '.',
        '\n',
    };
    const rle_n = try decompress(&rle_wire, &out);
    try std.testing.expectEqualStrings("#####################END.\n", out[0..rle_n]);
}

test "lz4 compresses Markdown, Zig code, and JSON while handling incompressible random data" {
    const allocator = std.testing.allocator;

    var doc: std.ArrayListUnmanaged(u8) = .empty;
    defer doc.deinit(allocator);
    for (0..120) |i| {
        var line_buf: [256]u8 = undefined;
        const snippet = try std.fmt.bufPrint(
            &line_buf,
            "## Section {d}\n```zig\npub fn fetchNode(db: *Database, id: u64) !Node {{ return try db.getNode(id); }}\n```\n{{\"chunk_id\":{d},\"source\":\"rag_guide.md\",\"tokens\":128}}\n",
            .{ i, i },
        );
        try doc.appendSlice(allocator, snippet);
    }

    const comp_buf = try allocator.alloc(u8, maxCompressedLen(doc.items.len).?);
    defer allocator.free(comp_buf);
    const comp_len = try compress(doc.items, comp_buf);
    // Structured Markdown + code + JSON should compress by >3.5x.
    try std.testing.expect(comp_len * 3 < doc.items.len);

    const restored = try allocator.alloc(u8, doc.items.len);
    defer allocator.free(restored);
    const restored_len = try decompress(comp_buf[0..comp_len], restored);
    try std.testing.expectEqual(doc.items.len, restored_len);
    try std.testing.expectEqualSlices(u8, doc.items, restored);

    // Random incompressible data must round-trip cleanly within maxCompressedLen.
    var prng = std.Random.DefaultPrng.init(0xD1CE_BEEF);
    const rnd = try allocator.alloc(u8, 16384);
    defer allocator.free(rnd);
    prng.random().bytes(rnd);

    const rnd_comp = try allocator.alloc(u8, maxCompressedLen(rnd.len).?);
    defer allocator.free(rnd_comp);
    const rnd_comp_len = try compress(rnd, rnd_comp);

    // Undersized output buffer during compress returns OutputBufferTooSmall cleanly.
    try std.testing.expectError(error.OutputBufferTooSmall, compress(rnd, rnd_comp[0 .. rnd.len / 2]));

    const rnd_out = try allocator.alloc(u8, rnd.len);
    defer allocator.free(rnd_out);
    try std.testing.expectEqual(rnd.len, try decompress(rnd_comp[0..rnd_comp_len], rnd_out));
    try std.testing.expectEqualSlices(u8, rnd, rnd_out);
}

test "lz4 decompressor rejects malformed, truncated, zero-offset, and overflowing inputs" {
    var dst: [256]u8 = undefined;

    // Zero offset is illegal.
    try std.testing.expectError(
        error.CorruptedCompressedData,
        decompress(&[_]u8{ 0x10, 'A', 0x00, 0x00, 0x10, 'B' }, &dst),
    );
    // Offset larger than output produced so far is illegal.
    try std.testing.expectError(
        error.CorruptedCompressedData,
        decompress(&[_]u8{ 0x10, 'A', 0x02, 0x00, 0x10, 'B' }, &dst),
    );
    // Truncated 16-bit offset (only 1 byte after literals).
    try std.testing.expectError(
        error.CorruptedCompressedData,
        decompress(&[_]u8{ 0x10, 'A', 0x01 }, &dst),
    );
    // Block truncated immediately after match with no trailing literals sequence.
    try std.testing.expectError(
        error.CorruptedCompressedData,
        decompress(&[_]u8{ 0x40, 'A', 'B', 'C', 'D', 0x04, 0x00 }, &dst),
    );
    // Unterminated 0xFF literal length varint stream.
    try std.testing.expectError(
        error.CorruptedCompressedData,
        decompress(&([_]u8{0xF0} ++ [_]u8{0xFF} ** 40), &dst),
    );
    // Destination buffer smaller than decompressed output.
    var tiny: [4]u8 = undefined;
    try std.testing.expectError(
        error.CorruptedCompressedData,
        decompress(&[_]u8{ 0x50, 'H', 'e', 'l', 'l', 'o' }, &tiny),
    );

    // Fuzz 5,000 random & mutated byte streams against small and medium buffers:
    // decompress must either return a valid in-bounds length or CorruptedCompressedData.
    var prng = std.Random.DefaultPrng.init(0xF022_1234);
    const r = prng.random();
    var fuzz_in: [128]u8 = undefined;
    for (0..5000) |_| {
        const in_len = r.uintLessThan(usize, fuzz_in.len + 1);
        r.bytes(fuzz_in[0..in_len]);
        const out_cap = r.uintLessThan(usize, dst.len + 1);
        if (decompress(fuzz_in[0..in_len], dst[0..out_cap])) |written| {
            try std.testing.expect(written <= out_cap);
        } else |err| {
            try std.testing.expectEqual(error.CorruptedCompressedData, err);
        }
    }
}
