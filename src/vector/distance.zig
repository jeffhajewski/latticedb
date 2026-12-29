//! SIMD-Optimized Distance Functions
//!
//! Vectorized implementations of distance metrics for vector search.
//! Uses Zig's @Vector for portable SIMD across architectures.
//!
//! Performance: ~4-8x speedup over scalar implementations for typical
//! embedding dimensions (384, 768, 1536).

const std = @import("std");

/// SIMD vector width - 8 floats for AVX-256 compatibility
/// Also works well on ARM NEON (128-bit, processes as 2x4)
const SIMD_WIDTH = 8;
const SimdF32 = @Vector(SIMD_WIDTH, f32);

/// Compute Euclidean distance (L2) between two vectors using SIMD
/// Returns: sqrt(sum((a[i] - b[i])^2))
pub fn euclideanDistance(a: []const f32, b: []const f32) f32 {
    std.debug.assert(a.len == b.len);
    return @sqrt(euclideanDistanceSquared(a, b));
}

/// Floats one unrolled step of a single-vector kernel covers: four SIMD
/// vectors, each summed into its own accumulator. One accumulator makes every
/// step wait for the previous step's add; four independent chains let the
/// adds overlap.
const UNROLL = 4 * SIMD_WIDTH;

inline fn load(x: []const f32, i: usize) SimdF32 {
    return x[i..][0..SIMD_WIDTH].*;
}

/// Compute squared Euclidean distance (avoids sqrt for comparisons)
/// Returns: sum((a[i] - b[i])^2)
pub fn euclideanDistanceSquared(a: []const f32, b: []const f32) f32 {
    std.debug.assert(a.len == b.len);

    const len = a.len;
    var acc = [4]SimdF32{ @splat(0.0), @splat(0.0), @splat(0.0), @splat(0.0) };

    var i: usize = 0;
    while (i + UNROLL <= len) : (i += UNROLL) {
        inline for (0..4) |j| {
            const diff = load(a, i + j * SIMD_WIDTH) - load(b, i + j * SIMD_WIDTH);
            acc[j] += diff * diff;
        }
    }
    while (i + SIMD_WIDTH <= len) : (i += SIMD_WIDTH) {
        const diff = load(a, i) - load(b, i);
        acc[0] += diff * diff;
    }

    var sum = @reduce(.Add, (acc[0] + acc[1]) + (acc[2] + acc[3]));

    // Scalar remainder
    while (i < len) : (i += 1) {
        const diff = a[i] - b[i];
        sum += diff * diff;
    }

    return sum;
}

/// Compute cosine distance between two vectors using SIMD
/// Returns: 1 - (a · b) / (||a|| * ||b||)
/// Range: [0, 2] where 0 = identical, 1 = orthogonal, 2 = opposite
pub fn cosineDistance(a: []const f32, b: []const f32) f32 {
    std.debug.assert(a.len == b.len);

    const len = a.len;
    var dot_acc = [4]SimdF32{ @splat(0.0), @splat(0.0), @splat(0.0), @splat(0.0) };
    var na_acc = [4]SimdF32{ @splat(0.0), @splat(0.0), @splat(0.0), @splat(0.0) };
    var nb_acc = [4]SimdF32{ @splat(0.0), @splat(0.0), @splat(0.0), @splat(0.0) };

    // 4-way unrolled SIMD loop - compute dot product and norms simultaneously
    var i: usize = 0;
    while (i + UNROLL <= len) : (i += UNROLL) {
        inline for (0..4) |j| {
            const va = load(a, i + j * SIMD_WIDTH);
            const vb = load(b, i + j * SIMD_WIDTH);
            dot_acc[j] += va * vb;
            na_acc[j] += va * va;
            nb_acc[j] += vb * vb;
        }
    }
    while (i + SIMD_WIDTH <= len) : (i += SIMD_WIDTH) {
        const va = load(a, i);
        const vb = load(b, i);
        dot_acc[0] += va * vb;
        na_acc[0] += va * va;
        nb_acc[0] += vb * vb;
    }

    // Horizontal sums
    var dot = @reduce(.Add, (dot_acc[0] + dot_acc[1]) + (dot_acc[2] + dot_acc[3]));
    var norm_a = @reduce(.Add, (na_acc[0] + na_acc[1]) + (na_acc[2] + na_acc[3]));
    var norm_b = @reduce(.Add, (nb_acc[0] + nb_acc[1]) + (nb_acc[2] + nb_acc[3]));

    // Scalar remainder
    while (i < len) : (i += 1) {
        dot += a[i] * b[i];
        norm_a += a[i] * a[i];
        norm_b += b[i] * b[i];
    }

    const denom = @sqrt(norm_a) * @sqrt(norm_b);
    if (denom == 0.0) return 0.0;

    // Clamp to handle floating point errors
    const similarity = std.math.clamp(dot / denom, -1.0, 1.0);
    return 1.0 - similarity;
}

/// Compute inner product distance (negative dot product)
/// Returns: -sum(a[i] * b[i])
/// Note: For normalized vectors, this is equivalent to cosine distance
///
/// Subtracted from zero rather than negated: orthogonal vectors have a dot
/// product of +0, which negation turns into -0, printed as "-0.0".
pub fn innerProductDistance(a: []const f32, b: []const f32) f32 {
    return 0.0 - dotProduct(a, b);
}

/// Compute dot product using SIMD
/// Returns: sum(a[i] * b[i])
pub fn dotProduct(a: []const f32, b: []const f32) f32 {
    std.debug.assert(a.len == b.len);

    const len = a.len;
    var acc = [4]SimdF32{ @splat(0.0), @splat(0.0), @splat(0.0), @splat(0.0) };

    var i: usize = 0;
    while (i + UNROLL <= len) : (i += UNROLL) {
        inline for (0..4) |j| {
            acc[j] += load(a, i + j * SIMD_WIDTH) * load(b, i + j * SIMD_WIDTH);
        }
    }
    while (i + SIMD_WIDTH <= len) : (i += SIMD_WIDTH) {
        acc[0] += load(a, i) * load(b, i);
    }

    var dot = @reduce(.Add, (acc[0] + acc[1]) + (acc[2] + acc[3]));

    while (i < len) : (i += 1) {
        dot += a[i] * b[i];
    }

    return dot;
}

/// Compute L2 norm (magnitude) of a vector using SIMD
/// Returns: sqrt(sum(a[i]^2))
pub fn norm(a: []const f32) f32 {
    const len = a.len;
    var acc = [4]SimdF32{ @splat(0.0), @splat(0.0), @splat(0.0), @splat(0.0) };

    var i: usize = 0;
    while (i + UNROLL <= len) : (i += UNROLL) {
        inline for (0..4) |j| {
            const va = load(a, i + j * SIMD_WIDTH);
            acc[j] += va * va;
        }
    }
    while (i + SIMD_WIDTH <= len) : (i += SIMD_WIDTH) {
        const va = load(a, i);
        acc[0] += va * va;
    }

    var sum = @reduce(.Add, (acc[0] + acc[1]) + (acc[2] + acc[3]));

    while (i < len) : (i += 1) {
        sum += a[i] * a[i];
    }

    return @sqrt(sum);
}

/// Normalize a vector in-place using SIMD
/// After normalization: ||a|| = 1
pub fn normalize(a: []f32) void {
    const n = norm(a);
    if (n == 0.0) return;

    const len = a.len;
    const simd_len = len - (len % SIMD_WIDTH);
    const inv_norm: SimdF32 = @splat(1.0 / n);

    var i: usize = 0;
    while (i < simd_len) : (i += SIMD_WIDTH) {
        const va: SimdF32 = a[i..][0..SIMD_WIDTH].*;
        const normalized = va * inv_norm;
        a[i..][0..SIMD_WIDTH].* = normalized;
    }

    const inv_norm_scalar = 1.0 / n;
    while (i < len) : (i += 1) {
        a[i] *= inv_norm_scalar;
    }
}

// ============================================================================
// Batch Distance Functions (4-way interleaved)
// ============================================================================

/// Compute dot product of query against 4 target vectors simultaneously.
/// Loads each query chunk once and reuses across 4 targets — saves 3/4 of
/// query memory loads vs 4 individual dotProduct calls.
pub fn dotProductBatch4(
    query: []const f32,
    v0: []const f32,
    v1: []const f32,
    v2: []const f32,
    v3: []const f32,
) [4]f32 {
    std.debug.assert(query.len == v0.len);
    std.debug.assert(query.len == v1.len);
    std.debug.assert(query.len == v2.len);
    std.debug.assert(query.len == v3.len);

    const len = query.len;
    const simd_len = len - (len % SIMD_WIDTH);

    var dot0: SimdF32 = @splat(0.0);
    var dot1: SimdF32 = @splat(0.0);
    var dot2: SimdF32 = @splat(0.0);
    var dot3: SimdF32 = @splat(0.0);

    var i: usize = 0;
    while (i < simd_len) : (i += SIMD_WIDTH) {
        const vq: SimdF32 = query[i..][0..SIMD_WIDTH].*;
        dot0 += vq * @as(SimdF32, v0[i..][0..SIMD_WIDTH].*);
        dot1 += vq * @as(SimdF32, v1[i..][0..SIMD_WIDTH].*);
        dot2 += vq * @as(SimdF32, v2[i..][0..SIMD_WIDTH].*);
        dot3 += vq * @as(SimdF32, v3[i..][0..SIMD_WIDTH].*);
    }

    var result = [4]f32{
        @reduce(.Add, dot0),
        @reduce(.Add, dot1),
        @reduce(.Add, dot2),
        @reduce(.Add, dot3),
    };

    // Scalar remainder
    while (i < len) : (i += 1) {
        result[0] += query[i] * v0[i];
        result[1] += query[i] * v1[i];
        result[2] += query[i] * v2[i];
        result[3] += query[i] * v3[i];
    }

    return result;
}

/// Compute squared Euclidean distance of query against 4 target vectors simultaneously.
pub fn euclideanDistanceSquaredBatch4(
    query: []const f32,
    v0: []const f32,
    v1: []const f32,
    v2: []const f32,
    v3: []const f32,
) [4]f32 {
    std.debug.assert(query.len == v0.len);
    std.debug.assert(query.len == v1.len);
    std.debug.assert(query.len == v2.len);
    std.debug.assert(query.len == v3.len);

    const len = query.len;
    const simd_len = len - (len % SIMD_WIDTH);

    var sum0: SimdF32 = @splat(0.0);
    var sum1: SimdF32 = @splat(0.0);
    var sum2: SimdF32 = @splat(0.0);
    var sum3: SimdF32 = @splat(0.0);

    var i: usize = 0;
    while (i < simd_len) : (i += SIMD_WIDTH) {
        const vq: SimdF32 = query[i..][0..SIMD_WIDTH].*;
        const d0 = vq - @as(SimdF32, v0[i..][0..SIMD_WIDTH].*);
        const d1 = vq - @as(SimdF32, v1[i..][0..SIMD_WIDTH].*);
        const d2 = vq - @as(SimdF32, v2[i..][0..SIMD_WIDTH].*);
        const d3 = vq - @as(SimdF32, v3[i..][0..SIMD_WIDTH].*);
        sum0 += d0 * d0;
        sum1 += d1 * d1;
        sum2 += d2 * d2;
        sum3 += d3 * d3;
    }

    var result = [4]f32{
        @reduce(.Add, sum0),
        @reduce(.Add, sum1),
        @reduce(.Add, sum2),
        @reduce(.Add, sum3),
    };

    // Scalar remainder
    while (i < len) : (i += 1) {
        const d0 = query[i] - v0[i];
        const d1 = query[i] - v1[i];
        const d2 = query[i] - v2[i];
        const d3 = query[i] - v3[i];
        result[0] += d0 * d0;
        result[1] += d1 * d1;
        result[2] += d2 * d2;
        result[3] += d3 * d3;
    }

    return result;
}

/// Compute inner product distance (negative dot product) of query against 4 targets.
pub fn innerProductDistanceBatch4(
    query: []const f32,
    v0: []const f32,
    v1: []const f32,
    v2: []const f32,
    v3: []const f32,
) [4]f32 {
    const dots = dotProductBatch4(query, v0, v1, v2, v3);
    // As in innerProductDistance: zero minus, so that orthogonal is +0.
    return .{ 0.0 - dots[0], 0.0 - dots[1], 0.0 - dots[2], 0.0 - dots[3] };
}

// ============================================================================
// SQ8 (8-bit Scalar Quantization) Kernels & Analytical Error Bounds
// ============================================================================

const SimdU8 = @Vector(SIMD_WIDTH, u8);

/// Distance metric tag for SQ8 quantization and distance evaluation.
pub const Sq8Metric = enum(u8) {
    euclidean = 0,
    cosine = 1,
    inner_product = 2,
};

/// Per-vector 16-byte quantization metadata stored inline before `u8` codes.
///
/// Reconstruction: `u_tilde[i] = offset + scale * @as(f32, codes[i])`.
/// For `.cosine`, `u` is L2-normalized before quantization and `(offset, scale)`
/// are scaled so `||u_tilde||_2 == 1`, reducing Cosine distance to a single
/// dot product against a normalized query vector.
pub const Sq8Meta = extern struct {
    offset: f32,
    scale: f32,
    /// Conservative upper bound on `||u - u_tilde||_2` (including float SIMD
    /// summation slack), enabling exact `±ε` threshold pruning without false
    /// positives or false negatives.
    l2_err: f32,
    flags: u32 = 0,

    pub const SIZE: usize = 16;
    pub const FLAG_ZERO_VECTOR: u32 = 1 << 0;

    pub fn read(bytes: []const u8) Sq8Meta {
        std.debug.assert(bytes.len >= SIZE);
        return .{
            .offset = @bitCast(std.mem.readInt(u32, bytes[0..4], .little)),
            .scale = @bitCast(std.mem.readInt(u32, bytes[4..8], .little)),
            .l2_err = @bitCast(std.mem.readInt(u32, bytes[8..12], .little)),
            .flags = std.mem.readInt(u32, bytes[12..16], .little),
        };
    }

    pub fn write(self: Sq8Meta, bytes: []u8) void {
        std.debug.assert(bytes.len >= SIZE);
        std.mem.writeInt(u32, bytes[0..4], @bitCast(self.offset), .little);
        std.mem.writeInt(u32, bytes[4..8], @bitCast(self.scale), .little);
        std.mem.writeInt(u32, bytes[8..12], @bitCast(self.l2_err), .little);
        std.mem.writeInt(u32, bytes[12..16], self.flags, .little);
    }
};

/// Precomputed query state for evaluating distances against many SQ8 vectors.
pub const PreparedSq8Query = struct {
    metric: Sq8Metric,
    /// Normalized query for `.cosine`, raw query for `.euclidean` / `.inner_product`.
    q_eff: []const f32,
    /// Sum of all elements in `q_eff` (`offset * q_sum + scale * dot(q_eff, codes)`).
    q_sum: f32,
    /// L2 norm of `q_eff` (1.0 for non-zero `.cosine`).
    q_norm: f32,
    /// True when the input query has zero L2 norm.
    is_zero: bool,

    /// Prepare a query vector for repeated SQ8 evaluations.
    /// When `metric == .cosine`, `scratch_norm_buf` must have length `>= query.len`
    /// to hold the normalized query coordinates without mutating `query`.
    pub fn init(metric: Sq8Metric, query: []const f32, scratch_norm_buf: []f32) PreparedSq8Query {
        if (query.len == 0) {
            return .{
                .metric = metric,
                .q_eff = query,
                .q_sum = 0.0,
                .q_norm = 0.0,
                .is_zero = true,
            };
        }

        const raw_norm = norm(query);
        if (!std.math.isFinite(raw_norm) or raw_norm == 0.0) {
            return .{
                .metric = metric,
                .q_eff = query,
                .q_sum = sumElements(query),
                .q_norm = raw_norm,
                .is_zero = raw_norm == 0.0,
            };
        }

        if (metric == .cosine) {
            std.debug.assert(scratch_norm_buf.len >= query.len);
            const buf = scratch_norm_buf[0..query.len];
            @memcpy(buf, query);
            normalize(buf);
            return .{
                .metric = .cosine,
                .q_eff = buf,
                .q_sum = sumElements(buf),
                .q_norm = 1.0,
                .is_zero = false,
            };
        }

        return .{
            .metric = metric,
            .q_eff = query,
            .q_sum = sumElements(query),
            .q_norm = raw_norm,
            .is_zero = false,
        };
    }
};

fn sumElements(x: []const f32) f32 {
    const len = x.len;
    var acc = [4]SimdF32{ @splat(0.0), @splat(0.0), @splat(0.0), @splat(0.0) };
    var i: usize = 0;
    while (i + UNROLL <= len) : (i += UNROLL) {
        inline for (0..4) |j| {
            acc[j] += load(x, i + j * SIMD_WIDTH);
        }
    }
    while (i + SIMD_WIDTH <= len) : (i += SIMD_WIDTH) {
        acc[0] += load(x, i);
    }
    var s = @reduce(.Add, (acc[0] + acc[1]) + (acc[2] + acc[3]));
    while (i < len) : (i += 1) {
        s += x[i];
    }
    return s;
}

inline fn loadU8AsF32(codes: []const u8, i: usize) SimdF32 {
    const raw: SimdU8 = codes[i..][0..SIMD_WIDTH].*;
    return @floatFromInt(raw);
}

/// Quantize an `f32` vector into 8-bit unsigned codes + 16-byte `Sq8Meta`
/// without heap allocation.
pub fn quantizeSq8(metric: Sq8Metric, vector: []const f32, out_codes: []u8) Sq8Meta {
    std.debug.assert(vector.len == out_codes.len);
    const len = vector.len;
    if (len == 0) {
        return .{ .offset = 0.0, .scale = 0.0, .l2_err = 0.0, .flags = Sq8Meta.FLAG_ZERO_VECTOR };
    }

    // Check finiteness and compute effective input scaling (unit norm for cosine).
    var inv_norm: f32 = 1.0;
    if (metric == .cosine) {
        const v_norm = norm(vector);
        if (!std.math.isFinite(v_norm)) {
            @memset(out_codes, 0);
            return .{ .offset = 0.0, .scale = 0.0, .l2_err = std.math.inf(f32), .flags = 0 };
        }
        if (v_norm == 0.0) {
            @memset(out_codes, 0);
            return .{ .offset = 0.0, .scale = 0.0, .l2_err = 0.0, .flags = Sq8Meta.FLAG_ZERO_VECTOR };
        }
        inv_norm = 1.0 / v_norm;
    }

    var min_val: f32 = std.math.inf(f32);
    var max_val: f32 = -std.math.inf(f32);
    var max_abs: f32 = 0.0;
    for (vector) |raw_v| {
        const v = raw_v * inv_norm;
        if (!std.math.isFinite(v)) {
            @memset(out_codes, 0);
            return .{ .offset = 0.0, .scale = 0.0, .l2_err = std.math.inf(f32), .flags = 0 };
        }
        if (v < min_val) min_val = v;
        if (v > max_val) max_val = v;
        const av = @abs(v);
        if (av > max_abs) max_abs = av;
    }

    const span = max_val - min_val;
    var offset: f32 = min_val;
    var scale: f32 = 0.0;

    if (!std.math.isFinite(span)) {
        // Extreme range (> f32 max): center at 0 and scale across [-max_abs, max_abs].
        offset = -max_abs;
        scale = (max_abs / 255.0) * 2.0;
        const inv_half = if (max_abs > 0.0) 127.5 / max_abs else 0.0;
        for (vector, 0..) |raw_v, idx| {
            const v = raw_v * inv_norm;
            const q = std.math.clamp(v * inv_half + 127.5, 0.0, 255.0);
            out_codes[idx] = @intFromFloat(@round(q));
        }
    } else if (span == 0.0) {
        @memset(out_codes, 0);
    } else {
        scale = span / 255.0;
        const inv_scale = 255.0 / span;
        for (vector, 0..) |raw_v, idx| {
            const v = raw_v * inv_norm;
            const q = std.math.clamp((v - offset) * inv_scale, 0.0, 255.0);
            out_codes[idx] = @intFromFloat(@round(q));
        }
    }

    // For cosine, fold 1 / ||u_tilde||_2 directly into (offset, scale) so the
    // reconstructed vector has exact unit norm and needs no runtime norm/sqrt.
    if (metric == .cosine) {
        var tilde_norm_sq: f64 = 0.0;
        for (out_codes) |code| {
            const rec: f64 = @as(f64, offset) + @as(f64, scale) * @as(f64, @floatFromInt(code));
            tilde_norm_sq += rec * rec;
        }
        if (tilde_norm_sq > 0.0) {
            const inv_tilde_norm: f32 = @floatCast(1.0 / @sqrt(tilde_norm_sq));
            offset *= inv_tilde_norm;
            scale *= inv_tilde_norm;
        }
    }

    // Measure exact L2 reconstruction error ||u - u_tilde||_2 in f64 plus a
    // conservative f32 SIMD reassociation margin.
    var err_sq: f64 = 0.0;
    var norm_sq: f64 = 0.0;
    for (vector, out_codes) |raw_v, code| {
        const u: f64 = @as(f64, raw_v) * @as(f64, inv_norm);
        const u_tilde: f64 = @as(f64, offset) + @as(f64, scale) * @as(f64, @floatFromInt(code));
        const diff = u - u_tilde;
        err_sq += diff * diff;
        norm_sq += u * u;
    }
    const u_norm: f32 = @floatCast(@sqrt(norm_sq));
    const simd_slack: f32 = @as(f32, @floatFromInt(len)) * 5.0e-7 * @max(u_norm, 1.0) + 2.0e-5;
    const l2_err: f32 = @as(f32, @floatCast(@sqrt(err_sq))) * 1.001 + simd_slack;

    return .{
        .offset = offset,
        .scale = scale,
        .l2_err = l2_err,
        .flags = if (u_norm == 0.0) Sq8Meta.FLAG_ZERO_VECTOR else 0,
    };
}

/// Reconstruct an approximate `f32` vector from an `Sq8Meta` header and `u8`
/// quantized codes (`out[i] = offset + scale * @as(f32, codes[i])`).
pub fn dequantizeSq8(meta: Sq8Meta, codes: []const u8, out: []f32) void {
    std.debug.assert(codes.len == out.len);
    if ((meta.flags & Sq8Meta.FLAG_ZERO_VECTOR) != 0) {
        @memset(out, 0.0);
        return;
    }

    const len = codes.len;
    const v_off: SimdF32 = @splat(meta.offset);
    const v_scale: SimdF32 = @splat(meta.scale);

    var i: usize = 0;
    while (i + UNROLL <= len) : (i += UNROLL) {
        inline for (0..4) |j| {
            const at = i + j * SIMD_WIDTH;
            out[at..][0..SIMD_WIDTH].* = v_off + v_scale * loadU8AsF32(codes, at);
        }
    }
    while (i + SIMD_WIDTH <= len) : (i += SIMD_WIDTH) {
        out[i..][0..SIMD_WIDTH].* = v_off + v_scale * loadU8AsF32(codes, i);
    }
    while (i < len) : (i += 1) {
        out[i] = meta.offset + meta.scale * @as(f32, @floatFromInt(codes[i]));
    }
}

/// SIMD dot product between an `f32` query slice and `u8` quantized codes:
/// `sum_i query[i] * @as(f32, codes[i])`.
pub fn dotU8F32(query: []const f32, codes: []const u8) f32 {
    std.debug.assert(query.len == codes.len);
    const len = query.len;
    var acc = [4]SimdF32{ @splat(0.0), @splat(0.0), @splat(0.0), @splat(0.0) };

    var i: usize = 0;
    while (i + UNROLL <= len) : (i += UNROLL) {
        inline for (0..4) |j| {
            const at = i + j * SIMD_WIDTH;
            acc[j] += load(query, at) * loadU8AsF32(codes, at);
        }
    }
    while (i + SIMD_WIDTH <= len) : (i += SIMD_WIDTH) {
        acc[0] += load(query, i) * loadU8AsF32(codes, i);
    }

    var sum = @reduce(.Add, (acc[0] + acc[1]) + (acc[2] + acc[3]));
    while (i < len) : (i += 1) {
        sum += query[i] * @as(f32, @floatFromInt(codes[i]));
    }
    return sum;
}

/// 4-way batch SIMD dot product between one `f32` query and four `u8` targets.
pub fn dotU8F32Batch4(
    query: []const f32,
    c0: []const u8,
    c1: []const u8,
    c2: []const u8,
    c3: []const u8,
) [4]f32 {
    std.debug.assert(query.len == c0.len);
    std.debug.assert(query.len == c1.len);
    std.debug.assert(query.len == c2.len);
    std.debug.assert(query.len == c3.len);

    const len = query.len;
    const simd_len = len - (len % SIMD_WIDTH);

    var d0: SimdF32 = @splat(0.0);
    var d1: SimdF32 = @splat(0.0);
    var d2: SimdF32 = @splat(0.0);
    var d3: SimdF32 = @splat(0.0);

    var i: usize = 0;
    while (i < simd_len) : (i += SIMD_WIDTH) {
        const vq = load(query, i);
        d0 += vq * loadU8AsF32(c0, i);
        d1 += vq * loadU8AsF32(c1, i);
        d2 += vq * loadU8AsF32(c2, i);
        d3 += vq * loadU8AsF32(c3, i);
    }

    var res = [4]f32{
        @reduce(.Add, d0),
        @reduce(.Add, d1),
        @reduce(.Add, d2),
        @reduce(.Add, d3),
    };

    while (i < len) : (i += 1) {
        const q = query[i];
        res[0] += q * @as(f32, @floatFromInt(c0[i]));
        res[1] += q * @as(f32, @floatFromInt(c1[i]));
        res[2] += q * @as(f32, @floatFromInt(c2[i]));
        res[3] += q * @as(f32, @floatFromInt(c3[i]));
    }
    return res;
}

/// SIMD squared Euclidean distance between an `f32` query and an SQ8 vector.
pub fn euclideanSqU8F32(query: []const f32, offset: f32, scale: f32, codes: []const u8) f32 {
    std.debug.assert(query.len == codes.len);
    const len = query.len;
    const v_off: SimdF32 = @splat(offset);
    const v_scale: SimdF32 = @splat(scale);
    var acc = [4]SimdF32{ @splat(0.0), @splat(0.0), @splat(0.0), @splat(0.0) };

    var i: usize = 0;
    while (i + UNROLL <= len) : (i += UNROLL) {
        inline for (0..4) |j| {
            const at = i + j * SIMD_WIDTH;
            const rec = v_off + v_scale * loadU8AsF32(codes, at);
            const diff = load(query, at) - rec;
            acc[j] += diff * diff;
        }
    }
    while (i + SIMD_WIDTH <= len) : (i += SIMD_WIDTH) {
        const rec = v_off + v_scale * loadU8AsF32(codes, i);
        const diff = load(query, i) - rec;
        acc[0] += diff * diff;
    }

    var sum = @reduce(.Add, (acc[0] + acc[1]) + (acc[2] + acc[3]));
    while (i < len) : (i += 1) {
        const rec = offset + scale * @as(f32, @floatFromInt(codes[i]));
        const diff = query[i] - rec;
        sum += diff * diff;
    }
    return sum;
}

/// 4-way batch SIMD squared Euclidean distance between one `f32` query and four SQ8 vectors.
pub fn euclideanSqU8F32Batch4(
    query: []const f32,
    metas: [4]Sq8Meta,
    c0: []const u8,
    c1: []const u8,
    c2: []const u8,
    c3: []const u8,
) [4]f32 {
    std.debug.assert(query.len == c0.len);
    std.debug.assert(query.len == c1.len);
    std.debug.assert(query.len == c2.len);
    std.debug.assert(query.len == c3.len);

    const len = query.len;
    const simd_len = len - (len % SIMD_WIDTH);

    const off0: SimdF32 = @splat(metas[0].offset);
    const off1: SimdF32 = @splat(metas[1].offset);
    const off2: SimdF32 = @splat(metas[2].offset);
    const off3: SimdF32 = @splat(metas[3].offset);

    const sc0: SimdF32 = @splat(metas[0].scale);
    const sc1: SimdF32 = @splat(metas[1].scale);
    const sc2: SimdF32 = @splat(metas[2].scale);
    const sc3: SimdF32 = @splat(metas[3].scale);

    var s0: SimdF32 = @splat(0.0);
    var s1: SimdF32 = @splat(0.0);
    var s2: SimdF32 = @splat(0.0);
    var s3: SimdF32 = @splat(0.0);

    var i: usize = 0;
    while (i < simd_len) : (i += SIMD_WIDTH) {
        const vq = load(query, i);
        const d0 = vq - (off0 + sc0 * loadU8AsF32(c0, i));
        const d1 = vq - (off1 + sc1 * loadU8AsF32(c1, i));
        const d2 = vq - (off2 + sc2 * loadU8AsF32(c2, i));
        const d3 = vq - (off3 + sc3 * loadU8AsF32(c3, i));
        s0 += d0 * d0;
        s1 += d1 * d1;
        s2 += d2 * d2;
        s3 += d3 * d3;
    }

    var res = [4]f32{
        @reduce(.Add, s0),
        @reduce(.Add, s1),
        @reduce(.Add, s2),
        @reduce(.Add, s3),
    };

    while (i < len) : (i += 1) {
        const q = query[i];
        const d0 = q - (metas[0].offset + metas[0].scale * @as(f32, @floatFromInt(c0[i])));
        const d1 = q - (metas[1].offset + metas[1].scale * @as(f32, @floatFromInt(c1[i])));
        const d2 = q - (metas[2].offset + metas[2].scale * @as(f32, @floatFromInt(c2[i])));
        const d3 = q - (metas[3].offset + metas[3].scale * @as(f32, @floatFromInt(c3[i])));
        res[0] += d0 * d0;
        res[1] += d1 * d1;
        res[2] += d2 * d2;
        res[3] += d3 * d3;
    }
    return res;
}

/// Evaluate distance between a prepared `f32` query and an SQ8 vector directly
/// without decompressing into an `f32` buffer.
pub fn sq8Distance(pq: PreparedSq8Query, meta: Sq8Meta, codes: []const u8) f32 {
    return switch (pq.metric) {
        .euclidean => @sqrt(euclideanSqU8F32(pq.q_eff, meta.offset, meta.scale, codes)),
        .cosine => blk: {
            if (pq.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0)) break :blk 0.0;
            const dot = meta.offset * pq.q_sum + meta.scale * dotU8F32(pq.q_eff, codes);
            break :blk 1.0 - std.math.clamp(dot, -1.0, 1.0);
        },
        .inner_product => blk: {
            if (pq.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0)) break :blk 0.0;
            const dot = meta.offset * pq.q_sum + meta.scale * dotU8F32(pq.q_eff, codes);
            break :blk 0.0 - dot;
        },
    };
}

/// Evaluate 4 SQ8 distances against a single prepared query in one interleaved pass.
pub fn sq8DistanceBatch4(
    pq: PreparedSq8Query,
    metas: [4]Sq8Meta,
    codes: [4][]const u8,
) [4]f32 {
    switch (pq.metric) {
        .euclidean => {
            const sq = euclideanSqU8F32Batch4(pq.q_eff, metas, codes[0], codes[1], codes[2], codes[3]);
            return .{ @sqrt(sq[0]), @sqrt(sq[1]), @sqrt(sq[2]), @sqrt(sq[3]) };
        },
        .cosine => {
            if (pq.is_zero) return .{ 0.0, 0.0, 0.0, 0.0 };
            const raw_dots = dotU8F32Batch4(pq.q_eff, codes[0], codes[1], codes[2], codes[3]);
            var out: [4]f32 = undefined;
            inline for (0..4) |k| {
                if (metas[k].flags & Sq8Meta.FLAG_ZERO_VECTOR != 0) {
                    out[k] = 0.0;
                } else {
                    const dot = metas[k].offset * pq.q_sum + metas[k].scale * raw_dots[k];
                    out[k] = 1.0 - std.math.clamp(dot, -1.0, 1.0);
                }
            }
            return out;
        },
        .inner_product => {
            if (pq.is_zero) return .{ 0.0, 0.0, 0.0, 0.0 };
            const raw_dots = dotU8F32Batch4(pq.q_eff, codes[0], codes[1], codes[2], codes[3]);
            var out: [4]f32 = undefined;
            inline for (0..4) |k| {
                if (metas[k].flags & Sq8Meta.FLAG_ZERO_VECTOR != 0) {
                    out[k] = 0.0;
                } else {
                    const dot = metas[k].offset * pq.q_sum + metas[k].scale * raw_dots[k];
                    out[k] = 0.0 - dot;
                }
            }
            return out;
        },
    }
}

/// Guaranteed analytical upper bound `ε` on `|exact_f32_distance - sq8_distance|`
/// for this query and target vector.
pub fn sq8ErrorBound(pq: PreparedSq8Query, meta: Sq8Meta) f32 {
    return switch (pq.metric) {
        .euclidean => meta.l2_err,
        .cosine => if (pq.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0)) 0.0 else meta.l2_err,
        .inner_product => if (pq.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0)) 0.0 else pq.q_norm * meta.l2_err,
    };
}

/// Precomputed byte sums for an SQ8 code vector so repeated pairwise distance
/// checks during HNSW diversity pruning only compute the cross term `sum(a_i * b_i)`.
pub const Sq8CodeStats = struct {
    sum: u32,
    sum_sq: u32,
};

pub fn computeSq8CodeStats(metric: Sq8Metric, codes: []const u8) Sq8CodeStats {
    const Vec8U8 = @Vector(8, u8);
    const Vec8U16 = @Vector(8, u16);
    const Vec8U32 = @Vector(8, u32);
    const len = codes.len;

    switch (metric) {
        .cosine, .inner_product => {
            var sum_vec: Vec8U32 = @splat(0);
            var i: usize = 0;
            while (i + 32 <= len) : (i += 32) {
                const a0: Vec8U16 = @as(Vec8U8, codes[i..][0..8].*);
                const a1: Vec8U16 = @as(Vec8U8, codes[i + 8 ..][0..8].*);
                const a2: Vec8U16 = @as(Vec8U8, codes[i + 16 ..][0..8].*);
                const a3: Vec8U16 = @as(Vec8U8, codes[i + 24 ..][0..8].*);
                sum_vec += @as(Vec8U32, (a0 + a1) + (a2 + a3));
            }
            var s: u32 = @reduce(.Add, sum_vec);
            while (i < len) : (i += 1) {
                s += codes[i];
            }
            return .{ .sum = s, .sum_sq = 0 };
        },
        .euclidean => {
            var sum_vec: Vec8U32 = @splat(0);
            var sq0: Vec8U32 = @splat(0);
            var sq1: Vec8U32 = @splat(0);
            var i: usize = 0;
            while (i + 32 <= len) : (i += 32) {
                const a0: Vec8U16 = @as(Vec8U8, codes[i..][0..8].*);
                const a1: Vec8U16 = @as(Vec8U8, codes[i + 8 ..][0..8].*);
                const a2: Vec8U16 = @as(Vec8U8, codes[i + 16 ..][0..8].*);
                const a3: Vec8U16 = @as(Vec8U8, codes[i + 24 ..][0..8].*);
                sum_vec += @as(Vec8U32, (a0 + a1) + (a2 + a3));
                sq0 += @as(Vec8U32, a0 * a0) + @as(Vec8U32, a1 * a1);
                sq1 += @as(Vec8U32, a2 * a2) + @as(Vec8U32, a3 * a3);
            }
            var s: u32 = @reduce(.Add, sum_vec);
            var sq: u32 = @reduce(.Add, sq0 + sq1);
            while (i < len) : (i += 1) {
                const c: u32 = codes[i];
                s += c;
                sq += c * c;
            }
            return .{ .sum = s, .sum_sq = sq };
        },
    }
}

fn sq8DotCrossU8(codes_a: []const u8, codes_b: []const u8) u32 {
    const Vec8U8 = @Vector(8, u8);
    const Vec8U16 = @Vector(8, u16);
    const Vec8U32 = @Vector(8, u32);
    const len = codes_a.len;

    var sum_ab0: Vec8U32 = @splat(0);
    var sum_ab1: Vec8U32 = @splat(0);
    var i: usize = 0;
    while (i + 32 <= len) : (i += 32) {
        const a0: Vec8U16 = @as(Vec8U8, codes_a[i..][0..8].*);
        const b0: Vec8U16 = @as(Vec8U8, codes_b[i..][0..8].*);
        const a1: Vec8U16 = @as(Vec8U8, codes_a[i + 8 ..][0..8].*);
        const b1: Vec8U16 = @as(Vec8U8, codes_b[i + 8 ..][0..8].*);
        const a2: Vec8U16 = @as(Vec8U8, codes_a[i + 16 ..][0..8].*);
        const b2: Vec8U16 = @as(Vec8U8, codes_b[i + 16 ..][0..8].*);
        const a3: Vec8U16 = @as(Vec8U8, codes_a[i + 24 ..][0..8].*);
        const b3: Vec8U16 = @as(Vec8U8, codes_b[i + 24 ..][0..8].*);

        sum_ab0 += @as(Vec8U32, a0 * b0) + @as(Vec8U32, a1 * b1);
        sum_ab1 += @as(Vec8U32, a2 * b2) + @as(Vec8U32, a3 * b3);
    }
    var sum_ab: u32 = @reduce(.Add, sum_ab0 + sum_ab1);
    while (i < len) : (i += 1) {
        sum_ab += @as(u32, codes_a[i]) * @as(u32, codes_b[i]);
    }
    return sum_ab;
}

pub fn sq8PairDistanceWithStats(
    metric: Sq8Metric,
    meta_a: Sq8Meta,
    codes_a: []const u8,
    stats_a: Sq8CodeStats,
    meta_b: Sq8Meta,
    codes_b: []const u8,
    stats_b: Sq8CodeStats,
) f32 {
    std.debug.assert(codes_a.len == codes_b.len);
    const len = codes_a.len;

    switch (metric) {
        .euclidean => {
            const sum_ab = sq8DotCrossU8(codes_a, codes_b);
            const oa: f64 = meta_a.offset;
            const sa: f64 = meta_a.scale;
            const ob: f64 = meta_b.offset;
            const sb: f64 = meta_b.scale;
            const delta: f64 = oa - ob;
            const n_f64: f64 = @floatFromInt(len);
            const sum_sq: f64 = @max(
                0.0,
                n_f64 * delta * delta +
                    2.0 * delta * sa * @as(f64, @floatFromInt(stats_a.sum)) -
                    2.0 * delta * sb * @as(f64, @floatFromInt(stats_b.sum)) +
                    sa * sa * @as(f64, @floatFromInt(stats_a.sum_sq)) +
                    sb * sb * @as(f64, @floatFromInt(stats_b.sum_sq)) -
                    2.0 * sa * sb * @as(f64, @floatFromInt(sum_ab)),
            );
            return @floatCast(@sqrt(sum_sq));
        },
        .cosine, .inner_product => {
            if ((meta_a.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0) or
                (meta_b.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0))
            {
                return if (metric == .cosine) 1.0 else 0.0;
            }
            const sum_ab = sq8DotCrossU8(codes_a, codes_b);
            const oa: f64 = meta_a.offset;
            const sa: f64 = meta_a.scale;
            const ob: f64 = meta_b.offset;
            const sb: f64 = meta_b.scale;
            const n_f64: f64 = @floatFromInt(len);
            const dot: f32 = @floatCast(
                n_f64 * oa * ob +
                    oa * sb * @as(f64, @floatFromInt(stats_b.sum)) +
                    ob * sa * @as(f64, @floatFromInt(stats_a.sum)) +
                    sa * sb * @as(f64, @floatFromInt(sum_ab)),
            );
            return if (metric == .cosine)
                1.0 - std.math.clamp(dot, -1.0, 1.0)
            else
                0.0 - dot;
        },
    }
}

/// Evaluate distance directly between two SQ8 vectors without decompressing
/// either into an `f32` buffer (used during HNSW heuristic neighbor selection,
/// connection pruning, and deletion repair).
pub fn sq8PairDistance(
    metric: Sq8Metric,
    meta_a: Sq8Meta,
    codes_a: []const u8,
    meta_b: Sq8Meta,
    codes_b: []const u8,
) f32 {
    std.debug.assert(codes_a.len == codes_b.len);
    const len = codes_a.len;

    switch (metric) {
        .euclidean => {
            const Vec8U8 = @Vector(8, u8);
            const Vec8U16 = @Vector(8, u16);
            const Vec8U32 = @Vector(8, u32);

            var sum_a_vec: Vec8U32 = @splat(0);
            var sum_b_vec: Vec8U32 = @splat(0);
            var sum_aa0: Vec8U32 = @splat(0);
            var sum_aa1: Vec8U32 = @splat(0);
            var sum_bb0: Vec8U32 = @splat(0);
            var sum_bb1: Vec8U32 = @splat(0);
            var sum_ab0: Vec8U32 = @splat(0);
            var sum_ab1: Vec8U32 = @splat(0);

            var i: usize = 0;
            while (i + 32 <= len) : (i += 32) {
                const a0: Vec8U16 = @as(Vec8U8, codes_a[i..][0..8].*);
                const b0: Vec8U16 = @as(Vec8U8, codes_b[i..][0..8].*);
                const a1: Vec8U16 = @as(Vec8U8, codes_a[i + 8 ..][0..8].*);
                const b1: Vec8U16 = @as(Vec8U8, codes_b[i + 8 ..][0..8].*);
                const a2: Vec8U16 = @as(Vec8U8, codes_a[i + 16 ..][0..8].*);
                const b2: Vec8U16 = @as(Vec8U8, codes_b[i + 16 ..][0..8].*);
                const a3: Vec8U16 = @as(Vec8U8, codes_a[i + 24 ..][0..8].*);
                const b3: Vec8U16 = @as(Vec8U8, codes_b[i + 24 ..][0..8].*);

                sum_a_vec += @as(Vec8U32, (a0 + a1) + (a2 + a3));
                sum_b_vec += @as(Vec8U32, (b0 + b1) + (b2 + b3));
                sum_aa0 += @as(Vec8U32, a0 * a0) + @as(Vec8U32, a1 * a1);
                sum_aa1 += @as(Vec8U32, a2 * a2) + @as(Vec8U32, a3 * a3);
                sum_bb0 += @as(Vec8U32, b0 * b0) + @as(Vec8U32, b1 * b1);
                sum_bb1 += @as(Vec8U32, b2 * b2) + @as(Vec8U32, b3 * b3);
                sum_ab0 += @as(Vec8U32, a0 * b0) + @as(Vec8U32, a1 * b1);
                sum_ab1 += @as(Vec8U32, a2 * b2) + @as(Vec8U32, a3 * b3);
            }
            var sum_a: u32 = @reduce(.Add, sum_a_vec);
            var sum_b: u32 = @reduce(.Add, sum_b_vec);
            var sum_aa: u32 = @reduce(.Add, sum_aa0 + sum_aa1);
            var sum_bb: u32 = @reduce(.Add, sum_bb0 + sum_bb1);
            var sum_ab: u32 = @reduce(.Add, sum_ab0 + sum_ab1);
            while (i < len) : (i += 1) {
                const ca: u32 = codes_a[i];
                const cb: u32 = codes_b[i];
                sum_a += ca;
                sum_b += cb;
                sum_aa += ca * ca;
                sum_bb += cb * cb;
                sum_ab += ca * cb;
            }

            const oa: f64 = meta_a.offset;
            const sa: f64 = meta_a.scale;
            const ob: f64 = meta_b.offset;
            const sb: f64 = meta_b.scale;
            const delta: f64 = oa - ob;
            const n_f64: f64 = @floatFromInt(len);
            const sum_sq: f64 = @max(
                0.0,
                n_f64 * delta * delta +
                    2.0 * delta * sa * @as(f64, @floatFromInt(sum_a)) -
                    2.0 * delta * sb * @as(f64, @floatFromInt(sum_b)) +
                    sa * sa * @as(f64, @floatFromInt(sum_aa)) +
                    sb * sb * @as(f64, @floatFromInt(sum_bb)) -
                    2.0 * sa * sb * @as(f64, @floatFromInt(sum_ab)),
            );
            return @floatCast(@sqrt(sum_sq));
        },
        .cosine, .inner_product => {
            if ((meta_a.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0) or
                (meta_b.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0))
            {
                return if (metric == .cosine) 1.0 else 0.0;
            }
            const Vec8U8 = @Vector(8, u8);
            const Vec8U16 = @Vector(8, u16);
            const Vec8U32 = @Vector(8, u32);

            var sum_ab0: Vec8U32 = @splat(0);
            var sum_ab1: Vec8U32 = @splat(0);
            var sum_a_vec: Vec8U32 = @splat(0);
            var sum_b_vec: Vec8U32 = @splat(0);

            var i: usize = 0;
            while (i + 32 <= len) : (i += 32) {
                const a0: Vec8U16 = @as(Vec8U8, codes_a[i..][0..8].*);
                const b0: Vec8U16 = @as(Vec8U8, codes_b[i..][0..8].*);
                const a1: Vec8U16 = @as(Vec8U8, codes_a[i + 8 ..][0..8].*);
                const b1: Vec8U16 = @as(Vec8U8, codes_b[i + 8 ..][0..8].*);
                const a2: Vec8U16 = @as(Vec8U8, codes_a[i + 16 ..][0..8].*);
                const b2: Vec8U16 = @as(Vec8U8, codes_b[i + 16 ..][0..8].*);
                const a3: Vec8U16 = @as(Vec8U8, codes_a[i + 24 ..][0..8].*);
                const b3: Vec8U16 = @as(Vec8U8, codes_b[i + 24 ..][0..8].*);

                sum_a_vec += @as(Vec8U32, (a0 + a1) + (a2 + a3));
                sum_b_vec += @as(Vec8U32, (b0 + b1) + (b2 + b3));
                sum_ab0 += @as(Vec8U32, a0 * b0) + @as(Vec8U32, a1 * b1);
                sum_ab1 += @as(Vec8U32, a2 * b2) + @as(Vec8U32, a3 * b3);
            }
            var sum_a: u32 = @reduce(.Add, sum_a_vec);
            var sum_b: u32 = @reduce(.Add, sum_b_vec);
            var sum_ab: u32 = @reduce(.Add, sum_ab0 + sum_ab1);
            while (i < len) : (i += 1) {
                const ca: u32 = codes_a[i];
                const cb: u32 = codes_b[i];
                sum_a += ca;
                sum_b += cb;
                sum_ab += ca * cb;
            }

            const oa: f64 = meta_a.offset;
            const sa: f64 = meta_a.scale;
            const ob: f64 = meta_b.offset;
            const sb: f64 = meta_b.scale;
            const n_f64: f64 = @floatFromInt(len);
            const dot: f32 = @floatCast(
                n_f64 * oa * ob +
                    oa * sb * @as(f64, @floatFromInt(sum_b)) +
                    ob * sa * @as(f64, @floatFromInt(sum_a)) +
                    sa * sb * @as(f64, @floatFromInt(sum_ab)),
            );
            return if (metric == .cosine)
                1.0 - std.math.clamp(dot, -1.0, 1.0)
            else
                0.0 - dot;
        },
    }
}

// ============================================================================
// Tests
// ============================================================================

const testing = std.testing;

test "euclidean distance - identical vectors" {
    const a = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    const b = [_]f32{ 1.0, 2.0, 3.0, 4.0 };

    const dist = euclideanDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 0.0), dist, 0.0001);
}

test "euclidean distance - known values" {
    const a = [_]f32{ 0.0, 0.0, 0.0 };
    const b = [_]f32{ 1.0, 2.0, 2.0 };

    // sqrt(1 + 4 + 4) = sqrt(9) = 3
    const dist = euclideanDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 3.0), dist, 0.0001);
}

test "euclidean distance - large vector (SIMD path)" {
    var a: [384]f32 = undefined;
    var b: [384]f32 = undefined;

    for (0..384) |i| {
        a[i] = @floatFromInt(i);
        b[i] = @floatFromInt(i);
    }

    const dist = euclideanDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 0.0), dist, 0.0001);

    // Modify one element
    b[100] = a[100] + 10.0;
    const dist2 = euclideanDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 10.0), dist2, 0.0001);
}

test "cosine distance - identical vectors" {
    const a = [_]f32{ 1.0, 2.0, 3.0 };
    const b = [_]f32{ 1.0, 2.0, 3.0 };

    const dist = cosineDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 0.0), dist, 0.0001);
}

test "cosine distance - orthogonal vectors" {
    const a = [_]f32{ 1.0, 0.0, 0.0 };
    const b = [_]f32{ 0.0, 1.0, 0.0 };

    const dist = cosineDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 1.0), dist, 0.0001);
}

test "cosine distance - opposite vectors" {
    const a = [_]f32{ 1.0, 2.0, 3.0 };
    const b = [_]f32{ -1.0, -2.0, -3.0 };

    const dist = cosineDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 2.0), dist, 0.0001);
}

test "cosine distance - scaled vectors same direction" {
    const a = [_]f32{ 1.0, 2.0, 3.0 };
    const b = [_]f32{ 2.0, 4.0, 6.0 };

    // Should be 0 - same direction regardless of magnitude
    const dist = cosineDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 0.0), dist, 0.0001);
}

test "cosine distance - large vector (SIMD path)" {
    var a: [768]f32 = undefined;
    var b: [768]f32 = undefined;

    // Same direction, different magnitudes
    for (0..768) |i| {
        const val: f32 = @floatFromInt(i + 1);
        a[i] = val;
        b[i] = val * 2.0;
    }

    const dist = cosineDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 0.0), dist, 0.0001);
}

test "inner product distance - known values" {
    const a = [_]f32{ 1.0, 2.0, 3.0 };
    const b = [_]f32{ 4.0, 5.0, 6.0 };

    // dot = 1*4 + 2*5 + 3*6 = 4 + 10 + 18 = 32
    // inner product distance = -32
    const dist = innerProductDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, -32.0), dist, 0.0001);
}

test "inner product distance - large vector (SIMD path)" {
    var a: [512]f32 = undefined;
    var b: [512]f32 = undefined;

    for (0..512) |i| {
        a[i] = 1.0;
        b[i] = 2.0;
    }

    // dot = 512 * (1 * 2) = 1024
    const dist = innerProductDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, -1024.0), dist, 0.0001);
}

test "lfmt inner product distance of orthogonal vectors is +0, not -0" {
    const a = [_]f32{ 1.0, 0.0 };
    const b = [_]f32{ 0.0, 2.0 };
    const dist = innerProductDistance(&a, &b);
    try testing.expectEqual(@as(f32, 0.0), dist);
    try testing.expect(!std.math.signbit(dist));
    const batch = innerProductDistanceBatch4(&a, &b, &b, &a, &b);
    for (batch, 0..) |d, i| {
        if (i == 2) continue;
        try testing.expect(!std.math.signbit(d));
    }
}

test "dot product" {
    const a = [_]f32{ 1.0, 2.0, 3.0 };
    const b = [_]f32{ 4.0, 5.0, 6.0 };

    const dot = dotProduct(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 32.0), dot, 0.0001);
}

test "norm" {
    const a = [_]f32{ 3.0, 4.0 };

    // sqrt(9 + 16) = sqrt(25) = 5
    const n = norm(&a);
    try testing.expectApproxEqAbs(@as(f32, 5.0), n, 0.0001);
}

test "normalize" {
    var a = [_]f32{ 3.0, 4.0 };

    normalize(&a);

    // Should be unit vector: 3/5, 4/5
    try testing.expectApproxEqAbs(@as(f32, 0.6), a[0], 0.0001);
    try testing.expectApproxEqAbs(@as(f32, 0.8), a[1], 0.0001);

    // Norm should be 1
    try testing.expectApproxEqAbs(@as(f32, 1.0), norm(&a), 0.0001);
}

test "normalize - large vector (SIMD path)" {
    var a: [256]f32 = undefined;

    for (0..256) |i| {
        a[i] = @floatFromInt(i + 1);
    }

    normalize(&a);

    // Norm should be 1
    try testing.expectApproxEqAbs(@as(f32, 1.0), norm(&a), 0.0001);
}

test "simd remainder handling" {
    // Test vectors that don't divide evenly by SIMD_WIDTH (8)
    // 13 elements = 8 SIMD + 5 scalar
    const a = [_]f32{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13 };
    const b = [_]f32{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13 };

    const dist = euclideanDistance(&a, &b);
    try testing.expectApproxEqAbs(@as(f32, 0.0), dist, 0.0001);
}

test "empty vectors" {
    const a = [_]f32{};
    const b = [_]f32{};

    try testing.expectApproxEqAbs(@as(f32, 0.0), euclideanDistance(&a, &b), 0.0001);
    try testing.expectApproxEqAbs(@as(f32, 0.0), dotProduct(&a, &b), 0.0001);
}

test "dotProductBatch4 matches individual calls" {
    var query: [128]f32 = undefined;
    var v0: [128]f32 = undefined;
    var v1: [128]f32 = undefined;
    var v2: [128]f32 = undefined;
    var v3: [128]f32 = undefined;

    for (0..128) |i| {
        const fi: f32 = @floatFromInt(i);
        query[i] = fi * 0.1;
        v0[i] = fi * 0.2 + 1.0;
        v1[i] = fi * 0.3 - 0.5;
        v2[i] = fi * 0.05 + 2.0;
        v3[i] = fi * 0.15 - 1.0;
    }

    const batch = dotProductBatch4(&query, &v0, &v1, &v2, &v3);
    try testing.expectApproxEqAbs(dotProduct(&query, &v0), batch[0], 0.01);
    try testing.expectApproxEqAbs(dotProduct(&query, &v1), batch[1], 0.01);
    try testing.expectApproxEqAbs(dotProduct(&query, &v2), batch[2], 0.01);
    try testing.expectApproxEqAbs(dotProduct(&query, &v3), batch[3], 0.01);
}

test "dotProductBatch4 non-simd-aligned length" {
    // 13 elements: 8 SIMD + 5 scalar
    var query = [_]f32{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13 };
    var v0 = [_]f32{ 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1 };
    var v1 = [_]f32{ 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 };
    var v2 = [_]f32{ 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2 };
    var v3 = [_]f32{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };

    const batch = dotProductBatch4(&query, &v0, &v1, &v2, &v3);
    try testing.expectApproxEqAbs(dotProduct(&query, &v0), batch[0], 0.0001);
    try testing.expectApproxEqAbs(dotProduct(&query, &v1), batch[1], 0.0001);
    try testing.expectApproxEqAbs(dotProduct(&query, &v2), batch[2], 0.0001);
    try testing.expectApproxEqAbs(dotProduct(&query, &v3), batch[3], 0.0001);
}

test "euclideanDistanceSquaredBatch4 matches individual calls" {
    var query: [128]f32 = undefined;
    var v0: [128]f32 = undefined;
    var v1: [128]f32 = undefined;
    var v2: [128]f32 = undefined;
    var v3: [128]f32 = undefined;

    for (0..128) |i| {
        const fi: f32 = @floatFromInt(i);
        query[i] = fi * 0.1;
        v0[i] = fi * 0.2 + 1.0;
        v1[i] = fi * 0.3 - 0.5;
        v2[i] = fi * 0.05 + 2.0;
        v3[i] = fi * 0.15 - 1.0;
    }

    const batch = euclideanDistanceSquaredBatch4(&query, &v0, &v1, &v2, &v3);
    try testing.expectApproxEqAbs(euclideanDistanceSquared(&query, &v0), batch[0], 0.1);
    try testing.expectApproxEqAbs(euclideanDistanceSquared(&query, &v1), batch[1], 0.1);
    try testing.expectApproxEqAbs(euclideanDistanceSquared(&query, &v2), batch[2], 0.1);
    try testing.expectApproxEqAbs(euclideanDistanceSquared(&query, &v3), batch[3], 0.1);
}

test "innerProductDistanceBatch4 matches individual calls" {
    var query: [64]f32 = undefined;
    var v0: [64]f32 = undefined;
    var v1: [64]f32 = undefined;
    var v2: [64]f32 = undefined;
    var v3: [64]f32 = undefined;

    for (0..64) |i| {
        const fi: f32 = @floatFromInt(i);
        query[i] = fi * 0.1;
        v0[i] = fi * 0.2 + 1.0;
        v1[i] = fi * 0.3 - 0.5;
        v2[i] = fi * 0.05 + 2.0;
        v3[i] = fi * 0.15 - 1.0;
    }

    const batch = innerProductDistanceBatch4(&query, &v0, &v1, &v2, &v3);
    try testing.expectApproxEqAbs(innerProductDistance(&query, &v0), batch[0], 0.01);
    try testing.expectApproxEqAbs(innerProductDistance(&query, &v1), batch[1], 0.01);
    try testing.expectApproxEqAbs(innerProductDistance(&query, &v2), batch[2], 0.01);
    try testing.expectApproxEqAbs(innerProductDistance(&query, &v3), batch[3], 0.01);
}

test "kernels match a scalar reference at every unroll remainder" {
    var prng = std.Random.DefaultPrng.init(5);
    const r = prng.random();
    var buf: [5][131]f32 = undefined;
    for (&buf) |*v| for (v) |*x| {
        x.* = r.float(f32) * 2.0 - 1.0;
    };
    for (0..131) |len| {
        const q = buf[0][0..len];
        var ref_dot = [4]f32{ 0, 0, 0, 0 };
        var ref_l2 = [4]f32{ 0, 0, 0, 0 };
        var ref_nq: f32 = 0;
        var ref_nv: f32 = 0;
        for (0..len) |i| {
            ref_nq += q[i] * q[i];
            ref_nv += buf[1][i] * buf[1][i];
            for (0..4) |t| {
                ref_dot[t] += q[i] * buf[t + 1][i];
                const diff = q[i] - buf[t + 1][i];
                ref_l2[t] += diff * diff;
            }
        }
        const tol: f32 = 1e-4;
        try testing.expectApproxEqAbs(ref_dot[0], dotProduct(q, buf[1][0..len]), tol);
        try testing.expectApproxEqAbs(ref_l2[0], euclideanDistanceSquared(q, buf[1][0..len]), tol);
        const ref_cos: f32 = if (ref_nq == 0 or ref_nv == 0) 0 else 1.0 - ref_dot[0] / (@sqrt(ref_nq) * @sqrt(ref_nv));
        try testing.expectApproxEqAbs(ref_cos, cosineDistance(q, buf[1][0..len]), tol);
        const dots = dotProductBatch4(q, buf[1][0..len], buf[2][0..len], buf[3][0..len], buf[4][0..len]);
        const l2s = euclideanDistanceSquaredBatch4(q, buf[1][0..len], buf[2][0..len], buf[3][0..len], buf[4][0..len]);
        for (0..4) |t| {
            try testing.expectApproxEqAbs(ref_dot[t], dots[t], tol);
            try testing.expectApproxEqAbs(ref_l2[t], l2s[t], tol);
        }
    }
}

test "Sq8Meta round-trip serialization" {
    const meta = Sq8Meta{
        .offset = -0.125,
        .scale = 0.00098,
        .l2_err = 0.0087,
        .flags = Sq8Meta.FLAG_ZERO_VECTOR,
    };
    var buf: [Sq8Meta.SIZE]u8 = undefined;
    meta.write(&buf);
    const decoded = Sq8Meta.read(&buf);
    try testing.expectEqual(meta.offset, decoded.offset);
    try testing.expectEqual(meta.scale, decoded.scale);
    try testing.expectEqual(meta.l2_err, decoded.l2_err);
    try testing.expectEqual(meta.flags, decoded.flags);
}

test "SQ8 distance and analytical error bounds hold across metrics, lengths, and edge vectors" {
    var prng = std.Random.DefaultPrng.init(0x51A8_2026);
    const r = prng.random();

    const test_lengths = [_]usize{ 1, 2, 7, 8, 13, 31, 32, 33, 128, 384, 1536 };
    const metrics = [_]Sq8Metric{ .euclidean, .cosine, .inner_product };

    var q_buf: [1536]f32 = undefined;
    var norm_buf: [1536]f32 = undefined;
    var v_bufs: [4][1536]f32 = undefined;
    var c_bufs: [4][1536]u8 = undefined;

    for (metrics) |metric| {
        for (test_lengths) |len| {
            for (0..8) |trial| {
                // Mix normal random, constant, zero, and single-spike outlier vectors.
                for (0..len) |i| {
                    q_buf[i] = if (trial == 0) 0.0 else (r.float(f32) * 20.0 - 10.0);
                }
                for (0..4) |t| {
                    for (0..len) |i| {
                        v_bufs[t][i] = switch ((trial + t) % 5) {
                            0 => 0.0, // zero vector
                            1 => 3.5, // constant vector (span == 0)
                            2 => if (i == len / 2) 250.0 else (r.float(f32) * 0.1 - 0.05), // extreme spike
                            else => (r.float(f32) * 20.0 - 10.0),
                        };
                    }
                }

                const q = q_buf[0..len];
                const pq = PreparedSq8Query.init(metric, q, norm_buf[0..len]);

                var metas: [4]Sq8Meta = undefined;
                var code_slices: [4][]const u8 = undefined;
                for (0..4) |t| {
                    metas[t] = quantizeSq8(metric, v_bufs[t][0..len], c_bufs[t][0..len]);
                    code_slices[t] = c_bufs[t][0..len];
                }

                const batch = sq8DistanceBatch4(pq, metas, code_slices);
                for (0..4) |t| {
                    const v = v_bufs[t][0..len];
                    const single = sq8Distance(pq, metas[t], code_slices[t]);
                    try testing.expectApproxEqAbs(single, batch[t], 1e-4 * @max(@abs(single), 1.0));

                    const exact: f32 = switch (metric) {
                        .euclidean => euclideanDistance(q, v),
                        .cosine => cosineDistance(q, v),
                        .inner_product => innerProductDistance(q, v),
                    };
                    const bound = sq8ErrorBound(pq, metas[t]);
                    const diff = @abs(exact - single);
                    try testing.expect(diff <= bound);
                }
            }
        }
    }
}

test "SQ8 1536d top-30 rescore recovers exact top-10 neighbors" {
    const allocator = testing.allocator;
    const dims: usize = 1536;
    const num_vecs: usize = 200;

    const vectors = try allocator.alloc([dims]f32, num_vecs);
    defer allocator.free(vectors);
    const codes = try allocator.alloc([dims]u8, num_vecs);
    defer allocator.free(codes);
    const metas = try allocator.alloc(Sq8Meta, num_vecs);
    defer allocator.free(metas);

    var prng = std.Random.DefaultPrng.init(42);
    const r = prng.random();

    var query: [dims]f32 = undefined;
    for (&query) |*x| x.* = r.float(f32) * 2.0 - 1.0;

    for (0..num_vecs) |idx| {
        // Plant close clusters and random points so distances span tight margins.
        const blend: f32 = if (idx < 25) 0.15 + @as(f32, @floatFromInt(idx)) * 0.01 else 1.0;
        for (0..dims) |d| {
            const noise = r.float(f32) * 2.0 - 1.0;
            vectors[idx][d] = query[d] * (1.0 - blend) + noise * blend;
        }
        metas[idx] = quantizeSq8(.cosine, &vectors[idx], &codes[idx]);
    }

    var norm_buf: [dims]f32 = undefined;
    const pq = PreparedSq8Query.init(.cosine, &query, &norm_buf);

    const Scored = struct {
        id: usize,
        dist: f32,
        fn lessThan(_: void, a: @This(), b: @This()) bool {
            return a.dist < b.dist;
        }
    };

    var exact_all: [num_vecs]Scored = undefined;
    var sq8_all: [num_vecs]Scored = undefined;
    for (0..num_vecs) |idx| {
        exact_all[idx] = .{ .id = idx, .dist = cosineDistance(&query, &vectors[idx]) };
        sq8_all[idx] = .{ .id = idx, .dist = sq8Distance(pq, metas[idx], &codes[idx]) };
    }
    std.mem.sort(Scored, &exact_all, {}, Scored.lessThan);
    std.mem.sort(Scored, &sq8_all, {}, Scored.lessThan);

    // Rescore top-30 SQ8 finalists with exact f32 cosineDistance.
    var rescored: [30]Scored = undefined;
    for (0..30) |i| {
        const cand_id = sq8_all[i].id;
        rescored[i] = .{ .id = cand_id, .dist = cosineDistance(&query, &vectors[cand_id]) };
    }
    std.mem.sort(Scored, &rescored, {}, Scored.lessThan);

    for (0..10) |i| {
        try testing.expectEqual(exact_all[i].id, rescored[i].id);
        try testing.expectEqual(exact_all[i].dist, rescored[i].dist);
    }
}

test "4-way unrolled cosineDistance, norm, and dequantizeSq8 accuracy across embedding dimensions" {
    var prng = std.Random.DefaultPrng.init(0xC051_4E32);
    const r = prng.random();

    const dims_list = [_]usize{ 1, 7, 8, 31, 32, 33, 128, 384, 768, 1536 };
    var a_buf: [1536]f32 = undefined;
    var b_buf: [1536]f32 = undefined;
    var codes_buf: [1536]u8 = undefined;
    var deq_buf: [1536]f32 = undefined;

    for (dims_list) |d| {
        const a = a_buf[0..d];
        const b = b_buf[0..d];
        var dot64: f64 = 0.0;
        var na64: f64 = 0.0;
        var nb64: f64 = 0.0;
        for (0..d) |i| {
            a[i] = r.float(f32) * 4.0 - 2.0;
            b[i] = r.float(f32) * 4.0 - 2.0;
            dot64 += @as(f64, a[i]) * @as(f64, b[i]);
            na64 += @as(f64, a[i]) * @as(f64, a[i]);
            nb64 += @as(f64, b[i]) * @as(f64, b[i]);
        }

        const expected_norm_a: f32 = @floatCast(@sqrt(na64));
        try testing.expectApproxEqAbs(expected_norm_a, norm(a), 1e-4 * @max(expected_norm_a, 1.0));

        const denom64 = @sqrt(na64) * @sqrt(nb64);
        const expected_cos: f32 = if (denom64 == 0.0)
            0.0
        else
            @floatCast(1.0 - std.math.clamp(dot64 / denom64, -1.0, 1.0));
        try testing.expectApproxEqAbs(expected_cos, cosineDistance(a, b), 1e-5);

        const meta = quantizeSq8(.euclidean, a, codes_buf[0..d]);
        dequantizeSq8(meta, codes_buf[0..d], deq_buf[0..d]);
        try testing.expect(euclideanDistance(a, deq_buf[0..d]) <= meta.l2_err);
    }
}
