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

// ============================================================================
// Unified Hot-Tier Quantization: SQ8, SQ4 (4-Bit Nibble), and BQ1 (1-Bit Hadamard)
// ============================================================================

/// Hot-tier quantization layout paired with exact cold `f32` storage.
pub const QuantKind = enum(u8) {
    sq8 = 1,
    sq4 = 2,
    bq1 = 3,

    /// Number of quantized payload bytes stored after the 24-byte
    /// `[vector_id: u64][Sq8Meta: 16B]` record header.
    pub fn codeBytes(self: QuantKind, dimensions: u16) usize {
        const d: usize = dimensions;
        return switch (self) {
            .sq8 => d,
            .sq4 => (d + 1) / 2,
            .bq1 => ((d + 63) / 64) * 8,
        };
    }
};

inline fn rademacherNegate(index: usize) bool {
    var z: u64 = (@as(u64, index) +% 1) *% 0x9E37_79B9_7F4A_7C15;
    z = (z ^ (z >> 30)) *% 0xBF58_476D_1CE4_E5B9;
    z = (z ^ (z >> 27)) *% 0x94D0_49BB_1331_11EB;
    return ((z ^ (z >> 31)) & 1) != 0;
}

inline fn fwhtBlock(block: []f32, comptime block_size: usize, comptime scale: f32) void {
    std.debug.assert(block.len == block_size);
    var stride: usize = 1;
    while (stride < block_size) : (stride <<= 1) {
        var base: usize = 0;
        while (base < block_size) : (base += stride << 1) {
            for (0..stride) |j| {
                const u = block[base + j];
                const v = block[base + j + stride];
                block[base + j] = u + v;
                block[base + j + stride] = u - v;
            }
        }
    }
    if (scale != 1.0) {
        for (block) |*x| x.* *= scale;
    }
}

/// Deterministic orthogonal base-4 block Walsh-Hadamard + Rademacher rotation
/// (`R = (1/sqrt(B)) * H_B * D_{+-1}`, `B in {64, 16, 4, 1}`).
///
/// Every scale factor (`0.125`, `0.25`, `0.5`, `1.0`) is an exact power of two
/// in IEEE-754 `f32`, preserving inner products and L2 norms without training,
/// stored centroids, or streaming drift while spreading coordinate spikes evenly
/// across all 1-bit quantization lanes.
pub fn hadamardRotateInPlace(vec: []f32) void {
    for (vec, 0..) |*x, idx| {
        if (rademacherNegate(idx)) x.* = -x.*;
    }
    var pos: usize = 0;
    while (pos + 64 <= vec.len) : (pos += 64) {
        fwhtBlock(vec[pos..][0..64], 64, 0.125);
    }
    while (pos + 16 <= vec.len) : (pos += 16) {
        fwhtBlock(vec[pos..][0..16], 16, 0.25);
    }
    while (pos + 4 <= vec.len) : (pos += 4) {
        fwhtBlock(vec[pos..][0..4], 4, 0.5);
    }
}

/// Inverse transform `R^T = D_{+-1} * (1/sqrt(B)) * H_B` (`R^T * R = I`).
pub fn hadamardUnrotateInPlace(vec: []f32) void {
    var pos: usize = 0;
    while (pos + 64 <= vec.len) : (pos += 64) {
        fwhtBlock(vec[pos..][0..64], 64, 0.125);
    }
    while (pos + 16 <= vec.len) : (pos += 16) {
        fwhtBlock(vec[pos..][0..16], 16, 0.25);
    }
    while (pos + 4 <= vec.len) : (pos += 4) {
        fwhtBlock(vec[pos..][0..4], 4, 0.5);
    }
    for (vec, 0..) |*x, idx| {
        if (rademacherNegate(idx)) x.* = -x.*;
    }
}

inline fn readSq4Code(packed_codes: []const u8, dim_idx: usize) u8 {
    const byte = packed_codes[dim_idx >> 1];
    return if ((dim_idx & 1) == 0) (byte & 0x0F) else (byte >> 4);
}

/// Quantize an `f32` vector into Hadamard-rotated packed 4-bit unsigned nibbles
/// (`0..15`, two dimensions per byte, trailing high nibble zeroed when
/// `vector.len` is odd) plus 16-byte `Sq8Meta` with analytical L2 error bound.
///
/// Rotating by the orthogonal base-4 Walsh-Hadamard transform `R` before 4-bit
/// min-max quantization flattens rogue high-kurtosis Transformer outlier
/// dimensions without training or stored centroids, preserving all 16 nibble
/// buckets across normal coordinates while keeping `<R q, R u> == <q, u>`.
pub fn quantizeSq4(metric: Sq8Metric, vector: []const f32, out_packed: []u8) Sq8Meta {
    const len = vector.len;
    std.debug.assert(len <= 4096);
    std.debug.assert(out_packed.len == (len + 1) / 2);
    @memset(out_packed, 0);
    if (len == 0) {
        return .{ .offset = 0.0, .scale = 0.0, .l2_err = 0.0, .flags = Sq8Meta.FLAG_ZERO_VECTOR };
    }

    var inv_norm: f32 = 1.0;
    if (metric == .cosine) {
        const v_norm = norm(vector);
        if (!std.math.isFinite(v_norm)) {
            return .{ .offset = 0.0, .scale = 0.0, .l2_err = std.math.inf(f32), .flags = 0 };
        }
        if (v_norm == 0.0) {
            return .{ .offset = 0.0, .scale = 0.0, .l2_err = 0.0, .flags = Sq8Meta.FLAG_ZERO_VECTOR };
        }
        inv_norm = 1.0 / v_norm;
    }

    var rot_buf: [4096]f32 = undefined;
    const rot = rot_buf[0..len];
    for (vector, 0..) |raw_v, idx| {
        const v = raw_v * inv_norm;
        if (!std.math.isFinite(v)) {
            return .{ .offset = 0.0, .scale = 0.0, .l2_err = std.math.inf(f32), .flags = 0 };
        }
        rot[idx] = v;
    }
    hadamardRotateInPlace(rot);

    var min_val: f32 = std.math.inf(f32);
    var max_val: f32 = -std.math.inf(f32);
    var max_abs: f32 = 0.0;
    for (rot) |v| {
        if (!std.math.isFinite(v)) {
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
        offset = -max_abs;
        scale = (max_abs / 15.0) * 2.0;
        const inv_half = if (max_abs > 0.0) 7.5 / max_abs else 0.0;
        for (rot, 0..) |v, idx| {
            const q = std.math.clamp(v * inv_half + 7.5, 0.0, 15.0);
            const code: u8 = @intFromFloat(@round(q));
            if ((idx & 1) == 0) {
                out_packed[idx >> 1] = code;
            } else {
                out_packed[idx >> 1] |= code << 4;
            }
        }
    } else if (span > 0.0) {
        scale = span / 15.0;
        const inv_scale = 15.0 / span;
        for (rot, 0..) |v, idx| {
            const q = std.math.clamp((v - offset) * inv_scale, 0.0, 15.0);
            const code: u8 = @intFromFloat(@round(q));
            if ((idx & 1) == 0) {
                out_packed[idx >> 1] = code;
            } else {
                out_packed[idx >> 1] |= code << 4;
            }
        }
    }

    if (metric == .cosine) {
        var tilde_norm_sq: f64 = 0.0;
        for (0..len) |idx| {
            const code = readSq4Code(out_packed, idx);
            const rec: f64 = @as(f64, offset) + @as(f64, scale) * @as(f64, @floatFromInt(code));
            tilde_norm_sq += rec * rec;
        }
        if (tilde_norm_sq > 0.0) {
            const inv_tilde_norm: f32 = @floatCast(1.0 / @sqrt(tilde_norm_sq));
            offset *= inv_tilde_norm;
            scale *= inv_tilde_norm;
        }
    }

    var err_sq: f64 = 0.0;
    var norm_sq: f64 = 0.0;
    for (rot, 0..) |v, idx| {
        const code = readSq4Code(out_packed, idx);
        const u: f64 = v;
        const u_tilde: f64 = @as(f64, offset) + @as(f64, scale) * @as(f64, @floatFromInt(code));
        const diff = u - u_tilde;
        err_sq += diff * diff;
        norm_sq += u * u;
    }
    const u_norm: f32 = @floatCast(@sqrt(norm_sq));
    const simd_slack: f32 = @as(f32, @floatFromInt(len)) * 1.0e-6 * @max(u_norm, 1.0) + 5.0e-5;
    const l2_err: f32 = @as(f32, @floatCast(@sqrt(err_sq))) * 1.001 + simd_slack;

    return .{
        .offset = offset,
        .scale = scale,
        .l2_err = l2_err,
        .flags = if (u_norm == 0.0) Sq8Meta.FLAG_ZERO_VECTOR else 0,
    };
}

/// Reconstruct an approximate `f32` vector in original coordinates from
/// `Sq8Meta` and Hadamard-rotated packed `SQ4` nibbles.
pub fn dequantizeSq4(meta: Sq8Meta, packed_codes: []const u8, out: []f32) void {
    std.debug.assert(out.len <= 4096);
    std.debug.assert(packed_codes.len == (out.len + 1) / 2);
    if ((meta.flags & Sq8Meta.FLAG_ZERO_VECTOR) != 0) {
        @memset(out, 0.0);
        return;
    }
    const pairs = out.len / 2;
    for (0..pairs) |b| {
        const byte = packed_codes[b];
        out[2 * b] = meta.offset + meta.scale * @as(f32, @floatFromInt(byte & 0x0F));
        out[2 * b + 1] = meta.offset + meta.scale * @as(f32, @floatFromInt(byte >> 4));
    }
    if ((out.len & 1) == 1) {
        out[out.len - 1] = meta.offset + meta.scale * @as(f32, @floatFromInt(packed_codes[pairs] & 0x0F));
    }
    hadamardUnrotateInPlace(out);
}

/// Quantize an `f32` vector into Hadamard-rotated 1-bit codes (`u64`-aligned
/// little-endian bitset) plus 16-byte `Sq8Meta` storing optimal 2-level
/// least-squares centroids `(offset = c0, scale = c1 - c0)`, `popcount << 1`
/// in `flags`, and analytical L2 error bound `l2_err`.
pub fn quantizeBq1(metric: Sq8Metric, vector: []const f32, out_packed: []u8) Sq8Meta {
    const len = vector.len;
    std.debug.assert(len <= 4096);
    std.debug.assert(out_packed.len == ((len + 63) / 64) * 8);
    @memset(out_packed, 0);
    if (len == 0) {
        return .{ .offset = 0.0, .scale = 0.0, .l2_err = 0.0, .flags = Sq8Meta.FLAG_ZERO_VECTOR };
    }

    var inv_norm: f32 = 1.0;
    if (metric == .cosine) {
        const v_norm = norm(vector);
        if (!std.math.isFinite(v_norm)) {
            return .{ .offset = 0.0, .scale = 0.0, .l2_err = std.math.inf(f32), .flags = 0 };
        }
        if (v_norm == 0.0) {
            return .{ .offset = 0.0, .scale = 0.0, .l2_err = 0.0, .flags = Sq8Meta.FLAG_ZERO_VECTOR };
        }
        inv_norm = 1.0 / v_norm;
    }

    var rot_buf: [4096]f32 = undefined;
    const rot = rot_buf[0..len];
    var norm_sq: f64 = 0.0;
    for (vector, 0..) |raw_v, idx| {
        const v = raw_v * inv_norm;
        if (!std.math.isFinite(v)) {
            return .{ .offset = 0.0, .scale = 0.0, .l2_err = std.math.inf(f32), .flags = 0 };
        }
        rot[idx] = v;
        norm_sq += @as(f64, v) * @as(f64, v);
    }
    const u_norm: f32 = @floatCast(@sqrt(norm_sq));
    if (u_norm == 0.0) {
        return .{ .offset = 0.0, .scale = 0.0, .l2_err = 0.0, .flags = Sq8Meta.FLAG_ZERO_VECTOR };
    }

    hadamardRotateInPlace(rot);

    var total_sum: f64 = 0.0;
    for (rot) |v| total_sum += @as(f64, v);
    const mean: f64 = total_sum / @as(f64, @floatFromInt(len));

    var sum_0: f64 = 0.0;
    var sum_1: f64 = 0.0;
    var n_1: usize = 0;
    for (rot, 0..) |v, idx| {
        const vf: f64 = v;
        if (vf >= mean) {
            out_packed[idx >> 3] |= @as(u8, 1) << @intCast(idx & 7);
            sum_1 += vf;
            n_1 += 1;
        } else {
            sum_0 += vf;
        }
    }
    const n_0: usize = len - n_1;

    var offset: f32 = 0.0;
    var scale: f32 = 0.0;
    if (n_0 == 0) {
        offset = @floatCast(sum_1 / @as(f64, @floatFromInt(n_1)));
        scale = 0.0;
    } else if (n_1 == 0) {
        offset = @floatCast(sum_0 / @as(f64, @floatFromInt(n_0)));
        scale = 0.0;
    } else {
        const c0: f64 = sum_0 / @as(f64, @floatFromInt(n_0));
        const c1: f64 = sum_1 / @as(f64, @floatFromInt(n_1));
        offset = @floatCast(c0);
        scale = @max(0.0, @as(f32, @floatCast(c1 - c0)));
    }

    if (metric == .cosine) {
        const c0_64: f64 = offset;
        const c1_64: f64 = @as(f64, offset) + @as(f64, scale);
        const tilde_norm_sq: f64 = @as(f64, @floatFromInt(n_0)) * c0_64 * c0_64 +
            @as(f64, @floatFromInt(n_1)) * c1_64 * c1_64;
        if (tilde_norm_sq > 0.0) {
            const inv_tilde_norm: f32 = @floatCast(1.0 / @sqrt(tilde_norm_sq));
            offset *= inv_tilde_norm;
            scale = @max(0.0, scale * inv_tilde_norm);
        }
    }

    var err_sq: f64 = 0.0;
    for (rot, 0..) |v, idx| {
        const bit_set = ((out_packed[idx >> 3] >> @intCast(idx & 7)) & 1) != 0;
        const u_tilde: f64 = if (bit_set)
            @as(f64, offset) + @as(f64, scale)
        else
            @as(f64, offset);
        const diff: f64 = @as(f64, v) - u_tilde;
        err_sq += diff * diff;
    }
    const simd_slack: f32 = @as(f32, @floatFromInt(len)) * 1.0e-6 * @max(u_norm, 1.0) + 5.0e-5;
    const l2_err: f32 = @as(f32, @floatCast(@sqrt(err_sq))) * 1.001 + simd_slack;
    const pop_flags: u32 = @as(u32, @intCast(n_1)) << 1;

    return .{
        .offset = offset,
        .scale = scale,
        .l2_err = l2_err,
        .flags = pop_flags,
    };
}

/// Reconstruct an approximate `f32` vector in original coordinates from
/// `Sq8Meta` and Hadamard-rotated 1-bit `BQ1` codes.
pub fn dequantizeBq1(meta: Sq8Meta, packed_codes: []const u8, out: []f32) void {
    const len = out.len;
    std.debug.assert(len <= 4096);
    std.debug.assert(packed_codes.len == ((len + 63) / 64) * 8);
    if ((meta.flags & Sq8Meta.FLAG_ZERO_VECTOR) != 0) {
        @memset(out, 0.0);
        return;
    }
    const high: f32 = meta.offset + meta.scale;
    for (0..len) |idx| {
        const bit_set = ((packed_codes[idx >> 3] >> @intCast(idx & 7)) & 1) != 0;
        out[idx] = if (bit_set) high else meta.offset;
    }
    hadamardUnrotateInPlace(out);
}

pub fn quantizeHot(kind: QuantKind, metric: Sq8Metric, vector: []const f32, out_codes: []u8) Sq8Meta {
    return switch (kind) {
        .sq8 => quantizeSq8(metric, vector, out_codes),
        .sq4 => quantizeSq4(metric, vector, out_codes),
        .bq1 => quantizeBq1(metric, vector, out_codes),
    };
}

pub fn dequantizeHot(kind: QuantKind, meta: Sq8Meta, codes: []const u8, out: []f32) void {
    switch (kind) {
        .sq8 => dequantizeSq8(meta, codes, out),
        .sq4 => dequantizeSq4(meta, codes, out),
        .bq1 => dequantizeBq1(meta, codes, out),
    }
}

const empty_bq_planes: [8][64]u64 = [_][64]u64{[_]u64{0} ** 64} ** 8;

/// Stack scratch space used once per query to prepare normalized, deinterleaved
/// (`SQ4`), or Hadamard bit-sliced (`BQ1`) query representations with zero heap allocations.
pub const HotQueryScratch = struct {
    norm_buf: [4096]f32 = undefined,
    aux_buf: [4096]f32 = undefined,
    bq_planes: [8][64]u64 = undefined,
};

/// Precomputed query state for evaluating distances across `SQ8`, `SQ4`, or `BQ1` hot tiers.
pub const PreparedHotQuery = struct {
    kind: QuantKind,
    metric: Sq8Metric,
    dimensions: u16,
    q_eff: []const f32,
    base: PreparedSq8Query,
    // SQ4 Hadamard-rotated even/odd deinterleaved query coordinates (length = dimensions / 2)
    q_even: []const f32 = &.{},
    q_odd: []const f32 = &.{},
    sq4_q_sum: f32 = 0.0,
    sq4_q_last: f32 = 0.0,
    // BQ1 8-bit bit-sliced rotated query state
    bq_q_hat_sum: f32 = 0.0,
    bq_q_hat_norm_sq: f32 = 0.0,
    bq_q_offset: f32 = 0.0,
    bq_q_scale: f32 = 0.0,
    bq_q_l2_err: f32 = 0.0,
    bq_planes: *const [8][64]u64 = &empty_bq_planes,
    bq_word_count: usize = 0,

    pub fn init(
        kind: QuantKind,
        metric: Sq8Metric,
        query: []const f32,
        scratch: *HotQueryScratch,
    ) PreparedHotQuery {
        std.debug.assert(query.len <= 4096);
        const dims: u16 = @intCast(query.len);
        const base = PreparedSq8Query.init(metric, query, scratch.norm_buf[0..query.len]);
        var out = PreparedHotQuery{
            .kind = kind,
            .metric = metric,
            .dimensions = dims,
            .q_eff = base.q_eff,
            .base = base,
        };
        if (base.is_zero or query.len == 0) return out;

        switch (kind) {
            .sq8 => {},
            .sq4 => {
                const len = query.len;
                var rot_buf: [4096]f32 = undefined;
                const rot = rot_buf[0..len];
                @memcpy(rot, base.q_eff);
                hadamardRotateInPlace(rot);

                var rot_sum: f64 = 0.0;
                for (rot) |v| rot_sum += @as(f64, v);
                out.sq4_q_sum = @floatCast(rot_sum);
                out.sq4_q_last = rot[len - 1];

                const pairs = len / 2;
                const even = scratch.aux_buf[0..pairs];
                const odd = scratch.aux_buf[pairs .. pairs * 2];
                for (0..pairs) |b| {
                    even[b] = rot[2 * b];
                    odd[b] = rot[2 * b + 1];
                }
                out.q_even = even;
                out.q_odd = odd;
            },
            .bq1 => {
                const len = query.len;
                const word_count = (len + 63) / 64;
                const rot = scratch.aux_buf[0..len];
                @memcpy(rot, base.q_eff);
                hadamardRotateInPlace(rot);

                var min_v: f32 = std.math.inf(f32);
                var max_v: f32 = -std.math.inf(f32);
                for (rot) |v| {
                    if (v < min_v) min_v = v;
                    if (v > max_v) max_v = v;
                }
                const span = max_v - min_v;
                const q_off: f32 = if (std.math.isFinite(span)) min_v else 0.0;
                const q_scale: f32 = if (std.math.isFinite(span) and span > 0.0) span / 255.0 else 0.0;
                const inv_scale: f32 = if (q_scale > 0.0) 255.0 / span else 0.0;

                inline for (0..8) |p| {
                    @memset(scratch.bq_planes[p][0..word_count], 0);
                }

                var q_hat_sum64: f64 = 0.0;
                var q_hat_norm_sq64: f64 = 0.0;
                var q_err_sq64: f64 = 0.0;
                for (rot, 0..) |v, idx| {
                    const code: u8 = if (inv_scale > 0.0)
                        @intFromFloat(@round(std.math.clamp((v - q_off) * inv_scale, 0.0, 255.0)))
                    else
                        0;
                    const w = idx >> 6;
                    const bit: u6 = @intCast(idx & 63);
                    const mask: u64 = @as(u64, 1) << bit;
                    inline for (0..8) |p| {
                        if (((code >> @intCast(p)) & 1) != 0) {
                            scratch.bq_planes[p][w] |= mask;
                        }
                    }
                    const q_hat: f64 = @as(f64, q_off) + @as(f64, q_scale) * @as(f64, @floatFromInt(code));
                    q_hat_sum64 += q_hat;
                    q_hat_norm_sq64 += q_hat * q_hat;
                    const diff = @as(f64, v) - q_hat;
                    q_err_sq64 += diff * diff;
                }

                out.bq_q_hat_sum = @floatCast(q_hat_sum64);
                out.bq_q_hat_norm_sq = @floatCast(q_hat_norm_sq64);
                out.bq_q_offset = q_off;
                out.bq_q_scale = q_scale;
                out.bq_q_l2_err = @as(f32, @floatCast(@sqrt(q_err_sq64))) * 1.001 +
                    @as(f32, @floatFromInt(len)) * 1.0e-6 * @max(base.q_norm, 1.0) + 5.0e-5;
                out.bq_planes = &scratch.bq_planes;
                out.bq_word_count = word_count;
            },
        }
        return out;
    }
};

fn dotSq4F32(pq: *const PreparedHotQuery, packed_codes: []const u8) f32 {
    const pairs = pq.q_even.len;
    const mask_lo: SimdU8 = @splat(0x0F);
    const shift_hi: @Vector(SIMD_WIDTH, u3) = @splat(4);
    var acc: SimdF32 = @splat(0.0);

    var b: usize = 0;
    while (b + SIMD_WIDTH <= pairs) : (b += SIMD_WIDTH) {
        const raw: SimdU8 = packed_codes[b..][0..SIMD_WIDTH].*;
        const lo: SimdF32 = @floatFromInt(raw & mask_lo);
        const hi: SimdF32 = @floatFromInt(raw >> shift_hi);
        acc += load(pq.q_even, b) * lo + load(pq.q_odd, b) * hi;
    }
    var sum = @reduce(.Add, acc);
    while (b < pairs) : (b += 1) {
        const byte = packed_codes[b];
        sum += pq.q_even[b] * @as(f32, @floatFromInt(byte & 0x0F)) +
            pq.q_odd[b] * @as(f32, @floatFromInt(byte >> 4));
    }
    if ((pq.dimensions & 1) == 1) {
        sum += pq.sq4_q_last * @as(f32, @floatFromInt(packed_codes[pairs] & 0x0F));
    }
    return sum;
}

fn dotSq4F32Batch4(
    pq: *const PreparedHotQuery,
    c0: []const u8,
    c1: []const u8,
    c2: []const u8,
    c3: []const u8,
) [4]f32 {
    const pairs = pq.q_even.len;
    const mask_lo: SimdU8 = @splat(0x0F);
    const shift_hi: @Vector(SIMD_WIDTH, u3) = @splat(4);

    var d0: SimdF32 = @splat(0.0);
    var d1: SimdF32 = @splat(0.0);
    var d2: SimdF32 = @splat(0.0);
    var d3: SimdF32 = @splat(0.0);

    var b: usize = 0;
    while (b + SIMD_WIDTH <= pairs) : (b += SIMD_WIDTH) {
        const vq_lo = load(pq.q_even, b);
        const vq_hi = load(pq.q_odd, b);

        const r0: SimdU8 = c0[b..][0..SIMD_WIDTH].*;
        const r1: SimdU8 = c1[b..][0..SIMD_WIDTH].*;
        const r2: SimdU8 = c2[b..][0..SIMD_WIDTH].*;
        const r3: SimdU8 = c3[b..][0..SIMD_WIDTH].*;

        d0 += vq_lo * @as(SimdF32, @floatFromInt(r0 & mask_lo)) + vq_hi * @as(SimdF32, @floatFromInt(r0 >> shift_hi));
        d1 += vq_lo * @as(SimdF32, @floatFromInt(r1 & mask_lo)) + vq_hi * @as(SimdF32, @floatFromInt(r1 >> shift_hi));
        d2 += vq_lo * @as(SimdF32, @floatFromInt(r2 & mask_lo)) + vq_hi * @as(SimdF32, @floatFromInt(r2 >> shift_hi));
        d3 += vq_lo * @as(SimdF32, @floatFromInt(r3 & mask_lo)) + vq_hi * @as(SimdF32, @floatFromInt(r3 >> shift_hi));
    }

    var res = [4]f32{
        @reduce(.Add, d0),
        @reduce(.Add, d1),
        @reduce(.Add, d2),
        @reduce(.Add, d3),
    };

    while (b < pairs) : (b += 1) {
        const q_lo = pq.q_even[b];
        const q_hi = pq.q_odd[b];
        res[0] += q_lo * @as(f32, @floatFromInt(c0[b] & 0x0F)) + q_hi * @as(f32, @floatFromInt(c0[b] >> 4));
        res[1] += q_lo * @as(f32, @floatFromInt(c1[b] & 0x0F)) + q_hi * @as(f32, @floatFromInt(c1[b] >> 4));
        res[2] += q_lo * @as(f32, @floatFromInt(c2[b] & 0x0F)) + q_hi * @as(f32, @floatFromInt(c2[b] >> 4));
        res[3] += q_lo * @as(f32, @floatFromInt(c3[b] & 0x0F)) + q_hi * @as(f32, @floatFromInt(c3[b] >> 4));
    }
    if ((pq.dimensions & 1) == 1) {
        const q_last = pq.sq4_q_last;
        res[0] += q_last * @as(f32, @floatFromInt(c0[pairs] & 0x0F));
        res[1] += q_last * @as(f32, @floatFromInt(c1[pairs] & 0x0F));
        res[2] += q_last * @as(f32, @floatFromInt(c2[pairs] & 0x0F));
        res[3] += q_last * @as(f32, @floatFromInt(c3[pairs] & 0x0F));
    }
    return res;
}

fn euclideanSq4F32(pq: *const PreparedHotQuery, meta: Sq8Meta, packed_codes: []const u8) f32 {
    const pairs = pq.q_even.len;
    const mask_lo: SimdU8 = @splat(0x0F);
    const shift_hi: @Vector(SIMD_WIDTH, u3) = @splat(4);
    const v_off: SimdF32 = @splat(meta.offset);
    const v_scale: SimdF32 = @splat(meta.scale);
    var acc: SimdF32 = @splat(0.0);

    var b: usize = 0;
    while (b + SIMD_WIDTH <= pairs) : (b += SIMD_WIDTH) {
        const raw: SimdU8 = packed_codes[b..][0..SIMD_WIDTH].*;
        const d_lo = load(pq.q_even, b) - (v_off + v_scale * @as(SimdF32, @floatFromInt(raw & mask_lo)));
        const d_hi = load(pq.q_odd, b) - (v_off + v_scale * @as(SimdF32, @floatFromInt(raw >> shift_hi)));
        acc += d_lo * d_lo + d_hi * d_hi;
    }
    var sum = @reduce(.Add, acc);
    while (b < pairs) : (b += 1) {
        const byte = packed_codes[b];
        const d_lo = pq.q_even[b] - (meta.offset + meta.scale * @as(f32, @floatFromInt(byte & 0x0F)));
        const d_hi = pq.q_odd[b] - (meta.offset + meta.scale * @as(f32, @floatFromInt(byte >> 4)));
        sum += d_lo * d_lo + d_hi * d_hi;
    }
    if ((pq.dimensions & 1) == 1) {
        const d_last = pq.sq4_q_last -
            (meta.offset + meta.scale * @as(f32, @floatFromInt(packed_codes[pairs] & 0x0F)));
        sum += d_last * d_last;
    }
    return sum;
}

fn euclideanSq4F32Batch4(
    pq: *const PreparedHotQuery,
    metas: [4]Sq8Meta,
    c0: []const u8,
    c1: []const u8,
    c2: []const u8,
    c3: []const u8,
) [4]f32 {
    const pairs = pq.q_even.len;
    const mask_lo: SimdU8 = @splat(0x0F);
    const shift_hi: @Vector(SIMD_WIDTH, u3) = @splat(4);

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

    var b: usize = 0;
    while (b + SIMD_WIDTH <= pairs) : (b += SIMD_WIDTH) {
        const vq_lo = load(pq.q_even, b);
        const vq_hi = load(pq.q_odd, b);

        const r0: SimdU8 = c0[b..][0..SIMD_WIDTH].*;
        const r1: SimdU8 = c1[b..][0..SIMD_WIDTH].*;
        const r2: SimdU8 = c2[b..][0..SIMD_WIDTH].*;
        const r3: SimdU8 = c3[b..][0..SIMD_WIDTH].*;

        const d0_lo = vq_lo - (off0 + sc0 * @as(SimdF32, @floatFromInt(r0 & mask_lo)));
        const d0_hi = vq_hi - (off0 + sc0 * @as(SimdF32, @floatFromInt(r0 >> shift_hi)));
        s0 += d0_lo * d0_lo + d0_hi * d0_hi;

        const d1_lo = vq_lo - (off1 + sc1 * @as(SimdF32, @floatFromInt(r1 & mask_lo)));
        const d1_hi = vq_hi - (off1 + sc1 * @as(SimdF32, @floatFromInt(r1 >> shift_hi)));
        s1 += d1_lo * d1_lo + d1_hi * d1_hi;

        const d2_lo = vq_lo - (off2 + sc2 * @as(SimdF32, @floatFromInt(r2 & mask_lo)));
        const d2_hi = vq_hi - (off2 + sc2 * @as(SimdF32, @floatFromInt(r2 >> shift_hi)));
        s2 += d2_lo * d2_lo + d2_hi * d2_hi;

        const d3_lo = vq_lo - (off3 + sc3 * @as(SimdF32, @floatFromInt(r3 & mask_lo)));
        const d3_hi = vq_hi - (off3 + sc3 * @as(SimdF32, @floatFromInt(r3 >> shift_hi)));
        s3 += d3_lo * d3_lo + d3_hi * d3_hi;
    }

    var res = [4]f32{
        @reduce(.Add, s0),
        @reduce(.Add, s1),
        @reduce(.Add, s2),
        @reduce(.Add, s3),
    };

    while (b < pairs) : (b += 1) {
        const q_lo = pq.q_even[b];
        const q_hi = pq.q_odd[b];
        const c_arr = [4]u8{ c0[b], c1[b], c2[b], c3[b] };
        inline for (0..4) |k| {
            const dl = q_lo - (metas[k].offset + metas[k].scale * @as(f32, @floatFromInt(c_arr[k] & 0x0F)));
            const dh = q_hi - (metas[k].offset + metas[k].scale * @as(f32, @floatFromInt(c_arr[k] >> 4)));
            res[k] += dl * dl + dh * dh;
        }
    }
    if ((pq.dimensions & 1) == 1) {
        const q_last = pq.sq4_q_last;
        const last_arr = [4]u8{ c0[pairs], c1[pairs], c2[pairs], c3[pairs] };
        inline for (0..4) |k| {
            const dl = q_last - (metas[k].offset + metas[k].scale * @as(f32, @floatFromInt(last_arr[k] & 0x0F)));
            res[k] += dl * dl;
        }
    }
    return res;
}

inline fn bq1WeightedBitDot(planes: *const [8][64]u64, word_count: usize, codes: []const u8) u32 {
    var weighted: u32 = 0;
    for (0..word_count) |w| {
        const bw = std.mem.readInt(u64, codes[w * 8 ..][0..8], .little);
        inline for (0..8) |p| {
            weighted += @as(u32, @popCount(planes[p][w] & bw)) << @intCast(p);
        }
    }
    return weighted;
}

inline fn bq1WeightedBitDotBatch4(
    planes: *const [8][64]u64,
    word_count: usize,
    c0: []const u8,
    c1: []const u8,
    c2: []const u8,
    c3: []const u8,
) [4]u32 {
    var w0: u32 = 0;
    var w1: u32 = 0;
    var w2: u32 = 0;
    var w3: u32 = 0;
    for (0..word_count) |w| {
        const at = w * 8;
        const b0 = std.mem.readInt(u64, c0[at..][0..8], .little);
        const b1 = std.mem.readInt(u64, c1[at..][0..8], .little);
        const b2 = std.mem.readInt(u64, c2[at..][0..8], .little);
        const b3 = std.mem.readInt(u64, c3[at..][0..8], .little);
        inline for (0..8) |p| {
            const qp = planes[p][w];
            const sh: u5 = @intCast(p);
            w0 += @as(u32, @popCount(qp & b0)) << sh;
            w1 += @as(u32, @popCount(qp & b1)) << sh;
            w2 += @as(u32, @popCount(qp & b2)) << sh;
            w3 += @as(u32, @popCount(qp & b3)) << sh;
        }
    }
    return .{ w0, w1, w2, w3 };
}

inline fn bq1FinishDistance(pq: *const PreparedHotQuery, meta: Sq8Meta, weighted_bits: u32) f32 {
    if (pq.base.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0)) return 0.0;
    const n1_f: f32 = @floatFromInt(meta.flags >> 1);
    const sum_q_on_ones: f32 = pq.bq_q_offset * n1_f + pq.bq_q_scale * @as(f32, @floatFromInt(weighted_bits));
    const dot: f32 = meta.offset * pq.bq_q_hat_sum + meta.scale * sum_q_on_ones;
    return switch (pq.metric) {
        .cosine => 1.0 - std.math.clamp(dot, -1.0, 1.0),
        .inner_product => 0.0 - dot,
        .euclidean => blk: {
            const dims_f: f32 = @floatFromInt(pq.dimensions);
            const n0_f: f32 = @max(0.0, dims_f - n1_f);
            const hi = meta.offset + meta.scale;
            const u_norm_sq = n0_f * meta.offset * meta.offset + n1_f * hi * hi;
            break :blk @sqrt(@max(0.0, pq.bq_q_hat_norm_sq + u_norm_sq - 2.0 * dot));
        },
    };
}

pub fn hotDistance(pq: *const PreparedHotQuery, meta: Sq8Meta, codes: []const u8) f32 {
    return switch (pq.kind) {
        .sq8 => sq8Distance(pq.base, meta, codes),
        .sq4 => switch (pq.metric) {
            .euclidean => @sqrt(euclideanSq4F32(pq, meta, codes)),
            .cosine => blk: {
                if (pq.base.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0)) break :blk 0.0;
                const dot = meta.offset * pq.sq4_q_sum + meta.scale * dotSq4F32(pq, codes);
                break :blk 1.0 - std.math.clamp(dot, -1.0, 1.0);
            },
            .inner_product => blk: {
                if (pq.base.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0)) break :blk 0.0;
                const dot = meta.offset * pq.sq4_q_sum + meta.scale * dotSq4F32(pq, codes);
                break :blk 0.0 - dot;
            },
        },
        .bq1 => blk: {
            if (pq.base.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0)) break :blk 0.0;
            const wb = bq1WeightedBitDot(pq.bq_planes, pq.bq_word_count, codes);
            break :blk bq1FinishDistance(pq, meta, wb);
        },
    };
}

pub fn hotDistanceBatch4(
    pq: *const PreparedHotQuery,
    metas: [4]Sq8Meta,
    codes: [4][]const u8,
) [4]f32 {
    switch (pq.kind) {
        .sq8 => return sq8DistanceBatch4(pq.base, metas, codes),
        .sq4 => switch (pq.metric) {
            .euclidean => {
                const sq = euclideanSq4F32Batch4(pq, metas, codes[0], codes[1], codes[2], codes[3]);
                return .{ @sqrt(sq[0]), @sqrt(sq[1]), @sqrt(sq[2]), @sqrt(sq[3]) };
            },
            .cosine => {
                if (pq.base.is_zero) return .{ 0.0, 0.0, 0.0, 0.0 };
                const raw_dots = dotSq4F32Batch4(pq, codes[0], codes[1], codes[2], codes[3]);
                var out: [4]f32 = undefined;
                inline for (0..4) |k| {
                    if (metas[k].flags & Sq8Meta.FLAG_ZERO_VECTOR != 0) {
                        out[k] = 0.0;
                    } else {
                        const dot = metas[k].offset * pq.sq4_q_sum + metas[k].scale * raw_dots[k];
                        out[k] = 1.0 - std.math.clamp(dot, -1.0, 1.0);
                    }
                }
                return out;
            },
            .inner_product => {
                if (pq.base.is_zero) return .{ 0.0, 0.0, 0.0, 0.0 };
                const raw_dots = dotSq4F32Batch4(pq, codes[0], codes[1], codes[2], codes[3]);
                var out: [4]f32 = undefined;
                inline for (0..4) |k| {
                    if (metas[k].flags & Sq8Meta.FLAG_ZERO_VECTOR != 0) {
                        out[k] = 0.0;
                    } else {
                        const dot = metas[k].offset * pq.sq4_q_sum + metas[k].scale * raw_dots[k];
                        out[k] = 0.0 - dot;
                    }
                }
                return out;
            },
        },
        .bq1 => {
            if (pq.base.is_zero) return .{ 0.0, 0.0, 0.0, 0.0 };
            const wbs = bq1WeightedBitDotBatch4(pq.bq_planes, pq.bq_word_count, codes[0], codes[1], codes[2], codes[3]);
            return .{
                bq1FinishDistance(pq, metas[0], wbs[0]),
                bq1FinishDistance(pq, metas[1], wbs[1]),
                bq1FinishDistance(pq, metas[2], wbs[2]),
                bq1FinishDistance(pq, metas[3], wbs[3]),
            };
        },
    }
}

pub fn hotErrorBound(pq: *const PreparedHotQuery, meta: Sq8Meta) f32 {
    return switch (pq.kind) {
        .sq8, .sq4 => sq8ErrorBound(pq.base, meta),
        .bq1 => switch (pq.metric) {
            .euclidean => if (pq.base.is_zero) meta.l2_err else meta.l2_err + pq.bq_q_l2_err,
            .cosine => if (pq.base.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0))
                0.0
            else
                meta.l2_err + pq.bq_q_l2_err,
            .inner_product => blk: {
                if (pq.base.is_zero or (meta.flags & Sq8Meta.FLAG_ZERO_VECTOR != 0)) break :blk 0.0;
                const n1_f: f32 = @floatFromInt(meta.flags >> 1);
                const n0_f: f32 = @max(0.0, @as(f32, @floatFromInt(pq.dimensions)) - n1_f);
                const hi = meta.offset + meta.scale;
                const u_tilde_norm = @sqrt(@max(0.0, n0_f * meta.offset * meta.offset + n1_f * hi * hi));
                break :blk pq.base.q_norm * meta.l2_err + pq.bq_q_l2_err * u_tilde_norm;
            },
        },
    };
}

fn computeSq4CodeStats(metric: Sq8Metric, packed_codes: []const u8) Sq8CodeStats {
    const Vec8U8 = @Vector(8, u8);
    const Vec8U16 = @Vector(8, u16);
    const Vec8U32 = @Vector(8, u32);
    const mask_lo: Vec8U8 = @splat(0x0F);
    const shift_hi: @Vector(8, u3) = @splat(4);
    const len = packed_codes.len;

    switch (metric) {
        .cosine, .inner_product => {
            var sum_vec: Vec8U32 = @splat(0);
            var i: usize = 0;
            while (i + 8 <= len) : (i += 8) {
                const raw: Vec8U8 = packed_codes[i..][0..8].*;
                const lo: Vec8U16 = raw & mask_lo;
                const hi: Vec8U16 = raw >> shift_hi;
                sum_vec += @as(Vec8U32, lo + hi);
            }
            var s: u32 = @reduce(.Add, sum_vec);
            while (i < len) : (i += 1) {
                s += (packed_codes[i] & 0x0F) + (packed_codes[i] >> 4);
            }
            return .{ .sum = s, .sum_sq = 0 };
        },
        .euclidean => {
            var sum_vec: Vec8U32 = @splat(0);
            var sq_vec: Vec8U32 = @splat(0);
            var i: usize = 0;
            while (i + 8 <= len) : (i += 8) {
                const raw: Vec8U8 = packed_codes[i..][0..8].*;
                const lo: Vec8U16 = raw & mask_lo;
                const hi: Vec8U16 = raw >> shift_hi;
                sum_vec += @as(Vec8U32, lo + hi);
                sq_vec += @as(Vec8U32, lo * lo + hi * hi);
            }
            var s: u32 = @reduce(.Add, sum_vec);
            var sq: u32 = @reduce(.Add, sq_vec);
            while (i < len) : (i += 1) {
                const lo: u32 = packed_codes[i] & 0x0F;
                const hi: u32 = packed_codes[i] >> 4;
                s += lo + hi;
                sq += lo * lo + hi * hi;
            }
            return .{ .sum = s, .sum_sq = sq };
        },
    }
}

fn sq4DotCrossPacked(codes_a: []const u8, codes_b: []const u8) u32 {
    std.debug.assert(codes_a.len == codes_b.len);
    const Vec8U8 = @Vector(8, u8);
    const Vec8U16 = @Vector(8, u16);
    const Vec8U32 = @Vector(8, u32);
    const mask_lo: Vec8U8 = @splat(0x0F);
    const shift_hi: @Vector(8, u3) = @splat(4);
    const len = codes_a.len;

    var acc: Vec8U32 = @splat(0);
    var i: usize = 0;
    while (i + 8 <= len) : (i += 8) {
        const ra: Vec8U8 = codes_a[i..][0..8].*;
        const rb: Vec8U8 = codes_b[i..][0..8].*;
        const alo: Vec8U16 = ra & mask_lo;
        const ahi: Vec8U16 = ra >> shift_hi;
        const blo: Vec8U16 = rb & mask_lo;
        const bhi: Vec8U16 = rb >> shift_hi;
        acc += @as(Vec8U32, alo * blo + ahi * bhi);
    }
    var sum_ab: u32 = @reduce(.Add, acc);
    while (i < len) : (i += 1) {
        const alo: u32 = codes_a[i] & 0x0F;
        const ahi: u32 = codes_a[i] >> 4;
        const blo: u32 = codes_b[i] & 0x0F;
        const bhi: u32 = codes_b[i] >> 4;
        sum_ab += alo * blo + ahi * bhi;
    }
    return sum_ab;
}

fn bq1DotCrossBits(codes_a: []const u8, codes_b: []const u8) u32 {
    std.debug.assert(codes_a.len == codes_b.len);
    const word_count = codes_a.len / 8;
    var n11: u32 = 0;
    for (0..word_count) |w| {
        const wa = std.mem.readInt(u64, codes_a[w * 8 ..][0..8], .little);
        const wb = std.mem.readInt(u64, codes_b[w * 8 ..][0..8], .little);
        n11 += @popCount(wa & wb);
    }
    return n11;
}

fn pairDistanceFromCrossAndStats(
    dimensions: u16,
    metric: Sq8Metric,
    meta_a: Sq8Meta,
    stats_a: Sq8CodeStats,
    meta_b: Sq8Meta,
    stats_b: Sq8CodeStats,
    sum_ab: u32,
) f32 {
    const n_f64: f64 = @floatFromInt(dimensions);
    switch (metric) {
        .euclidean => {
            const oa: f64 = meta_a.offset;
            const sa: f64 = meta_a.scale;
            const ob: f64 = meta_b.offset;
            const sb: f64 = meta_b.scale;
            const delta: f64 = oa - ob;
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
            const oa: f64 = meta_a.offset;
            const sa: f64 = meta_a.scale;
            const ob: f64 = meta_b.offset;
            const sb: f64 = meta_b.scale;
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

pub fn computeHotCodeStats(kind: QuantKind, metric: Sq8Metric, meta: Sq8Meta, codes: []const u8) Sq8CodeStats {
    return switch (kind) {
        .sq8 => computeSq8CodeStats(metric, codes),
        .sq4 => computeSq4CodeStats(metric, codes),
        .bq1 => blk: {
            const n1: u32 = meta.flags >> 1;
            // For 1-bit codes b_i in {0, 1}, b_i^2 == b_i, so sum_sq == sum!
            break :blk .{ .sum = n1, .sum_sq = n1 };
        },
    };
}

pub fn hotPairDistanceWithStats(
    kind: QuantKind,
    dimensions: u16,
    metric: Sq8Metric,
    meta_a: Sq8Meta,
    codes_a: []const u8,
    stats_a: Sq8CodeStats,
    meta_b: Sq8Meta,
    codes_b: []const u8,
    stats_b: Sq8CodeStats,
) f32 {
    return switch (kind) {
        .sq8 => sq8PairDistanceWithStats(metric, meta_a, codes_a, stats_a, meta_b, codes_b, stats_b),
        .sq4 => pairDistanceFromCrossAndStats(
            dimensions,
            metric,
            meta_a,
            stats_a,
            meta_b,
            stats_b,
            sq4DotCrossPacked(codes_a, codes_b),
        ),
        .bq1 => pairDistanceFromCrossAndStats(
            dimensions,
            metric,
            meta_a,
            stats_a,
            meta_b,
            stats_b,
            bq1DotCrossBits(codes_a, codes_b),
        ),
    };
}

pub fn hotPairDistance(
    kind: QuantKind,
    dimensions: u16,
    metric: Sq8Metric,
    meta_a: Sq8Meta,
    codes_a: []const u8,
    meta_b: Sq8Meta,
    codes_b: []const u8,
) f32 {
    return switch (kind) {
        .sq8 => sq8PairDistance(metric, meta_a, codes_a, meta_b, codes_b),
        .sq4, .bq1 => blk: {
            const stats_a = computeHotCodeStats(kind, metric, meta_a, codes_a);
            const stats_b = computeHotCodeStats(kind, metric, meta_b, codes_b);
            break :blk hotPairDistanceWithStats(kind, dimensions, metric, meta_a, codes_a, stats_a, meta_b, codes_b, stats_b);
        },
    };
}

test "Hadamard rotation is strictly orthogonal and invertible across odd and even dimensions" {
    var prng = std.Random.DefaultPrng.init(0x4841_4441_4D41_5244);
    const r = prng.random();
    const dims_list = [_]usize{ 1, 7, 19, 64, 384, 768, 1024, 1535, 1536 };

    var a_orig: [1536]f32 = undefined;
    var b_orig: [1536]f32 = undefined;
    var a_rot: [1536]f32 = undefined;
    var b_rot: [1536]f32 = undefined;

    for (dims_list) |d| {
        for (0..d) |i| {
            a_orig[i] = r.float(f32) * 4.0 - 2.0;
            b_orig[i] = r.float(f32) * 4.0 - 2.0;
        }
        @memcpy(a_rot[0..d], a_orig[0..d]);
        @memcpy(b_rot[0..d], b_orig[0..d]);

        hadamardRotateInPlace(a_rot[0..d]);
        hadamardRotateInPlace(b_rot[0..d]);

        try testing.expectApproxEqAbs(dotProduct(a_orig[0..d], b_orig[0..d]), dotProduct(a_rot[0..d], b_rot[0..d]), 1e-3);
        try testing.expectApproxEqAbs(euclideanDistance(a_orig[0..d], b_orig[0..d]), euclideanDistance(a_rot[0..d], b_rot[0..d]), 1e-3);

        hadamardUnrotateInPlace(a_rot[0..d]);
        for (0..d) |i| {
            try testing.expectApproxEqAbs(a_orig[i], a_rot[i], 1e-5);
        }
    }
}

test "SQ4 and BQ1 analytical error bounds, 4-way batch parity, and pair distances hold across all metrics" {
    var prng = std.Random.DefaultPrng.init(0x5134_4251_3130_3234);
    const r = prng.random();
    const kinds = [_]QuantKind{ .sq4, .bq1 };
    const metrics = [_]Sq8Metric{ .cosine, .euclidean, .inner_product };
    const dims_list = [_]u16{ 19, 64, 384, 1024, 1536 };

    var q_buf: [1536]f32 = undefined;
    var v_bufs: [4][1536]f32 = undefined;
    var code_bufs: [4][1536]u8 = undefined;
    var deq_a: [1536]f32 = undefined;
    var deq_b: [1536]f32 = undefined;
    var hot_scratch = HotQueryScratch{};

    for (kinds) |kind| {
        for (metrics) |metric| {
            for (dims_list) |d| {
                const du: usize = d;
                const cbytes = kind.codeBytes(d);
                for (0..du) |i| {
                    // Add an anisotropic cone bias + spike to stress Hadamard & nibble quantization.
                    const bias: f32 = if (i == 0) 2.5 else 0.35;
                    q_buf[i] = bias + (r.float(f32) * 2.0 - 1.0);
                    for (0..4) |k| {
                        v_bufs[k][i] = bias + (r.float(f32) * 2.0 - 1.0);
                    }
                }

                var metas: [4]Sq8Meta = undefined;
                var code_slices: [4][]const u8 = undefined;
                for (0..4) |k| {
                    metas[k] = quantizeHot(kind, metric, v_bufs[k][0..du], code_bufs[k][0..cbytes]);
                    code_slices[k] = code_bufs[k][0..cbytes];
                }

                const pq = PreparedHotQuery.init(kind, metric, q_buf[0..du], &hot_scratch);
                const batch = hotDistanceBatch4(&pq, metas, code_slices);

                for (0..4) |k| {
                    const single = hotDistance(&pq, metas[k], code_slices[k]);
                    try testing.expectApproxEqAbs(single, batch[k], 1e-4);

                    const exact = switch (metric) {
                        .cosine => cosineDistance(q_buf[0..du], v_bufs[k][0..du]),
                        .euclidean => euclideanDistance(q_buf[0..du], v_bufs[k][0..du]),
                        .inner_product => innerProductDistance(q_buf[0..du], v_bufs[k][0..du]),
                    };
                    const bound = hotErrorBound(&pq, metas[k]);
                    try testing.expect(@abs(exact - single) <= bound + 1e-4);
                }

                dequantizeHot(kind, metas[0], code_slices[0], deq_a[0..du]);
                dequantizeHot(kind, metas[1], code_slices[1], deq_b[0..du]);
                const pair_hot = hotPairDistance(kind, d, metric, metas[0], code_slices[0], metas[1], code_slices[1]);
                const pair_deq = switch (metric) {
                    .cosine => cosineDistance(deq_a[0..du], deq_b[0..du]),
                    .euclidean => euclideanDistance(deq_a[0..du], deq_b[0..du]),
                    .inner_product => innerProductDistance(deq_a[0..du], deq_b[0..du]),
                };
                try testing.expectApproxEqAbs(pair_deq, pair_hot, 2e-3);
            }
        }
    }
}
