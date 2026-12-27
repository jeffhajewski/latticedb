//! Native GGUF BERT Embedding Execution Engine.
//!
//! Executes bidirectional BERT-family encoder models directly inside `liblattice`
//! with zero external ML runtimes:
//! - macOS & iOS: Two-gear hardware dispatch using `Accelerate.framework` (`cblas_sgemm`
//!   on Apple's AMX coprocessor) for sub-millisecond single-query inference and
//!   `Metal.framework` tiled GPU compute shaders over shared unified memory for
//!   large sequences and batches.
//! - Linux & Windows: `@Vector(8, f32)` SIMD matrix kernels + multi-core `std.Thread`
//!   batch parallelism.

const std = @import("std");
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;

const gguf = @import("gguf.zig");
const GgufModel = gguf.GgufModel;
const GgufError = gguf.GgufError;
const TensorInfo = gguf.TensorInfo;
const PoolingType = gguf.PoolingType;

const apple = @import("apple_accel.zig");
const MetalContext = apple.MetalContext;
const SharedF32Buffer = apple.SharedF32Buffer;
const MetalLinearOp = apple.MetalLinearOp;

pub const LocalEmbedError = GgufError || error{
    ExecutionFailed,
};

pub const BackendMode = enum {
    /// Automatic dispatch: Metal GPU on large/batched Darwin workloads,
    /// Accelerate AMX on short Darwin queries, `@Vector` SIMD CPU elsewhere.
    auto,
    /// Force Apple Metal GPU compute shaders (Darwin only).
    metal_gpu,
    /// Force Apple Accelerate AMX `cblas_sgemm` (Darwin only).
    accelerate_amx,
    /// Force portable `@Vector(8, f32)` SIMD CPU kernels.
    simd_cpu,
};

const LayerWeights = struct {
    q_w: SharedF32Buffer,
    q_b: SharedF32Buffer,
    k_w: SharedF32Buffer,
    k_b: SharedF32Buffer,
    v_w: SharedF32Buffer,
    v_b: SharedF32Buffer,
    out_w: SharedF32Buffer,
    out_b: SharedF32Buffer,
    attn_norm_w: []f32,
    attn_norm_b: []f32,
    ffn_up_w: SharedF32Buffer,
    ffn_up_b: SharedF32Buffer,
    ffn_down_w: SharedF32Buffer,
    ffn_down_b: SharedF32Buffer,
    layer_norm_w: []f32,
    layer_norm_b: []f32,

    fn deinit(self: *LayerWeights, allocator: Allocator) void {
        self.q_w.deinit(allocator);
        self.q_b.deinit(allocator);
        self.k_w.deinit(allocator);
        self.k_b.deinit(allocator);
        self.v_w.deinit(allocator);
        self.v_b.deinit(allocator);
        self.out_w.deinit(allocator);
        self.out_b.deinit(allocator);
        allocator.free(self.attn_norm_w);
        allocator.free(self.attn_norm_b);
        self.ffn_up_w.deinit(allocator);
        self.ffn_up_b.deinit(allocator);
        self.ffn_down_w.deinit(allocator);
        self.ffn_down_b.deinit(allocator);
        allocator.free(self.layer_norm_w);
        allocator.free(self.layer_norm_b);
    }
};

pub const ClassifierHead = struct {
    pooler_w: ?[]f32 = null, // [d_model * d_model]
    pooler_b: ?[]f32 = null, // [d_model]
    out_w: []f32, // [n_labels * d_model]
    out_b: []f32, // [n_labels]
    n_labels: usize,

    fn deinit(self: *ClassifierHead, allocator: Allocator) void {
        if (self.pooler_w) |pw| allocator.free(pw);
        if (self.pooler_b) |pb| allocator.free(pb);
        allocator.free(self.out_w);
        allocator.free(self.out_b);
    }
};

pub const LocalEmbedEngine = struct {
    allocator: Allocator,
    model: GgufModel,
    metal: ?MetalContext,
    token_embd: TensorInfo,
    pos_embd: []f32, // [context_length * d_model]
    type_embd0: []f32, // [d_model] (segment 0)
    type_embd1: []f32, // [d_model] (segment 1)
    embd_norm_w: []f32,
    embd_norm_b: []f32,
    layers: []LayerWeights,
    classifier: ?ClassifierHead = null,
    metal_token_threshold: usize = 96,

    const Self = @This();

    pub fn initFromFile(allocator: Allocator, path: []const u8) LocalEmbedError!*Self {
        var model = try GgufModel.openFile(allocator, path);
        errdefer model.deinit();
        return initFromModel(allocator, model);
    }

    pub fn initFromSlice(allocator: Allocator, bytes: []const u8) LocalEmbedError!*Self {
        var model = try GgufModel.fromBorrowedSlice(allocator, bytes);
        errdefer model.deinit();
        return initFromModel(allocator, model);
    }

    pub fn initFromModel(allocator: Allocator, model_in: GgufModel) LocalEmbedError!*Self {
        var model = model_in;
        var metal = MetalContext.tryInit();
        errdefer if (metal) |*m| m.deinit();
        const m_ptr: ?*const MetalContext = if (metal != null) &metal.? else null;

        const d_model: usize = @intCast(model.hparams.embedding_length);
        const d_ff: usize = @intCast(model.hparams.feed_forward_length);
        const ctx_len: usize = @intCast(model.hparams.context_length);
        const n_layers: usize = @intCast(model.hparams.block_count);

        const token_embd = try model.getTensor("token_embd.weight");
        if (token_embd.colCount() != d_model) return GgufError.InvalidTensorShape;

        const pos_info = try model.getTensor("position_embd.weight");
        if (pos_info.colCount() != d_model or pos_info.rowCount() < ctx_len) return GgufError.InvalidTensorShape;
        const pos_embd = allocator.alloc(f32, pos_info.elementCount()) catch return GgufError.OutOfMemory;
        errdefer allocator.free(pos_embd);
        pos_info.dequantizeAll(pos_embd);

        const type_embd0 = allocator.alloc(f32, d_model) catch return GgufError.OutOfMemory;
        errdefer allocator.free(type_embd0);
        const type_embd1 = allocator.alloc(f32, d_model) catch return GgufError.OutOfMemory;
        errdefer allocator.free(type_embd1);
        if (model.tensors.get("token_types.weight")) |tt_info| {
            if (tt_info.colCount() != d_model) return GgufError.InvalidTensorShape;
            tt_info.dequantizeRow(0, type_embd0);
            if (tt_info.rowCount() >= 2) {
                tt_info.dequantizeRow(1, type_embd1);
            } else {
                @memcpy(type_embd1, type_embd0);
            }
        } else {
            @memset(type_embd0, 0.0);
            @memset(type_embd1, 0.0);
        }

        const embd_norm_w = try loadVec1D(allocator, &model, "token_embd_norm.weight", d_model);
        errdefer allocator.free(embd_norm_w);
        const embd_norm_b = try loadVec1D(allocator, &model, "token_embd_norm.bias", d_model);
        errdefer allocator.free(embd_norm_b);

        const layers = allocator.alloc(LayerWeights, n_layers) catch return GgufError.OutOfMemory;
        var built_layers: usize = 0;
        errdefer {
            for (layers[0..built_layers]) |*lw| lw.deinit(allocator);
            allocator.free(layers);
        }

        var name_buf: [96]u8 = undefined;
        while (built_layers < n_layers) : (built_layers += 1) {
            layers[built_layers] = try loadLayerWeights(
                allocator,
                &model,
                m_ptr,
                built_layers,
                d_model,
                d_ff,
                &name_buf,
            );
        }

        var classifier = try loadOptionalClassifierHead(allocator, &model, d_model);
        errdefer if (classifier) |*ch| ch.deinit(allocator);

        const self = allocator.create(Self) catch return GgufError.OutOfMemory;
        self.* = .{
            .allocator = allocator,
            .model = model,
            .metal = metal,
            .token_embd = token_embd,
            .pos_embd = pos_embd,
            .type_embd0 = type_embd0,
            .type_embd1 = type_embd1,
            .embd_norm_w = embd_norm_w,
            .embd_norm_b = embd_norm_b,
            .layers = layers,
            .classifier = classifier,
        };
        return self;
    }

    pub fn deinit(self: *Self) void {
        const allocator = self.allocator;
        if (self.classifier) |*ch| ch.deinit(allocator);
        for (self.layers) |*lw| lw.deinit(allocator);
        allocator.free(self.layers);
        allocator.free(self.embd_norm_b);
        allocator.free(self.embd_norm_w);
        allocator.free(self.type_embd1);
        allocator.free(self.type_embd0);
        allocator.free(self.pos_embd);
        if (self.metal) |*m| m.deinit();
        self.model.deinit();
        allocator.destroy(self);
    }

    pub fn isCrossEncoder(self: *const Self) bool {
        return self.classifier != null;
    }

    pub fn dimensions(self: *const Self) u32 {
        return self.model.hparams.embedding_length;
    }

    pub fn backendDescription(self: *const Self) []const u8 {
        if (self.metal != null) return "apple_metal_amx";
        if (apple.accelerateAvailable()) return "apple_accelerate_amx";
        return "simd_cpu";
    }

    pub fn backendName(self: *const Self) []const u8 {
        return self.backendDescription();
    }

    pub fn hasMetalGpu(self: *const Self) bool {
        return self.metal != null;
    }

    /// Embed a single UTF-8 string into an L2-normalized `f32` vector owned by `allocator`.
    pub fn embed(self: *const Self, allocator: Allocator, text: []const u8) LocalEmbedError![]f32 {
        return self.embedWithMode(allocator, text, .auto);
    }

    pub fn embedWithMode(
        self: *const Self,
        allocator: Allocator,
        text: []const u8,
        mode: BackendMode,
    ) LocalEmbedError![]f32 {
        const d_model: usize = @intCast(self.model.hparams.embedding_length);
        const out = allocator.alloc(f32, d_model) catch return GgufError.OutOfMemory;
        errdefer allocator.free(out);

        const texts = [_][]const u8{text};
        try self.embedBatchIntoWithMode(allocator, &texts, out, mode);
        return out;
    }

    /// Embed `texts.len` strings into a flat `[texts.len * dimensions()]` buffer owned by `allocator`.
    /// Concatenates tokens across all sequences in the batch so linear projections (`Q, K, V, Out, FFN`)
    /// run as single packed matrix multiplications on Metal GPU / AMX / SIMD!
    pub fn embedBatchFlat(
        self: *const Self,
        allocator: Allocator,
        texts: []const []const u8,
    ) LocalEmbedError![]f32 {
        return self.embedBatchFlatWithMode(allocator, texts, .auto);
    }

    pub fn embedBatchFlatWithMode(
        self: *const Self,
        allocator: Allocator,
        texts: []const []const u8,
        mode: BackendMode,
    ) LocalEmbedError![]f32 {
        const d_model: usize = @intCast(self.model.hparams.embedding_length);
        const total = std.math.mul(usize, texts.len, d_model) catch return GgufError.OutOfMemory;
        const out = allocator.alloc(f32, total) catch return GgufError.OutOfMemory;
        errdefer allocator.free(out);
        if (texts.len == 0) return out;

        // Process in packed waves of up to 32 sequences (<= ~4K-16K tokens per wave)
        // to bound scratch memory while keeping Metal GPU / AMX fully saturated.
        const wave_cap: usize = 32;
        var base: usize = 0;
        while (base < texts.len) : (base += wave_cap) {
            const end = @min(base + wave_cap, texts.len);
            const sub_out = out[base * d_model .. end * d_model];
            try self.embedBatchIntoWithMode(allocator, texts[base..end], sub_out, mode);
        }
        return out;
    }

    fn embedBatchIntoWithMode(
        self: *const Self,
        allocator: Allocator,
        texts: []const []const u8,
        out_flat: []f32,
        mode: BackendMode,
    ) LocalEmbedError!void {
        if (texts.len == 0) return;

        const d_model: usize = @intCast(self.model.hparams.embedding_length);
        const d_ff: usize = @intCast(self.model.hparams.feed_forward_length);
        const n_heads: usize = @intCast(self.model.hparams.head_count);
        const head_dim = d_model / n_heads;
        const max_seq: usize = @intCast(self.model.hparams.context_length);
        const eps = self.model.hparams.layer_norm_eps;

        std.debug.assert(out_flat.len == texts.len * d_model);

        // 1. Tokenize all sequences and pack their token ranges `[seq_offsets[s] .. seq_offsets[s+1]]`
        const max_possible_tokens = texts.len * max_seq;
        const all_ids = allocator.alloc(u32, max_possible_tokens) catch return GgufError.OutOfMemory;
        defer allocator.free(all_ids);
        const seq_offsets = allocator.alloc(usize, texts.len + 1) catch return GgufError.OutOfMemory;
        defer allocator.free(seq_offsets);

        var total_tokens: usize = 0;
        var max_seq_in_batch: usize = 0;
        seq_offsets[0] = 0;
        for (texts, 0..) |txt, s_idx| {
            const len = try self.model.tokenizer.encode(
                allocator,
                txt,
                all_ids[total_tokens .. total_tokens + max_seq],
            );
            total_tokens += len;
            if (len > max_seq_in_batch) max_seq_in_batch = len;
            seq_offsets[s_idx + 1] = total_tokens;
        }

        const use_metal = switch (mode) {
            .metal_gpu => self.metal != null,
            .accelerate_amx, .simd_cpu => false,
            .auto => self.metal != null and total_tokens >= self.metal_token_threshold,
        };
        const use_accelerate = switch (mode) {
            .accelerate_amx => apple.accelerateAvailable(),
            .metal_gpu => false,
            .simd_cpu => false,
            .auto => apple.accelerateAvailable() and !use_metal,
        };
        const m_ctx: ?*const MetalContext = if (use_metal) &self.metal.? else null;

        // 2. Allocate packed workspace buffers (`[total_tokens, d_model]` and `[total_tokens, d_ff]`)
        var x_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer x_buf.deinit(allocator);
        var q_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer q_buf.deinit(allocator);
        var k_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer k_buf.deinit(allocator);
        var v_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer v_buf.deinit(allocator);
        var ctx_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer ctx_buf.deinit(allocator);
        var proj_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer proj_buf.deinit(allocator);
        var ffn_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_ff) catch return GgufError.OutOfMemory;
        defer ffn_buf.deinit(allocator);

        const attn_scores = allocator.alloc(f32, max_seq_in_batch) catch return GgufError.OutOfMemory;
        defer allocator.free(attn_scores);

        // 3. Embedding lookup (`token_embd[id] + pos_embd[pos] + type_embd[0]`) + `LayerNorm`
        const vocab_rows = self.token_embd.rowCount();
        for (0..texts.len) |s_idx| {
            const start = seq_offsets[s_idx];
            const end = seq_offsets[s_idx + 1];
            for (start..end, 0..) |tok_global, pos| {
                const tid: usize = @intCast(all_ids[tok_global]);
                const safe_tid = if (tid < vocab_rows) tid else @as(usize, self.model.tokenizer.unk_token_id);
                const dst = x_buf.slice[tok_global * d_model ..][0..d_model];
                self.token_embd.dequantizeRow(safe_tid, dst);

                const pos_row = self.pos_embd[pos * d_model ..][0..d_model];
                for (0..d_model) |c| {
                    dst[c] += pos_row[c] + self.type_embd0[c];
                }
                layerNormRowInPlace(dst, self.embd_norm_w, self.embd_norm_b, eps);
            }
        }

        // 4. Transformer Encoder Blocks (`0 .. block_count`)
        const inv_sqrt_hd: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));

        for (self.layers) |*layer| {
            // 4a. Q, K, V linear projections across all packed tokens in one shot!
            if (use_metal) {
                const qkv_ops = [_]MetalLinearOp{
                    .{ .x_buf = &x_buf, .w_buf = &layer.q_w, .bias_buf = &layer.q_b, .y_buf = &q_buf, .m = total_tokens, .n = d_model, .k = d_model },
                    .{ .x_buf = &x_buf, .w_buf = &layer.k_w, .bias_buf = &layer.k_b, .y_buf = &k_buf, .m = total_tokens, .n = d_model, .k = d_model },
                    .{ .x_buf = &x_buf, .w_buf = &layer.v_w, .bias_buf = &layer.v_b, .y_buf = &v_buf, .m = total_tokens, .n = d_model, .k = d_model },
                };
                if (!self.metal.?.runLinearOps(&qkv_ops)) return LocalEmbedError.ExecutionFailed;
            } else if (use_accelerate) {
                apple.accelerateLinearBias(x_buf.slice, layer.q_w.slice, layer.q_b.slice, q_buf.slice, total_tokens, d_model, d_model, false);
                apple.accelerateLinearBias(x_buf.slice, layer.k_w.slice, layer.k_b.slice, k_buf.slice, total_tokens, d_model, d_model, false);
                apple.accelerateLinearBias(x_buf.slice, layer.v_w.slice, layer.v_b.slice, v_buf.slice, total_tokens, d_model, d_model, false);
            } else {
                simdLinearBias(x_buf.slice, layer.q_w.slice, layer.q_b.slice, q_buf.slice, total_tokens, d_model, d_model, false);
                simdLinearBias(x_buf.slice, layer.k_w.slice, layer.k_b.slice, k_buf.slice, total_tokens, d_model, d_model, false);
                simdLinearBias(x_buf.slice, layer.v_w.slice, layer.v_b.slice, v_buf.slice, total_tokens, d_model, d_model, false);
            }

            // 4b. Per-sequence bidirectional Multi-Head Scaled Dot-Product Self-Attention
            for (0..texts.len) |s_idx| {
                const start = seq_offsets[s_idx];
                const seq_len = seq_offsets[s_idx + 1] - start;
                const scores = attn_scores[0..seq_len];

                for (0..n_heads) |h| {
                    const h_off = h * head_dim;
                    for (0..seq_len) |qi| {
                        const q_vec = q_buf.slice[(start + qi) * d_model + h_off ..][0..head_dim];
                        var max_score: f32 = -std.math.inf(f32);

                        for (0..seq_len) |ki| {
                            const k_vec = k_buf.slice[(start + ki) * d_model + h_off ..][0..head_dim];
                            const s = simdDot(q_vec, k_vec) * inv_sqrt_hd;
                            scores[ki] = s;
                            if (s > max_score) max_score = s;
                        }

                        var sum_exp: f32 = 0.0;
                        for (scores) |*s| {
                            const e = @exp(s.* - max_score);
                            s.* = e;
                            sum_exp += e;
                        }
                        const inv_sum = 1.0 / sum_exp;

                        const out_vec = ctx_buf.slice[(start + qi) * d_model + h_off ..][0..head_dim];
                        @memset(out_vec, 0.0);
                        for (0..seq_len) |vi| {
                            const weight = scores[vi] * inv_sum;
                            const v_vec = v_buf.slice[(start + vi) * d_model + h_off ..][0..head_dim];
                            simdAxpy(weight, v_vec, out_vec);
                        }
                    }
                }
            }

            // 4c. Attention Output Projection + Residual + LayerNorm
            if (use_metal) {
                const out_op = [_]MetalLinearOp{
                    .{ .x_buf = &ctx_buf, .w_buf = &layer.out_w, .bias_buf = &layer.out_b, .y_buf = &proj_buf, .m = total_tokens, .n = d_model, .k = d_model },
                };
                if (!self.metal.?.runLinearOps(&out_op)) return LocalEmbedError.ExecutionFailed;
            } else if (use_accelerate) {
                apple.accelerateLinearBias(ctx_buf.slice, layer.out_w.slice, layer.out_b.slice, proj_buf.slice, total_tokens, d_model, d_model, false);
            } else {
                simdLinearBias(ctx_buf.slice, layer.out_w.slice, layer.out_b.slice, proj_buf.slice, total_tokens, d_model, d_model, false);
            }

            addResidualAndLayerNorm(x_buf.slice, proj_buf.slice, layer.attn_norm_w, layer.attn_norm_b, total_tokens, d_model, eps);

            // 4d. Feed-Forward Network: `FFN_Down(GELU(FFN_Up(x)))` + Residual + LayerNorm
            if (use_metal) {
                // Both FFN_Up (with fused GPU GELU!) and FFN_Down encoded into ONE Metal command buffer!
                const ffn_ops = [_]MetalLinearOp{
                    .{ .x_buf = &x_buf, .w_buf = &layer.ffn_up_w, .bias_buf = &layer.ffn_up_b, .y_buf = &ffn_buf, .m = total_tokens, .n = d_ff, .k = d_model, .apply_gelu = true },
                    .{ .x_buf = &ffn_buf, .w_buf = &layer.ffn_down_w, .bias_buf = &layer.ffn_down_b, .y_buf = &proj_buf, .m = total_tokens, .n = d_model, .k = d_ff, .apply_gelu = false },
                };
                if (!self.metal.?.runLinearOps(&ffn_ops)) return LocalEmbedError.ExecutionFailed;
            } else if (use_accelerate) {
                apple.accelerateLinearBias(x_buf.slice, layer.ffn_up_w.slice, layer.ffn_up_b.slice, ffn_buf.slice, total_tokens, d_ff, d_model, true);
                apple.accelerateLinearBias(ffn_buf.slice, layer.ffn_down_w.slice, layer.ffn_down_b.slice, proj_buf.slice, total_tokens, d_model, d_ff, false);
            } else {
                simdLinearBias(x_buf.slice, layer.ffn_up_w.slice, layer.ffn_up_b.slice, ffn_buf.slice, total_tokens, d_ff, d_model, true);
                simdLinearBias(ffn_buf.slice, layer.ffn_down_w.slice, layer.ffn_down_b.slice, proj_buf.slice, total_tokens, d_model, d_ff, false);
            }

            addResidualAndLayerNorm(x_buf.slice, proj_buf.slice, layer.layer_norm_w, layer.layer_norm_b, total_tokens, d_model, eps);
        }

        // 5. Sequence Pooling (`CLS` vs `MEAN`) + L2 Unit Normalization
        const pooling: PoolingType = self.model.hparams.pooling_type;
        for (0..texts.len) |s_idx| {
            const start = seq_offsets[s_idx];
            const seq_len = seq_offsets[s_idx + 1] - start;
            const dst = out_flat[s_idx * d_model ..][0..d_model];

            switch (pooling) {
                .cls => {
                    @memcpy(dst, x_buf.slice[start * d_model ..][0..d_model]);
                },
                .mean, .none => {
                    @memset(dst, 0.0);
                    for (0..seq_len) |ti| {
                        const tok_vec = x_buf.slice[(start + ti) * d_model ..][0..d_model];
                        for (0..d_model) |c| {
                            dst[c] += tok_vec[c];
                        }
                    }
                    const inv_len: f32 = 1.0 / @as(f32, @floatFromInt(@max(seq_len, 1)));
                    for (dst) |*v| v.* *= inv_len;
                },
            }

            l2NormalizeInPlace(dst);
        }
    }

    /// Score a single `(query, doc)` pair in `[0.0, 1.0]` using native cross-encoder
    /// sequence classification (or bi-encoder cosine similarity fallback if the loaded
    /// GGUF has no sequence-classification head).
    pub fn rerank(
        self: *const Self,
        allocator: Allocator,
        query: []const u8,
        doc: []const u8,
    ) LocalEmbedError!f32 {
        return self.rerankWithMode(allocator, query, doc, .auto);
    }

    pub fn rerankWithMode(
        self: *const Self,
        allocator: Allocator,
        query: []const u8,
        doc: []const u8,
        mode: BackendMode,
    ) LocalEmbedError!f32 {
        var out: [1]f32 = .{0.0};
        const docs = [_][]const u8{doc};
        try self.rerankBatchWithMode(allocator, query, &docs, &out, mode);
        return out[0];
    }

    /// Score a batch of `docs` against `query`, writing normalized `[0.0, 1.0]` relevance
    /// scores into `out_scores` (`out_scores.len == docs.len`).
    pub fn rerankBatch(
        self: *const Self,
        allocator: Allocator,
        query: []const u8,
        docs: []const []const u8,
        out_scores: []f32,
    ) LocalEmbedError!void {
        return self.rerankBatchWithMode(allocator, query, docs, out_scores, .auto);
    }

    pub fn rerankBatchWithMode(
        self: *const Self,
        allocator: Allocator,
        query: []const u8,
        docs: []const []const u8,
        out_scores: []f32,
        mode: BackendMode,
    ) LocalEmbedError!void {
        std.debug.assert(out_scores.len == docs.len);
        if (docs.len == 0) return;

        if (self.classifier) |*head| {
            const wave_cap: usize = 32;
            var base: usize = 0;
            while (base < docs.len) : (base += wave_cap) {
                const end = @min(base + wave_cap, docs.len);
                try self.rerankCrossEncoderWave(
                    allocator,
                    head,
                    query,
                    docs[base..end],
                    out_scores[base..end],
                    mode,
                );
            }
            return;
        }

        // Bi-encoder fallback: embed query once + packed batch of docs, rescale cosine into [0, 1].
        const d_model: usize = @intCast(self.model.hparams.embedding_length);
        const q_vec = try self.embedWithMode(allocator, query, mode);
        defer allocator.free(q_vec);
        const d_vecs = try self.embedBatchFlatWithMode(allocator, docs, mode);
        defer allocator.free(d_vecs);

        for (0..docs.len) |i| {
            const dv = d_vecs[i * d_model ..][0..d_model];
            const cos = simdDot(q_vec, dv);
            out_scores[i] = std.math.clamp((cos + 1.0) * 0.5, 0.0, 1.0);
        }
    }

    fn rerankCrossEncoderWave(
        self: *const Self,
        allocator: Allocator,
        head: *const ClassifierHead,
        query: []const u8,
        docs: []const []const u8,
        out_scores: []f32,
        mode: BackendMode,
    ) LocalEmbedError!void {
        if (docs.len == 0) return;

        const d_model: usize = @intCast(self.model.hparams.embedding_length);
        const d_ff: usize = @intCast(self.model.hparams.feed_forward_length);
        const n_heads: usize = @intCast(self.model.hparams.head_count);
        const head_dim = d_model / n_heads;
        const max_seq: usize = @intCast(self.model.hparams.context_length);
        const eps = self.model.hparams.layer_norm_eps;

        const max_possible_tokens = docs.len * max_seq;
        const all_ids = allocator.alloc(u32, max_possible_tokens) catch return GgufError.OutOfMemory;
        defer allocator.free(all_ids);
        const all_types = allocator.alloc(u8, max_possible_tokens) catch return GgufError.OutOfMemory;
        defer allocator.free(all_types);
        const seq_offsets = allocator.alloc(usize, docs.len + 1) catch return GgufError.OutOfMemory;
        defer allocator.free(seq_offsets);

        var total_tokens: usize = 0;
        var max_seq_in_batch: usize = 0;
        seq_offsets[0] = 0;
        for (docs, 0..) |doc_txt, s_idx| {
            const len = try self.model.tokenizer.encodePair(
                allocator,
                query,
                doc_txt,
                all_ids[total_tokens .. total_tokens + max_seq],
                all_types[total_tokens .. total_tokens + max_seq],
            );
            total_tokens += len;
            if (len > max_seq_in_batch) max_seq_in_batch = len;
            seq_offsets[s_idx + 1] = total_tokens;
        }

        const use_metal = switch (mode) {
            .metal_gpu => self.metal != null,
            .accelerate_amx, .simd_cpu => false,
            .auto => self.metal != null and total_tokens >= self.metal_token_threshold,
        };
        const use_accelerate = switch (mode) {
            .accelerate_amx => apple.accelerateAvailable(),
            .metal_gpu => false,
            .simd_cpu => false,
            .auto => apple.accelerateAvailable() and !use_metal,
        };
        const m_ctx: ?*const MetalContext = if (use_metal) &self.metal.? else null;

        var x_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer x_buf.deinit(allocator);
        var q_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer q_buf.deinit(allocator);
        var k_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer k_buf.deinit(allocator);
        var v_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer v_buf.deinit(allocator);
        var ctx_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer ctx_buf.deinit(allocator);
        var proj_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_model) catch return GgufError.OutOfMemory;
        defer proj_buf.deinit(allocator);
        var ffn_buf = SharedF32Buffer.alloc(allocator, m_ctx, total_tokens * d_ff) catch return GgufError.OutOfMemory;
        defer ffn_buf.deinit(allocator);

        const attn_scores = allocator.alloc(f32, @max(max_seq_in_batch, 1)) catch return GgufError.OutOfMemory;
        defer allocator.free(attn_scores);

        // Embedding lookup (`token_embd[id] + pos_embd[pos] + type_embd[seg]`) + `LayerNorm`
        const vocab_rows = self.token_embd.rowCount();
        for (0..docs.len) |s_idx| {
            const start = seq_offsets[s_idx];
            const end = seq_offsets[s_idx + 1];
            for (start..end, 0..) |tok_global, pos| {
                const tid: usize = @intCast(all_ids[tok_global]);
                const safe_tid = if (tid < vocab_rows) tid else @as(usize, self.model.tokenizer.unk_token_id);
                const dst = x_buf.slice[tok_global * d_model ..][0..d_model];
                self.token_embd.dequantizeRow(safe_tid, dst);

                const pos_row = self.pos_embd[pos * d_model ..][0..d_model];
                const seg_row = if (all_types[tok_global] == 0) self.type_embd0 else self.type_embd1;
                for (0..d_model) |c| {
                    dst[c] += pos_row[c] + seg_row[c];
                }
                layerNormRowInPlace(dst, self.embd_norm_w, self.embd_norm_b, eps);
            }
        }

        const inv_sqrt_hd: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
        for (self.layers) |*layer| {
            if (use_metal) {
                const qkv_ops = [_]MetalLinearOp{
                    .{ .x_buf = &x_buf, .w_buf = &layer.q_w, .bias_buf = &layer.q_b, .y_buf = &q_buf, .m = total_tokens, .n = d_model, .k = d_model },
                    .{ .x_buf = &x_buf, .w_buf = &layer.k_w, .bias_buf = &layer.k_b, .y_buf = &k_buf, .m = total_tokens, .n = d_model, .k = d_model },
                    .{ .x_buf = &x_buf, .w_buf = &layer.v_w, .bias_buf = &layer.v_b, .y_buf = &v_buf, .m = total_tokens, .n = d_model, .k = d_model },
                };
                if (!self.metal.?.runLinearOps(&qkv_ops)) return LocalEmbedError.ExecutionFailed;
            } else if (use_accelerate) {
                apple.accelerateLinearBias(x_buf.slice, layer.q_w.slice, layer.q_b.slice, q_buf.slice, total_tokens, d_model, d_model, false);
                apple.accelerateLinearBias(x_buf.slice, layer.k_w.slice, layer.k_b.slice, k_buf.slice, total_tokens, d_model, d_model, false);
                apple.accelerateLinearBias(x_buf.slice, layer.v_w.slice, layer.v_b.slice, v_buf.slice, total_tokens, d_model, d_model, false);
            } else {
                simdLinearBias(x_buf.slice, layer.q_w.slice, layer.q_b.slice, q_buf.slice, total_tokens, d_model, d_model, false);
                simdLinearBias(x_buf.slice, layer.k_w.slice, layer.k_b.slice, k_buf.slice, total_tokens, d_model, d_model, false);
                simdLinearBias(x_buf.slice, layer.v_w.slice, layer.v_b.slice, v_buf.slice, total_tokens, d_model, d_model, false);
            }

            for (0..docs.len) |s_idx| {
                const start = seq_offsets[s_idx];
                const seq_len = seq_offsets[s_idx + 1] - start;
                const scores = attn_scores[0..seq_len];

                for (0..n_heads) |h| {
                    const h_off = h * head_dim;
                    for (0..seq_len) |qi| {
                        const q_vec = q_buf.slice[(start + qi) * d_model + h_off ..][0..head_dim];
                        var max_score: f32 = -std.math.inf(f32);

                        for (0..seq_len) |ki| {
                            const k_vec = k_buf.slice[(start + ki) * d_model + h_off ..][0..head_dim];
                            const s = simdDot(q_vec, k_vec) * inv_sqrt_hd;
                            scores[ki] = s;
                            if (s > max_score) max_score = s;
                        }

                        var sum_exp: f32 = 0.0;
                        for (scores) |*s| {
                            const e = @exp(s.* - max_score);
                            s.* = e;
                            sum_exp += e;
                        }
                        const inv_sum = 1.0 / sum_exp;

                        const out_vec = ctx_buf.slice[(start + qi) * d_model + h_off ..][0..head_dim];
                        @memset(out_vec, 0.0);
                        for (0..seq_len) |vi| {
                            const weight = scores[vi] * inv_sum;
                            const v_vec = v_buf.slice[(start + vi) * d_model + h_off ..][0..head_dim];
                            simdAxpy(weight, v_vec, out_vec);
                        }
                    }
                }
            }

            if (use_metal) {
                const out_op = [_]MetalLinearOp{
                    .{ .x_buf = &ctx_buf, .w_buf = &layer.out_w, .bias_buf = &layer.out_b, .y_buf = &proj_buf, .m = total_tokens, .n = d_model, .k = d_model },
                };
                if (!self.metal.?.runLinearOps(&out_op)) return LocalEmbedError.ExecutionFailed;
            } else if (use_accelerate) {
                apple.accelerateLinearBias(ctx_buf.slice, layer.out_w.slice, layer.out_b.slice, proj_buf.slice, total_tokens, d_model, d_model, false);
            } else {
                simdLinearBias(ctx_buf.slice, layer.out_w.slice, layer.out_b.slice, proj_buf.slice, total_tokens, d_model, d_model, false);
            }

            addResidualAndLayerNorm(x_buf.slice, proj_buf.slice, layer.attn_norm_w, layer.attn_norm_b, total_tokens, d_model, eps);

            if (use_metal) {
                const ffn_ops = [_]MetalLinearOp{
                    .{ .x_buf = &x_buf, .w_buf = &layer.ffn_up_w, .bias_buf = &layer.ffn_up_b, .y_buf = &ffn_buf, .m = total_tokens, .n = d_ff, .k = d_model, .apply_gelu = true },
                    .{ .x_buf = &ffn_buf, .w_buf = &layer.ffn_down_w, .bias_buf = &layer.ffn_down_b, .y_buf = &proj_buf, .m = total_tokens, .n = d_model, .k = d_ff, .apply_gelu = false },
                };
                if (!self.metal.?.runLinearOps(&ffn_ops)) return LocalEmbedError.ExecutionFailed;
            } else if (use_accelerate) {
                apple.accelerateLinearBias(x_buf.slice, layer.ffn_up_w.slice, layer.ffn_up_b.slice, ffn_buf.slice, total_tokens, d_ff, d_model, true);
                apple.accelerateLinearBias(ffn_buf.slice, layer.ffn_down_w.slice, layer.ffn_down_b.slice, proj_buf.slice, total_tokens, d_model, d_ff, false);
            } else {
                simdLinearBias(x_buf.slice, layer.ffn_up_w.slice, layer.ffn_up_b.slice, ffn_buf.slice, total_tokens, d_ff, d_model, true);
                simdLinearBias(ffn_buf.slice, layer.ffn_down_w.slice, layer.ffn_down_b.slice, proj_buf.slice, total_tokens, d_model, d_ff, false);
            }

            addResidualAndLayerNorm(x_buf.slice, proj_buf.slice, layer.layer_norm_w, layer.layer_norm_b, total_tokens, d_model, eps);
        }

        // Sequence-classification head over `[CLS]` hidden states
        const pooled_buf = allocator.alloc(f32, d_model) catch return GgufError.OutOfMemory;
        defer allocator.free(pooled_buf);

        var logits_stack: [8]f32 = undefined;
        for (0..docs.len) |s_idx| {
            const start = seq_offsets[s_idx];
            const cls_vec = x_buf.slice[start * d_model ..][0..d_model];
            const feat: []const f32 = if (head.pooler_w) |pw| blk: {
                for (0..d_model) |row_i| {
                    const bias_i: f32 = if (head.pooler_b) |pb| pb[row_i] else 0.0;
                    pooled_buf[row_i] = std.math.tanh(simdDot(cls_vec, pw[row_i * d_model ..][0..d_model]) + bias_i);
                }
                break :blk pooled_buf;
            } else cls_vec;

            const n_lbl = @min(head.n_labels, logits_stack.len);
            for (0..n_lbl) |li| {
                logits_stack[li] = simdDot(feat, head.out_w[li * d_model ..][0..d_model]) + head.out_b[li];
            }

            const raw_logit: f32 = if (n_lbl >= 2)
                (logits_stack[1] - logits_stack[0])
            else
                logits_stack[0];
            out_scores[s_idx] = scalarSigmoid(raw_logit);
        }
    }
};

// ============================================================================
// Weight Loading Helpers
// ============================================================================

inline fn scalarSigmoid(x: f32) f32 {
    if (x >= 0.0) {
        const z = @exp(-x);
        return 1.0 / (1.0 + z);
    } else {
        const z = @exp(x);
        return z / (1.0 + z);
    }
}

fn loadOptionalBias1D(
    allocator: Allocator,
    model: *const GgufModel,
    name: []const u8,
    expected_len: usize,
) GgufError![]f32 {
    const out = allocator.alloc(f32, expected_len) catch return GgufError.OutOfMemory;
    if (model.tensors.get(name)) |info| {
        if (info.elementCount() != expected_len) {
            allocator.free(out);
            return GgufError.InvalidTensorShape;
        }
        info.dequantizeAll(out);
    } else {
        @memset(out, 0.0);
    }
    return out;
}

fn loadOptionalClassifierHead(
    allocator: Allocator,
    model: *const GgufModel,
    d_model: usize,
) GgufError!?ClassifierHead {
    // 1. Standard llama.cpp BERT / RoBERTa sequence-classification layout:
    //    `cls.weight` ([d_model, d_model] pooler) + `cls_out.weight` ([d_model, n_labels] classifier)
    //    OR `pooler.dense.weight` / `cls_pooler.weight` + `classifier.weight` / `cls_output.weight` / `score.weight`
    const out_candidates = [_]struct { w: []const u8, b: []const u8 }{
        .{ .w = "cls_out.weight", .b = "cls_out.bias" },
        .{ .w = "classifier.weight", .b = "classifier.bias" },
        .{ .w = "cls_output.weight", .b = "cls_output.bias" },
        .{ .w = "score.weight", .b = "score.bias" },
    };

    for (out_candidates) |cand| {
        if (model.tensors.get(cand.w)) |out_info| {
            if (out_info.colCount() != d_model) return GgufError.InvalidTensorShape;
            const n_labels = out_info.rowCount();
            if (n_labels == 0 or n_labels > 8) return GgufError.InvalidTensorShape;

            const out_w = allocator.alloc(f32, n_labels * d_model) catch return GgufError.OutOfMemory;
            errdefer allocator.free(out_w);
            out_info.dequantizeAll(out_w);

            const out_b = try loadOptionalBias1D(allocator, model, cand.b, n_labels);
            errdefer allocator.free(out_b);

            var pooler_w: ?[]f32 = null;
            errdefer if (pooler_w) |pw| allocator.free(pw);
            var pooler_b: ?[]f32 = null;
            errdefer if (pooler_b) |pb| allocator.free(pb);

            const pooler_candidates = [_]struct { w: []const u8, b: []const u8 }{
                .{ .w = "cls.weight", .b = "cls.bias" },
                .{ .w = "pooler.dense.weight", .b = "pooler.dense.bias" },
                .{ .w = "cls_pooler.weight", .b = "cls_pooler.bias" },
            };
            for (pooler_candidates) |pc| {
                if (model.tensors.get(pc.w)) |p_info| {
                    if (p_info.elementCount() == d_model * d_model) {
                        const pw = allocator.alloc(f32, d_model * d_model) catch return GgufError.OutOfMemory;
                        p_info.dequantizeAll(pw);
                        pooler_w = pw;
                        pooler_b = try loadOptionalBias1D(allocator, model, pc.b, d_model);
                        break;
                    }
                }
            }

            return .{
                .pooler_w = pooler_w,
                .pooler_b = pooler_b,
                .out_w = out_w,
                .out_b = out_b,
                .n_labels = n_labels,
            };
        }
    }

    // 2. Direct linear head stored as `cls.weight` ([d_model, n_labels] where n_labels <= 8 and != d_model)
    if (model.tensors.get("cls.weight")) |cls_info| {
        const n_labels = cls_info.rowCount();
        if (cls_info.colCount() == d_model and n_labels >= 1 and n_labels <= 8 and n_labels != d_model) {
            const out_w = allocator.alloc(f32, n_labels * d_model) catch return GgufError.OutOfMemory;
            errdefer allocator.free(out_w);
            cls_info.dequantizeAll(out_w);
            const out_b = try loadOptionalBias1D(allocator, model, "cls.bias", n_labels);
            return .{
                .out_w = out_w,
                .out_b = out_b,
                .n_labels = n_labels,
            };
        }
    }

    return null;
}

fn loadVec1D(
    allocator: Allocator,
    model: *const GgufModel,
    name: []const u8,
    expected_len: usize,
) GgufError![]f32 {
    const info = try model.getTensor(name);
    if (info.elementCount() != expected_len) return GgufError.InvalidTensorShape;
    const out = allocator.alloc(f32, expected_len) catch return GgufError.OutOfMemory;
    info.dequantizeAll(out);
    return out;
}

fn loadSharedTensor(
    allocator: Allocator,
    model: *const GgufModel,
    m_ctx: ?*const MetalContext,
    name: []const u8,
    expected_elems: usize,
) GgufError!SharedF32Buffer {
    const info = try model.getTensor(name);
    if (info.elementCount() != expected_elems) return GgufError.InvalidTensorShape;
    const buf = SharedF32Buffer.alloc(allocator, m_ctx, expected_elems) catch return GgufError.OutOfMemory;
    info.dequantizeAll(buf.slice);
    return buf;
}

fn fmtLayerTensor(buf: []u8, layer_idx: usize, suffix: []const u8) []const u8 {
    return std.fmt.bufPrint(buf, "blk.{d}.{s}", .{ layer_idx, suffix }) catch unreachable;
}

fn loadLayerWeights(
    allocator: Allocator,
    model: *const GgufModel,
    m_ctx: ?*const MetalContext,
    layer_idx: usize,
    d_model: usize,
    d_ff: usize,
    name_buf: *[96]u8,
) GgufError!LayerWeights {
    var q_w: SharedF32Buffer = undefined;
    var q_b: SharedF32Buffer = undefined;
    var k_w: SharedF32Buffer = undefined;
    var k_b: SharedF32Buffer = undefined;
    var v_w: SharedF32Buffer = undefined;
    var v_b: SharedF32Buffer = undefined;

    // Support both standard split `attn_q/k/v` AND fused `attn_qkv` GGUF tensors!
    const qkv_name = fmtLayerTensor(name_buf, layer_idx, "attn_qkv.weight");
    if (model.tensors.get(qkv_name)) |qkv_w_info| {
        if (qkv_w_info.elementCount() != 3 * d_model * d_model) return GgufError.InvalidTensorShape;
        const tmp_w = allocator.alloc(f32, 3 * d_model * d_model) catch return GgufError.OutOfMemory;
        defer allocator.free(tmp_w);
        qkv_w_info.dequantizeAll(tmp_w);

        const qkv_b_info = try model.getTensor(fmtLayerTensor(name_buf, layer_idx, "attn_qkv.bias"));
        if (qkv_b_info.elementCount() != 3 * d_model) return GgufError.InvalidTensorShape;
        const tmp_b = allocator.alloc(f32, 3 * d_model) catch return GgufError.OutOfMemory;
        defer allocator.free(tmp_b);
        qkv_b_info.dequantizeAll(tmp_b);

        q_w = SharedF32Buffer.alloc(allocator, m_ctx, d_model * d_model) catch return GgufError.OutOfMemory;
        errdefer q_w.deinit(allocator);
        q_b = SharedF32Buffer.alloc(allocator, m_ctx, d_model) catch return GgufError.OutOfMemory;
        errdefer q_b.deinit(allocator);
        k_w = SharedF32Buffer.alloc(allocator, m_ctx, d_model * d_model) catch return GgufError.OutOfMemory;
        errdefer k_w.deinit(allocator);
        k_b = SharedF32Buffer.alloc(allocator, m_ctx, d_model) catch return GgufError.OutOfMemory;
        errdefer k_b.deinit(allocator);
        v_w = SharedF32Buffer.alloc(allocator, m_ctx, d_model * d_model) catch return GgufError.OutOfMemory;
        errdefer v_w.deinit(allocator);
        v_b = SharedF32Buffer.alloc(allocator, m_ctx, d_model) catch return GgufError.OutOfMemory;
        errdefer v_b.deinit(allocator);

        @memcpy(q_w.slice, tmp_w[0 .. d_model * d_model]);
        @memcpy(k_w.slice, tmp_w[d_model * d_model .. 2 * d_model * d_model]);
        @memcpy(v_w.slice, tmp_w[2 * d_model * d_model .. 3 * d_model * d_model]);
        @memcpy(q_b.slice, tmp_b[0..d_model]);
        @memcpy(k_b.slice, tmp_b[d_model .. 2 * d_model]);
        @memcpy(v_b.slice, tmp_b[2 * d_model .. 3 * d_model]);
    } else {
        q_w = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "attn_q.weight"), d_model * d_model);
        errdefer q_w.deinit(allocator);
        q_b = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "attn_q.bias"), d_model);
        errdefer q_b.deinit(allocator);
        k_w = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "attn_k.weight"), d_model * d_model);
        errdefer k_w.deinit(allocator);
        k_b = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "attn_k.bias"), d_model);
        errdefer k_b.deinit(allocator);
        v_w = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "attn_v.weight"), d_model * d_model);
        errdefer v_w.deinit(allocator);
        v_b = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "attn_v.bias"), d_model);
        errdefer v_b.deinit(allocator);
    }
    errdefer {
        q_w.deinit(allocator);
        q_b.deinit(allocator);
        k_w.deinit(allocator);
        k_b.deinit(allocator);
        v_w.deinit(allocator);
        v_b.deinit(allocator);
    }

    var out_w = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "attn_output.weight"), d_model * d_model);
    errdefer out_w.deinit(allocator);
    var out_b = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "attn_output.bias"), d_model);
    errdefer out_b.deinit(allocator);

    const attn_norm_w = try loadVec1D(allocator, model, fmtLayerTensor(name_buf, layer_idx, "attn_output_norm.weight"), d_model);
    errdefer allocator.free(attn_norm_w);
    const attn_norm_b = try loadVec1D(allocator, model, fmtLayerTensor(name_buf, layer_idx, "attn_output_norm.bias"), d_model);
    errdefer allocator.free(attn_norm_b);

    var ffn_up_w = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "ffn_up.weight"), d_model * d_ff);
    errdefer ffn_up_w.deinit(allocator);
    var ffn_up_b = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "ffn_up.bias"), d_ff);
    errdefer ffn_up_b.deinit(allocator);

    var ffn_down_w = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "ffn_down.weight"), d_ff * d_model);
    errdefer ffn_down_w.deinit(allocator);
    var ffn_down_b = try loadSharedTensor(allocator, model, m_ctx, fmtLayerTensor(name_buf, layer_idx, "ffn_down.bias"), d_model);
    errdefer ffn_down_b.deinit(allocator);

    const layer_norm_w = try loadVec1D(allocator, model, fmtLayerTensor(name_buf, layer_idx, "layer_output_norm.weight"), d_model);
    errdefer allocator.free(layer_norm_w);
    const layer_norm_b = try loadVec1D(allocator, model, fmtLayerTensor(name_buf, layer_idx, "layer_output_norm.bias"), d_model);
    errdefer allocator.free(layer_norm_b);

    return .{
        .q_w = q_w,
        .q_b = q_b,
        .k_w = k_w,
        .k_b = k_b,
        .v_w = v_w,
        .v_b = v_b,
        .out_w = out_w,
        .out_b = out_b,
        .attn_norm_w = attn_norm_w,
        .attn_norm_b = attn_norm_b,
        .ffn_up_w = ffn_up_w,
        .ffn_up_b = ffn_up_b,
        .ffn_down_w = ffn_down_w,
        .ffn_down_b = ffn_down_b,
        .layer_norm_w = layer_norm_w,
        .layer_norm_b = layer_norm_b,
    };
}

// ============================================================================
// Portable `@Vector(8, f32)` SIMD Math & Multi-Core Batch Kernels
// ============================================================================

inline fn simdDot(a: []const f32, b: []const f32) f32 {
    const V = @Vector(8, f32);
    var acc0: V = @splat(0.0);
    var acc1: V = @splat(0.0);
    var i: usize = 0;
    while (i + 16 <= a.len) : (i += 16) {
        const va0: V = a[i..][0..8].*;
        const vb0: V = b[i..][0..8].*;
        const va1: V = a[i + 8 ..][0..8].*;
        const vb1: V = b[i + 8 ..][0..8].*;
        acc0 = @mulAdd(V, va0, vb0, acc0);
        acc1 = @mulAdd(V, va1, vb1, acc1);
    }
    var sum: f32 = @reduce(.Add, acc0 + acc1);
    while (i < a.len) : (i += 1) {
        sum = @mulAdd(f32, a[i], b[i], sum);
    }
    return sum;
}

inline fn simdAxpy(alpha: f32, x: []const f32, y: []f32) void {
    const V = @Vector(8, f32);
    const va: V = @splat(alpha);
    var i: usize = 0;
    while (i + 8 <= x.len) : (i += 8) {
        const vx: V = x[i..][0..8].*;
        const vy: V = y[i..][0..8].*;
        y[i..][0..8].* = @mulAdd(V, va, vx, vy);
    }
    while (i < x.len) : (i += 1) {
        y[i] = @mulAdd(f32, alpha, x[i], y[i]);
    }
}

fn simdLinearRowsRange(
    x: []const f32,
    w: []const f32,
    bias: []const f32,
    y: []f32,
    row_start: usize,
    row_end: usize,
    n: usize,
    k: usize,
    apply_gelu: bool,
) void {
    var r = row_start;
    while (r < row_end) : (r += 1) {
        const x_row = x[r * k ..][0..k];
        const y_row = y[r * n ..][0..n];
        var col: usize = 0;
        while (col + 4 <= n) : (col += 4) {
            var s0 = simdDot(x_row, w[(col + 0) * k ..][0..k]) + bias[col + 0];
            var s1 = simdDot(x_row, w[(col + 1) * k ..][0..k]) + bias[col + 1];
            var s2 = simdDot(x_row, w[(col + 2) * k ..][0..k]) + bias[col + 2];
            var s3 = simdDot(x_row, w[(col + 3) * k ..][0..k]) + bias[col + 3];
            if (apply_gelu) {
                s0 = scalarGelu(s0);
                s1 = scalarGelu(s1);
                s2 = scalarGelu(s2);
                s3 = scalarGelu(s3);
            }
            y_row[col + 0] = s0;
            y_row[col + 1] = s1;
            y_row[col + 2] = s2;
            y_row[col + 3] = s3;
        }
        while (col < n) : (col += 1) {
            var s = simdDot(x_row, w[col * k ..][0..k]) + bias[col];
            if (apply_gelu) s = scalarGelu(s);
            y_row[col] = s;
        }
    }
}

fn simdLinearBias(
    x: []const f32,
    w: []const f32,
    bias: []const f32,
    y: []f32,
    m: usize,
    n: usize,
    k: usize,
    apply_gelu: bool,
) void {
    if (m == 0 or n == 0) return;

    // Spawn multi-core worker threads when batch matrix work is large enough (>= 64 rows)
    if (builtin.os.tag == .wasi or builtin.single_threaded) {
        simdLinearRowsRange(x, w, bias, y, 0, m, n, k, apply_gelu);
        return;
    }
    const cpu_count = std.Thread.getCpuCount() catch 1;
    const worker_count = @min(@min(cpu_count, 8), m / 32);
    if (worker_count <= 1) {
        simdLinearRowsRange(x, w, bias, y, 0, m, n, k, apply_gelu);
        return;
    }

    const WorkerCtx = struct {
        fn run(
            xw: []const f32,
            ww: []const f32,
            bw: []const f32,
            yw: []f32,
            rs: usize,
            re: usize,
            nw: usize,
            kw: usize,
            gelu: bool,
        ) void {
            simdLinearRowsRange(xw, ww, bw, yw, rs, re, nw, kw, gelu);
        }
    };

    var threads: [8]?std.Thread = .{ null, null, null, null, null, null, null, null };
    const chunk = (m + worker_count - 1) / worker_count;

    var t: usize = 1;
    while (t < worker_count) : (t += 1) {
        const rs = t * chunk;
        const re = @min(rs + chunk, m);
        if (rs >= re) break;
        threads[t] = std.Thread.spawn(.{}, WorkerCtx.run, .{ x, w, bias, y, rs, re, n, k, apply_gelu }) catch null;
        if (threads[t] == null) {
            simdLinearRowsRange(x, w, bias, y, rs, re, n, k, apply_gelu);
        }
    }
    simdLinearRowsRange(x, w, bias, y, 0, @min(chunk, m), n, k, apply_gelu);

    for (threads[1..worker_count]) |maybe_th| {
        if (maybe_th) |th| th.join();
    }
}

inline fn scalarGelu(x: f32) f32 {
    const inner = 0.7978845608028654 * (x + 0.044715 * x * x * x);
    return 0.5 * x * (1.0 + std.math.tanh(inner));
}

fn layerNormRowInPlace(row: []f32, weight: []const f32, bias: []const f32, eps: f32) void {
    var sum: f32 = 0.0;
    for (row) |v| sum += v;
    const mean = sum / @as(f32, @floatFromInt(row.len));

    var var_sum: f32 = 0.0;
    for (row) |v| {
        const d = v - mean;
        var_sum = @mulAdd(f32, d, d, var_sum);
    }
    const inv_std = 1.0 / @sqrt(var_sum / @as(f32, @floatFromInt(row.len)) + eps);

    for (row, 0..) |*v, i| {
        v.* = (v.* - mean) * inv_std * weight[i] + bias[i];
    }
}

fn addResidualAndLayerNorm(
    x: []f32,
    delta: []const f32,
    weight: []const f32,
    bias: []const f32,
    rows: usize,
    cols: usize,
    eps: f32,
) void {
    for (0..rows) |r| {
        const xr = x[r * cols ..][0..cols];
        const dr = delta[r * cols ..][0..cols];
        for (0..cols) |c| xr[c] += dr[c];
        layerNormRowInPlace(xr, weight, bias, eps);
    }
}

fn l2NormalizeInPlace(vec: []f32) void {
    const norm_sq = simdDot(vec, vec);
    if (norm_sq > 0.0) {
        const inv = 1.0 / @sqrt(norm_sq);
        for (vec) |*v| v.* *= inv;
    }
}

// ============================================================================
// Unit Tests (SIMD vs Accelerate AMX vs Apple Metal GPU Equivalence!)
// ============================================================================

test "local_embed: SIMD CPU, Accelerate AMX, and Metal GPU produce identical unit-norm embeddings" {
    const allocator = std.testing.allocator;
    const gguf_bytes = try gguf.buildSyntheticBertGguf(allocator);
    defer allocator.free(gguf_bytes);

    var engine = try LocalEmbedEngine.initFromSlice(allocator, gguf_bytes);
    defer engine.deinit();

    try std.testing.expectEqual(@as(u32, 32), engine.dimensions());

    const v_simd = try engine.embedWithMode(allocator, "graph database vector search", .simd_cpu);
    defer allocator.free(v_simd);

    // Check L2 unit norm
    var norm_sq: f32 = 0.0;
    for (v_simd) |x| norm_sq += x * x;
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), @sqrt(norm_sq), 1e-5);

    // Distinct inputs produce distinct embeddings
    const v_other = try engine.embedWithMode(allocator, "search", .simd_cpu);
    defer allocator.free(v_other);
    var dot: f32 = 0.0;
    for (v_simd, v_other) |a, b| dot += a * b;
    try std.testing.expect(dot < 0.9999);

    if (apple.is_darwin) {
        const v_amx = try engine.embedWithMode(allocator, "graph database vector search", .accelerate_amx);
        defer allocator.free(v_amx);
        for (v_simd, v_amx) |a, b| {
            try std.testing.expectApproxEqAbs(a, b, 1e-5);
        }

        if (engine.hasMetalGpu()) {
            const v_metal = try engine.embedWithMode(allocator, "graph database vector search", .metal_gpu);
            defer allocator.free(v_metal);
            for (v_simd, v_metal) |a, b| {
                try std.testing.expectApproxEqAbs(a, b, 1e-4);
            }

            // Also verify packed batch execution on Metal GPU matches single-item SIMD!
            const batch_inputs = [_][]const u8{
                "graph database vector search",
                "search",
                "vector database",
            };
            const batch_metal = try engine.embedBatchFlatWithMode(allocator, &batch_inputs, .metal_gpu);
            defer allocator.free(batch_metal);
            for (v_simd, batch_metal[0..32]) |a, b| {
                try std.testing.expectApproxEqAbs(a, b, 1e-4);
            }
            for (v_other, batch_metal[32..64]) |a, b| {
                try std.testing.expectApproxEqAbs(a, b, 1e-4);
            }
        }
    }
}

test "local_embed: native GGUF cross-encoder reranks query-document pairs identically across SIMD, AMX, and Metal" {
    const allocator = std.testing.allocator;
    const ce_bytes = try gguf.buildSyntheticCrossEncoderGguf(allocator);
    defer allocator.free(ce_bytes);

    var engine = try LocalEmbedEngine.initFromSlice(allocator, ce_bytes);
    defer engine.deinit();

    try std.testing.expect(engine.isCrossEncoder());

    const docs = [_][]const u8{
        "recipe pasta",
        "graph database vector search",
    };
    var scores_simd: [2]f32 = undefined;
    try engine.rerankBatchWithMode(allocator, "graph vector", &docs, &scores_simd, .simd_cpu);

    // Relevant graph/vector doc must outscore unrelated pasta doc!
    try std.testing.expect(scores_simd[1] > 0.70);
    try std.testing.expect(scores_simd[0] < 0.30);
    try std.testing.expect(scores_simd[1] > scores_simd[0]);

    if (apple.is_darwin) {
        var scores_amx: [2]f32 = undefined;
        try engine.rerankBatchWithMode(allocator, "graph vector", &docs, &scores_amx, .accelerate_amx);
        try std.testing.expectApproxEqAbs(scores_simd[0], scores_amx[0], 1e-5);
        try std.testing.expectApproxEqAbs(scores_simd[1], scores_amx[1], 1e-5);

        if (engine.hasMetalGpu()) {
            var scores_metal: [2]f32 = undefined;
            try engine.rerankBatchWithMode(allocator, "graph vector", &docs, &scores_metal, .metal_gpu);
            try std.testing.expectApproxEqAbs(scores_simd[0], scores_metal[0], 1e-4);
            try std.testing.expectApproxEqAbs(scores_simd[1], scores_metal[1], 1e-4);
        }
    }
}
