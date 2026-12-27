//! GGUF v2/v3 Model Loader and BERT WordPiece Tokenizer.
//!
//! Zero-dependency memory-mapped reader for GGUF encoder models (`F32`, `F16`,
//! `Q8_0`, `Q4_0`, `Q4_1`) paired with an exact BERT WordPiece tokenizer
//! supporting both `llama.cpp` `▁`-prefixed vocabularies and raw HuggingFace
//! `##`-prefixed vocabularies.

const std = @import("std");
const builtin = @import("builtin");
const compat = @import("compat");
const Allocator = std.mem.Allocator;

pub const GgufError = error{
    FileOpenFailed,
    InvalidMagic,
    UnsupportedVersion,
    UnexpectedEof,
    InvalidValueType,
    UnsupportedArchitecture,
    UnsupportedTensorType,
    MissingMetadata,
    MissingTensor,
    InvalidTensorShape,
    OutOfMemory,
};

pub const GgmlType = enum(u32) {
    f32 = 0,
    f16 = 1,
    q4_0 = 2,
    q4_1 = 3,
    q8_0 = 8,

    pub fn fromU32(raw: u32) GgufError!GgmlType {
        return switch (raw) {
            0 => .f32,
            1 => .f16,
            2 => .q4_0,
            3 => .q4_1,
            8 => .q8_0,
            else => GgufError.UnsupportedTensorType,
        };
    }

    pub fn blockElements(self: GgmlType) usize {
        return switch (self) {
            .f32, .f16 => 1,
            .q4_0, .q4_1, .q8_0 => 32,
        };
    }

    pub fn blockBytes(self: GgmlType) usize {
        return switch (self) {
            .f32 => 4,
            .f16 => 2,
            .q4_0 => 18, // f16 d (2B) + 16B nibbles
            .q4_1 => 20, // f16 d (2B) + f16 m (2B) + 16B nibbles
            .q8_0 => 34, // f16 d (2B) + 32B int8
        };
    }

    pub fn rowByteLen(self: GgmlType, row_elements: usize) GgufError!usize {
        const blk_elems = self.blockElements();
        if (row_elements % blk_elems != 0) return GgufError.InvalidTensorShape;
        return (row_elements / blk_elems) * self.blockBytes();
    }
};

pub const PoolingType = enum(u32) {
    none = 0,
    mean = 1,
    cls = 2,
};

pub const TensorInfo = struct {
    name: []const u8,
    n_dims: u32,
    dims: [4]u64,
    ggml_type: GgmlType,
    data: []const u8,

    pub fn elementCount(self: TensorInfo) usize {
        var total: usize = 1;
        var i: u32 = 0;
        while (i < self.n_dims) : (i += 1) {
            total *= @intCast(self.dims[i]);
        }
        return total;
    }

    pub fn rowCount(self: TensorInfo) usize {
        if (self.n_dims <= 1) return 1;
        return @intCast(self.dims[1]);
    }

    pub fn colCount(self: TensorInfo) usize {
        return @intCast(self.dims[0]);
    }

    /// Dequantize a single row (`row_idx` in `0..rowCount()`) into `out` (`len == colCount()`).
    pub fn dequantizeRow(self: TensorInfo, row_idx: usize, out: []f32) void {
        const cols = self.colCount();
        std.debug.assert(out.len == cols);
        std.debug.assert(row_idx < self.rowCount());

        const row_bytes = (cols / self.ggml_type.blockElements()) * self.ggml_type.blockBytes();
        const src = self.data[row_idx * row_bytes ..][0..row_bytes];
        dequantizeBytes(self.ggml_type, src, out);
    }

    /// Dequantize the entire tensor into `out` (`len == elementCount()`).
    pub fn dequantizeAll(self: TensorInfo, out: []f32) void {
        std.debug.assert(out.len == self.elementCount());
        dequantizeBytes(self.ggml_type, self.data, out);
    }
};

pub fn dequantizeBytes(ggml_type: GgmlType, src: []const u8, out: []f32) void {
    switch (ggml_type) {
        .f32 => {
            var i: usize = 0;
            while (i < out.len) : (i += 1) {
                const bits = std.mem.readInt(u32, src[i * 4 ..][0..4], .little);
                out[i] = @bitCast(bits);
            }
        },
        .f16 => {
            var i: usize = 0;
            while (i < out.len) : (i += 1) {
                const bits = std.mem.readInt(u16, src[i * 2 ..][0..2], .little);
                const h: f16 = @bitCast(bits);
                out[i] = @floatCast(h);
            }
        },
        .q8_0 => {
            const n_blocks = out.len / 32;
            var b: usize = 0;
            while (b < n_blocks) : (b += 1) {
                const block = src[b * 34 ..][0..34];
                const d_bits = std.mem.readInt(u16, block[0..2], .little);
                const d_f16: f16 = @bitCast(d_bits);
                const d: f32 = @floatCast(d_f16);
                const dst = out[b * 32 ..][0..32];
                inline for (0..32) |j| {
                    const q: i8 = @bitCast(block[2 + j]);
                    dst[j] = d * @as(f32, @floatFromInt(q));
                }
            }
        },
        .q4_0 => {
            const n_blocks = out.len / 32;
            var b: usize = 0;
            while (b < n_blocks) : (b += 1) {
                const block = src[b * 18 ..][0..18];
                const d_bits = std.mem.readInt(u16, block[0..2], .little);
                const d_f16: f16 = @bitCast(d_bits);
                const d: f32 = @floatCast(d_f16);
                const dst = out[b * 32 ..][0..32];
                inline for (0..16) |j| {
                    const byte = block[2 + j];
                    const lo: i8 = @as(i8, @intCast(byte & 0x0F)) - 8;
                    const hi: i8 = @as(i8, @intCast(byte >> 4)) - 8;
                    dst[j] = d * @as(f32, @floatFromInt(lo));
                    dst[16 + j] = d * @as(f32, @floatFromInt(hi));
                }
            }
        },
        .q4_1 => {
            const n_blocks = out.len / 32;
            var b: usize = 0;
            while (b < n_blocks) : (b += 1) {
                const block = src[b * 20 ..][0..20];
                const d_f16: f16 = @bitCast(std.mem.readInt(u16, block[0..2], .little));
                const m_f16: f16 = @bitCast(std.mem.readInt(u16, block[2..4], .little));
                const d: f32 = @floatCast(d_f16);
                const m: f32 = @floatCast(m_f16);
                const dst = out[b * 32 ..][0..32];
                inline for (0..16) |j| {
                    const byte = block[4 + j];
                    const lo: f32 = @floatFromInt(byte & 0x0F);
                    const hi: f32 = @floatFromInt(byte >> 4);
                    dst[j] = d * lo + m;
                    dst[16 + j] = d * hi + m;
                }
            }
        },
    }
}

const Backing = union(enum) {
    borrowed: []const u8,
    owned: []u8,
    mapped: []align(std.heap.page_size_min) const u8,

    fn bytes(self: Backing) []const u8 {
        return switch (self) {
            .borrowed => |b| b,
            .owned => |b| b,
            .mapped => |b| b,
        };
    }

    fn deinit(self: Backing, allocator: Allocator) void {
        switch (self) {
            .borrowed => {},
            .owned => |b| allocator.free(b),
            .mapped => |b| {
                if (builtin.os.tag != .windows and builtin.os.tag != .wasi) {
                    _ = std.c.munmap(@ptrCast(@constCast(b.ptr)), b.len);
                }
            },
        }
    }
};

pub const BertHyperparams = struct {
    block_count: u32,
    context_length: u32,
    embedding_length: u32,
    feed_forward_length: u32,
    head_count: u32,
    layer_norm_eps: f32 = 1e-12,
    pooling_type: PoolingType = .mean,
};

pub const BertTokenizer = struct {
    vocab: std.StringHashMapUnmanaged(u32),
    tokens: []const []const u8,
    cls_token_id: u32,
    sep_token_id: u32,
    unk_token_id: u32,
    pad_token_id: u32,
    max_seq_len: u32,
    uses_spm_prefix: bool,
    do_lower_case: bool,

    const SPM_SPACE = "\xe2\x96\x81"; // '▁' (U+2581)

    pub fn init(
        allocator: Allocator,
        tokens: []const []const u8,
        cls_opt: ?u32,
        sep_opt: ?u32,
        unk_opt: ?u32,
        pad_opt: ?u32,
        max_seq_len: u32,
    ) GgufError!BertTokenizer {
        var vocab: std.StringHashMapUnmanaged(u32) = .empty;
        errdefer vocab.deinit(allocator);
        vocab.ensureTotalCapacity(allocator, @intCast(tokens.len)) catch return GgufError.OutOfMemory;

        var uses_spm = false;
        for (tokens, 0..) |tok, idx| {
            if (!vocab.contains(tok)) {
                vocab.putAssumeCapacity(tok, @intCast(idx));
            }
            if (!uses_spm and std.mem.startsWith(u8, tok, SPM_SPACE) and tok.len > SPM_SPACE.len) {
                uses_spm = true;
            }
        }

        const has_upper = if (uses_spm)
            (vocab.contains(SPM_SPACE ++ "The") or vocab.contains(SPM_SPACE ++ "A"))
        else
            (vocab.contains("The") or vocab.contains("A"));
        const has_lower = if (uses_spm)
            (vocab.contains(SPM_SPACE ++ "the") or vocab.contains(SPM_SPACE ++ "a"))
        else
            (vocab.contains("the") or vocab.contains("a"));
        const do_lower = !has_upper or !has_lower;

        const cls_id = cls_opt orelse vocab.get("[CLS]") orelse vocab.get("<s>") orelse 101;
        const sep_id = sep_opt orelse vocab.get("[SEP]") orelse vocab.get("</s>") orelse 102;
        const unk_id = unk_opt orelse vocab.get("[UNK]") orelse vocab.get("<unk>") orelse 100;
        const pad_id = pad_opt orelse vocab.get("[PAD]") orelse vocab.get("<pad>") orelse 0;

        return .{
            .vocab = vocab,
            .tokens = tokens,
            .cls_token_id = cls_id,
            .sep_token_id = sep_id,
            .unk_token_id = unk_id,
            .pad_token_id = pad_id,
            .max_seq_len = @max(max_seq_len, 4),
            .uses_spm_prefix = uses_spm,
            .do_lower_case = do_lower,
        };
    }

    pub fn deinit(self: *BertTokenizer, allocator: Allocator) void {
        self.vocab.deinit(allocator);
    }

    /// Encode UTF-8 text into `[CLS] ... [SEP]` token IDs bounded by `max_seq_len`.
    /// Writes into caller-supplied `out_ids` (`out_ids.len >= max_seq_len`) or allocates via `encodeAlloc`.
    pub fn encode(self: *const BertTokenizer, allocator: Allocator, text: []const u8, out_ids: []u32) GgufError!usize {
        const cap = @min(out_ids.len, @as(usize, self.max_seq_len));
        if (cap < 2) return 0;

        out_ids[0] = self.cls_token_id;
        var count: usize = 1;
        const max_content = cap - 1; // Leave 1 slot for [SEP]

        // Normalize text into clean lowercase/accent-folded UTF-8 buffer
        var norm_buf = std.ArrayListUnmanaged(u8).empty;
        defer norm_buf.deinit(allocator);
        norm_buf.ensureTotalCapacity(allocator, text.len + 16) catch return GgufError.OutOfMemory;
        try normalizeText(allocator, text, self.do_lower_case, &norm_buf);

        const norm = norm_buf.items;
        var i: usize = 0;
        var piece_buf: [256]u8 = undefined;

        while (i < norm.len and count < max_content) {
            const cp_len = std.unicode.utf8ByteSequenceLength(norm[i]) catch {
                i += 1;
                continue;
            };
            if (i + cp_len > norm.len) break;
            const cp = std.unicode.utf8Decode(norm[i .. i + cp_len]) catch {
                i += 1;
                continue;
            };

            if (isBertWhitespace(cp) or isBertControl(cp)) {
                i += cp_len;
                continue;
            }

            // Punctuation or CJK ideographs form standalone single-codepoint words in BERT
            var word_end = i + cp_len;
            if (!isBertPunctuation(cp) and !isCjkChar(cp)) {
                while (word_end < norm.len) {
                    const next_len = std.unicode.utf8ByteSequenceLength(norm[word_end]) catch break;
                    if (word_end + next_len > norm.len) break;
                    const next_cp = std.unicode.utf8Decode(norm[word_end .. word_end + next_len]) catch break;
                    if (isBertWhitespace(next_cp) or isBertControl(next_cp) or isBertPunctuation(next_cp) or isCjkChar(next_cp)) {
                        break;
                    }
                    word_end += next_len;
                }
            }

            const word = norm[i..word_end];
            i = word_end;

            if (word.len > 200) {
                out_ids[count] = self.unk_token_id;
                count += 1;
                continue;
            }

            // Greedy longest-match WordPiece segmentation
            var sub_ids: [128]u32 = undefined;
            var sub_count: usize = 0;
            var start: usize = 0;
            var is_bad = false;

            while (start < word.len) {
                var end: usize = word.len;
                var matched_id: ?u32 = null;

                while (end > start) {
                    const slice = word[start..end];
                    const prefix: []const u8 = if (start == 0)
                        (if (self.uses_spm_prefix) SPM_SPACE else "")
                    else
                        (if (self.uses_spm_prefix) "" else "##");

                    if (prefix.len + slice.len <= piece_buf.len) {
                        @memcpy(piece_buf[0..prefix.len], prefix);
                        @memcpy(piece_buf[prefix.len .. prefix.len + slice.len], slice);
                        const candidate = piece_buf[0 .. prefix.len + slice.len];
                        if (self.vocab.get(candidate)) |tid| {
                            matched_id = tid;
                            break;
                        }
                    }
                    // Step back by one UTF-8 codepoint
                    end -= 1;
                    while (end > start and (word[end] & 0xC0) == 0x80) {
                        end -= 1;
                    }
                }

                if (matched_id) |tid| {
                    if (sub_count < sub_ids.len) {
                        sub_ids[sub_count] = tid;
                        sub_count += 1;
                    }
                    start = end;
                } else {
                    is_bad = true;
                    break;
                }
            }

            if (is_bad) {
                out_ids[count] = self.unk_token_id;
                count += 1;
            } else {
                for (sub_ids[0..sub_count]) |tid| {
                    if (count >= max_content) break;
                    out_ids[count] = tid;
                    count += 1;
                }
            }
        }

        out_ids[count] = self.sep_token_id;
        count += 1;
        return count;
    }

    /// Helper: tokenize a single segment into `dst_ids` without adding `[CLS]`/`[SEP]`.
    pub fn encodeContentOnly(
        self: *const BertTokenizer,
        allocator: Allocator,
        text: []const u8,
        dst_ids: []u32,
    ) GgufError!usize {
        if (dst_ids.len == 0) return 0;

        var norm_buf = std.ArrayListUnmanaged(u8).empty;
        defer norm_buf.deinit(allocator);
        norm_buf.ensureTotalCapacity(allocator, text.len + 16) catch return GgufError.OutOfMemory;
        try normalizeText(allocator, text, self.do_lower_case, &norm_buf);

        const norm = norm_buf.items;
        var count: usize = 0;
        var i: usize = 0;
        var piece_buf: [256]u8 = undefined;

        while (i < norm.len and count < dst_ids.len) {
            const cp_len = std.unicode.utf8ByteSequenceLength(norm[i]) catch {
                i += 1;
                continue;
            };
            if (i + cp_len > norm.len) break;
            const cp = std.unicode.utf8Decode(norm[i .. i + cp_len]) catch {
                i += 1;
                continue;
            };

            if (isBertWhitespace(cp) or isBertControl(cp)) {
                i += cp_len;
                continue;
            }

            var word_end = i + cp_len;
            if (!isBertPunctuation(cp) and !isCjkChar(cp)) {
                while (word_end < norm.len) {
                    const next_len = std.unicode.utf8ByteSequenceLength(norm[word_end]) catch break;
                    if (word_end + next_len > norm.len) break;
                    const next_cp = std.unicode.utf8Decode(norm[word_end .. word_end + next_len]) catch break;
                    if (isBertWhitespace(next_cp) or isBertControl(next_cp) or isBertPunctuation(next_cp) or isCjkChar(next_cp)) {
                        break;
                    }
                    word_end += next_len;
                }
            }

            const word = norm[i..word_end];
            i = word_end;

            if (word.len > 200) {
                dst_ids[count] = self.unk_token_id;
                count += 1;
                continue;
            }

            var sub_ids: [128]u32 = undefined;
            var sub_count: usize = 0;
            var start: usize = 0;
            var is_bad = false;

            while (start < word.len) {
                var end: usize = word.len;
                var matched_id: ?u32 = null;

                while (end > start) {
                    const slice = word[start..end];
                    const prefix: []const u8 = if (start == 0)
                        (if (self.uses_spm_prefix) SPM_SPACE else "")
                    else
                        (if (self.uses_spm_prefix) "" else "##");

                    if (prefix.len + slice.len <= piece_buf.len) {
                        @memcpy(piece_buf[0..prefix.len], prefix);
                        @memcpy(piece_buf[prefix.len .. prefix.len + slice.len], slice);
                        const candidate = piece_buf[0 .. prefix.len + slice.len];
                        if (self.vocab.get(candidate)) |tid| {
                            matched_id = tid;
                            break;
                        }
                    }
                    end -= 1;
                    while (end > start and (word[end] & 0xC0) == 0x80) {
                        end -= 1;
                    }
                }

                if (matched_id) |tid| {
                    if (sub_count < sub_ids.len) {
                        sub_ids[sub_count] = tid;
                        sub_count += 1;
                    }
                    start = end;
                } else {
                    is_bad = true;
                    break;
                }
            }

            if (is_bad) {
                dst_ids[count] = self.unk_token_id;
                count += 1;
            } else {
                for (sub_ids[0..sub_count]) |tid| {
                    if (count >= dst_ids.len) break;
                    dst_ids[count] = tid;
                    count += 1;
                }
            }
        }
        return count;
    }

    /// Encode a `(query, doc)` pair for cross-encoder sequence classification:
    /// - BERT/WordPiece: `[CLS] query [SEP] doc [SEP]` with `out_types = 0..0` for `[CLS] query [SEP]`
    ///   and `1..1` for `doc [SEP]`.
    /// - RoBERTa/XLM-R (`<s>` / `</s>` special tokens): `<s> query </s> </s> doc </s>` with `out_types = 0`.
    pub fn encodePair(
        self: *const BertTokenizer,
        allocator: Allocator,
        query: []const u8,
        doc: []const u8,
        out_ids: []u32,
        out_types: []u8,
    ) GgufError!usize {
        const cap = @min(@min(out_ids.len, out_types.len), @as(usize, self.max_seq_len));
        if (cap < 4) return 0;

        const is_roberta = self.cls_token_id < self.tokens.len and
            self.sep_token_id < self.tokens.len and
            std.mem.eql(u8, self.tokens[self.cls_token_id], "<s>") and
            std.mem.eql(u8, self.tokens[self.sep_token_id], "</s>");
        const special_overhead: usize = if (is_roberta and cap >= 5) 4 else 3;
        const budget = cap - special_overhead;

        const q_tmp = allocator.alloc(u32, cap) catch return GgufError.OutOfMemory;
        defer allocator.free(q_tmp);
        const d_tmp = allocator.alloc(u32, cap) catch return GgufError.OutOfMemory;
        defer allocator.free(d_tmp);

        var q_len = try self.encodeContentOnly(allocator, query, q_tmp);
        var d_len = try self.encodeContentOnly(allocator, doc, d_tmp);

        if (q_len + d_len > budget) {
            const half = budget / 2;
            if (q_len <= half) {
                d_len = budget - q_len;
            } else if (d_len <= budget - half) {
                q_len = budget - d_len;
            } else {
                q_len = half;
                d_len = budget - half;
            }
        }

        var pos: usize = 0;
        out_ids[pos] = self.cls_token_id;
        out_types[pos] = 0;
        pos += 1;

        for (q_tmp[0..q_len]) |tid| {
            out_ids[pos] = tid;
            out_types[pos] = 0;
            pos += 1;
        }

        out_ids[pos] = self.sep_token_id;
        out_types[pos] = 0;
        pos += 1;

        if (special_overhead == 4) {
            out_ids[pos] = self.sep_token_id;
            out_types[pos] = 0;
            pos += 1;
        }

        const seg1_type: u8 = if (is_roberta) 0 else 1;
        for (d_tmp[0..d_len]) |tid| {
            out_ids[pos] = tid;
            out_types[pos] = seg1_type;
            pos += 1;
        }

        out_ids[pos] = self.sep_token_id;
        out_types[pos] = seg1_type;
        pos += 1;

        return pos;
    }
};

fn normalizeText(
    allocator: Allocator,
    text: []const u8,
    do_lower_case: bool,
    out: *std.ArrayListUnmanaged(u8),
) GgufError!void {
    var i: usize = 0;
    while (i < text.len) {
        const b = text[i];
        if (b < 0x80) {
            if (b == 0 or b == 0x7F) {
                i += 1;
                continue;
            }
            if (b == '\t' or b == '\n' or b == '\r') {
                out.append(allocator, ' ') catch return GgufError.OutOfMemory;
            } else if (do_lower_case and b >= 'A' and b <= 'Z') {
                out.append(allocator, b + 32) catch return GgufError.OutOfMemory;
            } else {
                out.append(allocator, b) catch return GgufError.OutOfMemory;
            }
            i += 1;
            continue;
        }

        const cp_len = std.unicode.utf8ByteSequenceLength(b) catch {
            i += 1;
            continue;
        };
        if (i + cp_len > text.len) break;
        const cp = std.unicode.utf8Decode(text[i .. i + cp_len]) catch {
            i += 1;
            continue;
        };
        i += cp_len;

        if (cp == 0xFFFD or isZeroWidthFormat(cp)) continue;
        if (isBertWhitespace(cp)) {
            out.append(allocator, ' ') catch return GgufError.OutOfMemory;
            continue;
        }

        var mapped = cp;
        if (do_lower_case) {
            mapped = foldLatinAccentAndCase(cp);
            if (mapped == 0) continue; // Combining diacritical mark stripped
        }

        var utf8_buf: [4]u8 = undefined;
        const enc_len = std.unicode.utf8Encode(mapped, &utf8_buf) catch continue;
        out.appendSlice(allocator, utf8_buf[0..enc_len]) catch return GgufError.OutOfMemory;
    }
}

fn isZeroWidthFormat(cp: u21) bool {
    return cp == 0x200B or cp == 0x200C or cp == 0x200D or cp == 0xFEFF or cp == 0x00AD;
}

fn isBertWhitespace(cp: u21) bool {
    return switch (cp) {
        ' ', '\t', '\n', '\r', 0x00A0, 0x1680, 0x2000...0x200A, 0x2028, 0x2029, 0x202F, 0x205F, 0x3000 => true,
        else => false,
    };
}

fn isBertControl(cp: u21) bool {
    if (cp == '\t' or cp == '\n' or cp == '\r') return false;
    return (cp <= 0x001F) or (cp >= 0x007F and cp <= 0x009F);
}

fn isBertPunctuation(cp: u21) bool {
    if ((cp >= 33 and cp <= 47) or
        (cp >= 58 and cp <= 64) or
        (cp >= 91 and cp <= 96) or
        (cp >= 123 and cp <= 126))
    {
        return true;
    }
    return (cp >= 0x2000 and cp <= 0x206F) or (cp >= 0x3000 and cp <= 0x303F);
}

fn isCjkChar(cp: u21) bool {
    return (cp >= 0x4E00 and cp <= 0x9FFF) or
        (cp >= 0x3400 and cp <= 0x4DBF) or
        (cp >= 0x20000 and cp <= 0x2A6DF) or
        (cp >= 0xF900 and cp <= 0xFAFF);
}

fn foldLatinAccentAndCase(cp: u21) u21 {
    // Strip combining diacritical marks (U+0300..U+036F)
    if (cp >= 0x0300 and cp <= 0x036F) return 0;
    return switch (cp) {
        0x00C0...0x00C5, 0x00E0...0x00E5 => 'a',
        0x00C7, 0x00E7 => 'c',
        0x00C8...0x00CB, 0x00E8...0x00EB => 'e',
        0x00CC...0x00CF, 0x00EC...0x00EF => 'i',
        0x00D1, 0x00F1 => 'n',
        0x00D2...0x00D6, 0x00D8, 0x00F2...0x00F6, 0x00F8 => 'o',
        0x00D9...0x00DC, 0x00F9...0x00FC => 'u',
        0x00DD, 0x00FD, 0x00FF => 'y',
        else => if (cp >= 'A' and cp <= 'Z') cp + 32 else cp,
    };
}

pub const GgufModel = struct {
    allocator: Allocator,
    backing: Backing,
    architecture: []const u8,
    name: []const u8,
    hparams: BertHyperparams,
    tokenizer: BertTokenizer,
    tokens_storage: []const []const u8,
    tensors: std.StringHashMapUnmanaged(TensorInfo),

    pub fn openFile(allocator: Allocator, path: []const u8) GgufError!GgufModel {
        const file = compat.fs.cwd().openFile(path, .{}) catch return GgufError.FileOpenFailed;
        defer file.close();

        const st = file.stat() catch return GgufError.FileOpenFailed;
        const size: usize = @intCast(st.size);
        if (size < 24) return GgufError.UnexpectedEof;

        if (builtin.os.tag != .windows and builtin.os.tag != .wasi) {
            const ptr = std.c.mmap(
                null,
                size,
                .{ .READ = true },
                .{ .TYPE = .PRIVATE },
                file.file.handle,
                0,
            );
            if (ptr != std.c.MAP_FAILED) {
                const aligned: [*]align(std.heap.page_size_min) const u8 = @ptrCast(@alignCast(ptr));
                const mapped = Backing{ .mapped = aligned[0..size] };
                return parseBacking(allocator, mapped);
            }
        }

        const buf = allocator.alloc(u8, size) catch return GgufError.OutOfMemory;
        errdefer allocator.free(buf);
        const n = file.preadAll(buf, 0) catch return GgufError.FileOpenFailed;
        if (n != size) return GgufError.UnexpectedEof;
        return parseBacking(allocator, .{ .owned = buf });
    }

    pub fn fromBorrowedSlice(allocator: Allocator, bytes: []const u8) GgufError!GgufModel {
        return parseBacking(allocator, .{ .borrowed = bytes });
    }

    pub fn deinit(self: *GgufModel) void {
        self.tokenizer.deinit(self.allocator);
        self.allocator.free(self.tokens_storage);
        self.tensors.deinit(self.allocator);
        self.backing.deinit(self.allocator);
    }

    pub fn getTensor(self: *const GgufModel, name: []const u8) GgufError!TensorInfo {
        return self.tensors.get(name) orelse GgufError.MissingTensor;
    }

    fn parseBacking(allocator: Allocator, backing: Backing) GgufError!GgufModel {
        errdefer backing.deinit(allocator);
        const data = backing.bytes();
        var cur = Cursor{ .data = data };

        const magic = try cur.readBytes(4);
        if (!std.mem.eql(u8, magic, "GGUF")) return GgufError.InvalidMagic;

        const version = try cur.readU32();
        if (version != 2 and version != 3) return GgufError.UnsupportedVersion;

        const n_tensors = try cur.readU64();
        const n_kv = try cur.readU64();

        var arch: []const u8 = "";
        var model_name: []const u8 = "gguf-bert";
        var alignment: usize = 32;
        var block_count: ?u32 = null;
        var context_length: u32 = 512;
        var embedding_length: ?u32 = null;
        var feed_forward_length: ?u32 = null;
        var head_count: ?u32 = null;
        var layer_norm_eps: f32 = 1e-12;
        var pooling_type: PoolingType = .mean;

        var tokens_slice: ?[][]const u8 = null;
        errdefer if (tokens_slice) |ts| allocator.free(ts);

        var cls_id: ?u32 = null;
        var sep_id: ?u32 = null;
        var unk_id: ?u32 = null;
        var pad_id: ?u32 = null;

        var kv_idx: u64 = 0;
        while (kv_idx < n_kv) : (kv_idx += 1) {
            const key = try cur.readGgufString();
            const val_type = try cur.readU32();

            if (std.mem.eql(u8, key, "general.architecture")) {
                arch = try cur.expectString(val_type);
            } else if (std.mem.eql(u8, key, "general.name")) {
                model_name = try cur.expectString(val_type);
            } else if (std.mem.eql(u8, key, "general.alignment")) {
                const a = try cur.expectU64(val_type);
                if (a > 0 and std.math.isPowerOfTwo(a)) alignment = @intCast(a);
            } else if (std.mem.endsWith(u8, key, ".block_count")) {
                block_count = @intCast(try cur.expectU64(val_type));
            } else if (std.mem.endsWith(u8, key, ".context_length")) {
                context_length = @intCast(try cur.expectU64(val_type));
            } else if (std.mem.endsWith(u8, key, ".embedding_length")) {
                embedding_length = @intCast(try cur.expectU64(val_type));
            } else if (std.mem.endsWith(u8, key, ".feed_forward_length")) {
                feed_forward_length = @intCast(try cur.expectU64(val_type));
            } else if (std.mem.endsWith(u8, key, ".attention.head_count")) {
                head_count = @intCast(try cur.expectU64(val_type));
            } else if (std.mem.endsWith(u8, key, ".attention.layer_norm_epsilon")) {
                layer_norm_eps = try cur.expectF32(val_type);
            } else if (std.mem.endsWith(u8, key, ".pooling_type")) {
                const pt = try cur.expectU64(val_type);
                pooling_type = switch (pt) {
                    0 => .none,
                    2 => .cls,
                    else => .mean,
                };
            } else if (std.mem.eql(u8, key, "tokenizer.ggml.tokens")) {
                if (val_type != 9) return GgufError.InvalidValueType;
                const elem_type = try cur.readU32();
                if (elem_type != 8) return GgufError.InvalidValueType;
                const cnt: usize = @intCast(try cur.readU64());
                const arr = allocator.alloc([]const u8, cnt) catch return GgufError.OutOfMemory;
                if (tokens_slice) |prev| allocator.free(prev);
                tokens_slice = arr;
                for (arr) |*slot| {
                    slot.* = try cur.readGgufString();
                }
            } else if (std.mem.eql(u8, key, "tokenizer.ggml.cls_token_id") or std.mem.eql(u8, key, "tokenizer.ggml.bos_token_id")) {
                const v: u32 = @intCast(try cur.expectU64(val_type));
                if (cls_id == null or std.mem.eql(u8, key, "tokenizer.ggml.cls_token_id")) cls_id = v;
            } else if (std.mem.eql(u8, key, "tokenizer.ggml.seperator_token_id") or
                std.mem.eql(u8, key, "tokenizer.ggml.separator_token_id") or
                std.mem.eql(u8, key, "tokenizer.ggml.eos_token_id"))
            {
                const v: u32 = @intCast(try cur.expectU64(val_type));
                if (sep_id == null or !std.mem.endsWith(u8, key, "eos_token_id")) sep_id = v;
            } else if (std.mem.eql(u8, key, "tokenizer.ggml.unknown_token_id")) {
                unk_id = @intCast(try cur.expectU64(val_type));
            } else if (std.mem.eql(u8, key, "tokenizer.ggml.padding_token_id")) {
                pad_id = @intCast(try cur.expectU64(val_type));
            } else {
                try cur.skipValue(val_type);
            }
        }

        if (!std.mem.eql(u8, arch, "bert") and !std.mem.eql(u8, arch, "nomic-bert")) {
            return GgufError.UnsupportedArchitecture;
        }

        const bc = block_count orelse return GgufError.MissingMetadata;
        const emb_len = embedding_length orelse return GgufError.MissingMetadata;
        const ff_len = feed_forward_length orelse return GgufError.MissingMetadata;
        const hc = head_count orelse return GgufError.MissingMetadata;
        if (bc == 0 or emb_len == 0 or hc == 0 or emb_len % hc != 0) {
            return GgufError.InvalidTensorShape;
        }
        const tok_arr = tokens_slice orelse return GgufError.MissingMetadata;

        // Temporary descriptor list until we compute aligned `data_base`
        const RawDesc = struct {
            name: []const u8,
            n_dims: u32,
            dims: [4]u64,
            ggml_type: GgmlType,
            rel_offset: u64,
        };
        const raw_descs = allocator.alloc(RawDesc, @intCast(n_tensors)) catch return GgufError.OutOfMemory;
        defer allocator.free(raw_descs);

        for (raw_descs) |*desc| {
            desc.name = try cur.readGgufString();
            const nd = try cur.readU32();
            if (nd == 0 or nd > 4) return GgufError.InvalidTensorShape;
            desc.n_dims = nd;
            desc.dims = .{ 1, 1, 1, 1 };
            var d: u32 = 0;
            while (d < nd) : (d += 1) {
                desc.dims[d] = try cur.readU64();
            }
            desc.ggml_type = try GgmlType.fromU32(try cur.readU32());
            desc.rel_offset = try cur.readU64();
        }

        const data_base = std.mem.alignForward(usize, cur.pos, alignment);
        if (data_base > data.len) return GgufError.UnexpectedEof;

        var tensors: std.StringHashMapUnmanaged(TensorInfo) = .empty;
        errdefer tensors.deinit(allocator);
        tensors.ensureTotalCapacity(allocator, @intCast(n_tensors)) catch return GgufError.OutOfMemory;

        for (raw_descs) |desc| {
            const cols: usize = @intCast(desc.dims[0]);
            var rows: usize = 1;
            var d: u32 = 1;
            while (d < desc.n_dims) : (d += 1) {
                rows = std.math.mul(usize, rows, @intCast(desc.dims[d])) catch return GgufError.InvalidTensorShape;
            }
            const row_bytes = try desc.ggml_type.rowByteLen(cols);
            const byte_len = std.math.mul(usize, row_bytes, rows) catch return GgufError.InvalidTensorShape;
            const start = std.math.add(usize, data_base, @intCast(desc.rel_offset)) catch return GgufError.UnexpectedEof;
            const end = std.math.add(usize, start, byte_len) catch return GgufError.UnexpectedEof;
            if (end > data.len) return GgufError.UnexpectedEof;

            tensors.putAssumeCapacity(desc.name, .{
                .name = desc.name,
                .n_dims = desc.n_dims,
                .dims = desc.dims,
                .ggml_type = desc.ggml_type,
                .data = data[start..end],
            });
        }

        var tokenizer = try BertTokenizer.init(
            allocator,
            tok_arr,
            cls_id,
            sep_id,
            unk_id,
            pad_id,
            context_length,
        );
        errdefer tokenizer.deinit(allocator);

        // Ownership transferred to GgufModel
        tokens_slice = null;

        return .{
            .allocator = allocator,
            .backing = backing,
            .architecture = arch,
            .name = model_name,
            .hparams = .{
                .block_count = bc,
                .context_length = context_length,
                .embedding_length = emb_len,
                .feed_forward_length = ff_len,
                .head_count = hc,
                .layer_norm_eps = layer_norm_eps,
                .pooling_type = pooling_type,
            },
            .tokenizer = tokenizer,
            .tokens_storage = tok_arr,
            .tensors = tensors,
        };
    }
};

const Cursor = struct {
    data: []const u8,
    pos: usize = 0,

    fn readBytes(self: *Cursor, n: usize) GgufError![]const u8 {
        const end = std.math.add(usize, self.pos, n) catch return GgufError.UnexpectedEof;
        if (end > self.data.len) return GgufError.UnexpectedEof;
        const slice = self.data[self.pos..end];
        self.pos = end;
        return slice;
    }

    fn readU32(self: *Cursor) GgufError!u32 {
        const b = try self.readBytes(4);
        return std.mem.readInt(u32, b[0..4], .little);
    }

    fn readU64(self: *Cursor) GgufError!u64 {
        const b = try self.readBytes(8);
        return std.mem.readInt(u64, b[0..8], .little);
    }

    fn readGgufString(self: *Cursor) GgufError![]const u8 {
        const len: usize = @intCast(try self.readU64());
        return self.readBytes(len);
    }

    fn expectString(self: *Cursor, val_type: u32) GgufError![]const u8 {
        if (val_type != 8) return GgufError.InvalidValueType;
        return self.readGgufString();
    }

    fn expectU64(self: *Cursor, val_type: u32) GgufError!u64 {
        return switch (val_type) {
            0 => (try self.readBytes(1))[0],
            1 => @intCast(@as(i8, @bitCast((try self.readBytes(1))[0]))),
            2 => std.mem.readInt(u16, (try self.readBytes(2))[0..2], .little),
            3 => @intCast(std.mem.readInt(i16, (try self.readBytes(2))[0..2], .little)),
            4 => try self.readU32(),
            5 => @intCast(@as(i32, @bitCast(try self.readU32()))),
            10 => try self.readU64(),
            11 => @intCast(@as(i64, @bitCast(try self.readU64()))),
            else => GgufError.InvalidValueType,
        };
    }

    fn expectF32(self: *Cursor, val_type: u32) GgufError!f32 {
        return switch (val_type) {
            6 => @bitCast(try self.readU32()),
            12 => @floatCast(@as(f64, @bitCast(try self.readU64()))),
            else => GgufError.InvalidValueType,
        };
    }

    fn skipValue(self: *Cursor, val_type: u32) GgufError!void {
        switch (val_type) {
            0, 1, 7 => _ = try self.readBytes(1),
            2, 3 => _ = try self.readBytes(2),
            4, 5, 6 => _ = try self.readBytes(4),
            10, 11, 12 => _ = try self.readBytes(8),
            8 => _ = try self.readGgufString(),
            9 => {
                const elem_type = try self.readU32();
                const cnt = try self.readU64();
                var i: u64 = 0;
                while (i < cnt) : (i += 1) {
                    try self.skipValue(elem_type);
                }
            },
            else => return GgufError.InvalidValueType,
        }
    }
};

// ============================================================================
// Synthetic GGUF v3 BERT Generator (for fast, deterministic offline unit tests)
// ============================================================================

pub fn buildSyntheticBertGguf(allocator: Allocator) ![]u8 {
    // 1-layer BERT with d_model=32, n_heads=4, d_ff=64, context_len=16, Q8_0 + F32 tensors
    var buf = std.ArrayListUnmanaged(u8).empty;
    errdefer buf.deinit(allocator);

    const Helper = struct {
        fn wBytes(a: Allocator, b: *std.ArrayListUnmanaged(u8), s: []const u8) !void {
            try b.appendSlice(a, s);
        }
        fn wU32(a: Allocator, b: *std.ArrayListUnmanaged(u8), v: u32) !void {
            var tmp: [4]u8 = undefined;
            std.mem.writeInt(u32, &tmp, v, .little);
            try b.appendSlice(a, &tmp);
        }
        fn wU64(a: Allocator, b: *std.ArrayListUnmanaged(u8), v: u64) !void {
            var tmp: [8]u8 = undefined;
            std.mem.writeInt(u64, &tmp, v, .little);
            try b.appendSlice(a, &tmp);
        }
        fn wF32(a: Allocator, b: *std.ArrayListUnmanaged(u8), v: f32) !void {
            try wU32(a, b, @bitCast(v));
        }
        fn wStr(a: Allocator, b: *std.ArrayListUnmanaged(u8), s: []const u8) !void {
            try wU64(a, b, s.len);
            try b.appendSlice(a, s);
        }
        fn kvStr(a: Allocator, b: *std.ArrayListUnmanaged(u8), k: []const u8, v: []const u8) !void {
            try wStr(a, b, k);
            try wU32(a, b, 8);
            try wStr(a, b, v);
        }
        fn kvU32(a: Allocator, b: *std.ArrayListUnmanaged(u8), k: []const u8, v: u32) !void {
            try wStr(a, b, k);
            try wU32(a, b, 4);
            try wU32(a, b, v);
        }
        fn kvF32(a: Allocator, b: *std.ArrayListUnmanaged(u8), k: []const u8, v: f32) !void {
            try wStr(a, b, k);
            try wU32(a, b, 6);
            try wF32(a, b, v);
        }
    };

    const vocab = [_][]const u8{
        "[PAD]",
        "[UNK]",
        "[CLS]",
        "[SEP]",
        "\xe2\x96\x81graph",
        "\xe2\x96\x81database",
        "\xe2\x96\x81vector",
        "\xe2\x96\x81search",
        "s",
        "\xe2\x96\x81,",
        "\xe2\x96\x81.",
    };

    const Spec = struct {
        name: []const u8,
        d0: u64,
        d1: ?u64 = null,
        tt: GgmlType,
    };
    const specs = [_]Spec{
        .{ .name = "token_embd.weight", .d0 = 32, .d1 = vocab.len, .tt = .q8_0 },
        .{ .name = "position_embd.weight", .d0 = 32, .d1 = 16, .tt = .f16 },
        .{ .name = "token_types.weight", .d0 = 32, .d1 = 2, .tt = .f32 },
        .{ .name = "token_embd_norm.weight", .d0 = 32, .tt = .f32 },
        .{ .name = "token_embd_norm.bias", .d0 = 32, .tt = .f32 },
        .{ .name = "blk.0.attn_q.weight", .d0 = 32, .d1 = 32, .tt = .q8_0 },
        .{ .name = "blk.0.attn_q.bias", .d0 = 32, .tt = .f32 },
        .{ .name = "blk.0.attn_k.weight", .d0 = 32, .d1 = 32, .tt = .q8_0 },
        .{ .name = "blk.0.attn_k.bias", .d0 = 32, .tt = .f32 },
        .{ .name = "blk.0.attn_v.weight", .d0 = 32, .d1 = 32, .tt = .q8_0 },
        .{ .name = "blk.0.attn_v.bias", .d0 = 32, .tt = .f32 },
        .{ .name = "blk.0.attn_output.weight", .d0 = 32, .d1 = 32, .tt = .q8_0 },
        .{ .name = "blk.0.attn_output.bias", .d0 = 32, .tt = .f32 },
        .{ .name = "blk.0.attn_output_norm.weight", .d0 = 32, .tt = .f32 },
        .{ .name = "blk.0.attn_output_norm.bias", .d0 = 32, .tt = .f32 },
        .{ .name = "blk.0.ffn_up.weight", .d0 = 32, .d1 = 64, .tt = .q8_0 },
        .{ .name = "blk.0.ffn_up.bias", .d0 = 64, .tt = .f32 },
        .{ .name = "blk.0.ffn_down.weight", .d0 = 64, .d1 = 32, .tt = .q8_0 },
        .{ .name = "blk.0.ffn_down.bias", .d0 = 32, .tt = .f32 },
        .{ .name = "blk.0.layer_output_norm.weight", .d0 = 32, .tt = .f32 },
        .{ .name = "blk.0.layer_output_norm.bias", .d0 = 32, .tt = .f32 },
    };

    try Helper.wBytes(allocator, &buf, "GGUF");
    try Helper.wU32(allocator, &buf, 3);
    try Helper.wU64(allocator, &buf, specs.len);
    try Helper.wU64(allocator, &buf, 14);

    try Helper.kvStr(allocator, &buf, "general.architecture", "bert");
    try Helper.kvStr(allocator, &buf, "general.name", "synthetic-bert-test");
    try Helper.kvU32(allocator, &buf, "bert.block_count", 1);
    try Helper.kvU32(allocator, &buf, "bert.context_length", 16);
    try Helper.kvU32(allocator, &buf, "bert.embedding_length", 32);
    try Helper.kvU32(allocator, &buf, "bert.feed_forward_length", 64);
    try Helper.kvU32(allocator, &buf, "bert.attention.head_count", 4);
    try Helper.kvF32(allocator, &buf, "bert.attention.layer_norm_epsilon", 1e-12);
    try Helper.kvU32(allocator, &buf, "bert.pooling_type", 1);
    try Helper.kvU32(allocator, &buf, "tokenizer.ggml.cls_token_id", 2);
    try Helper.kvU32(allocator, &buf, "tokenizer.ggml.seperator_token_id", 3);
    try Helper.kvU32(allocator, &buf, "tokenizer.ggml.unknown_token_id", 1);
    try Helper.kvU32(allocator, &buf, "tokenizer.ggml.padding_token_id", 0);

    try Helper.wStr(allocator, &buf, "tokenizer.ggml.tokens");
    try Helper.wU32(allocator, &buf, 9);
    try Helper.wU32(allocator, &buf, 8);
    try Helper.wU64(allocator, &buf, vocab.len);
    for (vocab) |tok| {
        try Helper.wStr(allocator, &buf, tok);
    }

    var data_section = std.ArrayListUnmanaged(u8).empty;
    defer data_section.deinit(allocator);

    for (specs, 0..) |sp, s_idx| {
        while (data_section.items.len % 32 != 0) {
            try data_section.append(allocator, 0);
        }
        const rel_off: u64 = data_section.items.len;
        try Helper.wStr(allocator, &buf, sp.name);
        if (sp.d1) |d1| {
            try Helper.wU32(allocator, &buf, 2);
            try Helper.wU64(allocator, &buf, sp.d0);
            try Helper.wU64(allocator, &buf, d1);
        } else {
            try Helper.wU32(allocator, &buf, 1);
            try Helper.wU64(allocator, &buf, sp.d0);
        }
        try Helper.wU32(allocator, &buf, @intFromEnum(sp.tt));
        try Helper.wU64(allocator, &buf, rel_off);

        const rows: usize = @intCast(sp.d1 orelse 1);
        const cols: usize = @intCast(sp.d0);
        const is_norm_weight = std.mem.endsWith(u8, sp.name, "norm.weight");
        const is_bias = std.mem.endsWith(u8, sp.name, ".bias");

        switch (sp.tt) {
            .f32 => {
                for (0..rows * cols) |k| {
                    const val: f32 = if (is_norm_weight)
                        1.0
                    else if (is_bias)
                        0.0
                    else
                        0.02 * @sin(@as(f32, @floatFromInt(s_idx * 97 + k)));
                    try Helper.wF32(allocator, &data_section, val);
                }
            },
            .f16 => {
                for (0..rows * cols) |k| {
                    const vf: f32 = 0.01 * @cos(@as(f32, @floatFromInt(s_idx * 53 + k)));
                    const vh: f16 = @floatCast(vf);
                    var tmp: [2]u8 = undefined;
                    std.mem.writeInt(u16, &tmp, @bitCast(vh), .little);
                    try data_section.appendSlice(allocator, &tmp);
                }
            },
            .q8_0 => {
                const blocks = (rows * cols) / 32;
                for (0..blocks) |b_idx| {
                    const scale: f16 = @floatCast(@as(f32, 0.01));
                    var tmp: [2]u8 = undefined;
                    std.mem.writeInt(u16, &tmp, @bitCast(scale), .little);
                    try data_section.appendSlice(allocator, &tmp);
                    for (0..32) |j| {
                        const raw: i32 = @intCast((s_idx * 31 + b_idx * 17 + j * 13) % 61);
                        const q: i8 = @intCast(raw - 30);
                        try data_section.append(allocator, @bitCast(q));
                    }
                }
            },
            else => unreachable,
        }
    }

    while (buf.items.len % 32 != 0) {
        try buf.append(allocator, 0);
    }
    try buf.appendSlice(allocator, data_section.items);
    return buf.toOwnedSlice(allocator);
}

/// Build a deterministic synthetic 1-layer BERT Cross-Encoder GGUF v3 model
/// (`cls.weight`/`cls.bias` pooler + `cls_out.weight`/`cls_out.bias` sequence-classification head)
/// for offline unit and integration tests.
pub fn buildSyntheticCrossEncoderGguf(allocator: Allocator) ![]u8 {
    var buf = std.ArrayListUnmanaged(u8).empty;
    errdefer buf.deinit(allocator);

    const Helper = struct {
        fn wBytes(a: Allocator, b: *std.ArrayListUnmanaged(u8), s: []const u8) !void {
            try b.appendSlice(a, s);
        }
        fn wU32(a: Allocator, b: *std.ArrayListUnmanaged(u8), v: u32) !void {
            var tmp: [4]u8 = undefined;
            std.mem.writeInt(u32, &tmp, v, .little);
            try b.appendSlice(a, &tmp);
        }
        fn wU64(a: Allocator, b: *std.ArrayListUnmanaged(u8), v: u64) !void {
            var tmp: [8]u8 = undefined;
            std.mem.writeInt(u64, &tmp, v, .little);
            try b.appendSlice(a, &tmp);
        }
        fn wF32(a: Allocator, b: *std.ArrayListUnmanaged(u8), v: f32) !void {
            try wU32(a, b, @bitCast(v));
        }
        fn wStr(a: Allocator, b: *std.ArrayListUnmanaged(u8), s: []const u8) !void {
            try wU64(a, b, s.len);
            try b.appendSlice(a, s);
        }
        fn kvStr(a: Allocator, b: *std.ArrayListUnmanaged(u8), k: []const u8, v: []const u8) !void {
            try wStr(a, b, k);
            try wU32(a, b, 8);
            try wStr(a, b, v);
        }
        fn kvU32(a: Allocator, b: *std.ArrayListUnmanaged(u8), k: []const u8, v: u32) !void {
            try wStr(a, b, k);
            try wU32(a, b, 4);
            try wU32(a, b, v);
        }
        fn kvF32(a: Allocator, b: *std.ArrayListUnmanaged(u8), k: []const u8, v: f32) !void {
            try wStr(a, b, k);
            try wU32(a, b, 6);
            try wF32(a, b, v);
        }
    };

    const vocab = [_][]const u8{
        "[PAD]",
        "[UNK]",
        "[CLS]",
        "[SEP]",
        "\xe2\x96\x81graph",
        "\xe2\x96\x81database",
        "\xe2\x96\x81vector",
        "\xe2\x96\x81search",
        "\xe2\x96\x81recipe",
        "\xe2\x96\x81pasta",
    };

    const Spec = struct {
        name: []const u8,
        d0: u64,
        d1: ?u64 = null,
    };
    const specs = [_]Spec{
        .{ .name = "token_embd.weight", .d0 = 16, .d1 = vocab.len },
        .{ .name = "position_embd.weight", .d0 = 16, .d1 = 32 },
        .{ .name = "token_types.weight", .d0 = 16, .d1 = 2 },
        .{ .name = "token_embd_norm.weight", .d0 = 16 },
        .{ .name = "token_embd_norm.bias", .d0 = 16 },
        .{ .name = "blk.0.attn_q.weight", .d0 = 16, .d1 = 16 },
        .{ .name = "blk.0.attn_q.bias", .d0 = 16 },
        .{ .name = "blk.0.attn_k.weight", .d0 = 16, .d1 = 16 },
        .{ .name = "blk.0.attn_k.bias", .d0 = 16 },
        .{ .name = "blk.0.attn_v.weight", .d0 = 16, .d1 = 16 },
        .{ .name = "blk.0.attn_v.bias", .d0 = 16 },
        .{ .name = "blk.0.attn_output.weight", .d0 = 16, .d1 = 16 },
        .{ .name = "blk.0.attn_output.bias", .d0 = 16 },
        .{ .name = "blk.0.attn_output_norm.weight", .d0 = 16 },
        .{ .name = "blk.0.attn_output_norm.bias", .d0 = 16 },
        .{ .name = "blk.0.ffn_up.weight", .d0 = 16, .d1 = 32 },
        .{ .name = "blk.0.ffn_up.bias", .d0 = 32 },
        .{ .name = "blk.0.ffn_down.weight", .d0 = 32, .d1 = 16 },
        .{ .name = "blk.0.ffn_down.bias", .d0 = 16 },
        .{ .name = "blk.0.layer_output_norm.weight", .d0 = 16 },
        .{ .name = "blk.0.layer_output_norm.bias", .d0 = 16 },
        .{ .name = "cls.weight", .d0 = 16, .d1 = 16 },
        .{ .name = "cls.bias", .d0 = 16 },
        .{ .name = "cls_out.weight", .d0 = 16, .d1 = 1 },
        .{ .name = "cls_out.bias", .d0 = 1 },
    };

    try Helper.wBytes(allocator, &buf, "GGUF");
    try Helper.wU32(allocator, &buf, 3);
    try Helper.wU64(allocator, &buf, specs.len);
    try Helper.wU64(allocator, &buf, 14);

    try Helper.kvStr(allocator, &buf, "general.architecture", "bert");
    try Helper.kvStr(allocator, &buf, "general.name", "synthetic-cross-encoder");
    try Helper.kvU32(allocator, &buf, "bert.block_count", 1);
    try Helper.kvU32(allocator, &buf, "bert.context_length", 32);
    try Helper.kvU32(allocator, &buf, "bert.embedding_length", 16);
    try Helper.kvU32(allocator, &buf, "bert.feed_forward_length", 32);
    try Helper.kvU32(allocator, &buf, "bert.attention.head_count", 2);
    try Helper.kvF32(allocator, &buf, "bert.attention.layer_norm_epsilon", 1e-12);
    try Helper.kvU32(allocator, &buf, "bert.pooling_type", 2); // CLS
    try Helper.kvU32(allocator, &buf, "tokenizer.ggml.cls_token_id", 2);
    try Helper.kvU32(allocator, &buf, "tokenizer.ggml.seperator_token_id", 3);
    try Helper.kvU32(allocator, &buf, "tokenizer.ggml.unknown_token_id", 1);
    try Helper.kvU32(allocator, &buf, "tokenizer.ggml.padding_token_id", 0);

    try Helper.wStr(allocator, &buf, "tokenizer.ggml.tokens");
    try Helper.wU32(allocator, &buf, 9);
    try Helper.wU32(allocator, &buf, 8);
    try Helper.wU64(allocator, &buf, vocab.len);
    for (vocab) |tok| {
        try Helper.wStr(allocator, &buf, tok);
    }

    var data_section = std.ArrayListUnmanaged(u8).empty;
    defer data_section.deinit(allocator);

    // Construct weights so tokens 4..7 ("graph database vector search") activate positive
    // dim 0 while tokens 8..9 ("recipe pasta") activate negative dim 0, making the
    // cross-encoder score relevant graph/vector docs > 0.7 and pasta docs < 0.3!
    for (specs, 0..) |sp, s_idx| {
        while (data_section.items.len % 32 != 0) {
            try data_section.append(allocator, 0);
        }
        const rel_off: u64 = data_section.items.len;
        try Helper.wStr(allocator, &buf, sp.name);
        if (sp.d1) |d1| {
            try Helper.wU32(allocator, &buf, 2);
            try Helper.wU64(allocator, &buf, sp.d0);
            try Helper.wU64(allocator, &buf, d1);
        } else {
            try Helper.wU32(allocator, &buf, 1);
            try Helper.wU64(allocator, &buf, sp.d0);
        }
        try Helper.wU32(allocator, &buf, 0); // F32
        try Helper.wU64(allocator, &buf, rel_off);

        const rows: usize = @intCast(sp.d1 orelse 1);
        const cols: usize = @intCast(sp.d0);
        const is_norm_w = std.mem.endsWith(u8, sp.name, "norm.weight");
        const is_bias = std.mem.endsWith(u8, sp.name, ".bias");

        for (0..rows) |r| {
            for (0..cols) |c| {
                var val: f32 = 0.0;
                if (is_norm_w) {
                    val = 1.0;
                } else if (is_bias) {
                    val = 0.0;
                } else if (std.mem.eql(u8, sp.name, "token_embd.weight")) {
                    if (r == 2) {
                        // [CLS] marker on dim 2
                        val = if (c == 2) 4.0 else 0.0;
                    } else if (r == 3) {
                        // [SEP] suppresses segment-1 key on dim 3
                        val = if (c == 3) -8.0 else 0.0;
                    } else if (r >= 4 and r <= 7) {
                        val = if (c == 0) 3.0 else if (c == 1) -2.0 else 0.05 * @sin(@as(f32, @floatFromInt(r * 17 + c)));
                    } else if (r >= 8) {
                        val = if (c == 0) -3.0 else if (c == 1) 2.0 else 0.05 * @sin(@as(f32, @floatFromInt(r * 17 + c)));
                    } else {
                        val = 0.02 * @cos(@as(f32, @floatFromInt(r * 13 + c)));
                    }
                } else if (std.mem.eql(u8, sp.name, "token_types.weight")) {
                    // Segment 1 (document) activates dim 3 positively; segment 0 negatively
                    if (c == 3) {
                        val = if (r == 1) 4.0 else -4.0;
                    } else {
                        val = 0.0;
                    }
                } else if (std.mem.eql(u8, sp.name, "blk.0.attn_q.weight")) {
                    val = if (r == 2 and c == 2) 4.0 else 0.0;
                } else if (std.mem.eql(u8, sp.name, "blk.0.attn_k.weight")) {
                    val = if (r == 2 and c == 3) 4.0 else 0.0;
                } else if (std.mem.eql(u8, sp.name, "blk.0.attn_v.weight") or
                    std.mem.eql(u8, sp.name, "blk.0.attn_output.weight") or
                    std.mem.eql(u8, sp.name, "cls.weight"))
                {
                    val = if (r == c) 2.0 else 0.0;
                } else if (std.mem.eql(u8, sp.name, "cls_out.weight")) {
                    val = if (c == 0) 3.0 else if (c == 1) -3.0 else 0.0;
                } else {
                    val = 0.01 * @sin(@as(f32, @floatFromInt(s_idx * 41 + r * cols + c)));
                }
                try Helper.wF32(allocator, &data_section, val);
            }
        }
    }

    while (buf.items.len % 32 != 0) {
        try buf.append(allocator, 0);
    }
    try buf.appendSlice(allocator, data_section.items);
    return buf.toOwnedSlice(allocator);
}

test "gguf: parses synthetic BERT GGUF v3, dequantizes Q8_0/F16, and tokenizes WordPiece" {
    const allocator = std.testing.allocator;
    const bytes = try buildSyntheticBertGguf(allocator);
    defer allocator.free(bytes);

    var model = try GgufModel.fromBorrowedSlice(allocator, bytes);
    defer model.deinit();

    try std.testing.expectEqualStrings("bert", model.architecture);
    try std.testing.expectEqual(@as(u32, 32), model.hparams.embedding_length);
    try std.testing.expectEqual(@as(u32, 1), model.hparams.block_count);

    var ids: [16]u32 = undefined;
    const n = try model.tokenizer.encode(allocator, "Graphs, Databases.", &ids);
    // [CLS]=2, ▁graph=4, s=8, ▁,=9, ▁database=5, s=8, ▁.=10, [SEP]=3
    try std.testing.expectEqual(@as(usize, 8), n);
    try std.testing.expectEqualSlices(u32, &.{ 2, 4, 8, 9, 5, 8, 10, 3 }, ids[0..n]);

    const tok_w = try model.getTensor("token_embd.weight");
    var row: [32]f32 = undefined;
    tok_w.dequantizeRow(4, &row);
    var non_zero = false;
    for (row) |v| {
        if (v != 0.0) non_zero = true;
    }
    try std.testing.expect(non_zero);
}
