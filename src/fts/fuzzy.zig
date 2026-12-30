//! Fuzzy matching for full-text search.
//!
//! Implements Levenshtein distance for typo-tolerant search queries.
//! Uses Wagner-Fischer dynamic programming with space optimization.

const std = @import("std");
const Allocator = std.mem.Allocator;

const dictionary_mod = @import("dictionary.zig");
const Dictionary = dictionary_mod.Dictionary;
const DictionaryEntry = dictionary_mod.DictionaryEntry;
const DictionaryRecord = dictionary_mod.DictionaryRecord;

/// Maximum supported term length for fuzzy matching
pub const MAX_TERM_LENGTH: usize = 64;

/// Fuzzy match result
pub const FuzzyMatch = struct {
    /// The matched term from dictionary
    term: []const u8,
    /// Edit distance from query term
    distance: u32,
    /// Dictionary entry for the matched term
    entry: DictionaryEntry,
    /// Full dictionary record (including any inline postings)
    record: DictionaryRecord = .{ .entry = .{ .total_freq = 0, .token_id = 0, .doc_freq = 0, .posting_page = 0 } },
};

/// Configuration for fuzzy search
pub const FuzzyConfig = struct {
    /// Maximum edit distance (1-2 recommended)
    max_distance: u32 = 2,
    /// Minimum term length to apply fuzzy matching (short terms match too many)
    min_term_length: u32 = 4,
};

// ============================================================================
// Levenshtein Distance
// ============================================================================

const STACK_CODEPOINTS: usize = 256;

const DecodedCodepoints = struct {
    items: []const u21,
    owned: ?[]u21 = null,

    fn deinit(self: DecodedCodepoints) void {
        if (self.owned) |buf| std.heap.page_allocator.free(buf);
    }
};

fn isAsciiSlice(s: []const u8) bool {
    for (s) |b| {
        if (b >= 0x80) return false;
    }
    return true;
}

fn decodeCodepoints(bytes: []const u8, stack: *[STACK_CODEPOINTS]u21) DecodedCodepoints {
    if (bytes.len <= STACK_CODEPOINTS) {
        var count: usize = 0;
        var i: usize = 0;
        while (i < bytes.len) {
            const b = bytes[i];
            if (b < 0x80) {
                stack[count] = b;
                count += 1;
                i += 1;
                continue;
            }
            const seq_len = std.unicode.utf8ByteSequenceLength(b) catch 1;
            if (seq_len > 1 and i + seq_len <= bytes.len) {
                if (std.unicode.utf8Decode(bytes[i .. i + seq_len])) |cp| {
                    stack[count] = cp;
                    count += 1;
                    i += seq_len;
                    continue;
                } else |_| {}
            }
            stack[count] = b;
            count += 1;
            i += 1;
        }
        return .{ .items = stack[0..count] };
    }

    const owned = std.heap.page_allocator.alloc(u21, bytes.len) catch {
        // Fallback to stack prefix only under catastrophic OS OOM.
        return decodeCodepoints(bytes[0..STACK_CODEPOINTS], stack);
    };
    var count: usize = 0;
    var i: usize = 0;
    while (i < bytes.len) {
        const b = bytes[i];
        if (b < 0x80) {
            owned[count] = b;
            count += 1;
            i += 1;
            continue;
        }
        const seq_len = std.unicode.utf8ByteSequenceLength(b) catch 1;
        if (seq_len > 1 and i + seq_len <= bytes.len) {
            if (std.unicode.utf8Decode(bytes[i .. i + seq_len])) |cp| {
                owned[count] = cp;
                count += 1;
                i += seq_len;
                continue;
            } else |_| {}
        }
        owned[count] = b;
        count += 1;
        i += 1;
    }
    return .{ .items = owned[0..count], .owned = owned };
}

fn levenshteinCore(comptime T: type, a_in: []const T, b_in: []const T, max_distance: ?u32) ?u32 {
    const a = if (a_in.len <= b_in.len) a_in else b_in;
    const b = if (a_in.len <= b_in.len) b_in else a_in;
    const m = a.len;
    const n = b.len;

    if (max_distance) |max_d| {
        if (n - m > max_d) return null;
    }

    if (m == 0) {
        const dist: u32 = @intCast(n);
        if (max_distance) |max_d| {
            return if (dist <= max_d) dist else null;
        }
        return dist;
    }

    var stack_buf: [STACK_CODEPOINTS + 1]u32 = undefined;
    var heap_buf: ?[]u32 = null;
    defer if (heap_buf) |buf| std.heap.page_allocator.free(buf);

    const prev_row: []u32 = if (m <= STACK_CODEPOINTS)
        stack_buf[0 .. m + 1]
    else blk: {
        const allocated = std.heap.page_allocator.alloc(u32, m + 1) catch return null;
        heap_buf = allocated;
        break :blk allocated;
    };

    for (prev_row, 0..) |*cell, i| {
        cell.* = @intCast(i);
    }

    for (b, 0..) |b_char, j| {
        var prev_diag = prev_row[0];
        prev_row[0] = @intCast(j + 1);
        var row_min: u32 = prev_row[0];

        for (a, 0..) |a_char, i| {
            const cost: u32 = if (a_char == b_char) 0 else 1;

            const delete = prev_row[i + 1] + 1;
            const insert = prev_row[i] + 1;
            const substitute = prev_diag + cost;

            const old_val = prev_row[i + 1];
            const new_val = @min(@min(delete, insert), substitute);
            prev_row[i + 1] = new_val;
            prev_diag = old_val;

            row_min = @min(row_min, new_val);
        }

        if (max_distance) |max_d| {
            if (row_min > max_d) return null;
        }
    }

    const result = prev_row[m];
    if (max_distance) |max_d| {
        return if (result <= max_d) result else null;
    }
    return result;
}

/// Compute Levenshtein edit distance between two strings (counting Unicode codepoints).
/// Uses Wagner-Fischer algorithm with rolling array for O(min(m,n)) space.
///
/// Operations counted:
/// - Insertion: adding a character
/// - Deletion: removing a character
/// - Substitution: replacing a character
///
/// Returns the minimum number of single-character edits needed to transform a into b.
pub fn levenshteinDistance(a: []const u8, b: []const u8) u32 {
    if (isAsciiSlice(a) and isAsciiSlice(b)) {
        return levenshteinCore(u8, a, b, null) orelse @intCast(@max(a.len, b.len));
    }
    var stack_a: [STACK_CODEPOINTS]u21 = undefined;
    var stack_b: [STACK_CODEPOINTS]u21 = undefined;
    const da = decodeCodepoints(a, &stack_a);
    defer da.deinit();
    const db = decodeCodepoints(b, &stack_b);
    defer db.deinit();
    return levenshteinCore(u21, da.items, db.items, null) orelse @intCast(@max(da.items.len, db.items.len));
}

/// Compute Levenshtein distance with early termination.
/// Returns null if the distance exceeds max_distance.
/// This is more efficient when you only care about matches within a threshold.
pub fn levenshteinDistanceBounded(a: []const u8, b: []const u8, max_distance: u32) ?u32 {
    if (isAsciiSlice(a) and isAsciiSlice(b)) {
        return levenshteinCore(u8, a, b, max_distance);
    }
    var stack_a: [STACK_CODEPOINTS]u21 = undefined;
    var stack_b: [STACK_CODEPOINTS]u21 = undefined;
    const da = decodeCodepoints(a, &stack_a);
    defer da.deinit();
    const db = decodeCodepoints(b, &stack_b);
    defer db.deinit();
    return levenshteinCore(u21, da.items, db.items, max_distance);
}

// ============================================================================
// Fuzzy Term Expansion
// ============================================================================

/// Find all dictionary terms within edit distance of the query term.
/// Returns matches sorted by distance (closest first), then alphabetically.
///
/// Note: This performs a full dictionary scan, which is O(V) where V is vocabulary size.
/// For very large dictionaries, consider using a BK-tree or n-gram index.
pub fn expandFuzzyTerms(
    allocator: Allocator,
    query_term: []const u8,
    dictionary: *Dictionary,
    max_distance: u32,
) ![]FuzzyMatch {
    var matches: std.ArrayListUnmanaged(FuzzyMatch) = .empty;
    errdefer {
        for (matches.items) |m| allocator.free(m.term);
        matches.deinit(allocator);
    }

    // Iterate all dictionary terms
    var iter: Dictionary.DictionaryIterator = undefined;
    try dictionary.iterate(&iter);
    defer iter.deinit();

    while (try iter.next()) |item| {
        if (item.term.len > 0 and item.term[0] < 0x20) continue;
        // Check if within edit distance
        if (levenshteinDistanceBounded(query_term, item.term, max_distance)) |distance| {
            // The iterator's term lives in a leaf page that is unpinned once
            // the walk moves past it, and the sort below compares terms, so
            // the match keeps its own copy.
            const term = try allocator.dupe(u8, item.term);
            matches.append(allocator, .{
                .term = term,
                .distance = distance,
                .entry = item.entry,
                .record = item.record,
            }) catch |err| {
                allocator.free(term);
                return err;
            };
        }
    }

    // Sort by distance (ascending), then by term (alphabetically)
    std.mem.sort(FuzzyMatch, matches.items, {}, struct {
        fn lessThan(_: void, a: FuzzyMatch, b: FuzzyMatch) bool {
            if (a.distance != b.distance) {
                return a.distance < b.distance;
            }
            return std.mem.lessThan(u8, a.term, b.term);
        }
    }.lessThan);

    return matches.toOwnedSlice(allocator);
}

/// Free fuzzy match results, including each match's copy of its term
pub fn freeMatches(allocator: Allocator, matches: []FuzzyMatch) void {
    for (matches) |m| allocator.free(m.term);
    allocator.free(matches);
}

// ============================================================================
// Scoring
// ============================================================================

/// Calculate the distance penalty for fuzzy matches.
/// Uses quadratic decay: penalty = 1.0 - (distance / (max_distance + 1))^2
///
/// Every match a fuzzy search returns, up to `max_distance` edits away,
/// keeps a positive share of its score, and a closer match always a larger
/// one. (Dividing by `max_distance` instead scored a match at the full
/// distance 0, below documents that did not match at all.)
///
/// Examples (max_distance = 2):
/// - distance 0: 1.0 (exact match, no penalty)
/// - distance 1: 0.889
/// - distance 2: 0.556
pub fn distancePenalty(distance: u32, max_distance: u32) f32 {
    if (distance > max_distance) return 0.0;

    const ratio = @as(f32, @floatFromInt(distance)) / @as(f32, @floatFromInt(max_distance + 1));
    return 1.0 - (ratio * ratio);
}

// ============================================================================
// Tests
// ============================================================================

test "levenshtein distance - identical strings" {
    try std.testing.expectEqual(@as(u32, 0), levenshteinDistance("hello", "hello"));
    try std.testing.expectEqual(@as(u32, 0), levenshteinDistance("", ""));
    try std.testing.expectEqual(@as(u32, 0), levenshteinDistance("a", "a"));
}

test "levenshtein distance - empty string" {
    try std.testing.expectEqual(@as(u32, 5), levenshteinDistance("hello", ""));
    try std.testing.expectEqual(@as(u32, 5), levenshteinDistance("", "hello"));
}

test "levenshtein distance - single edit" {
    // Insertion
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("helo", "hello"));
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("hello", "helloo"));

    // Deletion
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("hello", "helo"));
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("hello", "ello"));

    // Substitution
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("hello", "hallo"));
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("hello", "jello"));
}

test "levenshtein distance - multiple edits" {
    try std.testing.expectEqual(@as(u32, 2), levenshteinDistance("hello", "helo!"));
    try std.testing.expectEqual(@as(u32, 3), levenshteinDistance("kitten", "sitting"));
    try std.testing.expectEqual(@as(u32, 3), levenshteinDistance("saturday", "sunday"));
}

test "levenshtein distance - typos" {
    // Common typos
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("database", "databse")); // missing a
    try std.testing.expectEqual(@as(u32, 2), levenshteinDistance("receive", "recieve")); // i/e swap (2 substitutions in Levenshtein)
    try std.testing.expectEqual(@as(u32, 2), levenshteinDistance("quick", "quikc")); // c/k swap
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("quick", "quik")); // missing c
}

test "levenshtein distance bounded - within threshold" {
    try std.testing.expectEqual(@as(?u32, 0), levenshteinDistanceBounded("hello", "hello", 2));
    try std.testing.expectEqual(@as(?u32, 1), levenshteinDistanceBounded("hello", "helo", 2));
    try std.testing.expectEqual(@as(?u32, 2), levenshteinDistanceBounded("hello", "heo", 2));
}

test "levenshtein distance bounded - exceeds threshold" {
    try std.testing.expectEqual(@as(?u32, null), levenshteinDistanceBounded("hello", "world", 2));
    try std.testing.expectEqual(@as(?u32, null), levenshteinDistanceBounded("abc", "xyz", 2));
    // Length difference alone exceeds threshold
    try std.testing.expectEqual(@as(?u32, null), levenshteinDistanceBounded("hi", "hello", 2));
}

test "distance penalty" {
    // max_distance = 2
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), distancePenalty(0, 2), 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 0.889), distancePenalty(1, 2), 0.001); // 1 - (1/3)^2
    try std.testing.expectApproxEqAbs(@as(f32, 0.556), distancePenalty(2, 2), 0.001); // 1 - (2/3)^2

    // max_distance = 4
    try std.testing.expectApproxEqAbs(@as(f32, 0.96), distancePenalty(1, 4), 0.001); // 1 - (1/5)^2
    try std.testing.expectApproxEqAbs(@as(f32, 0.36), distancePenalty(4, 4), 0.001); // 1 - (4/5)^2

    // A match at the full distance still scores, below every closer one.
    for ([_]u32{ 1, 2, 3, 4, 8 }) |max| {
        var previous: f32 = 2.0;
        for (0..max + 1) |d| {
            const penalty = distancePenalty(@intCast(d), max);
            try std.testing.expect(penalty > 0);
            try std.testing.expect(penalty < previous);
            previous = penalty;
        }
        try std.testing.expectEqual(@as(f32, 0.0), distancePenalty(max + 1, max));
    }

    // Edge cases
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), distancePenalty(0, 0), 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), distancePenalty(1, 0), 0.001);
}

test "levenshtein distance handles >64 byte terms and Unicode codepoints" {
    const long_a = "a" ** 300;
    const long_b = "a" ** 299 ++ "b";
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance(long_a, long_b));
    try std.testing.expectEqual(@as(?u32, 1), levenshteinDistanceBounded(long_a, long_b, 2));
    try std.testing.expectEqual(@as(?u32, null), levenshteinDistanceBounded(long_a, "b" ** 300, 2));

    // Multi-byte UTF-8 single-character substitutions count as 1 codepoint edit, not 2-3 byte edits.
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("café", "cafe"));
    try std.testing.expectEqual(@as(?u32, 1), levenshteinDistanceBounded("café", "cafe", 1));
    try std.testing.expectEqual(@as(u32, 1), levenshteinDistance("日本語", "日本a"));
    try std.testing.expectEqual(@as(?u32, 1), levenshteinDistanceBounded("日本語", "日本a", 1));
}
