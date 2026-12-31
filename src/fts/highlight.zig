//! Search Result Highlighting for Full-Text Search.
//!
//! Provides text highlighting to return snippets with matched terms marked.
//! Re-tokenizes document text to find original positions of stemmed matches.
//!
//! Example:
//!   Query: "running" (stems to "run")
//!   Document: "The runners were running fast"
//!   Output: "The <em>runners</em> were <em>running</em> fast"

const std = @import("std");
const Allocator = std.mem.Allocator;

const tokenizer_mod = @import("tokenizer.zig");
const stemmer_mod = @import("stemmer.zig");
const query_mod = @import("query.zig");
const fuzzy_mod = @import("fuzzy.zig");
const Tokenizer = tokenizer_mod.Tokenizer;
const TokenizerConfig = tokenizer_mod.TokenizerConfig;
const Language = tokenizer_mod.Language;

/// Configuration for highlighting
pub const HighlightConfig = struct {
    /// Characters of context before/after match
    context_chars: u32 = 80,
    /// Maximum snippets to return per document
    max_snippets: u32 = 3,
    /// Merge snippets closer than this many chars
    merge_distance: u32 = 40,
    /// Marker before matched term
    prefix_marker: []const u8 = "<em>",
    /// Marker after matched term
    suffix_marker: []const u8 = "</em>",
    /// Ellipsis for truncated text
    ellipsis: []const u8 = "...",
};

/// A single match in the document
pub const Match = struct {
    /// Byte offset in original text (start)
    start: u32,
    /// Byte offset in original text (end, exclusive)
    end: u32,
};

/// A highlighted snippet with matches marked
pub const Snippet = struct {
    /// The snippet text with markers inserted
    text: []u8,
    /// Byte offset of snippet start in original document
    doc_offset: u32,
    /// Number of matches in this snippet
    match_count: u32,
};

/// Result of highlighting a document
pub const HighlightResult = struct {
    /// Highlighted snippets
    snippets: []Snippet,
    /// Total number of matches found
    total_matches: u32,
};

/// Errors that can occur during highlighting
pub const HighlightError = error{
    OutOfMemory,
};

/// A snippet region before marker insertion
const SnippetRegion = struct {
    start: u32,
    end: u32,
    matches: []const Match,
};

// ============================================================================
// Match Finding
// ============================================================================

/// Find all matches of query terms in document text.
///
/// Query terms should already be normalized the way the index normalizes
/// them (`tokenizer.normalizeTerm`). This function re-tokenizes the document
/// and finds tokens whose normalized form matches any query term. Pass the
/// config the index reads with (`FtsIndex.analysis`), so a highlighted word
/// is one the search matched: the same word splitting, case and accent
/// folding, and stemming only where the index stems.
///
/// Returns matches sorted by start position.
pub fn findMatches(
    allocator: Allocator,
    text: []const u8,
    query_terms: []const []const u8,
    tokenizer_config: TokenizerConfig,
) HighlightError![]Match {
    if (query_terms.len == 0 or text.len == 0) {
        return allocator.alloc(Match, 0) catch return HighlightError.OutOfMemory;
    }

    var matches: std.ArrayListUnmanaged(Match) = .empty;
    errdefer matches.deinit(allocator);

    // Build a set of normalized query terms for O(1) lookup
    var term_set = std.StringHashMap(void).init(allocator);
    defer term_set.deinit();

    for (query_terms) |term| {
        term_set.put(term, {}) catch return HighlightError.OutOfMemory;
    }

    // Tokenize document text with same config but don't filter stop words
    // (we want to find matches even in stop words if they match query)
    var doc_config = tokenizer_config;
    doc_config.remove_stop_words = false;
    doc_config.min_token_length = 1;

    var tokenizer = Tokenizer.init(allocator, text, doc_config);

    var sub_bufs: [tokenizer_mod.MAX_SUBTOKENS_PER_TOKEN][tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
    var sub_slices: [tokenizer_mod.MAX_SUBTOKENS_PER_TOKEN][]const u8 = undefined;
    var fold_cfg = tokenizer_config;
    fold_cfg.use_stemming = false;

    while (tokenizer.next()) |token| {
        const emitted = tokenizer_mod.collectIndexedTokenTerms(tokenizer_config, token.text, &sub_bufs, &sub_slices);
        var matched = false;
        for (sub_slices[0..emitted.count]) |term| {
            if (term_set.contains(term)) {
                matched = true;
                break;
            }
        }
        if (!matched and tokenizer_config.trigrams and !tokenizer_config.ascii_only and token.text.len <= tokenizer_mod.MAX_TERM_LEN) {
            var fold_buf: [tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
            if (tokenizer_mod.normalizeTerm(fold_cfg, token.text, &fold_buf)) |folded| {
                for (query_terms) |qt| {
                    if (qt.len >= 3 and std.mem.indexOf(u8, folded, qt) != null) {
                        matched = true;
                        break;
                    }
                }
            }
        }
        if (matched) {
            const end: u32 = token.byte_offset + @as(u32, @intCast(token.text.len));
            matches.append(allocator, .{
                .start = token.byte_offset,
                .end = end,
            }) catch return HighlightError.OutOfMemory;
        }
    }

    return matches.toOwnedSlice(allocator) catch return HighlightError.OutOfMemory;
}

// ============================================================================
// Snippet Extraction
// ============================================================================

/// Extract highlighted snippets from document text.
///
/// Finds all matches of query terms, groups them into snippet regions
/// with context, and inserts highlight markers around matches.
pub fn highlight(
    allocator: Allocator,
    text: []const u8,
    query_terms: []const []const u8,
    tokenizer_config: TokenizerConfig,
    config: HighlightConfig,
) HighlightError!HighlightResult {
    // Find all matches
    const matches = try findMatches(allocator, text, query_terms, tokenizer_config);
    defer allocator.free(matches);
    return snippetsFor(allocator, text, matches, config);
}

/// Snippets of `text` around `matches` (sorted by start, not overlapping),
/// with markers inserted.
fn snippetsFor(
    allocator: Allocator,
    text: []const u8,
    matches: []const Match,
    config: HighlightConfig,
) HighlightError!HighlightResult {
    if (matches.len == 0) {
        const snippets = allocator.alloc(Snippet, 0) catch return HighlightError.OutOfMemory;
        return HighlightResult{
            .snippets = snippets,
            .total_matches = 0,
        };
    }

    // Group matches into snippet regions
    var regions: std.ArrayListUnmanaged(SnippetRegion) = .empty;
    defer {
        for (regions.items) |region| allocator.free(region.matches);
        regions.deinit(allocator);
    }

    var region_matches: std.ArrayListUnmanaged(Match) = .empty;
    defer region_matches.deinit(allocator);

    var region_start: u32 = 0;
    var region_end: u32 = 0;
    var i: usize = 0;

    while (i < matches.len and regions.items.len < config.max_snippets) {
        const match = matches[i];

        // Start new region
        region_start = if (match.start > config.context_chars)
            match.start - config.context_chars
        else
            0;
        region_end = @min(match.end + config.context_chars, @as(u32, @intCast(text.len)));

        region_matches.clearRetainingCapacity();
        region_matches.append(allocator, match) catch return HighlightError.OutOfMemory;
        i += 1;

        // Extend region to include nearby matches
        while (i < matches.len) {
            const next_match = matches[i];

            // Check if next match is within merge distance of current region
            if (next_match.start <= region_end + config.merge_distance) {
                region_matches.append(allocator, next_match) catch return HighlightError.OutOfMemory;
                region_end = @min(
                    next_match.end + config.context_chars,
                    @as(u32, @intCast(text.len)),
                );
                i += 1;
            } else {
                break;
            }
        }

        // The context is measured in bytes; widen it to whole characters so a
        // snippet never starts or ends inside a multi-byte one. Matches are
        // tokens, which already begin and end on character boundaries.
        region_start = charStart(text, region_start);
        region_end = charEnd(text, region_end);

        // Store region with its matches (copy the matches array)
        const region_matches_copy = allocator.dupe(Match, region_matches.items) catch
            return HighlightError.OutOfMemory;

        regions.append(allocator, .{
            .start = region_start,
            .end = region_end,
            .matches = region_matches_copy,
        }) catch {
            allocator.free(region_matches_copy);
            return HighlightError.OutOfMemory;
        };
    }

    // Build snippets from regions
    var snippets = allocator.alloc(Snippet, regions.items.len) catch
        return HighlightError.OutOfMemory;
    // Only the snippets built so far have text to free.
    var built: usize = 0;
    errdefer {
        for (snippets[0..built]) |s| {
            allocator.free(s.text);
        }
        allocator.free(snippets);
    }

    for (regions.items, 0..) |region, idx| {
        const snippet_text = try insertMarkers(
            allocator,
            text,
            region.matches,
            region.start,
            region.end,
            config,
        );

        snippets[idx] = .{
            .text = snippet_text,
            .doc_offset = region.start,
            .match_count = @intCast(region.matches.len),
        };
        built += 1;
    }

    return HighlightResult{
        .snippets = snippets,
        .total_matches = @intCast(matches.len),
    };
}

/// Whether `byte` continues a UTF-8 character rather than starting one.
fn isContinuationByte(byte: u8) bool {
    return byte & 0xC0 == 0x80;
}

/// `offset` moved back to the start of the UTF-8 character it falls inside.
/// A character has at most three continuation bytes, so text that is not
/// UTF-8 moves it no further than that.
fn charStart(text: []const u8, offset: u32) u32 {
    var o = offset;
    var steps: u32 = 0;
    while (o > 0 and o < text.len and steps < 3 and isContinuationByte(text[o])) : (steps += 1) o -= 1;
    return o;
}

/// `offset` moved forward to the end of the UTF-8 character it falls inside.
fn charEnd(text: []const u8, offset: u32) u32 {
    var o = offset;
    var steps: u32 = 0;
    while (o < text.len and steps < 3 and isContinuationByte(text[o])) : (steps += 1) o += 1;
    return o;
}

/// Insert highlight markers around matches in a text region
fn insertMarkers(
    allocator: Allocator,
    text: []const u8,
    matches: []const Match,
    region_start: u32,
    region_end: u32,
    config: HighlightConfig,
) HighlightError![]u8 {
    const text_len = region_end - region_start;

    // Calculate output size
    var output_size: usize = text_len;

    // Add space for markers
    for (matches) |match| {
        if (match.start >= region_start and match.end <= region_end) {
            output_size += config.prefix_marker.len + config.suffix_marker.len;
        }
    }

    // Add space for ellipsis at boundaries
    const needs_prefix_ellipsis = region_start > 0;
    const needs_suffix_ellipsis = region_end < text.len;

    if (needs_prefix_ellipsis) {
        output_size += config.ellipsis.len;
    }
    if (needs_suffix_ellipsis) {
        output_size += config.ellipsis.len;
    }

    var output = allocator.alloc(u8, output_size) catch return HighlightError.OutOfMemory;
    var out_pos: usize = 0;

    // Add prefix ellipsis
    if (needs_prefix_ellipsis) {
        @memcpy(output[out_pos..][0..config.ellipsis.len], config.ellipsis);
        out_pos += config.ellipsis.len;
    }

    // Copy text with markers
    var text_pos: u32 = region_start;

    for (matches) |match| {
        if (match.start < region_start or match.end > region_end) {
            continue;
        }

        // Copy text before match
        if (match.start > text_pos) {
            const copy_len = match.start - text_pos;
            @memcpy(output[out_pos..][0..copy_len], text[text_pos..match.start]);
            out_pos += copy_len;
        }

        // Insert prefix marker
        @memcpy(output[out_pos..][0..config.prefix_marker.len], config.prefix_marker);
        out_pos += config.prefix_marker.len;

        // Copy matched text
        const match_len = match.end - match.start;
        @memcpy(output[out_pos..][0..match_len], text[match.start..match.end]);
        out_pos += match_len;

        // Insert suffix marker
        @memcpy(output[out_pos..][0..config.suffix_marker.len], config.suffix_marker);
        out_pos += config.suffix_marker.len;

        text_pos = match.end;
    }

    // Copy remaining text
    if (text_pos < region_end) {
        const remaining = region_end - text_pos;
        @memcpy(output[out_pos..][0..remaining], text[text_pos..region_end]);
        out_pos += remaining;
    }

    // Add suffix ellipsis
    if (needs_suffix_ellipsis) {
        @memcpy(output[out_pos..][0..config.ellipsis.len], config.ellipsis);
        out_pos += config.ellipsis.len;
    }

    return output;
}

// ============================================================================
// Cleanup
// ============================================================================

/// The words of `text` a parsed query matched, sorted by position.
///
/// `query` comes from `query.parse` with the analysis the index reads with
/// (`FtsIndex.parseQuery`), and `tokenizer_config` is that analysis, so a
/// word is marked exactly when search would have matched it: a term, a word
/// starting with a prefix, a word within a fuzzy word's distance, or every
/// word of each place a phrase occurs (not the phrase's words elsewhere).
/// Excluded words are not marked. Every branch's words are marked, also
/// those of a branch the text does not satisfy as a whole.
pub fn findQueryMatches(
    allocator: Allocator,
    text: []const u8,
    query: query_mod.Query,
    tokenizer_config: TokenizerConfig,
) HighlightError![]Match {
    const Word = struct {
        primary_term: []const u8,
        folded: []const u8,
        all_terms: []const []const u8,
        position: u32,
        start: u32,
        end: u32,
    };
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var words: std.ArrayListUnmanaged(Word) = .empty;
    var tokenizer = Tokenizer.init(arena, text, tokenizer_config);
    var sub_bufs: [tokenizer_mod.MAX_SUBTOKENS_PER_TOKEN][tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
    var sub_slices: [tokenizer_mod.MAX_SUBTOKENS_PER_TOKEN][]const u8 = undefined;
    var fold_cfg = tokenizer_config;
    fold_cfg.use_stemming = false;
    while (tokenizer.next()) |token| {
        const emitted = tokenizer_mod.collectIndexedTokenTerms(tokenizer_config, token.text, &sub_bufs, &sub_slices);
        if (emitted.count == 0) continue;
        const duped = arena.alloc([]const u8, emitted.count) catch return HighlightError.OutOfMemory;
        for (sub_slices[0..emitted.count], duped) |src, *dst| {
            dst.* = arena.dupe(u8, src) catch return HighlightError.OutOfMemory;
        }
        var fold_buf: [tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
        const folded = if (tokenizer_mod.normalizeTerm(fold_cfg, token.text, &fold_buf)) |f|
            arena.dupe(u8, f) catch return HighlightError.OutOfMemory
        else
            duped[0];
        words.append(arena, .{
            .primary_term = duped[0],
            .folded = folded,
            .all_terms = duped,
            .position = token.position,
            .start = token.byte_offset,
            .end = token.byte_offset + @as(u32, @intCast(token.text.len)),
        }) catch return HighlightError.OutOfMemory;
    }
    const marked = arena.alloc(bool, words.items.len) catch return HighlightError.OutOfMemory;
    @memset(marked, false);

    for (query.branches) |branch| {
        for (branch.required) |unit| {
            switch (unit) {
                .term => |t| for (words.items, marked) |w, *m| {
                    for (w.all_terms) |wt| {
                        if (std.mem.eql(u8, wt, t)) {
                            m.* = true;
                            break;
                        }
                    }
                },
                .term_substr => |ts| for (words.items, marked) |w, *m| {
                    for (w.all_terms) |wt| {
                        if (std.mem.eql(u8, wt, ts.term)) {
                            m.* = true;
                            break;
                        }
                    }
                    if (!m.* and (std.mem.indexOf(u8, w.folded, ts.folded) != null or
                        (ts.term.len >= 3 and std.mem.indexOf(u8, w.folded, ts.term) != null)))
                    {
                        m.* = true;
                    }
                },
                .term_compound => |tc| for (words.items, marked) |w, *m| {
                    for (w.all_terms) |wt| {
                        if (std.mem.eql(u8, wt, tc.term)) {
                            m.* = true;
                            break;
                        }
                    }
                    if (!m.* and tc.sub_terms.len >= 2) {
                        var all_found = true;
                        for (tc.sub_terms) |st| {
                            var has_st = false;
                            for (w.all_terms) |wt| {
                                if (std.mem.eql(u8, wt, st)) {
                                    has_st = true;
                                    break;
                                }
                            }
                            if (!has_st) {
                                all_found = false;
                                break;
                            }
                        }
                        if (all_found) m.* = true;
                    }
                    if (!m.* and tc.allow_substr and
                        (std.mem.indexOf(u8, w.folded, tc.folded) != null or
                            (tc.term.len >= 3 and std.mem.indexOf(u8, w.folded, tc.term) != null)))
                    {
                        m.* = true;
                    }
                },
                .infix => |sub| for (words.items, marked) |w, *m| {
                    if (std.mem.indexOf(u8, w.folded, sub) != null) m.* = true;
                },
                .prefix => |p| {
                    var stem_buf: [tokenizer_mod.MAX_TERM_LEN]u8 = undefined;
                    const stemmed_p: ?[]const u8 = if (tokenizer_config.use_stemming and !tokenizer_config.ascii_only and p.len <= tokenizer_mod.MAX_TERM_LEN) blk: {
                        const s = stemmer_mod.stemWithLanguage(p, &stem_buf, tokenizer_config.language);
                        break :blk if (!std.mem.eql(u8, s, p)) s else null;
                    } else null;
                    for (words.items, marked) |w, *m| {
                        for (w.all_terms) |wt| {
                            if (std.mem.startsWith(u8, wt, p) or
                                (stemmed_p != null and std.mem.eql(u8, wt, stemmed_p.?)))
                            {
                                m.* = true;
                                break;
                            }
                        }
                    }
                },
                .fuzzy => |f| for (words.items, marked) |w, *m| {
                    for (w.all_terms) |wt| {
                        if (fuzzy_mod.levenshteinDistanceBounded(f.term, wt, f.distance) != null) {
                            m.* = true;
                            break;
                        }
                    }
                },
                .phrase => |terms| for (words.items, 0..) |w, start| {
                    if (!std.mem.eql(u8, w.primary_term, terms[0])) continue;
                    if (start + terms.len > words.items.len) break;
                    const whole = for (terms[1..], 1..) |t, k| {
                        const next = words.items[start + k];
                        if (next.position != w.position + k or !std.mem.eql(u8, next.primary_term, t)) break false;
                    } else true;
                    if (whole) @memset(marked[start..][0..terms.len], true);
                },
            }
        }
    }

    var matches: std.ArrayListUnmanaged(Match) = .empty;
    errdefer matches.deinit(allocator);
    for (words.items, marked) |w, m| {
        if (m) matches.append(allocator, .{ .start = w.start, .end = w.end }) catch return HighlightError.OutOfMemory;
    }
    return matches.toOwnedSlice(allocator) catch return HighlightError.OutOfMemory;
}

/// Snippets of `text` with the words a parsed query matched marked; see
/// `findQueryMatches`. Free with `freeResult`.
pub fn highlightQuery(
    allocator: Allocator,
    text: []const u8,
    query: query_mod.Query,
    tokenizer_config: TokenizerConfig,
    config: HighlightConfig,
) HighlightError!HighlightResult {
    const matches = try findQueryMatches(allocator, text, query, tokenizer_config);
    defer allocator.free(matches);
    return snippetsFor(allocator, text, matches, config);
}

/// Free a highlight result and all associated memory
pub fn freeResult(allocator: Allocator, result: HighlightResult) void {
    for (result.snippets) |snippet| {
        allocator.free(snippet.text);
    }
    allocator.free(result.snippets);
}

/// Free matches array
pub fn freeMatches(allocator: Allocator, matches: []Match) void {
    allocator.free(matches);
}

// ============================================================================
// Tests
// ============================================================================

test "findMatches - basic" {
    const allocator = std.testing.allocator;

    const text = "The database stores data efficiently";
    const terms = [_][]const u8{ "database", "data" };

    const matches = try findMatches(allocator, text, &terms, .{
        .use_stemming = false,
        .remove_stop_words = false,
    });
    defer allocator.free(matches);

    try std.testing.expectEqual(@as(usize, 2), matches.len);

    // "database" at offset 4
    try std.testing.expectEqual(@as(u32, 4), matches[0].start);
    try std.testing.expectEqual(@as(u32, 12), matches[0].end);

    // "data" at offset 20
    try std.testing.expectEqual(@as(u32, 20), matches[1].start);
    try std.testing.expectEqual(@as(u32, 24), matches[1].end);
}

test "findMatches - with stemming" {
    const allocator = std.testing.allocator;

    const text = "Running runners run quickly";
    const terms = [_][]const u8{"run"};

    const matches = try findMatches(allocator, text, &terms, .{
        .use_stemming = true,
        .remove_stop_words = false,
    });
    defer allocator.free(matches);

    // "Running" -> "run", "runners" -> "runner" (no match), "run" -> "run"
    // Actually let me check stemmer behavior...
    // Porter stemmer: "running" -> "run", "runners" -> "runner", "run" -> "run"
    // So we should match "Running" and "run" but not "runners"
    try std.testing.expectEqual(@as(usize, 2), matches.len);

    // "Running" at offset 0
    try std.testing.expectEqual(@as(u32, 0), matches[0].start);
    try std.testing.expectEqual(@as(u32, 7), matches[0].end);

    // "run" at offset 16
    try std.testing.expectEqual(@as(u32, 16), matches[1].start);
    try std.testing.expectEqual(@as(u32, 19), matches[1].end);
}

test "findMatches - no matches" {
    const allocator = std.testing.allocator;

    const text = "The quick brown fox";
    const terms = [_][]const u8{"database"};

    const matches = try findMatches(allocator, text, &terms, .{
        .use_stemming = false,
        .remove_stop_words = false,
    });
    defer allocator.free(matches);

    try std.testing.expectEqual(@as(usize, 0), matches.len);
}

test "findMatches - empty inputs" {
    const allocator = std.testing.allocator;

    // Empty terms
    const matches1 = try findMatches(allocator, "some text", &[_][]const u8{}, .{});
    defer allocator.free(matches1);
    try std.testing.expectEqual(@as(usize, 0), matches1.len);

    // Empty text
    const terms = [_][]const u8{"test"};
    const matches2 = try findMatches(allocator, "", &terms, .{});
    defer allocator.free(matches2);
    try std.testing.expectEqual(@as(usize, 0), matches2.len);
}

test "highlight - basic" {
    const allocator = std.testing.allocator;

    const text = "The database stores data efficiently";
    const terms = [_][]const u8{"database"};

    const result = try highlight(allocator, text, &terms, .{
        .use_stemming = false,
        .remove_stop_words = false,
    }, .{
        .context_chars = 100, // Get whole text
        .prefix_marker = "<em>",
        .suffix_marker = "</em>",
    });
    defer freeResult(allocator, result);

    try std.testing.expectEqual(@as(u32, 1), result.total_matches);
    try std.testing.expectEqual(@as(usize, 1), result.snippets.len);
    try std.testing.expectEqualStrings("The <em>database</em> stores data efficiently", result.snippets[0].text);
}

test "highlight - multiple matches same snippet" {
    const allocator = std.testing.allocator;

    const text = "data and database and more data";
    const terms = [_][]const u8{ "data", "database" };

    const result = try highlight(allocator, text, &terms, .{
        .use_stemming = false,
        .remove_stop_words = false,
    }, .{
        .context_chars = 100,
        .prefix_marker = "[",
        .suffix_marker = "]",
    });
    defer freeResult(allocator, result);

    try std.testing.expectEqual(@as(u32, 3), result.total_matches);
    try std.testing.expectEqual(@as(usize, 1), result.snippets.len);
    try std.testing.expectEqualStrings("[data] and [database] and more [data]", result.snippets[0].text);
}

test "highlight - with ellipsis" {
    const allocator = std.testing.allocator;

    const text = "This is a very long text that contains the word database somewhere in the middle of it all";
    const terms = [_][]const u8{"database"};

    const result = try highlight(allocator, text, &terms, .{
        .use_stemming = false,
        .remove_stop_words = false,
    }, .{
        .context_chars = 10,
        .prefix_marker = "<em>",
        .suffix_marker = "</em>",
        .ellipsis = "...",
    });
    defer freeResult(allocator, result);

    try std.testing.expectEqual(@as(u32, 1), result.total_matches);
    try std.testing.expectEqual(@as(usize, 1), result.snippets.len);

    // Snippet should have ellipsis at start and end
    try std.testing.expect(std.mem.startsWith(u8, result.snippets[0].text, "..."));
    try std.testing.expect(std.mem.endsWith(u8, result.snippets[0].text, "..."));
    try std.testing.expect(std.mem.indexOf(u8, result.snippets[0].text, "<em>database</em>") != null);
}

test "highlight - max snippets" {
    const allocator = std.testing.allocator;

    // Long text with matches far apart
    const text = "data at start. " ++ "x" ** 100 ++ " data in middle. " ++ "x" ** 100 ++ " data at end.";
    const terms = [_][]const u8{"data"};

    const result = try highlight(allocator, text, &terms, .{
        .use_stemming = false,
        .remove_stop_words = false,
    }, .{
        .context_chars = 10,
        .merge_distance = 20,
        .max_snippets = 2,
    });
    defer freeResult(allocator, result);

    // Should only return 2 snippets even though there are 3 matches
    try std.testing.expect(result.snippets.len <= 2);
}

test "highlight - no matches returns empty" {
    const allocator = std.testing.allocator;

    const text = "The quick brown fox";
    const terms = [_][]const u8{"database"};

    const result = try highlight(allocator, text, &terms, .{}, .{});
    defer freeResult(allocator, result);

    try std.testing.expectEqual(@as(u32, 0), result.total_matches);
    try std.testing.expectEqual(@as(usize, 0), result.snippets.len);
}

test "highlight - with stemming" {
    const allocator = std.testing.allocator;

    const text = "The runners were running fast";
    const terms = [_][]const u8{"run"};

    const result = try highlight(allocator, text, &terms, .{
        .use_stemming = true,
        .remove_stop_words = false,
    }, .{
        .context_chars = 100,
        .prefix_marker = "**",
        .suffix_marker = "**",
    });
    defer freeResult(allocator, result);

    // "runners" stems to "runner" (not "run"), so only "running" -> "run" matches
    try std.testing.expectEqual(@as(u32, 1), result.total_matches);
    try std.testing.expect(std.mem.indexOf(u8, result.snippets[0].text, "**running**") != null);
}

test "highlight - context never splits a UTF-8 character" {
    const allocator = std.testing.allocator;

    // Each "é" is two bytes, so cutting the context by bytes lands inside one
    // on both sides of the match.
    const text = "ééééé database ééééé";
    const terms = [_][]const u8{"database"};

    for (1..12) |context| {
        const result = try highlight(allocator, text, &terms, .{
            .use_stemming = false,
            .remove_stop_words = false,
        }, .{
            .context_chars = @intCast(context),
            .ellipsis = "...",
        });
        defer freeResult(allocator, result);

        try std.testing.expectEqual(@as(usize, 1), result.snippets.len);
        const snippet = result.snippets[0];
        try std.testing.expect(std.unicode.utf8ValidateSlice(snippet.text));
        try std.testing.expect(std.unicode.utf8ValidateSlice(text[snippet.doc_offset..]));
        try std.testing.expect(std.mem.indexOf(u8, snippet.text, "<em>database</em>") != null);
    }
}

test "highlight - running out of memory frees what was built" {
    const text = "data at start. " ++ "x" ** 100 ++ " data in middle. " ++ "x" ** 100 ++ " data at end.";
    const terms = [_][]const u8{"data"};

    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
        const result = highlight(failing.allocator(), text, &terms, .{
            .use_stemming = false,
            .remove_stop_words = false,
        }, .{ .context_chars = 10, .merge_distance = 20 }) catch |err| {
            try std.testing.expectEqual(HighlightError.OutOfMemory, err);
            continue;
        };
        try std.testing.expectEqual(@as(usize, 3), result.snippets.len);
        freeResult(failing.allocator(), result);
        break;
    }
}

test "highlightQuery marks what each query form matched, and a phrase only where it occurs" {
    const allocator = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const config: TokenizerConfig = .{};
    const query = try query_mod.parse(arena_state.allocator(), "\"quick brown\" data* OR jumpz~ -lazy", .{ .analysis = config });

    const text = "The quick brown fox saw a brown quick database jump over the lazy dog";
    const result = try highlightQuery(allocator, text, query, config, .{ .context_chars = 200, .max_snippets = 1 });
    defer freeResult(allocator, result);
    try std.testing.expectEqual(@as(usize, 1), result.snippets.len);
    try std.testing.expectEqualStrings(
        "The <em>quick</em> <em>brown</em> fox saw a brown quick <em>database</em> <em>jump</em> over the lazy dog",
        result.snippets[0].text,
    );
}
