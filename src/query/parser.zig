//! Cypher query parser for Lattice database.
//!
//! Parses Cypher queries with vector and full-text search extensions.
//! Uses recursive descent with Pratt parsing for expressions.

const std = @import("std");
const Allocator = std.mem.Allocator;

const ast = @import("ast.zig");
const procedures = @import("procedures.zig");
const lexer_mod = @import("lexer.zig");
const Lexer = lexer_mod.Lexer;

/// Query type classification
pub const QueryType = enum {
    /// MATCH pattern query
    match,
    /// CREATE nodes/edges
    create,
    /// MERGE (create if not exists)
    merge,
    /// DELETE nodes/edges
    delete,
    /// SET properties
    set,
    /// REMOVE properties/labels
    remove,
    /// RETURN results
    return_,
    /// WITH clause
    with,
    /// UNWIND list
    unwind,
    /// CALL procedure
    call,
};

/// AST node types
pub const AstNodeType = enum {
    /// Query root
    query,
    /// MATCH clause
    match_clause,
    /// WHERE clause
    where_clause,
    /// RETURN clause
    return_clause,
    /// CREATE clause
    create_clause,
    /// Node pattern (n:Label {props})
    node_pattern,
    /// Edge pattern -[r:TYPE]->
    edge_pattern,
    /// Property access (n.property)
    property_access,
    /// Binary expression (a + b)
    binary_expr,
    /// Unary expression (!a)
    unary_expr,
    /// Function call
    function_call,
    /// Literal value
    literal,
    /// Parameter ($param)
    parameter,
    /// Variable reference
    variable,
    /// List expression [a, b, c]
    list_expr,
    /// Map expression {a: 1, b: 2}
    map_expr,
    /// Vector distance operator (<=>)
    vector_distance,
    /// Full-text search operator (@@)
    fts_match,
    /// ORDER BY clause
    order_by,
    /// LIMIT clause
    limit,
    /// SKIP clause
    skip,
};

/// Binary operators
pub const BinaryOp = enum {
    // Comparison
    eq, // =
    neq, // <>
    lt, // <
    lte, // <=
    gt, // >
    gte, // >=
    // Logical
    and_,
    or_,
    xor,
    // Arithmetic
    add,
    sub,
    mul,
    div,
    mod,
    pow,
    // String
    contains,
    starts_with,
    ends_with,
    regex_match,
    // List
    in_,
    // Special
    vector_distance, // <=>
    fts_match, // @@
};

/// Unary operators
pub const UnaryOp = enum {
    not,
    neg,
    is_null,
    is_not_null,
};

/// Direction for edges
pub const EdgeDirection = enum {
    outgoing, // -->
    incoming, // <--
    both, // --
};

/// AST node (simplified for type stubs)
pub const AstNode = struct {
    node_type: AstNodeType,
    // In full implementation: children, value, position, etc.
};

/// Parse result
pub const ParseResult = struct {
    root: ?*AstNode,
    errors: []const ParseError,
};

/// Parse error
pub const ParseError = struct {
    message: []const u8,
    line: u32,
    column: u32,
    length: u32,
};

/// Token from lexer
pub const Token = struct {
    token_type: TokenType,
    text: []const u8,
    line: u32,
    column: u32,
};

/// Token types for lexer
pub const TokenType = enum {
    // Keywords
    kw_match,
    kw_where,
    kw_return,
    kw_create,
    kw_delete,
    kw_detach,
    kw_set,
    kw_remove,
    kw_merge,
    kw_with,
    kw_unwind,
    kw_on,
    kw_as,
    kw_order,
    kw_by,
    kw_limit,
    kw_skip,
    kw_and,
    kw_or,
    kw_not,
    kw_xor,
    kw_null,
    kw_true,
    kw_false,
    kw_in,
    kw_is,
    kw_contains,
    kw_starts,
    kw_ends,
    kw_distinct,
    kw_asc,
    kw_desc,
    kw_case,
    kw_when,
    kw_then,
    kw_else,
    kw_end,
    kw_union,
    // Literals
    integer,
    float,
    string,
    // Identifiers
    identifier,
    /// A backtick-quoted name: never a keyword. Its text keeps the backticks.
    quoted_identifier,
    parameter,
    // Operators
    eq,
    neq,
    lt,
    lte,
    gt,
    gte,
    plus,
    plus_equal, // +=
    minus,
    star,
    slash,
    percent,
    caret,
    vector_distance, // <=>
    fts_match, // @@
    regex_match, // =~
    // Punctuation
    lparen,
    rparen,
    lbracket,
    rbracket,
    lbrace,
    rbrace,
    colon,
    comma,
    dot,
    dotdot, // .. for range quantifiers
    pipe,
    ampersand, // & in label expressions
    bang, // ! in label expressions
    arrow_right,
    arrow_left,
    dash,
    // Special
    eof,
    invalid,
};

// ============================================================================
// Parser Implementation
// ============================================================================

/// Parser for Cypher queries
pub const Parser = struct {
    allocator: Allocator,
    arena: std.heap.ArenaAllocator,
    lexer: Lexer,
    current: Token,
    previous: Token,
    errors: std.ArrayList(ParseError),
    had_error: bool,
    panic_mode: bool,
    /// Tracks if any errors were dropped due to OOM
    errors_dropped: bool,
    /// When false, the arena is owned externally (e.g., by the query cache)
    /// and deinit will not free it.
    owns_arena: bool = true,
    /// Every pattern subquery parsed, in the arena.
    subqueries: std.ArrayList(*ast.PatternSubquery) = .empty,
    /// The variables the clauses parsed so far leave in scope, for
    /// `RETURN *` and `WITH *`. Cypher's scoping is by syntax, so the
    /// parser can follow it.
    scope: std.ArrayList([]const u8) = .empty,
    /// Set while reading an expression that a '|' ends: the list and WHERE
    /// of a comprehension, reduce() and FOREACH. A label test there reads
    /// `x:A | ...` as the end of the expression; `x:(A|B)` still works.
    pipe_ends_expression: bool = false,
    /// Set while a pattern is read inside an expression, where a '-' after
    /// it can be a minus.
    pattern_in_expression: bool = false,
    /// Current expression recursion depth to prevent stack overflow on pathological inputs.
    expr_depth: u16 = 0,

    pub const MAX_EXPR_DEPTH: u16 = 256;

    const Self = @This();

    /// Initialize parser with source query
    pub fn init(allocator: Allocator, source: []const u8) Self {
        const arena = std.heap.ArenaAllocator.init(allocator);
        return .{
            .allocator = allocator,
            .arena = arena,
            .lexer = Lexer.init(source),
            .current = undefined,
            .previous = undefined,
            .errors = .empty,
            .had_error = false,
            .panic_mode = false,
            .errors_dropped = false,
            .owns_arena = true,
        };
    }

    /// Initialize parser with an externally-owned arena.
    /// The caller retains ownership of the arena; deinit will not free it.
    /// Use this when the AST should outlive the parser (e.g., for caching).
    pub fn initWithArena(allocator: Allocator, source: []const u8, arena: std.heap.ArenaAllocator) Self {
        return .{
            .allocator = allocator,
            .arena = arena,
            .lexer = Lexer.init(source),
            .current = undefined,
            .previous = undefined,
            .errors = .empty,
            .had_error = false,
            .panic_mode = false,
            .errors_dropped = false,
            .owns_arena = false,
        };
    }

    /// Free parser resources
    pub fn deinit(self: *Self) void {
        if (self.owns_arena) {
            self.arena.deinit();
        }
        self.errors.deinit(self.allocator);
    }

    /// Parse the query and return result
    pub fn parse(self: *Self) ParserResult {
        // Prime the parser with first token
        self.advance();

        var mode: ast.QueryMode = .normal;
        if (self.checkWord("explain")) {
            const mode_loc = self.currentLocation();
            self.advance();
            mode = .explain;
            if (self.check(.eof)) {
                self.errorAt(mode_loc, "Expected a query after EXPLAIN");
            }
        } else if (self.checkWord("profile")) {
            const mode_loc = self.currentLocation();
            self.advance();
            mode = .profile;
            if (self.check(.eof)) {
                self.errorAt(mode_loc, "Expected a query after PROFILE");
            }
        }

        var clauses: std.ArrayList(ast.Clause) = .empty;
        var unions = UnionParts{};

        while (!self.check(.eof)) {
            if (self.check(.kw_union)) {
                self.parseUnion(&unions, &clauses);
                continue;
            }
            if (self.parseClause()) |clause| {
                clauses.append(self.arena.allocator(), clause) catch {
                    self.errorAtCurrent("Out of memory");
                    break;
                };
                self.updateScope(clause);
            } else {
                self.synchronize();
            }
        }

        if (unions.branches.items.len > 0) {
            if (clauses.items.len == 0 and !self.had_error) self.errorAtCurrent("Expected a query after UNION");
            unions.branches.items[unions.branches.items.len - 1].clauses = clauses.toOwnedSlice(self.arena.allocator()) catch &.{};
            clauses = .fromOwnedSlice(unions.first);
        }

        // Fail if we had errors or if errors were dropped due to OOM
        if (self.had_error or self.errors_dropped) {
            return .{
                .query = null,
                .errors = self.errors.items,
                .errors_dropped = self.errors_dropped,
            };
        }

        const query = self.arena.allocator().create(ast.Query) catch {
            return .{
                .query = null,
                .errors = self.errors.items,
                .errors_dropped = self.errors_dropped,
            };
        };
        query.* = .{
            .mode = mode,
            .clauses = clauses.toOwnedSlice(self.arena.allocator()) catch &[_]ast.Clause{},
            .allocator = self.arena.allocator(),
            .unions = unions.branches.items,
            .subqueries = self.subqueries.items,
        };

        return .{
            .query = query,
            .errors = self.errors.items,
            .errors_dropped = self.errors_dropped,
        };
    }

    /// The single queries of a UNION seen so far.
    const UnionParts = struct {
        /// The clauses before the first UNION.
        first: []ast.Clause = &.{},
        /// Each UNION and the clauses after it; the last one's clauses are
        /// still being parsed.
        branches: std.ArrayList(ast.UnionBranch) = .empty,
    };

    /// A UNION or UNION ALL between two single queries. The clauses parsed
    /// so far end the query before it.
    fn parseUnion(self: *Self, unions: *UnionParts, clauses: *std.ArrayList(ast.Clause)) void {
        const loc = self.currentLocation();
        self.advance();
        // ALL is not reserved, so it is read here by its spelling.
        const all = self.checkWord("all");
        if (all) self.advance();

        // Each single query of a UNION has its own variables.
        self.scope.clearRetainingCapacity();
        if (clauses.items.len == 0) {
            self.errorAt(loc, "UNION needs a query before it");
            return;
        }
        const finished = clauses.toOwnedSlice(self.arena.allocator()) catch {
            self.errorAt(loc, "Out of memory");
            return;
        };
        if (unions.branches.items.len == 0) {
            unions.first = finished;
        } else {
            const previous = &unions.branches.items[unions.branches.items.len - 1];
            previous.clauses = finished;
            if (previous.all != all) {
                self.errorAt(loc, "UNION and UNION ALL cannot be mixed in one query");
                return;
            }
        }
        unions.branches.append(self.arena.allocator(), .{ .all = all, .clauses = &.{}, .location = loc }) catch {
            self.errorAt(loc, "Out of memory");
        };
    }

    // ========================================================================
    // Clause Parsing
    // ========================================================================

    fn parseClause(self: *Self) ?ast.Clause {
        if (self.match(.kw_match)) {
            return self.parseMatchClause();
        } else if (self.checkWord("optional")) {
            return self.parseOptionalMatchClause();
        } else if (self.checkWord("call")) {
            return self.parseCallClause();
        } else if (self.checkWord("foreach")) {
            return self.parseForeachClause();
        } else if (self.match(.kw_where)) {
            return self.parseWhereClause();
        } else if (self.match(.kw_return)) {
            return self.parseReturnClause();
        } else if (self.match(.kw_order)) {
            return self.parseOrderByClause();
        } else if (self.match(.kw_limit)) {
            return self.parseLimitClause();
        } else if (self.match(.kw_skip)) {
            return self.parseSkipClause();
        } else if (self.match(.kw_create)) {
            return self.parseCreateClause();
        } else if (self.match(.kw_detach)) {
            // DETACH DELETE
            if (!self.consume(.kw_delete, "Expected DELETE after DETACH")) {
                return null;
            }
            return self.parseDeleteClause(true);
        } else if (self.match(.kw_delete)) {
            return self.parseDeleteClause(false);
        } else if (self.match(.kw_set)) {
            return self.parseSetClause();
        } else if (self.match(.kw_remove)) {
            return self.parseRemoveClause();
        } else if (self.match(.kw_with)) {
            return self.parseWithClause();
        } else if (self.match(.kw_merge)) {
            return self.parseMergeClause();
        } else if (self.match(.kw_unwind)) {
            return self.parseUnwindClause();
        } else {
            self.errorAtCurrent(self.unsupportedAt() orelse
                "Expected MATCH, OPTIONAL MATCH, WHERE, RETURN, CREATE, DELETE, SET, REMOVE, WITH, MERGE, UNWIND, CALL, FOREACH, UNION, ORDER BY, LIMIT, or SKIP");
            return null;
        }
    }

    /// Clauses of Cypher, GQL and Neo4j that are not supported, by the word
    /// they start with, and what to say instead of "Expected MATCH, ...".
    const unsupported_clauses = [_]struct { word: []const u8, message: []const u8 }{
        .{ .word = "load", .message = "LOAD CSV is not supported; import files with the lattice CLI or the API" },
        .{ .word = "use", .message = "USE is not supported: a query runs against the database it is sent to" },
        .{ .word = "show", .message = "SHOW is not supported; CALL db.labels(), db.relationshipTypes(), db.propertyKeys() or db.indexes() lists the catalog" },
        .{ .word = "explain", .message = "EXPLAIN must appear at the start of a query" },
        .{ .word = "profile", .message = "PROFILE must appear at the start of a query" },
        .{ .word = "drop", .message = "DROP is not supported; drop indexes through the API (drop_node_property_index / dropNodePropertyIndex, drop_node_fts_index / dropNodeFtsIndex, drop_node_vector_index / dropNodeVectorIndex)" },
        .{ .word = "alter", .message = "ALTER is not supported" },
        .{ .word = "grant", .message = "GRANT is not supported" },
        .{ .word = "revoke", .message = "REVOKE is not supported" },
        .{ .word = "deny", .message = "DENY is not supported" },
        .{ .word = "start", .message = "START is not supported; use MATCH" },
        .{ .word = "finish", .message = "FINISH is not supported; a query without RETURN returns no columns to read" },
        .{ .word = "filter", .message = "FILTER is not supported; use WHERE, or WITH ... WHERE" },
        .{ .word = "let", .message = "LET is not supported; use WITH expression AS name" },
        .{ .word = "insert", .message = "INSERT is not supported; use CREATE" },
        .{ .word = "terminate", .message = "TERMINATE is not supported" },
        .{ .word = "nodetach", .message = "NODETACH DELETE is not supported; DELETE already refuses a node that has relationships" },
    };

    /// The message for a construct this parser knows it does not support,
    /// found where a clause should start, or null.
    fn unsupportedAt(self: *Self) ?[]const u8 {
        // `a || b` ends the expression before it at the first '|'.
        if (self.check(.pipe) and self.peekType() == .pipe) {
            return "'||' is not supported; use + to concatenate strings and lists";
        }
        if (!self.check(.identifier)) return null;
        for (unsupported_clauses) |c| {
            if (std.ascii.eqlIgnoreCase(self.current.text, c.word)) return c.message;
        }
        return null;
    }

    fn parseMatchClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();
        var patterns: std.ArrayList(ast.Pattern) = .empty;

        // Parse first pattern
        if (self.parsePattern()) |pattern| {
            patterns.append(self.arena.allocator(), pattern) catch return null;
        } else {
            return null;
        }

        // Parse additional comma-separated patterns
        while (self.match(.comma)) {
            if (self.parsePattern()) |pattern| {
                patterns.append(self.arena.allocator(), pattern) catch return null;
            } else {
                return null;
            }
        }

        var as_of: ?*ast.Expression = null;
        if (self.match(.kw_as)) {
            if (!self.checkWord("of")) {
                self.errorAtCurrent("Expected OF after AS in MATCH clause");
                return null;
            }
            self.advance();
            as_of = self.parseExpression() orelse return null;
        }

        const clause = self.arena.allocator().create(ast.MatchClause) catch return null;
        clause.* = .{
            .patterns = patterns.toOwnedSlice(self.arena.allocator()) catch return null,
            .location = loc,
            .as_of = as_of,
        };

        return .{ .match = clause };
    }

    /// `OPTIONAL MATCH`. OPTIONAL is not reserved, so that it stays usable
    /// as a name; it is read by its spelling where a clause starts.
    fn parseOptionalMatchClause(self: *Self) ?ast.Clause {
        self.advance();
        if (self.checkWord("call")) {
            self.errorAtCurrent("OPTIONAL CALL is not supported");
            return null;
        }
        if (!self.consume(.kw_match, "Expected MATCH after OPTIONAL")) return null;
        const clause = self.parseMatchClause() orelse return null;
        clause.match.optional = true;
        return clause;
    }

    /// `FOREACH (x IN list | clause ...)`. FOREACH is not reserved.
    fn parseForeachClause(self: *Self) ?ast.Clause {
        const loc = self.currentLocation();
        self.advance();
        if (!self.consume(.lparen, "Expected '(' after FOREACH")) return null;
        if (!self.checkVariable()) {
            self.errorAtCurrent("Expected a variable in FOREACH");
            return null;
        }
        const variable = self.currentName();
        self.advance();
        if (!self.consume(.kw_in, "Expected IN after the variable")) return null;
        const list = self.parseExpressionBeforePipe() orelse return null;
        if (!self.consume(.pipe, "Expected '|' before FOREACH's clauses")) return null;
        const a = self.arena.allocator();
        var clauses: std.ArrayList(ast.Clause) = .empty;
        while (!self.check(.rparen)) {
            if (self.check(.eof)) {
                self.errorAtCurrent("Expected ')' to close FOREACH");
                return null;
            }
            const clause = self.parseClause() orelse return null;
            switch (clause) {
                .create, .merge, .set, .remove, .delete, .foreach => {},
                else => {
                    self.errorAt(loc, "FOREACH can only contain CREATE, MERGE, SET, REMOVE, DELETE and FOREACH");
                    return null;
                },
            }
            clauses.append(a, clause) catch return null;
        }
        if (clauses.items.len == 0) {
            self.errorAtCurrent("Expected a clause in FOREACH");
            return null;
        }
        self.advance();
        const node = a.create(ast.ForeachClause) catch return null;
        node.* = .{ .variable = variable, .list = list, .clauses = clauses.items, .location = loc };
        return .{ .foreach = node };
    }

    /// `CALL name(args) [YIELD ...]`. CALL and YIELD are not reserved.
    fn parseCallClause(self: *Self) ?ast.Clause {
        const loc = self.currentLocation();
        self.advance();
        const a = self.arena.allocator();
        if (self.check(.lbrace)) return self.parseCallSubquery(loc);
        if (!self.checkName()) {
            self.errorAtCurrent("Expected a procedure name after CALL");
            return null;
        }
        var name: std.ArrayList(u8) = .empty;
        name.appendSlice(a, self.currentName()) catch return null;
        self.advance();
        while (self.match(.dot)) {
            if (!self.checkName()) {
                self.errorAtCurrent("Expected a procedure name after '.'");
                return null;
            }
            name.append(a, '.') catch return null;
            name.appendSlice(a, self.currentName()) catch return null;
            self.advance();
        }
        if (!self.consume(.lparen, "Expected '(' after the procedure name")) return null;
        var args: std.ArrayList(*ast.Expression) = .empty;
        if (!self.check(.rparen)) {
            while (true) {
                const arg = self.parseExpression() orelse return null;
                args.append(a, arg) catch return null;
                if (!self.match(.comma)) break;
            }
        }
        if (!self.consume(.rparen, "Expected ')' after the procedure's arguments")) return null;

        var yields: ?[]ast.YieldItem = null;
        var yield_all = false;
        if (self.checkWord("yield")) {
            self.advance();
            if (self.match(.star)) {
                yield_all = true;
            } else {
                var items: std.ArrayList(ast.YieldItem) = .empty;
                while (true) {
                    if (!self.checkVariable()) {
                        self.errorAtCurrent("Expected a column name after YIELD");
                        return null;
                    }
                    const item_loc = self.currentLocation();
                    const column = self.currentName();
                    self.advance();
                    var alias: ?[]const u8 = null;
                    if (self.match(.kw_as)) {
                        if (!self.checkVariable()) {
                            self.errorAtCurrent("Expected a name after AS");
                            return null;
                        }
                        alias = self.currentName();
                        self.advance();
                    }
                    items.append(a, .{ .column = column, .alias = alias, .location = item_loc }) catch return null;
                    if (!self.match(.comma)) break;
                }
                yields = items.items;
            }
        }

        const clause = a.create(ast.CallClause) catch return null;
        clause.* = .{
            .procedure = name.items,
            .arguments = args.items,
            .yields = yields,
            .yield_all = yield_all,
            .location = loc,
        };
        return .{ .call = clause };
    }

    /// `CALL { query }`, at the '{'. The query has its own scope: what a
    /// leading WITH imports from outside, or nothing.
    fn parseCallSubquery(self: *Self, loc: ast.SourceLocation) ?ast.Clause {
        const node = self.parseBracedQuery(loc, "CALL", false) orelse return null;
        if (self.check(.kw_in)) {
            self.errorAtCurrent("CALL { ... } IN TRANSACTIONS is not supported; run the batches as separate queries");
            return null;
        }
        return .{ .call_subquery = node };
    }

    /// `{ query [UNION query ...] }`, at the '{', for CALL (`what`), EXISTS,
    /// COUNT or COLLECT. The query has a scope of its own: CALL's starts
    /// with what a leading WITH imports, the others' with every variable
    /// around them (`sees_outer`). The scope around comes back after it.
    fn parseBracedQuery(self: *Self, loc: ast.SourceLocation, comptime what: []const u8, sees_outer: bool) ?*ast.CallSubquery {
        const a = self.arena.allocator();
        self.advance();
        const outer = a.dupe([]const u8, self.scope.items) catch return null;
        defer {
            self.scope.clearRetainingCapacity();
            self.scope.appendSlice(a, outer) catch {
                self.errors_dropped = true;
            };
        }
        self.enterSubqueryScope(outer, sees_outer);

        var clauses: std.ArrayList(ast.Clause) = .empty;
        var unions = UnionParts{};
        while (!self.check(.rbrace)) {
            if (self.check(.eof)) {
                self.errorAtCurrent("Expected '}' to close " ++ what ++ " { ... }");
                return null;
            }
            if (self.check(.kw_union)) {
                self.parseUnion(&unions, &clauses);
                if (self.had_error) return null;
                self.enterSubqueryScope(outer, sees_outer);
                continue;
            }
            const clause = self.parseClause() orelse return null;
            clauses.append(a, clause) catch return null;
            self.updateScope(clause);
        }
        self.advance();
        if (clauses.items.len == 0) {
            self.errorAt(loc, if (unions.branches.items.len > 0) "Expected a query after UNION" else what ++ " { } needs a query inside the braces");
            return null;
        }

        var first = clauses.items;
        if (unions.branches.items.len > 0) {
            unions.branches.items[unions.branches.items.len - 1].clauses = clauses.items;
            first = unions.first;
        }
        const node = a.create(ast.CallSubquery) catch return null;
        node.* = .{ .clauses = first, .unions = unions.branches.items, .location = loc };
        return node;
    }

    /// The scope a query inside braces starts with: the outer one, for a
    /// leading WITH to import from or for a subquery that sees it, or none.
    fn enterSubqueryScope(self: *Self, outer: []const []const u8, sees_outer: bool) void {
        self.scope.clearRetainingCapacity();
        if (sees_outer or self.check(.kw_with)) self.scope.appendSlice(self.arena.allocator(), outer) catch {
            self.errors_dropped = true;
        };
    }

    /// Whether the current token is an identifier spelled `word`, in any
    /// case: a word that means something only in one place, and so is not
    /// reserved.
    fn checkWord(self: *Self, word: []const u8) bool {
        return self.check(.identifier) and std.ascii.eqlIgnoreCase(self.current.text, word);
    }

    fn parseWhereClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();

        if (self.parseExpression()) |expr| {
            const clause = self.arena.allocator().create(ast.WhereClause) catch return null;
            clause.* = .{
                .condition = expr,
                .location = loc,
            };
            return .{ .where = clause };
        }

        return null;
    }

    fn parseReturnClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();
        const distinct = self.match(.kw_distinct);

        const items = self.parseProjectionItems("RETURN") orelse return null;

        const clause = self.arena.allocator().create(ast.ReturnClause) catch return null;
        clause.* = .{
            .distinct = distinct,
            .items = items,
            .location = loc,
        };

        return .{ .return_ = clause };
    }

    /// The items of a RETURN or WITH. A leading `*` stands for every
    /// variable in scope, in alphabetical order, each named after itself;
    /// more items may follow it.
    fn parseProjectionItems(self: *Self, keyword: []const u8) ?[]ast.ReturnItem {
        const a = self.arena.allocator();
        var items: std.ArrayList(ast.ReturnItem) = .empty;
        var more = true;
        if (self.check(.star)) {
            const star = self.currentLocation();
            self.advance();
            const names = a.dupe([]const u8, self.scope.items) catch return null;
            std.mem.sort([]const u8, names, {}, struct {
                fn lessThan(_: void, x: []const u8, y: []const u8) bool {
                    return std.mem.lessThan(u8, x, y);
                }
            }.lessThan);
            for (names) |name| {
                const expr = a.create(ast.Expression) catch return null;
                expr.* = .{ .variable = .{ .name = name, .location = star } };
                items.append(a, .{ .expression = expr, .alias = null, .text = name }) catch return null;
            }
            more = self.match(.comma);
            if (!more and names.len == 0) {
                self.errorAt(star, if (std.mem.eql(u8, keyword, "RETURN"))
                    "RETURN * is not allowed when there are no variables in scope"
                else
                    "WITH * is not allowed when there are no variables in scope");
                return null;
            }
        }
        while (more) {
            if (self.check(.star)) {
                self.errorAtCurrent("* must come first in RETURN or WITH");
                return null;
            }
            const item = self.parseReturnItem() orelse return null;
            items.append(a, item) catch return null;
            more = self.match(.comma);
        }
        return items.toOwnedSlice(a) catch null;
    }

    /// Follow the variables a top-level clause leaves in scope.
    fn updateScope(self: *Self, clause: ast.Clause) void {
        switch (clause) {
            .match => |m| for (m.patterns) |pattern| self.scopePattern(pattern),
            .create => |c| for (c.patterns) |pattern| self.scopePattern(pattern),
            .merge => |m| self.scopePattern(m.pattern),
            .unwind => |u| self.addToScope(u.variable),
            .with => |w| {
                // WITH keeps only what it projects.
                self.scope.clearRetainingCapacity();
                for (w.items) |item| {
                    if (item.alias) |alias| {
                        self.addToScope(alias);
                    } else if (item.expression.* == .variable) {
                        self.addToScope(item.expression.variable.name);
                    }
                }
            },
            .call => |c| if (c.yields) |yields| {
                for (yields) |y| self.addToScope(y.alias orelse y.column);
            } else if (c.yield_all) {
                if (procedures.Procedure.find(c.procedure)) |p| for (p.columns()) |column| self.addToScope(column);
            },
            // What the subquery returns joins the scope.
            .call_subquery => |sq| {
                var last = sq.clauses.len;
                while (last > 0 and (sq.clauses[last - 1] == .order_by or sq.clauses[last - 1] == .skip or sq.clauses[last - 1] == .limit)) last -= 1;
                if (last > 0 and sq.clauses[last - 1] == .return_) {
                    for (sq.clauses[last - 1].return_.items) |item| {
                        if (item.alias) |alias| {
                            self.addToScope(alias);
                        } else if (item.expression.* == .variable) {
                            self.addToScope(item.expression.variable.name);
                        }
                    }
                }
            },
            else => {},
        }
    }

    fn scopePattern(self: *Self, pattern: ast.Pattern) void {
        if (pattern.path_variable) |name| self.addToScope(name);
        for (pattern.elements) |element| switch (element) {
            .node => |n| if (n.variable) |name| self.addToScope(name),
            .edge => |e| if (e.variable) |name| self.addToScope(name),
        };
    }

    fn addToScope(self: *Self, name: []const u8) void {
        for (self.scope.items) |known| {
            if (std.mem.eql(u8, known, name)) return;
        }
        self.scope.append(self.arena.allocator(), name) catch {
            self.errors_dropped = true;
        };
    }

    fn parseReturnItem(self: *Self) ?ast.ReturnItem {
        const first = self.current.text;
        const expr = self.parseExpression() orelse return null;
        const text = sourceSpan(first, self.previous.text);
        var alias: ?[]const u8 = null;

        if (self.match(.kw_as)) {
            if (!self.checkVariable()) {
                self.errorAtCurrent("Expected identifier after AS");
                return null;
            }
            alias = self.currentName();
            self.advance();
        }

        return .{
            .expression = expr,
            .alias = alias,
            .text = text,
        };
    }

    /// The source text from the start of `first` to the end of `last`.
    ///
    /// Token text is a slice of the query source, so two tokens in order
    /// bound the source between them.
    fn sourceSpan(first: []const u8, last: []const u8) []const u8 {
        const start = @intFromPtr(first.ptr);
        const end = @intFromPtr(last.ptr) + last.len;
        if (end < start) return first;
        return first.ptr[0 .. end - start];
    }

    fn parseOrderByClause(self: *Self) ?ast.Clause {
        // Expect BY after ORDER
        if (!self.consume(.kw_by, "Expected BY after ORDER")) {
            return null;
        }

        const loc = self.previousLocation();
        var items: std.ArrayList(ast.OrderItem) = .empty;

        // Parse first order item
        if (self.parseOrderItem()) |item| {
            items.append(self.arena.allocator(), item) catch return null;
        } else {
            return null;
        }

        // Parse additional comma-separated items
        while (self.match(.comma)) {
            if (self.parseOrderItem()) |item| {
                items.append(self.arena.allocator(), item) catch return null;
            } else {
                return null;
            }
        }

        const clause = self.arena.allocator().create(ast.OrderByClause) catch return null;
        clause.* = .{
            .items = items.toOwnedSlice(self.arena.allocator()) catch return null,
            .location = loc,
        };

        return .{ .order_by = clause };
    }

    fn parseOrderItem(self: *Self) ?ast.OrderItem {
        const expr = self.parseExpression() orelse return null;
        var descending = false;

        if (self.match(.kw_desc)) {
            descending = true;
        } else {
            _ = self.match(.kw_asc); // optional ASC
        }

        // `NULLS FIRST` / `NULLS LAST`: NULLS is not reserved, and no name
        // can follow an ORDER BY item.
        var nulls: ?ast.NullsOrder = null;
        if (self.checkWord("nulls")) {
            self.advance();
            if (self.checkWord("first")) {
                nulls = .first;
            } else if (self.checkWord("last")) {
                nulls = .last;
            } else {
                self.errorAtCurrent("Expected FIRST or LAST after NULLS");
                return null;
            }
            self.advance();
        }

        return .{
            .expression = expr,
            .descending = descending,
            .nulls = nulls,
        };
    }

    fn parseLimitClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();
        const expr = self.parseExpression() orelse return null;

        const clause = self.arena.allocator().create(ast.LimitClause) catch return null;
        clause.* = .{
            .count = expr,
            .location = loc,
        };

        return .{ .limit = clause };
    }

    fn parseSkipClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();
        const expr = self.parseExpression() orelse return null;

        const clause = self.arena.allocator().create(ast.SkipClause) catch return null;
        clause.* = .{
            .count = expr,
            .location = loc,
        };

        return .{ .skip = clause };
    }

    fn parseCreateClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();
        var patterns: std.ArrayList(ast.Pattern) = .empty;

        // Schema statements: CREATE INDEX, CREATE CONSTRAINT and the like.
        // A pattern starts with '(' or a path variable and '='.
        if (self.check(.identifier) and self.peekType() != .eq) {
            if (self.checkWord("index") or self.checkWord("constraint") or self.peekType() == .identifier) {
                self.errorAtCurrent("Schema statements (CREATE INDEX, CREATE CONSTRAINT, ...) are not supported; indexes are created through the API (create_node_property_index / createNodePropertyIndex, create_node_fts_index / createNodeFtsIndex, create_node_vector_index / createNodeVectorIndex)");
                return null;
            }
        }

        // Parse first pattern (reuse same pattern parsing as MATCH)
        if (self.parsePattern()) |pattern| {
            if (self.refuseNamedPath(pattern, "CREATE")) return null;
            patterns.append(self.arena.allocator(), pattern) catch return null;
        } else {
            return null;
        }

        // Parse additional comma-separated patterns
        while (self.match(.comma)) {
            if (self.parsePattern()) |pattern| {
                if (self.refuseNamedPath(pattern, "CREATE")) return null;
                patterns.append(self.arena.allocator(), pattern) catch return null;
            } else {
                return null;
            }
        }

        const clause = self.arena.allocator().create(ast.CreateClause) catch return null;
        clause.* = .{
            .patterns = patterns.toOwnedSlice(self.arena.allocator()) catch return null,
            .location = loc,
        };

        return .{ .create = clause };
    }

    fn parseDeleteClause(self: *Self, detach: bool) ?ast.Clause {
        const loc = self.previousLocation();
        var expressions: std.ArrayList(*ast.Expression) = .empty;

        // Parse first expression (variable to delete)
        if (self.parseExpression()) |expr| {
            expressions.append(self.arena.allocator(), expr) catch return null;
        } else {
            return null;
        }

        // Parse additional comma-separated expressions
        while (self.match(.comma)) {
            if (self.parseExpression()) |expr| {
                expressions.append(self.arena.allocator(), expr) catch return null;
            } else {
                return null;
            }
        }

        const clause = self.arena.allocator().create(ast.DeleteClause) catch return null;
        clause.* = .{
            .detach = detach,
            .expressions = expressions.toOwnedSlice(self.arena.allocator()) catch return null,
            .location = loc,
        };

        return .{ .delete = clause };
    }

    fn parseSetClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();
        var items: std.ArrayList(ast.SetItem) = .empty;

        // Parse first SET item
        if (self.parseSetItem()) |item| {
            items.append(self.arena.allocator(), item) catch return null;
        } else {
            return null;
        }

        // Parse additional comma-separated items
        while (self.match(.comma)) {
            if (self.parseSetItem()) |item| {
                items.append(self.arena.allocator(), item) catch return null;
            } else {
                return null;
            }
        }

        const clause = self.arena.allocator().create(ast.SetClause) catch return null;
        clause.* = .{
            .items = items.toOwnedSlice(self.arena.allocator()) catch return null,
            .location = loc,
        };

        return .{ .set = clause };
    }

    fn parseSetItem(self: *Self) ?ast.SetItem {
        // Parse variable name first
        if (!self.checkVariable()) {
            self.errorAtCurrent("Expected variable name in SET");
            return null;
        }
        const var_name = self.currentName();
        const var_loc = self.currentLocation();
        self.advance();

        // Create variable expression
        const var_expr = self.arena.allocator().create(ast.Expression) catch return null;
        var_expr.* = .{ .variable = .{ .name = var_name, .location = var_loc } };

        // Determine the type of SET operation based on what follows
        if (self.match(.colon)) {
            // SET n:Label - label assignment
            return self.parseSetLabels(var_expr);
        } else if (self.match(.plus_equal)) {
            // SET n += {map} - merge properties
            return self.parseSetMerge(var_expr);
        } else if (self.match(.eq)) {
            // SET n = {map} - replace all properties
            return self.parseSetReplace(var_expr);
        } else if (self.match(.dot)) {
            // SET n.prop = value - property assignment
            if (!self.checkName()) {
                self.errorAtCurrent("Expected property name after '.'");
                return null;
            }
            const prop_name = self.currentName();
            self.advance();

            if (!self.consume(.eq, "Expected '=' after property name in SET")) {
                return null;
            }

            const value = self.parseExpression() orelse return null;
            return .{ .property = .{
                .target = var_expr,
                .property_name = prop_name,
                .value = value,
            } };
        }

        self.errorAtCurrent("Expected '.', ':', '=', or '+=' after variable in SET");
        return null;
    }

    fn parseSetLabels(self: *Self, target: *ast.Expression) ?ast.SetItem {
        // Already consumed first colon, parse labels
        var labels: std.ArrayList([]const u8) = .empty;

        // First label
        if (!self.checkName()) {
            self.errorAtCurrent("Expected label name after ':'");
            return null;
        }
        labels.append(self.arena.allocator(), self.currentName()) catch return null;
        self.advance();

        // Additional labels (SET n:Label1:Label2)
        while (self.match(.colon)) {
            if (!self.checkName()) {
                self.errorAtCurrent("Expected label name after ':'");
                return null;
            }
            labels.append(self.arena.allocator(), self.currentName()) catch return null;
            self.advance();
        }

        return .{ .labels = .{
            .target = target,
            .label_names = labels.toOwnedSlice(self.arena.allocator()) catch return null,
        } };
    }

    fn parseSetMerge(self: *Self, target: *ast.Expression) ?ast.SetItem {
        // Already consumed +=, expect map expression
        const map = self.parseExpression() orelse return null;
        return .{ .merge_properties = .{
            .target = target,
            .map = map,
        } };
    }

    fn parseSetReplace(self: *Self, target: *ast.Expression) ?ast.SetItem {
        // Already consumed =, expect map expression
        const map = self.parseExpression() orelse return null;
        return .{ .replace_properties = .{
            .target = target,
            .map = map,
        } };
    }

    fn parseRemoveClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();
        var items: std.ArrayList(ast.RemoveItem) = .empty;

        // Parse first REMOVE item
        if (self.parseRemoveItem()) |item| {
            items.append(self.arena.allocator(), item) catch return null;
        } else {
            return null;
        }

        // Parse additional comma-separated items
        while (self.match(.comma)) {
            if (self.parseRemoveItem()) |item| {
                items.append(self.arena.allocator(), item) catch return null;
            } else {
                return null;
            }
        }

        const clause = self.arena.allocator().create(ast.RemoveClause) catch return null;
        clause.* = .{
            .items = items.toOwnedSlice(self.arena.allocator()) catch return null,
            .location = loc,
        };

        return .{ .remove = clause };
    }

    fn parseRemoveItem(self: *Self) ?ast.RemoveItem {
        // Parse variable name first
        if (!self.checkVariable()) {
            self.errorAtCurrent("Expected variable name in REMOVE");
            return null;
        }
        const var_name = self.currentName();
        const var_loc = self.currentLocation();
        self.advance();

        // Create variable expression
        const var_expr = self.arena.allocator().create(ast.Expression) catch return null;
        var_expr.* = .{ .variable = .{ .name = var_name, .location = var_loc } };

        // Determine the type of REMOVE operation based on what follows
        if (self.match(.colon)) {
            // REMOVE n:Label - label removal
            return self.parseRemoveLabels(var_expr);
        } else if (self.match(.dot)) {
            // REMOVE n.prop - property removal
            if (!self.checkName()) {
                self.errorAtCurrent("Expected property name after '.'");
                return null;
            }
            const prop_name = self.currentName();
            self.advance();

            return .{ .property = .{
                .target = var_expr,
                .property_name = prop_name,
            } };
        }

        self.errorAtCurrent("Expected '.' or ':' after variable in REMOVE");
        return null;
    }

    fn parseRemoveLabels(self: *Self, target: *ast.Expression) ?ast.RemoveItem {
        // Already consumed first colon, parse labels
        var labels: std.ArrayList([]const u8) = .empty;

        // First label
        if (!self.checkName()) {
            self.errorAtCurrent("Expected label name after ':'");
            return null;
        }
        labels.append(self.arena.allocator(), self.currentName()) catch return null;
        self.advance();

        // Additional labels (REMOVE n:Label1:Label2)
        while (self.match(.colon)) {
            if (!self.checkName()) {
                self.errorAtCurrent("Expected label name after ':'");
                return null;
            }
            labels.append(self.arena.allocator(), self.currentName()) catch return null;
            self.advance();
        }

        return .{ .labels = .{
            .target = target,
            .label_names = labels.toOwnedSlice(self.arena.allocator()) catch return null,
        } };
    }

    // ========================================================================
    // WITH, MERGE, UNWIND Parsing
    // ========================================================================

    fn parseWithClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();
        const distinct = self.match(.kw_distinct);

        const items = self.parseProjectionItems("WITH") orelse return null;

        // Optional WHERE after WITH
        var where_expr: ?*ast.Expression = null;
        if (self.match(.kw_where)) {
            where_expr = self.parseExpression();
            if (where_expr == null) return null;
        }

        const clause = self.arena.allocator().create(ast.WithClause) catch return null;
        clause.* = .{
            .distinct = distinct,
            .items = items,
            .where = where_expr,
            .location = loc,
        };

        return .{ .with = clause };
    }

    fn parseMergeClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();

        // Parse a single pattern (MERGE takes exactly one pattern)
        const pattern = self.parsePattern() orelse return null;
        if (self.refuseNamedPath(pattern, "MERGE")) return null;

        // Parse optional ON CREATE SET / ON MATCH SET
        var on_create: ?[]ast.SetItem = null;
        var on_match: ?[]ast.SetItem = null;

        while (self.match(.kw_on)) {
            if (self.match(.kw_create)) {
                if (!self.consume(.kw_set, "Expected SET after ON CREATE")) return null;
                on_create = self.parseMergeSetItems();
                if (on_create == null) return null;
            } else if (self.match(.kw_match)) {
                if (!self.consume(.kw_set, "Expected SET after ON MATCH")) return null;
                on_match = self.parseMergeSetItems();
                if (on_match == null) return null;
            } else {
                self.errorAtCurrent("Expected CREATE or MATCH after ON");
                return null;
            }
        }

        const clause = self.arena.allocator().create(ast.MergeClause) catch return null;
        clause.* = .{
            .pattern = pattern,
            .on_create = on_create,
            .on_match = on_match,
            .location = loc,
        };

        return .{ .merge = clause };
    }

    /// Parse comma-separated SET items for MERGE's ON CREATE/ON MATCH SET
    fn parseMergeSetItems(self: *Self) ?[]ast.SetItem {
        var items: std.ArrayList(ast.SetItem) = .empty;

        if (self.parseSetItem()) |item| {
            items.append(self.arena.allocator(), item) catch return null;
        } else {
            return null;
        }

        while (self.match(.comma)) {
            if (self.parseSetItem()) |item| {
                items.append(self.arena.allocator(), item) catch return null;
            } else {
                return null;
            }
        }

        return items.toOwnedSlice(self.arena.allocator()) catch null;
    }

    fn parseUnwindClause(self: *Self) ?ast.Clause {
        const loc = self.previousLocation();

        // Parse the expression to unwind
        const expr = self.parseExpression() orelse return null;

        // Expect AS variable
        if (!self.consume(.kw_as, "Expected AS after UNWIND expression")) return null;

        if (!self.checkVariable()) {
            self.errorAtCurrent("Expected variable name after AS");
            return null;
        }
        const variable = self.currentName();
        self.advance();

        const clause = self.arena.allocator().create(ast.UnwindClause) catch return null;
        clause.* = .{
            .expression = expr,
            .variable = variable,
            .location = loc,
        };

        return .{ .unwind = clause };
    }

    // ========================================================================
    // Pattern Parsing
    // ========================================================================

    fn parsePattern(self: *Self) ?ast.Pattern {
        var elements: std.ArrayList(ast.PatternElement) = .empty;

        // `p = (a)-->(b)`: a pattern starts with a node, so a name here
        // names the path.
        var path_variable: ?[]const u8 = null;
        const path_location = self.currentLocation();
        if (self.checkVariable() and self.shortestKind() == .none) {
            path_variable = self.currentName();
            self.advance();
            if (!self.consume(.eq, "Expected '=' after a path variable")) return null;
        }

        // shortestPath(pattern) and allShortestPaths(pattern).
        const shortest = self.shortestKind();
        if (shortest != .none) {
            self.advance();
            self.advance();
        }

        // Pattern must start with a node
        if (self.parseNodePattern()) |node| {
            const node_ptr = self.arena.allocator().create(ast.NodePattern) catch return null;
            node_ptr.* = node;
            elements.append(self.arena.allocator(), .{ .node = node_ptr }) catch return null;
        } else {
            return null;
        }

        // Parse alternating edges and nodes
        while (self.checkEdgeStart()) {
            if (self.parseEdgePattern()) |edge| {
                const edge_ptr = self.arena.allocator().create(ast.EdgePattern) catch return null;
                edge_ptr.* = edge;
                elements.append(self.arena.allocator(), .{ .edge = edge_ptr }) catch return null;
            } else {
                return null;
            }

            // GQL's quantified relationship, -[:R]->{1,3} or -->+.
            if (self.check(.lbrace) or self.check(.plus)) {
                self.errorAtCurrent("Quantified relationships, such as -[:R]->{1,3} or -[:R]->+, are not supported; write -[:R*1..3]-> or -[:R*]->");
                return null;
            }

            // Edge must be followed by a node
            if (self.parseNodePattern()) |node| {
                const node_ptr = self.arena.allocator().create(ast.NodePattern) catch return null;
                node_ptr.* = node;
                elements.append(self.arena.allocator(), .{ .node = node_ptr }) catch return null;
            } else {
                self.errorAtCurrent("Expected node pattern after relationship");
                return null;
            }
        }

        // GQL's quantified path pattern after a node, (x) ((a)-->(b)){1,3}.
        // Nothing else lets a '(' follow a pattern in a clause.
        if (!self.pattern_in_expression and shortest == .none and self.check(.lparen)) {
            self.errorAtCurrent("A '(' after a pattern starts a quantified path pattern, such as (x) ((a)-->(b)){1,3}, which is not supported; separate two patterns with a comma, or use a variable-length relationship -[*1..3]->");
            return null;
        }

        if (shortest != .none and !self.consume(.rparen, "Expected ')' to close shortestPath()")) return null;

        return .{
            .elements = elements.toOwnedSlice(self.arena.allocator()) catch return null,
            .path_variable = path_variable,
            .path_location = path_location,
            .shortest = shortest,
        };
    }

    /// Whether the current token starts shortestPath( or allShortestPaths(.
    fn shortestKind(self: *Self) ast.Pattern.Shortest {
        if (self.peekType() != .lparen) return .none;
        if (self.checkWord("shortestpath")) return .one;
        if (self.checkWord("allshortestpaths")) return .all;
        return .none;
    }

    /// CREATE and MERGE do not bind a named path.
    fn refuseNamedPath(self: *Self, pattern: ast.Pattern, comptime clause: []const u8) bool {
        if (pattern.path_variable == null) return false;
        self.errorAt(pattern.path_location, "A named path in " ++ clause ++ " is not supported");
        return true;
    }

    /// Whether a relationship starts here. In an expression, a '-' not
    /// followed by '[', '-' or '->' is a minus after a pattern, as in
    /// `(n)-->() - 1`.
    fn checkEdgeStart(self: *Self) bool {
        if (self.check(.arrow_left)) return true;
        if (!self.check(.dash)) return false;
        if (!self.pattern_in_expression) return true;
        return switch (self.peekType()) {
            .lbracket, .dash, .arrow_right => true,
            else => false,
        };
    }

    fn parseNodePattern(self: *Self) ?ast.NodePattern {
        if (self.peekType() == .lparen) {
            if (self.shortestKind() != .none) {
                self.errorAtCurrent("shortestPath() and allShortestPaths() take a whole pattern, as in MATCH p = shortestPath((a)-[*]->(b))");
                return null;
            }
        }
        if (!self.consume(.lparen, "Expected '(' to start node pattern")) {
            return null;
        }
        if (self.check(.lparen)) {
            self.errorAtCurrent("Parenthesised path patterns, such as the quantified ((a)-->(b)){1,3}, are not supported; use a variable-length relationship -[*1..3]->");
            return null;
        }

        const loc = self.previousLocation();
        var variable: ?[]const u8 = null;
        var labels: std.ArrayList([]const u8) = .empty;
        var properties: ?[]ast.PropertyEntry = null;

        // Optional variable
        if (self.checkVariable()) {
            variable = self.currentName();
            self.advance();
        }

        // Optional labels: `:A:B`, or one label expression `:A|B`, `:A&!B`.
        // The labels every match must have go in `labels`, where the planner
        // can scan for them; the rest is checked on each node.
        var label_expr: ?*ast.LabelExpr = null;
        if (self.match(.colon)) {
            const first = self.parseLabelExpr(true) orelse return null;
            if (first.* == .label and self.check(.colon)) {
                labels.append(self.arena.allocator(), first.label) catch return null;
                while (self.match(.colon)) {
                    if (!self.checkName()) {
                        self.errorAtCurrent(if (self.check(.bang) or self.check(.percent) or self.check(.lparen))
                            "A label expression cannot follow :A:B; write it with &, as in :A&!B"
                        else
                            "Expected label after ':'");
                        return null;
                    }
                    labels.append(self.arena.allocator(), self.currentName()) catch return null;
                    self.advance();
                }
                if (self.check(.pipe) or self.check(.ampersand)) {
                    self.errorAtCurrent("A label expression cannot follow :A:B; write it with &, as in :A&B|C");
                    return null;
                }
            } else {
                label_expr = self.splitLabels(first, &labels) catch return null;
            }
        }

        // Optional properties
        if (self.check(.lbrace)) {
            properties = self.parsePropertyMap();
        }

        if (self.check(.kw_where)) {
            self.errorAtCurrent("WHERE inside a node pattern is not supported; put the condition in a WHERE after the pattern");
            return null;
        }
        if (!self.consume(.rparen, "Expected ')' to end node pattern")) {
            return null;
        }

        return .{
            .variable = variable,
            .labels = labels.toOwnedSlice(self.arena.allocator()) catch return null,
            .properties = properties,
            .location = loc,
            .label_expr = label_expr,
        };
    }

    /// Move the plain labels of `e`'s top-level `&` into `labels`, and
    /// return what is left: null when nothing is.
    fn splitLabels(self: *Self, e: *ast.LabelExpr, labels: *std.ArrayList([]const u8)) Allocator.Error!?*ast.LabelExpr {
        switch (e.*) {
            .label => |name| {
                try labels.append(self.arena.allocator(), name);
                return null;
            },
            .and_ => |pair| {
                const left = try self.splitLabels(pair[0], labels) orelse return self.splitLabels(pair[1], labels);
                const right = try self.splitLabels(pair[1], labels) orelse return left;
                const both = try self.arena.allocator().create(ast.LabelExpr);
                both.* = .{ .and_ = .{ left, right } };
                return both;
            },
            else => return e,
        }
    }

    /// A label expression, after the ':': `A`, `%`, `!e`, `e&e`, `e|e`
    /// (also `e|:B`), and parentheses. In a pattern, '|' always continues
    /// it; in an expression, not where `pipe_ends_expression` says a '|'
    /// ends the expression.
    fn parseLabelExpr(self: *Self, in_pattern: bool) ?*ast.LabelExpr {
        var left = self.parseLabelTerm() orelse return null;
        while (self.check(.pipe) and self.peekType() != .pipe and (in_pattern or !self.pipe_ends_expression)) {
            self.advance();
            _ = self.match(.colon);
            const right = self.parseLabelTerm() orelse return null;
            const both = self.arena.allocator().create(ast.LabelExpr) catch return null;
            both.* = .{ .or_ = .{ left, right } };
            left = both;
        }
        return left;
    }

    fn parseLabelTerm(self: *Self) ?*ast.LabelExpr {
        var left = self.parseLabelFactor() orelse return null;
        while (self.match(.ampersand)) {
            const right = self.parseLabelFactor() orelse return null;
            const both = self.arena.allocator().create(ast.LabelExpr) catch return null;
            both.* = .{ .and_ = .{ left, right } };
            left = both;
        }
        return left;
    }

    fn parseLabelFactor(self: *Self) ?*ast.LabelExpr {
        const a = self.arena.allocator();
        const e = a.create(ast.LabelExpr) catch return null;
        if (self.match(.bang)) {
            e.* = .{ .not_ = self.parseLabelFactor() orelse return null };
        } else if (self.match(.percent)) {
            e.* = .wildcard;
        } else if (self.match(.lparen)) {
            const saved = self.pipe_ends_expression;
            self.pipe_ends_expression = false;
            defer self.pipe_ends_expression = saved;
            const inner = self.parseLabelExpr(true) orelse return null;
            if (!self.consume(.rparen, "Expected ')' to close the label expression")) return null;
            return inner;
        } else if (self.checkName()) {
            e.* = .{ .label = self.currentName() };
            self.advance();
        } else {
            self.errorAtCurrent("Expected a label after ':'");
            return null;
        }
        return e;
    }

    /// An expression a '|' ends, for a label test inside it.
    fn parseExpressionBeforePipe(self: *Self) ?*ast.Expression {
        const saved = self.pipe_ends_expression;
        self.pipe_ends_expression = true;
        defer self.pipe_ends_expression = saved;
        return self.parseExpression();
    }

    const relationship_type_expression = "A relationship's types take only '|', as in -[:A|B]->; type expressions with '&', '!', '%' or parentheses are not supported, but a WHERE can test the type, as in WHERE NOT r:A";

    /// Whether the token after a relationship pattern's ':' or '|' starts a
    /// type expression other than a name.
    fn relTypeExpressionAhead(self: *Self) bool {
        return self.check(.bang) or self.check(.percent) or self.check(.lparen) or self.check(.ampersand);
    }

    fn parseEdgePattern(self: *Self) ?ast.EdgePattern {
        const loc = self.currentLocation();
        var direction: ast.EdgeDirection = .both;
        var left_arrow = false;

        // Parse left side: <- or -
        if (self.match(.arrow_left)) {
            left_arrow = true;
            direction = .incoming;
        } else if (!self.match(.dash)) {
            self.errorAtCurrent("Expected '-' or '<-' to start relationship");
            return null;
        }

        // Parse optional relationship details: [variable:TYPE*min..max {props}]
        var variable: ?[]const u8 = null;
        var types_list: std.ArrayList([]const u8) = .empty;
        var properties: ?[]ast.PropertyEntry = null;
        var quantifier: ?ast.RangeQuantifier = null;

        if (self.match(.lbracket)) {
            // Optional variable
            if (self.checkVariable()) {
                variable = self.currentName();
                self.advance();
            }

            // Optional types: `:A`, or alternatives `:A|B` (also `:A|:B`).
            // A relationship has exactly one type, so `:A:B` could match
            // nothing; it is rejected rather than read as alternation.
            while (self.match(.colon)) {
                if (types_list.items.len > 0) {
                    self.errorAtCurrent("A relationship has one type; use '|' to match any of several");
                    return null;
                }
                if (!self.checkName()) {
                    self.errorAtCurrent(if (self.relTypeExpressionAhead())
                        relationship_type_expression
                    else
                        "Expected relationship type after ':'");
                    return null;
                }
                types_list.append(self.arena.allocator(), self.currentName()) catch return null;
                self.advance();

                // Handle multiple types with |
                while (self.match(.pipe)) {
                    _ = self.match(.colon);
                    if (!self.checkName()) {
                        self.errorAtCurrent(if (self.relTypeExpressionAhead())
                            relationship_type_expression
                        else
                            "Expected relationship type after '|'");
                        return null;
                    }
                    types_list.append(self.arena.allocator(), self.currentName()) catch return null;
                    self.advance();
                }
                if (self.check(.ampersand)) {
                    self.errorAtCurrent(relationship_type_expression);
                    return null;
                }
            }

            // Optional range quantifier: *min..max
            if (self.match(.star)) {
                quantifier = self.parseRangeQuantifier() orelse return null;
            }

            // Optional properties
            if (self.check(.lbrace)) {
                properties = self.parsePropertyMap();
            }

            if (self.check(.kw_where)) {
                self.errorAtCurrent("WHERE inside a relationship pattern is not supported; put the condition in a WHERE after the pattern");
                return null;
            }
            if (!self.consume(.rbracket, "Expected ']' to end relationship")) {
                return null;
            }
        }

        // Parse right side: -> or -
        if (self.match(.arrow_right)) {
            if (left_arrow) {
                direction = .both; // <-[]->, but we treat as undirected
            } else {
                direction = .outgoing;
            }
        } else if (self.match(.dash)) {
            // Already handled direction from left side
        } else {
            self.errorAtCurrent("Expected '->' or '-' to end relationship");
            return null;
        }

        return .{
            .variable = variable,
            .types = types_list.toOwnedSlice(self.arena.allocator()) catch return null,
            .direction = direction,
            .properties = properties,
            .quantifier = quantifier,
            .location = loc,
        };
    }

    /// Parse a range quantifier: *, *n, *n..m, *n.., *..m
    fn parseRangeQuantifier(self: *Self) ?ast.RangeQuantifier {
        var min_hops: u32 = 1;
        var max_hops: ?u32 = null;

        // Check for min value
        if (self.check(.integer)) {
            min_hops = std.fmt.parseInt(u32, self.current.text, 10) catch {
                self.errorAtCurrent("Relationship hop count is out of range");
                return null;
            };
            self.advance();

            // Check for range: ..max or just ..
            if (self.match(.dotdot)) {
                if (self.check(.integer)) {
                    max_hops = std.fmt.parseInt(u32, self.current.text, 10) catch {
                        self.errorAtCurrent("Relationship hop count is out of range");
                        return null;
                    };
                    self.advance();
                }
                // else max_hops stays null (unbounded)
            } else {
                // Exactly n hops (e.g., *3 means exactly 3)
                max_hops = min_hops;
            }
        } else if (self.match(.dotdot)) {
            // *..max format (min defaults to 1)
            if (self.check(.integer)) {
                max_hops = std.fmt.parseInt(u32, self.current.text, 10) catch {
                    self.errorAtCurrent("Relationship hop count is out of range");
                    return null;
                };
                self.advance();
            }
            // else unbounded: *.. (same as *)
        }
        // else just * with no numbers (min=1, max=null means unbounded)

        return .{
            .min_hops = min_hops,
            .max_hops = max_hops,
        };
    }

    fn parsePropertyMap(self: *Self) ?[]ast.PropertyEntry {
        if (!self.consume(.lbrace, "Expected '{' to start property map")) {
            return null;
        }

        var entries: std.ArrayList(ast.PropertyEntry) = .empty;

        if (!self.check(.rbrace)) {
            // Parse first entry
            if (self.parsePropertyEntry()) |entry| {
                entries.append(self.arena.allocator(), entry) catch return null;
            } else {
                return null;
            }

            // Parse additional entries
            while (self.match(.comma)) {
                if (self.parsePropertyEntry()) |entry| {
                    entries.append(self.arena.allocator(), entry) catch return null;
                } else {
                    return null;
                }
            }
        }

        if (!self.consume(.rbrace, "Expected '}' to end property map")) {
            return null;
        }

        return entries.toOwnedSlice(self.arena.allocator()) catch null;
    }

    fn parsePropertyEntry(self: *Self) ?ast.PropertyEntry {
        if (!self.checkName()) {
            self.errorAtCurrent("Expected property name");
            return null;
        }
        const key = self.currentName();
        self.advance();

        if (!self.consume(.colon, "Expected ':' after property name")) {
            return null;
        }

        const value = self.parseExpression() orelse return null;

        return .{
            .key = key,
            .value = value,
        };
    }

    // ========================================================================
    // Expression Parsing (Pratt Parser)
    // ========================================================================

    const Precedence = enum(u8) {
        none,
        or_, // OR
        xor, // XOR
        and_, // AND
        not, // NOT (prefix)
        equality, // = <> IN CONTAINS STARTS WITH ENDS WITH
        comparison, // < <= > >= <=> @@
        term, // + -
        factor, // * / %
        power, // ^
        unary, // - + (prefix)
        call, // ()
        primary, // . (property access)
    };

    fn parseExpression(self: *Self) ?*ast.Expression {
        return self.parsePrecedence(.or_);
    }

    fn parsePrecedence(self: *Self, min_prec: Precedence) ?*ast.Expression {
        if (self.expr_depth >= MAX_EXPR_DEPTH) {
            self.errorAtCurrent("Expression is nested too deeply");
            return null;
        }
        self.expr_depth += 1;
        defer self.expr_depth -= 1;

        // Parse prefix expression
        var left = self.parsePrefixExpr() orelse return null;

        // Parse infix expressions
        while (true) {
            const prec = self.getInfixPrecedence();
            if (@intFromEnum(prec) < @intFromEnum(min_prec)) break;

            left = self.parseInfixExpr(left) orelse return null;
        }

        return left;
    }

    fn parsePrefixExpr(self: *Self) ?*ast.Expression {
        const loc = self.currentLocation();
        // Inside brackets, braces, parentheses, a call or CASE, a '|' no
        // longer ends the enclosing comprehension's expression.
        const saved_pipe = self.pipe_ends_expression;
        defer self.pipe_ends_expression = saved_pipe;
        switch (self.current.token_type) {
            .lparen, .lbracket, .lbrace, .kw_case => self.pipe_ends_expression = false,
            else => if (self.peekType() == .lparen or self.peekType() == .lbrace) {
                self.pipe_ends_expression = false;
            },
        }

        if (self.match(.kw_not)) {
            const operand = self.parsePrecedence(.not) orelse return null;
            return self.makeUnary(.not, operand, loc);
        }

        // The lexer emits .dash for '-'. Relationship patterns consume it
        // directly; in an expression it is negation or subtraction.
        if (self.match(.dash)) {
            // The smallest integer is written as a negated literal whose
            // digits alone, 9223372036854775808, do not fit in an i64.
            if (self.check(.integer) and std.mem.eql(u8, self.current.text, "9223372036854775808")) {
                self.advance();
                const expr = self.arena.allocator().create(ast.Expression) catch return null;
                expr.* = .{ .literal = .{ .value = .{ .integer = std.math.minInt(i64) }, .location = loc } };
                return expr;
            }
            const operand = self.parsePrecedence(.unary) orelse return null;
            return self.makeUnary(.neg, operand, loc);
        }

        if (self.match(.plus)) {
            // Unary plus is a no-op, just parse operand
            return self.parsePrecedence(.unary);
        }

        return self.parsePrimaryExpr();
    }

    fn parsePrimaryExpr(self: *Self) ?*ast.Expression {
        const loc = self.currentLocation();

        // Literals
        if (self.match(.integer)) {
            return self.makeIntegerLiteral(self.previous.text, loc);
        }

        if (self.match(.float)) {
            return self.makeFloatLiteral(self.previous.text, loc);
        }

        if (self.match(.string)) {
            return self.makeStringLiteral(self.previous.text, loc);
        }

        if (self.match(.kw_true)) {
            return self.makeBoolLiteral(true, loc);
        }

        if (self.match(.kw_false)) {
            return self.makeBoolLiteral(false, loc);
        }

        if (self.match(.kw_null)) {
            return self.makeNullLiteral(loc);
        }

        // Parameter
        if (self.match(.parameter)) {
            return self.makeParameter(self.previous.text, loc);
        }

        // List literal
        if (self.match(.lbracket)) {
            return self.parseListLiteral(loc);
        }

        // Map literal
        if (self.match(.lbrace)) {
            return self.parseMapLiteral(loc);
        }

        // A pattern as a predicate: `(a)-->(b)` is true when it matches.
        if (self.check(.lparen)) {
            if (self.tryPattern(false)) |pattern| {
                return self.makeSubquery(.exists, &.{pattern}, null, null, loc);
            }
        }

        // Grouped expression
        if (self.match(.lparen)) {
            const expr = self.parseExpression() orelse return null;
            if (!self.consume(.rparen, "Expected ')' after expression")) {
                return null;
            }
            return expr;
        }

        if (self.match(.kw_case)) {
            return self.parseCase(loc);
        }

        // Identifier (variable or function call)
        if (self.checkVariable()) {
            self.advance();
            const name = self.tokenName(self.previous);

            // A quoted name is never one of the forms below, only a variable
            // or a function's name.
            if (self.previous.token_type == .quoted_identifier) {
                if (self.match(.lparen)) return self.parseFunctionCall(name, loc);
                if (self.check(.lbrace)) return self.parseMapProjection(name, loc);
                return self.makeVariable(name, loc);
            }

            // EXISTS { ... } and COUNT { ... }
            if (self.check(.lbrace)) {
                if (std.ascii.eqlIgnoreCase(name, "exists")) return self.parseSubqueryBlock(.exists, loc);
                if (std.ascii.eqlIgnoreCase(name, "count")) return self.parseSubqueryBlock(.count, loc);
                if (std.ascii.eqlIgnoreCase(name, "collect")) return self.parseSubqueryBlock(.collect, loc);
                return self.parseMapProjection(name, loc);
            }

            // Check for function call
            if (self.check(.lparen) and (std.ascii.eqlIgnoreCase(name, "shortestpath") or std.ascii.eqlIgnoreCase(name, "allshortestpaths"))) {
                self.errorAt(loc, "shortestPath() and allShortestPaths() are only supported as a pattern in MATCH, as in MATCH p = shortestPath((a)-[*]->(b))");
                return null;
            }
            if (self.match(.lparen)) {
                // exists((a)-->(b)) is the pattern predicate itself.
                if (std.ascii.eqlIgnoreCase(name, "exists") and self.check(.lparen)) {
                    if (self.tryPattern(false)) |pattern| {
                        if (!self.consume(.rparen, "Expected ')' after the pattern")) return null;
                        return self.makeSubquery(.exists, &.{pattern}, null, null, loc);
                    }
                }
                if (self.checkVariable()) {
                    if (quantifierKind(name)) |kind| {
                        if (self.peekType() == .kw_in) return self.parseIteration(kind, loc, .rparen);
                    }
                    if (std.ascii.eqlIgnoreCase(name, "reduce") and self.peekType() == .eq) {
                        return self.parseReduce(loc);
                    }
                }
                return self.parseFunctionCall(name, loc);
            }

            return self.makeVariable(name, loc);
        }

        self.errorAtCurrent("Expected expression");
        return null;
    }

    /// `CASE [subject] WHEN a THEN b [WHEN ...] [ELSE c] END`, after CASE.
    fn parseCase(self: *Self, loc: ast.SourceLocation) ?*ast.Expression {
        var subject: ?*ast.Expression = null;
        if (!self.check(.kw_when)) {
            subject = self.parseExpression() orelse return null;
        }
        var branches: std.ArrayList(ast.CaseBranch) = .empty;
        while (self.match(.kw_when)) {
            const when = self.parseExpression() orelse return null;
            if (!self.consume(.kw_then, "Expected THEN after WHEN condition")) return null;
            const then = self.parseExpression() orelse return null;
            branches.append(self.arena.allocator(), .{ .when = when, .then = then }) catch return null;
        }
        if (branches.items.len == 0) {
            self.errorAtCurrent("Expected WHEN in CASE");
            return null;
        }
        var else_expr: ?*ast.Expression = null;
        if (self.match(.kw_else)) {
            else_expr = self.parseExpression() orelse return null;
        }
        if (!self.consume(.kw_end, "Expected END to close CASE")) return null;

        const case_expr = self.arena.allocator().create(ast.CaseExpr) catch return null;
        case_expr.* = .{
            .subject = subject,
            .branches = branches.toOwnedSlice(self.arena.allocator()) catch return null,
            .else_expr = else_expr,
            .location = loc,
        };
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .case_expr = case_expr };
        return expr;
    }

    fn parseListLiteral(self: *Self, loc: ast.SourceLocation) ?*ast.Expression {
        var elements: std.ArrayList(*ast.Expression) = .empty;

        // `[x IN list ...]` is a list comprehension, as openCypher reads it.
        if (self.checkVariable() and self.peekType() == .kw_in) {
            return self.parseIteration(.list, loc, .rbracket);
        }

        // `[(a)-->(b) WHERE cond | value]` is a pattern comprehension.
        if (self.check(.lparen) or (self.checkVariable() and self.peekType() == .eq)) {
            if (self.tryPattern(true)) |pattern| return self.parsePatternComprehension(pattern, loc);
        }

        if (!self.check(.rbracket)) {
            const first = self.parseExpression() orelse return null;
            elements.append(self.arena.allocator(), first) catch return null;

            while (self.match(.comma)) {
                const elem = self.parseExpression() orelse return null;
                elements.append(self.arena.allocator(), elem) catch return null;
            }
        }

        if (!self.consume(.rbracket, "Expected ']' after list")) {
            return null;
        }

        const list = self.arena.allocator().create(ast.ListExpr) catch return null;
        list.* = .{
            .elements = elements.toOwnedSlice(self.arena.allocator()) catch return null,
            .location = loc,
        };

        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .list = list };
        return expr;
    }

    const Checkpoint = struct {
        lexer: Lexer,
        current: Token,
        previous: Token,
        errors: usize,
        had_error: bool,
        panic_mode: bool,
        errors_dropped: bool,
    };

    fn checkpoint(self: *const Self) Checkpoint {
        return .{
            .lexer = self.lexer,
            .current = self.current,
            .previous = self.previous,
            .errors = self.errors.items.len,
            .had_error = self.had_error,
            .panic_mode = self.panic_mode,
            .errors_dropped = self.errors_dropped,
        };
    }

    fn restore(self: *Self, saved: Checkpoint) void {
        self.lexer = saved.lexer;
        self.current = saved.current;
        self.previous = saved.previous;
        self.errors.shrinkRetainingCapacity(saved.errors);
        self.had_error = saved.had_error;
        self.panic_mode = saved.panic_mode;
        self.errors_dropped = saved.errors_dropped;
    }

    /// A pattern with at least one relationship where an expression starts,
    /// or null (with nothing consumed) when what follows is not one: then it
    /// is a parenthesised expression, or a list. In a list (`comprehension`)
    /// the pattern also has to be followed by WHERE or `|`.
    fn tryPattern(self: *Self, comprehension: bool) ?ast.Pattern {
        const saved = self.checkpoint();
        const saved_flag = self.pattern_in_expression;
        self.pattern_in_expression = true;
        defer self.pattern_in_expression = saved_flag;
        if (self.parsePattern()) |pattern| {
            const follows = !comprehension or self.check(.kw_where) or self.check(.pipe);
            if (!self.had_error and pattern.elements.len > 1 and follows) return pattern;
        }
        self.restore(saved);
        return null;
    }

    fn makeSubquery(
        self: *Self,
        kind: ast.PatternSubquery.Kind,
        patterns: []const ast.Pattern,
        where: ?*ast.Expression,
        map: ?*ast.Expression,
        loc: ast.SourceLocation,
    ) ?*ast.Expression {
        const a = self.arena.allocator();
        const node = a.create(ast.PatternSubquery) catch return null;
        node.* = .{
            .kind = kind,
            .patterns = a.dupe(ast.Pattern, patterns) catch return null,
            .where = where,
            .map = map,
            .location = loc,
        };
        self.subqueries.append(a, node) catch return null;
        const expr = a.create(ast.Expression) catch return null;
        expr.* = .{ .subquery = node };
        return expr;
    }

    /// `[pattern WHERE cond | value]`, after the pattern.
    fn parsePatternComprehension(self: *Self, pattern: ast.Pattern, loc: ast.SourceLocation) ?*ast.Expression {
        var where: ?*ast.Expression = null;
        if (self.match(.kw_where)) where = self.parseExpressionBeforePipe() orelse return null;
        if (!self.consume(.pipe, "Expected '|' in the pattern comprehension")) return null;
        const map = self.parseExpression() orelse return null;
        if (!self.consume(.rbracket, "Expected ']' to close the pattern comprehension")) return null;
        return self.makeSubquery(.comprehension, &.{pattern}, where, map, loc);
    }

    /// `{ patterns [WHERE cond] }` or `{ query }` after EXISTS, COUNT or
    /// COLLECT. A query that is only `MATCH patterns [WHERE cond]` is kept
    /// in the short form, which is planned as a pattern predicate is.
    fn parseSubqueryBlock(self: *Self, kind: ast.PatternSubquery.Kind, loc: ast.SourceLocation) ?*ast.Expression {
        const a = self.arena.allocator();
        // The short form starts with a pattern: `(`, or a path variable and `=`.
        const short_form = switch (self.peekType()) {
            .lparen => true,
            .identifier, .quoted_identifier => self.peekSecondType() == .eq,
            else => false,
        };
        if (kind == .collect or !short_form) {
            const body = switch (kind) {
                .exists => self.parseBracedQuery(loc, "EXISTS", true),
                .count => self.parseBracedQuery(loc, "COUNT", true),
                else => self.parseBracedQuery(loc, "COLLECT", true),
            } orelse return null;
            if (kind != .collect and body.unions.len == 0) {
                const c = body.clauses;
                const short = c.len >= 1 and c[0] == .match and (c.len == 1 or (c.len == 2 and c[1] == .where));
                if (short) return self.makeSubquery(kind, c[0].match.patterns, if (c.len == 2) c[1].where.condition else null, null, loc);
            }
            const expr = self.makeSubquery(kind, &.{}, null, null, loc) orelse return null;
            expr.subquery.body = body;
            return expr;
        }
        self.advance();
        var patterns: std.ArrayList(ast.Pattern) = .empty;
        while (true) {
            const pattern = self.parsePattern() orelse return null;
            patterns.append(a, pattern) catch return null;
            if (!self.match(.comma)) break;
        }
        var where: ?*ast.Expression = null;
        if (self.match(.kw_where)) where = self.parseExpression() orelse return null;
        if (!self.check(.rbrace)) {
            self.errorAtCurrent("Expected '}' after the pattern; a subquery with more clauses starts with MATCH, as in EXISTS { MATCH (n)-->(m) WITH m ... }");
            return null;
        }
        self.advance();
        return self.makeSubquery(kind, patterns.items, where, null, loc);
    }

    /// The type of the token after the current one.
    fn peekType(self: *const Self) TokenType {
        var lexer = self.lexer;
        return lexer.nextToken().token_type;
    }

    /// The type of the token two after the current one.
    fn peekSecondType(self: *const Self) TokenType {
        var lexer = self.lexer;
        _ = lexer.nextToken();
        return lexer.nextToken().token_type;
    }

    fn quantifierKind(name: []const u8) ?ast.ListComprehension.Kind {
        if (std.ascii.eqlIgnoreCase(name, "all")) return .all;
        if (std.ascii.eqlIgnoreCase(name, "any")) return .any;
        if (std.ascii.eqlIgnoreCase(name, "none")) return .none;
        if (std.ascii.eqlIgnoreCase(name, "single")) return .single;
        return null;
    }

    /// `x IN list [WHERE cond] [| value]` up to `close`: the inside of a list
    /// comprehension, or of a quantifier, whose WHERE is required and which
    /// takes no `| value`.
    fn parseIteration(self: *Self, kind: ast.ListComprehension.Kind, loc: ast.SourceLocation, close: TokenType) ?*ast.Expression {
        const variable = self.currentName();
        self.advance();
        if (!self.consume(.kw_in, "Expected IN after the variable")) return null;
        const list = self.parseExpressionBeforePipe() orelse return null;
        var where: ?*ast.Expression = null;
        if (self.match(.kw_where)) {
            where = self.parseExpressionBeforePipe() orelse return null;
        } else if (kind != .list) {
            self.errorAtCurrent("Expected WHERE in all(), any(), none() or single()");
            return null;
        }
        var map: ?*ast.Expression = null;
        if (kind == .list and self.match(.pipe)) {
            map = self.parseExpression() orelse return null;
        }
        if (!self.consume(close, if (close == .rbracket) "Expected ']' to close the list comprehension" else "Expected ')' after the condition")) return null;

        const node = self.arena.allocator().create(ast.ListComprehension) catch return null;
        node.* = .{ .kind = kind, .variable = variable, .list = list, .where = where, .map = map, .location = loc };
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .comprehension = node };
        return expr;
    }

    /// `acc = initial, x IN list | expression)`, after `reduce(`.
    fn parseReduce(self: *Self, loc: ast.SourceLocation) ?*ast.Expression {
        const accumulator = self.currentName();
        self.advance();
        if (!self.consume(.eq, "Expected '=' after the accumulator in reduce()")) return null;
        const initial = self.parseExpression() orelse return null;
        if (!self.consume(.comma, "Expected ',' after the initial value in reduce()")) return null;
        if (!self.checkVariable()) {
            self.errorAtCurrent("Expected a variable in reduce()");
            return null;
        }
        const variable = self.currentName();
        self.advance();
        if (!self.consume(.kw_in, "Expected IN after the variable")) return null;
        const list = self.parseExpressionBeforePipe() orelse return null;
        if (!self.consume(.pipe, "Expected '|' before the expression in reduce()")) return null;
        const expression = self.parseExpression() orelse return null;
        if (!self.consume(.rparen, "Expected ')' to close reduce()")) return null;

        const node = self.arena.allocator().create(ast.ReduceExpr) catch return null;
        node.* = .{
            .accumulator = accumulator,
            .initial = initial,
            .variable = variable,
            .list = list,
            .expression = expression,
            .location = loc,
        };
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .reduce = node };
        return expr;
    }

    fn parseMapLiteral(self: *Self, loc: ast.SourceLocation) ?*ast.Expression {
        var entries: std.ArrayList(ast.PropertyEntry) = .empty;

        if (!self.check(.rbrace)) {
            const first = self.parsePropertyEntry() orelse return null;
            entries.append(self.arena.allocator(), first) catch return null;

            while (self.match(.comma)) {
                const entry = self.parsePropertyEntry() orelse return null;
                entries.append(self.arena.allocator(), entry) catch return null;
            }
        }

        if (!self.consume(.rbrace, "Expected '}' after map")) {
            return null;
        }

        const map = self.arena.allocator().create(ast.MapExpr) catch return null;
        map.* = .{
            .entries = entries.toOwnedSlice(self.arena.allocator()) catch return null,
            .location = loc,
        };

        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .map = map };
        return expr;
    }

    /// `name {.key, .*, key: value, variable}`, at the '{'.
    fn parseMapProjection(self: *Self, name: []const u8, loc: ast.SourceLocation) ?*ast.Expression {
        const a = self.arena.allocator();
        self.advance();
        var entries: std.ArrayList(ast.MapProjection.Entry) = .empty;
        if (!self.check(.rbrace)) {
            while (true) {
                const entry_loc = self.currentLocation();
                if (self.match(.dot)) {
                    if (self.match(.star)) {
                        entries.append(a, .{ .key = "", .value = null }) catch return null;
                    } else if (self.checkName()) {
                        const key = self.currentName();
                        self.advance();
                        const access = a.create(ast.PropertyAccess) catch return null;
                        access.* = .{ .object = self.makeVariable(name, entry_loc) orelse return null, .property = key, .location = entry_loc };
                        const value = a.create(ast.Expression) catch return null;
                        value.* = .{ .property_access = access };
                        entries.append(a, .{ .key = key, .value = value }) catch return null;
                    } else {
                        self.errorAtCurrent("Expected a property name or * after '.' in a map projection");
                        return null;
                    }
                } else if (self.checkName()) {
                    const key = self.currentName();
                    const key_token = self.current.token_type;
                    self.advance();
                    if (self.match(.colon)) {
                        const value = self.parseExpression() orelse return null;
                        entries.append(a, .{ .key = key, .value = value }) catch return null;
                    } else if (key_token == .identifier or key_token == .quoted_identifier) {
                        // A variable stands for `variable: variable`.
                        entries.append(a, .{ .key = key, .value = self.makeVariable(key, entry_loc) orelse return null }) catch return null;
                    } else {
                        self.errorAtCurrent("Expected ':' after a key in a map projection");
                        return null;
                    }
                } else {
                    self.errorAtCurrent("Expected .property, .*, key: value or a variable in a map projection");
                    return null;
                }
                if (!self.match(.comma)) break;
            }
        }
        if (!self.consume(.rbrace, "Expected '}' to close the map projection")) return null;
        const projection = a.create(ast.MapProjection) catch return null;
        projection.* = .{
            .subject = self.makeVariable(name, loc) orelse return null,
            .entries = entries.toOwnedSlice(a) catch return null,
            .location = loc,
        };
        const expr = a.create(ast.Expression) catch return null;
        expr.* = .{ .map_projection = projection };
        return expr;
    }

    fn parseFunctionCall(self: *Self, name: []const u8, loc: ast.SourceLocation) ?*ast.Expression {
        var args: std.ArrayList(*ast.Expression) = .empty;
        const has_distinct = self.match(.kw_distinct);

        // `count(*)` is the one call that takes `*`, and it counts rows. That
        // is what an argument-less count already does, so it parses to one.
        var star = false;
        if (!has_distinct and std.ascii.eqlIgnoreCase(name, "count") and self.match(.star)) {
            star = true;
        } else if (!self.check(.rparen)) {
            const first = self.parseExpression() orelse return null;
            args.append(self.arena.allocator(), first) catch return null;

            while (self.match(.comma)) {
                const arg = self.parseExpression() orelse return null;
                args.append(self.arena.allocator(), arg) catch return null;
            }
        }

        if (!self.consume(.rparen, "Expected ')' after arguments")) {
            return null;
        }

        const call = self.arena.allocator().create(ast.FunctionCall) catch return null;
        call.* = .{
            .name = name,
            .arguments = args.toOwnedSlice(self.arena.allocator()) catch return null,
            .distinct = has_distinct,
            .star = star,
            .location = loc,
        };

        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .function_call = call };
        return expr;
    }

    /// `n:A:B`, `n:A|B`, `r:KNOWS`: a label test, at the ':'. A node
    /// passes when it has the labels the expression asks for, a relationship
    /// when its type does; null gives null, and any other value a type error.
    fn parseLabelPredicate(self: *Self, left: *ast.Expression, loc: ast.SourceLocation) ?*ast.Expression {
        const a = self.arena.allocator();
        self.advance();
        var labels = self.parseLabelExpr(false) orelse return null;
        if (labels.* == .label and self.check(.colon)) {
            while (self.match(.colon)) {
                if (!self.checkName()) {
                    self.errorAtCurrent(if (self.check(.bang) or self.check(.percent) or self.check(.lparen))
                        "A label expression cannot follow :A:B; write it with &, as in :A&!B"
                    else
                        "Expected a label after ':'");
                    return null;
                }
                const next = a.create(ast.LabelExpr) catch return null;
                next.* = .{ .label = self.currentName() };
                self.advance();
                const both = a.create(ast.LabelExpr) catch return null;
                both.* = .{ .and_ = .{ labels, next } };
                labels = both;
            }
            if (self.check(.ampersand) or (self.check(.pipe) and self.peekType() != .pipe and !self.pipe_ends_expression)) {
                self.errorAtCurrent("A label expression cannot follow :A:B; write it with &, as in :A&B|C");
                return null;
            }
        }
        const t = a.create(ast.LabelTest) catch return null;
        t.* = .{ .subject = left, .labels = labels, .location = loc };
        const expr = a.create(ast.Expression) catch return null;
        expr.* = .{ .label_test = t };
        return expr;
    }

    fn getInfixPrecedence(self: *Self) Precedence {
        return switch (self.current.token_type) {
            .kw_or => .or_,
            .kw_xor => .xor,
            .kw_and => .and_,
            .eq, .neq, .kw_in, .kw_contains, .regex_match => .equality,
            .kw_starts, .kw_ends => .equality,
            .lt, .lte, .gt, .gte, .vector_distance, .fts_match => .comparison,
            .plus, .dash => .term,
            .star, .slash, .percent => .factor,
            .caret => .power,
            .dot, .lbracket, .colon => .primary,
            .kw_is => .equality,
            else => .none,
        };
    }

    fn parseInfixExpr(self: *Self, left: *ast.Expression) ?*ast.Expression {
        const loc = self.currentLocation();
        const token = self.current.token_type;

        // Property access
        if (token == .dot) {
            self.advance();
            if (!self.checkName()) {
                self.errorAtCurrent("Expected property name after '.'");
                return null;
            }
            const prop_name = self.currentName();
            self.advance();
            return self.makePropertyAccess(left, prop_name, loc);
        }

        // Subscript: list[i], list[a..b], map['key']
        if (token == .lbracket) {
            self.advance();
            return self.parseSubscript(left, loc);
        }

        // Label predicate: n:A:B
        if (token == .colon) return self.parseLabelPredicate(left, loc);

        // IS NULL / IS NOT NULL
        if (token == .kw_is) {
            self.advance();
            _ = self.match(.kw_not);
            if (self.check(.colon) or self.checkWord("typed")) {
                self.errorAtCurrent("Type predicates (IS :: TYPE) are not supported");
                return null;
            }
            if (self.previous.token_type == .kw_not) {
                if (!self.consume(.kw_null, "Expected NULL after IS NOT")) {
                    return null;
                }
                return self.makeUnary(.is_not_null, left, loc);
            }
            if (!self.consume(.kw_null, "Expected NULL after IS")) {
                return null;
            }
            return self.makeUnary(.is_null, left, loc);
        }

        // STARTS WITH / ENDS WITH
        if (token == .kw_starts or token == .kw_ends) {
            self.advance();
            if (!self.consume(.kw_with, "Expected WITH after STARTS/ENDS")) {
                return null;
            }
            const prec = self.getNextPrecedence(.equality);
            const right = self.parsePrecedence(prec) orelse return null;
            const op: BinaryOp = if (token == .kw_starts) .starts_with else .ends_with;
            return self.makeBinary(left, op, right, loc);
        }

        // Regular binary operators
        const op = self.tokenToBinaryOp(token) orelse {
            self.errorAtCurrent("Expected operator");
            return null;
        };
        // Read the operator's precedence before consuming it. Reading it after
        // the advance() below returns the precedence of whatever token follows
        // the operator instead, which lets the right-hand side swallow operators
        // that bind less tightly: `a > 1 AND b = 2` parsed as `a > (1 AND b = 2)`.
        const prec = self.getInfixPrecedence();
        self.advance();

        const next_prec = self.getNextPrecedence(prec);
        const right = self.parsePrecedence(next_prec) orelse return null;

        return self.makeBinary(left, op, right, loc);
    }

    /// The rest of `object[...]` after the `[`: an index (`[i]`, `['key']`)
    /// or a slice (`[a..b]`, `[a..]`, `[..b]`, `[..]`).
    fn parseSubscript(self: *Self, object: *ast.Expression, loc: ast.SourceLocation) ?*ast.Expression {
        var from: ?*ast.Expression = null;
        if (!self.check(.dotdot)) {
            from = self.parseExpression() orelse return null;
        }
        if (self.match(.dotdot)) {
            var to: ?*ast.Expression = null;
            if (!self.check(.rbracket)) {
                to = self.parseExpression() orelse return null;
            }
            if (!self.consume(.rbracket, "Expected ']' after slice")) return null;
            const slice = self.arena.allocator().create(ast.SliceExpr) catch return null;
            slice.* = .{ .object = object, .from = from, .to = to, .location = loc };
            const expr = self.arena.allocator().create(ast.Expression) catch return null;
            expr.* = .{ .slice = slice };
            return expr;
        }
        if (!self.consume(.rbracket, "Expected ']' after index")) return null;
        const index = self.arena.allocator().create(ast.IndexExpr) catch return null;
        index.* = .{ .object = object, .index = from.?, .location = loc };
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .index = index };
        return expr;
    }

    fn getNextPrecedence(self: *Self, prec: Precedence) Precedence {
        _ = self;
        // Right-associative for power, left-associative for others
        // For primary (highest precedence), stay at primary to avoid overflow
        return switch (prec) {
            .power => .power, // right-associative
            .primary => .primary, // already at highest precedence
            else => @enumFromInt(@intFromEnum(prec) + 1),
        };
    }

    fn tokenToBinaryOp(self: *Self, token: TokenType) ?BinaryOp {
        _ = self;
        return switch (token) {
            .eq => .eq,
            .neq => .neq,
            .lt => .lt,
            .lte => .lte,
            .gt => .gt,
            .gte => .gte,
            .kw_and => .and_,
            .kw_or => .or_,
            .kw_xor => .xor,
            .kw_in => .in_,
            .kw_contains => .contains,
            .plus => .add,
            .dash => .sub,
            .star => .mul,
            .slash => .div,
            .percent => .mod,
            .caret => .pow,
            .vector_distance => .vector_distance,
            .fts_match => .fts_match,
            .regex_match => .regex_match,
            else => null,
        };
    }

    // ========================================================================
    // AST Node Helpers
    // ========================================================================

    fn makeIntegerLiteral(self: *Self, text: []const u8, loc: ast.SourceLocation) ?*ast.Expression {
        // 0x1F is hexadecimal and 0o17 octal. A bare leading zero, 017, was
        // octal in openCypher 9 and is decimal elsewhere, so it is refused
        // rather than read one way when the writer meant the other.
        const prefixed = text.len > 2 and text[0] == '0' and std.ascii.isAlphabetic(text[1]);
        const base: u8 = if (!prefixed) 10 else if (text[1] == 'x' or text[1] == 'X') 16 else 8;
        if (!prefixed and text.len > 1 and text[0] == '0') {
            self.leadingZeroError(text, loc);
            return null;
        }
        const value = std.fmt.parseInt(i64, if (prefixed) text[2..] else text, base) catch |err| {
            if (base == 8 and err == error.InvalidCharacter) {
                self.errorAt(loc, "An octal integer takes only the digits 0 to 7");
            } else {
                self.errorAt(loc, "Invalid integer literal");
            }
            return null;
        };
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{
            .literal = .{
                .value = .{ .integer = value },
                .location = loc,
            },
        };
        return expr;
    }

    /// `012`: say how to write each number it could have meant.
    fn leadingZeroError(self: *Self, text: []const u8, loc: ast.SourceLocation) void {
        const digits = std.mem.trimStart(u8, text, "0");
        const decimal = if (digits.len == 0) "0" else digits;
        const octal = digits.len > 0 and for (digits) |c| {
            if (c > '7') break false;
        } else true;
        const a = self.arena.allocator();
        const message = if (octal)
            std.fmt.allocPrint(a, "An integer cannot start with 0, as in {s}: write {s} for the decimal number, or 0o{s} for the octal one", .{ text, decimal, decimal })
        else
            std.fmt.allocPrint(a, "An integer cannot start with 0, as in {s}: write {s}", .{ text, decimal });
        self.errorAt(loc, message catch "An integer cannot start with 0; write 0o17 for an octal number");
    }

    fn makeFloatLiteral(self: *Self, text: []const u8, loc: ast.SourceLocation) ?*ast.Expression {
        const value = std.fmt.parseFloat(f64, text) catch {
            self.errorAt(loc, "Invalid float literal");
            return null;
        };
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{
            .literal = .{
                .value = .{ .float = value },
                .location = loc,
            },
        };
        return expr;
    }

    /// Turn the raw source text of a string token into its value.
    ///
    /// The lexer steps over escape sequences to find where a string ends, but
    /// leaves them in the token text, so `"say \"hi\""` arrives here with the
    /// backslashes still attached. Anything unrecognised after a backslash is
    /// passed through as the character itself.
    fn decodeStringEscapes(self: *Self, content: []const u8) ?[]const u8 {
        if (std.mem.indexOfScalar(u8, content, '\\') == null) return content;

        var out: std.ArrayList(u8) = .empty;
        const allocator = self.arena.allocator();
        out.ensureTotalCapacity(allocator, content.len) catch return null;

        var i: usize = 0;
        while (i < content.len) {
            if (content[i] != '\\' or i + 1 >= content.len) {
                out.append(allocator, content[i]) catch return null;
                i += 1;
                continue;
            }

            const escaped = content[i + 1];
            i += 2;
            switch (escaped) {
                'n' => out.append(allocator, '\n') catch return null,
                't' => out.append(allocator, '\t') catch return null,
                'r' => out.append(allocator, '\r') catch return null,
                'b' => out.append(allocator, 0x08) catch return null,
                'f' => out.append(allocator, 0x0C) catch return null,
                '0' => out.append(allocator, 0) catch return null,
                'u' => {
                    // \uXXXX, four hex digits. Anything else is passed through.
                    if (i + 4 <= content.len) {
                        if (std.fmt.parseInt(u21, content[i .. i + 4], 16)) |code_point| {
                            var buf: [4]u8 = undefined;
                            if (std.unicode.utf8Encode(code_point, &buf)) |len| {
                                out.appendSlice(allocator, buf[0..len]) catch return null;
                                i += 4;
                            } else |_| {
                                out.append(allocator, escaped) catch return null;
                            }
                        } else |_| {
                            out.append(allocator, escaped) catch return null;
                        }
                    } else {
                        out.append(allocator, escaped) catch return null;
                    }
                },
                else => out.append(allocator, escaped) catch return null,
            }
        }

        return out.toOwnedSlice(allocator) catch null;
    }

    fn makeStringLiteral(self: *Self, text: []const u8, loc: ast.SourceLocation) ?*ast.Expression {
        const raw = if (text.len >= 2) text[1 .. text.len - 1] else text;
        const content = self.decodeStringEscapes(raw) orelse return null;
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{
            .literal = .{
                .value = .{ .string = content },
                .location = loc,
            },
        };
        return expr;
    }

    fn makeBoolLiteral(self: *Self, value: bool, loc: ast.SourceLocation) ?*ast.Expression {
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{
            .literal = .{
                .value = .{ .boolean = value },
                .location = loc,
            },
        };
        return expr;
    }

    fn makeNullLiteral(self: *Self, loc: ast.SourceLocation) ?*ast.Expression {
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{
            .literal = .{
                .value = .null_value,
                .location = loc,
            },
        };
        return expr;
    }

    fn makeVariable(self: *Self, name: []const u8, loc: ast.SourceLocation) ?*ast.Expression {
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{
            .variable = .{
                .name = name,
                .location = loc,
            },
        };
        return expr;
    }

    fn makeParameter(self: *Self, text: []const u8, loc: ast.SourceLocation) ?*ast.Expression {
        // Remove $ prefix
        const name = if (text.len > 0 and text[0] == '$') text[1..] else text;
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{
            .parameter = .{
                .name = name,
                .location = loc,
            },
        };
        return expr;
    }

    fn makeUnary(self: *Self, op: UnaryOp, operand: *ast.Expression, loc: ast.SourceLocation) ?*ast.Expression {
        const unary = self.arena.allocator().create(ast.UnaryExpr) catch return null;
        unary.* = .{
            .operator = op,
            .operand = operand,
            .location = loc,
        };
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .unary = unary };
        return expr;
    }

    fn makeBinary(self: *Self, left: *ast.Expression, op: BinaryOp, right: *ast.Expression, loc: ast.SourceLocation) ?*ast.Expression {
        const binary = self.arena.allocator().create(ast.BinaryExpr) catch return null;
        binary.* = .{
            .left = left,
            .operator = op,
            .right = right,
            .location = loc,
        };
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .binary = binary };
        return expr;
    }

    fn makePropertyAccess(self: *Self, object: *ast.Expression, property: []const u8, loc: ast.SourceLocation) ?*ast.Expression {
        const pa = self.arena.allocator().create(ast.PropertyAccess) catch return null;
        pa.* = .{
            .object = object,
            .property = property,
            .location = loc,
        };
        const expr = self.arena.allocator().create(ast.Expression) catch return null;
        expr.* = .{ .property_access = pa };
        return expr;
    }

    // ========================================================================
    // Token Handling
    // ========================================================================

    fn advance(self: *Self) void {
        self.previous = self.current;
        self.current = self.lexer.nextToken();

        if (self.current.token_type == .invalid) {
            const text = self.current.text;
            if (text.len > 0 and text[0] == '`') {
                self.errorAtCurrent(if (std.mem.eql(u8, text, "``"))
                    "A backtick-quoted name cannot be empty"
                else
                    "Expected '`' to close the name before the end of the line");
            } else {
                self.errorAtCurrent("Invalid token");
            }
        }
    }

    /// Whether the current token can be a property, label, type or map key
    /// name. Keywords can: `n.order`, `(:Set)` and `{limit: 1}` name things
    /// that happen to be spelled like a clause.
    fn checkName(self: *const Self) bool {
        if (self.current.token_type == .identifier or self.current.token_type == .quoted_identifier) return true;
        return std.mem.startsWith(u8, @tagName(self.current.token_type), "kw_");
    }

    /// Whether the current token can name a variable.
    ///
    /// Keywords added after 0.16 (WHEN, THEN, ELSE, END) only mean
    /// something inside a CASE, where a variable cannot stand in their
    /// place, so they stay usable as variable names: `MATCH (a)-->(end)`
    /// kept working. UNION only means something where a clause starts.
    /// CASE itself starts an expression and cannot.
    fn checkVariable(self: *const Self) bool {
        return switch (self.current.token_type) {
            .identifier, .quoted_identifier, .kw_when, .kw_then, .kw_else, .kw_end, .kw_union => true,
            else => false,
        };
    }

    /// The name the current token spells (see `tokenName`).
    fn currentName(self: *Self) []const u8 {
        return self.tokenName(self.current);
    }

    /// The name a token spells: its text, or for a backtick-quoted name the
    /// text between the backticks, with each doubled backtick made one.
    fn tokenName(self: *Self, token: Token) []const u8 {
        if (token.token_type != .quoted_identifier) return token.text;
        const inner = token.text[1 .. token.text.len - 1];
        if (std.mem.indexOfScalar(u8, inner, '`') == null) return inner;
        const name = self.arena.allocator().alloc(u8, inner.len) catch {
            self.errorAtCurrent("Out of memory");
            return inner;
        };
        var len: usize = 0;
        var i: usize = 0;
        while (i < inner.len) : (i += 1) {
            name[len] = inner[i];
            len += 1;
            // The lexer only lets backticks through in pairs.
            if (inner[i] == '`') i += 1;
        }
        return name[0..len];
    }

    fn check(self: *Self, token_type: TokenType) bool {
        return self.current.token_type == token_type;
    }

    fn match(self: *Self, token_type: TokenType) bool {
        if (!self.check(token_type)) return false;
        self.advance();
        return true;
    }

    fn consume(self: *Self, token_type: TokenType, message: []const u8) bool {
        if (self.check(token_type)) {
            self.advance();
            return true;
        }
        self.errorAtCurrent(message);
        return false;
    }

    fn currentLocation(self: *Self) ast.SourceLocation {
        return .{
            .line = self.current.line,
            .column = self.current.column,
            .length = @intCast(self.current.text.len),
        };
    }

    fn previousLocation(self: *Self) ast.SourceLocation {
        return .{
            .line = self.previous.line,
            .column = self.previous.column,
            .length = @intCast(self.previous.text.len),
        };
    }

    // ========================================================================
    // Error Handling
    // ========================================================================

    fn errorAtCurrent(self: *Self, message: []const u8) void {
        self.errorAt(self.currentLocation(), message);
    }

    fn errorAt(self: *Self, loc: ast.SourceLocation, message: []const u8) void {
        if (self.panic_mode) return;
        self.panic_mode = true;
        self.had_error = true;

        self.errors.append(self.allocator, .{
            .message = message,
            .line = loc.line,
            .column = loc.column,
            .length = loc.length,
        }) catch {
            self.errors_dropped = true;
        };
    }

    fn synchronize(self: *Self) void {
        self.panic_mode = false;

        while (!self.check(.eof)) {
            // Synchronize at clause boundaries
            switch (self.current.token_type) {
                .kw_match, .kw_where, .kw_return, .kw_order, .kw_limit, .kw_skip, .kw_create, .kw_delete, .kw_detach, .kw_set, .kw_remove, .kw_union => return,
                else => self.advance(),
            }
        }
    }
};

/// Result of parsing
pub const ParserResult = struct {
    query: ?*ast.Query,
    errors: []ParseError,
    /// True if some errors were dropped due to OOM
    errors_dropped: bool,
};

// ============================================================================
// Parser Tests
// ============================================================================

test "parse simple match return" {
    const source = "MATCH (n) RETURN n";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 2), result.query.?.clauses.len);

    // First clause is MATCH
    try std.testing.expect(result.query.?.clauses[0] == .match);

    // Second clause is RETURN
    try std.testing.expect(result.query.?.clauses[1] == .return_);
}

test "parse match with label" {
    const source = "MATCH (n:Person) RETURN n";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const match_clause = result.query.?.clauses[0].match;
    try std.testing.expectEqual(@as(usize, 1), match_clause.patterns.len);

    const pattern = match_clause.patterns[0];
    try std.testing.expectEqual(@as(usize, 1), pattern.elements.len);

    const node = pattern.elements[0].node;
    try std.testing.expectEqualStrings("n", node.variable.?);
    try std.testing.expectEqual(@as(usize, 1), node.labels.len);
    try std.testing.expectEqualStrings("Person", node.labels[0]);
}

test "parse match with properties" {
    const source = "MATCH (n:Person {name: \"Alice\"}) RETURN n";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const node = result.query.?.clauses[0].match.patterns[0].elements[0].node;
    try std.testing.expect(node.properties != null);
    try std.testing.expectEqual(@as(usize, 1), node.properties.?.len);
    try std.testing.expectEqualStrings("name", node.properties.?[0].key);
}

test "parse relationship pattern" {
    const source = "MATCH (a)-[:KNOWS]->(b) RETURN a, b";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const pattern = result.query.?.clauses[0].match.patterns[0];
    try std.testing.expectEqual(@as(usize, 3), pattern.elements.len);

    // First element is node
    try std.testing.expect(pattern.elements[0] == .node);

    // Second element is edge
    try std.testing.expect(pattern.elements[1] == .edge);
    const edge = pattern.elements[1].edge;
    try std.testing.expectEqual(@as(usize, 1), edge.types.len);
    try std.testing.expectEqualStrings("KNOWS", edge.types[0]);
    try std.testing.expectEqual(ast.EdgeDirection.outgoing, edge.direction);

    // Third element is node
    try std.testing.expect(pattern.elements[2] == .node);
}

test "parse relationship quantifier overflow reports parse error" {
    const source = "MATCH (a)-[:REL*4294967296]->(b) RETURN b";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query == null);
    try std.testing.expect(result.errors.len > 0);
}

test "parse where clause" {
    const source = "MATCH (n) WHERE n.age > 30 RETURN n";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 3), result.query.?.clauses.len);

    // Second clause is WHERE
    try std.testing.expect(result.query.?.clauses[1] == .where);
    const where = result.query.?.clauses[1].where;
    try std.testing.expect(where.condition.* == .binary);
}

test "parse vector distance" {
    const source = "MATCH (c:Chunk) WHERE c.embedding <=> $query < 0.5 RETURN c";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const where = result.query.?.clauses[1].where;
    // The condition should be a comparison with vector_distance on the left
    try std.testing.expect(where.condition.* == .binary);
}

test "parse fts match" {
    const source = "MATCH (d:Doc) WHERE d.text @@ \"search\" RETURN d";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const where = result.query.?.clauses[1].where;
    try std.testing.expect(where.condition.* == .binary);
    try std.testing.expectEqual(BinaryOp.fts_match, where.condition.binary.operator);
}

test "parse order by limit skip" {
    const source = "MATCH (n) RETURN n ORDER BY n.name DESC LIMIT 10 SKIP 5";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 5), result.query.?.clauses.len);

    try std.testing.expect(result.query.?.clauses[2] == .order_by);
    try std.testing.expect(result.query.?.clauses[3] == .limit);
    try std.testing.expect(result.query.?.clauses[4] == .skip);
}

test "parse function call" {
    const source = "MATCH (n) RETURN count(n)";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const return_clause = result.query.?.clauses[1].return_;
    const expr = return_clause.items[0].expression;
    try std.testing.expect(expr.* == .function_call);
    try std.testing.expectEqualStrings("count", expr.function_call.name);
}

test "parse list literal" {
    const source = "MATCH (n) WHERE n.id IN [1, 2, 3] RETURN n";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const where = result.query.?.clauses[1].where;
    try std.testing.expect(where.condition.* == .binary);
    try std.testing.expectEqual(BinaryOp.in_, where.condition.binary.operator);
    try std.testing.expect(where.condition.binary.right.* == .list);
}

test "parse error recovery" {
    const source = "MATCH (n RETURN n"; // Missing closing paren
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query == null or result.errors.len > 0);
}

test "query types" {
    const q = QueryType.match;
    try std.testing.expectEqual(QueryType.match, q);
}

test "binary operators" {
    const op = BinaryOp.vector_distance;
    try std.testing.expectEqual(BinaryOp.vector_distance, op);
}

test "parse REMOVE property" {
    const source = "MATCH (n:Person) REMOVE n.age";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 2), result.query.?.clauses.len);

    // Second clause is REMOVE
    try std.testing.expect(result.query.?.clauses[1] == .remove);
    const remove = result.query.?.clauses[1].remove;
    try std.testing.expectEqual(@as(usize, 1), remove.items.len);
    try std.testing.expect(remove.items[0] == .property);
    try std.testing.expectEqualStrings("age", remove.items[0].property.property_name);
}

test "parse REMOVE labels" {
    const source = "MATCH (n:Person) REMOVE n:Admin";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 2), result.query.?.clauses.len);

    // Second clause is REMOVE
    try std.testing.expect(result.query.?.clauses[1] == .remove);
    const remove = result.query.?.clauses[1].remove;
    try std.testing.expectEqual(@as(usize, 1), remove.items.len);
    try std.testing.expect(remove.items[0] == .labels);
    try std.testing.expectEqual(@as(usize, 1), remove.items[0].labels.label_names.len);
    try std.testing.expectEqualStrings("Admin", remove.items[0].labels.label_names[0]);
}

test "parse REMOVE multiple labels" {
    const source = "MATCH (n:Person) REMOVE n:Admin:Verified";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const remove = result.query.?.clauses[1].remove;
    try std.testing.expectEqual(@as(usize, 1), remove.items.len);
    try std.testing.expect(remove.items[0] == .labels);
    try std.testing.expectEqual(@as(usize, 2), remove.items[0].labels.label_names.len);
    try std.testing.expectEqualStrings("Admin", remove.items[0].labels.label_names[0]);
    try std.testing.expectEqualStrings("Verified", remove.items[0].labels.label_names[1]);
}

test "parse REMOVE multiple items" {
    const source = "MATCH (n:Person) REMOVE n.age, n.email, n:Temp";
    var parser = Parser.init(std.testing.allocator, source);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const remove = result.query.?.clauses[1].remove;
    try std.testing.expectEqual(@as(usize, 3), remove.items.len);
    try std.testing.expect(remove.items[0] == .property);
    try std.testing.expect(remove.items[1] == .property);
    try std.testing.expect(remove.items[2] == .labels);
}

test "deeply nested expressions fail cleanly without stack overflow" {
    const deep = "RETURN " ++ "(" ** (Parser.MAX_EXPR_DEPTH + 32) ++ "1" ++ ")" ** (Parser.MAX_EXPR_DEPTH + 32);
    var parser = Parser.init(std.testing.allocator, deep);
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query == null);
    try std.testing.expect(result.errors.len > 0);
}
