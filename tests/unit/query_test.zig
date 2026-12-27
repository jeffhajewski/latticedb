//! Behavioral tests for Query Layer.
//!
//! These tests verify the contracts of query processing components:
//! - Lexer: tokenization of Cypher queries
//! - Parser: AST construction from tokens
//! - Executor: query execution with operators

const std = @import("std");
const lattice = @import("lattice");

const lexer_mod = lattice.query.lexer;
const parser_mod = lattice.query.parser;
const executor_mod = lattice.query.executor;
const ast = lattice.query.ast;

const Lexer = lexer_mod.Lexer;
const Parser = parser_mod.Parser;
const TokenType = parser_mod.TokenType;
const BinaryOp = parser_mod.BinaryOp;
const Row = executor_mod.Row;
const SlotValue = executor_mod.SlotValue;
const ExecutionContext = executor_mod.ExecutionContext;
const QueryResult = executor_mod.QueryResult;

// ============================================================================
// Lexer Tests
// ============================================================================

test "lexer: keywords are case insensitive" {
    const keywords = [_]struct { text: []const u8, expected: TokenType }{
        .{ .text = "match", .expected = .kw_match },
        .{ .text = "MATCH", .expected = .kw_match },
        .{ .text = "Match", .expected = .kw_match },
        .{ .text = "mAtCh", .expected = .kw_match },
        .{ .text = "where", .expected = .kw_where },
        .{ .text = "WHERE", .expected = .kw_where },
        .{ .text = "return", .expected = .kw_return },
        .{ .text = "RETURN", .expected = .kw_return },
        .{ .text = "create", .expected = .kw_create },
        .{ .text = "CREATE", .expected = .kw_create },
    };

    for (keywords) |kw| {
        var lexer = Lexer.init(kw.text);
        const token = lexer.nextToken();
        try std.testing.expectEqual(kw.expected, token.token_type);
    }
}

test "lexer: <=> tokenized as single operator" {
    var lexer = Lexer.init("a <=> b");

    const t1 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.identifier, t1.token_type);

    const t2 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.vector_distance, t2.token_type);
    try std.testing.expectEqualStrings("<=>", t2.text);

    const t3 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.identifier, t3.token_type);
}

test "lexer: @@ tokenized as single operator" {
    var lexer = Lexer.init("d.text @@ \"query\"");

    _ = lexer.nextToken(); // d
    _ = lexer.nextToken(); // .
    _ = lexer.nextToken(); // text

    const op = lexer.nextToken();
    try std.testing.expectEqual(TokenType.fts_match, op.token_type);
    try std.testing.expectEqualStrings("@@", op.text);
}

test "lexer: unterminated string returns invalid" {
    var lexer = Lexer.init("\"unterminated");
    const token = lexer.nextToken();
    try std.testing.expectEqual(TokenType.invalid, token.token_type);
}

test "lexer: unterminated string at newline returns invalid" {
    var lexer = Lexer.init("\"line1\nline2\"");
    const token = lexer.nextToken();
    try std.testing.expectEqual(TokenType.invalid, token.token_type);
}

test "lexer: string with escape sequences" {
    var lexer = Lexer.init("\"hello\\\"world\"");
    const token = lexer.nextToken();
    try std.testing.expectEqual(TokenType.string, token.token_type);
    try std.testing.expectEqualStrings("\"hello\\\"world\"", token.text);
}

test "lexer: single-quoted strings" {
    var lexer = Lexer.init("'single quoted'");
    const token = lexer.nextToken();
    try std.testing.expectEqual(TokenType.string, token.token_type);
}

test "lexer: line and column tracking accurate" {
    var lexer = Lexer.init("MATCH\n  (n)\n    RETURN");

    const t1 = lexer.nextToken(); // MATCH
    try std.testing.expectEqual(@as(u32, 1), t1.line);
    try std.testing.expectEqual(@as(u32, 1), t1.column);

    const t2 = lexer.nextToken(); // (
    try std.testing.expectEqual(@as(u32, 2), t2.line);
    try std.testing.expectEqual(@as(u32, 3), t2.column);

    const t3 = lexer.nextToken(); // n
    try std.testing.expectEqual(@as(u32, 2), t3.line);
    try std.testing.expectEqual(@as(u32, 4), t3.column);

    _ = lexer.nextToken(); // )

    const t5 = lexer.nextToken(); // RETURN
    try std.testing.expectEqual(@as(u32, 3), t5.line);
    try std.testing.expectEqual(@as(u32, 5), t5.column);
}

test "lexer: parameters recognized" {
    var lexer = Lexer.init("$param $name123 $_underscore");

    const t1 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.parameter, t1.token_type);
    try std.testing.expectEqualStrings("$param", t1.text);

    const t2 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.parameter, t2.token_type);
    try std.testing.expectEqualStrings("$name123", t2.text);

    const t3 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.parameter, t3.token_type);
    try std.testing.expectEqualStrings("$_underscore", t3.text);
}

test "lexer: all comparison operators" {
    var lexer = Lexer.init("= <> != < <= > >=");

    try std.testing.expectEqual(TokenType.eq, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.neq, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.neq, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.lt, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.lte, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.gt, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.gte, lexer.nextToken().token_type);
}

test "lexer: arrow operators" {
    var lexer = Lexer.init("-> <- -");

    try std.testing.expectEqual(TokenType.arrow_right, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.arrow_left, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.dash, lexer.nextToken().token_type);
}

test "lexer: numbers - integers and floats" {
    var lexer = Lexer.init("42 0 -1 3.14 0.5 1e10 2.5e-3");

    try std.testing.expectEqual(TokenType.integer, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.integer, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.dash, lexer.nextToken().token_type); // unary minus
    try std.testing.expectEqual(TokenType.integer, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.float, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.float, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.float, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.float, lexer.nextToken().token_type);
}

test "lexer: comments skipped" {
    var lexer = Lexer.init("MATCH // comment\nRETURN");

    try std.testing.expectEqual(TokenType.kw_match, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.kw_return, lexer.nextToken().token_type);
}

test "lexer: semicolons are ignored between statements" {
    var lexer = Lexer.init("MATCH (n); RETURN n;");

    try std.testing.expectEqual(TokenType.kw_match, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.lparen, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.identifier, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.rparen, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.kw_return, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.identifier, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.eof, lexer.nextToken().token_type);
}

test "lexer: boolean keywords" {
    var lexer = Lexer.init("true false TRUE FALSE");

    try std.testing.expectEqual(TokenType.kw_true, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.kw_false, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.kw_true, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.kw_false, lexer.nextToken().token_type);
}

test "lexer: null keyword" {
    var lexer = Lexer.init("null NULL");

    try std.testing.expectEqual(TokenType.kw_null, lexer.nextToken().token_type);
    try std.testing.expectEqual(TokenType.kw_null, lexer.nextToken().token_type);
}

// ============================================================================
// Parser Tests
// ============================================================================

test "parser: MATCH (n) RETURN n parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) RETURN n");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);
    try std.testing.expectEqual(@as(usize, 2), result.query.?.clauses.len);
}

test "parser: WHERE clause with comparison" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) WHERE n.age > 30 RETURN n");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 3), result.query.?.clauses.len);

    // Middle clause is WHERE
    try std.testing.expect(result.query.?.clauses[1] == .where);
    const where = result.query.?.clauses[1].where;
    try std.testing.expect(where.condition.* == .binary);
    try std.testing.expectEqual(BinaryOp.gt, where.condition.binary.operator);
}

test "parser: node with properties" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n:Person {name: \"Alice\", age: 30}) RETURN n");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const node = result.query.?.clauses[0].match.patterns[0].elements[0].node;
    try std.testing.expect(node.properties != null);
    try std.testing.expectEqual(@as(usize, 2), node.properties.?.len);
}

test "parser: pattern with edge type" {
    var parser = Parser.init(std.testing.allocator, "MATCH (a)-[:KNOWS]->(b) RETURN a, b");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const pattern = result.query.?.clauses[0].match.patterns[0];
    try std.testing.expectEqual(@as(usize, 3), pattern.elements.len);

    const edge = pattern.elements[1].edge;
    try std.testing.expectEqual(@as(usize, 1), edge.types.len);
    try std.testing.expectEqualStrings("KNOWS", edge.types[0]);
    try std.testing.expectEqual(ast.EdgeDirection.outgoing, edge.direction);
}

test "parser: vector distance expression" {
    var parser = Parser.init(std.testing.allocator, "MATCH (c) WHERE c.vec <=> $query < 0.5 RETURN c");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);
}

test "parser: full-text search expression" {
    var parser = Parser.init(std.testing.allocator, "MATCH (d) WHERE d.text @@ \"keyword\" RETURN d");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const where = result.query.?.clauses[1].where;
    try std.testing.expect(where.condition.* == .binary);
    try std.testing.expectEqual(BinaryOp.fts_match, where.condition.binary.operator);
}

test "parser: operator precedence - multiplication before addition" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) RETURN n.a + n.b * n.c");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    // The expression should be: a + (b * c), not (a + b) * c
    const return_clause = result.query.?.clauses[1].return_;
    const expr = return_clause.items[0].expression;
    try std.testing.expect(expr.* == .binary);
    try std.testing.expectEqual(BinaryOp.add, expr.binary.operator);
    // Right side should be the multiplication
    try std.testing.expect(expr.binary.right.* == .binary);
    try std.testing.expectEqual(BinaryOp.mul, expr.binary.right.binary.operator);
}

test "parser: operator precedence - AND before OR" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) WHERE n.a OR n.b AND n.c RETURN n");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    // Expression should be: a OR (b AND c)
    const where = result.query.?.clauses[1].where;
    try std.testing.expect(where.condition.* == .binary);
    try std.testing.expectEqual(BinaryOp.or_, where.condition.binary.operator);
}

test "parser: function call" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) RETURN count(n), sum(n.value)");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const return_clause = result.query.?.clauses[1].return_;
    try std.testing.expectEqual(@as(usize, 2), return_clause.items.len);

    const count_expr = return_clause.items[0].expression;
    try std.testing.expect(count_expr.* == .function_call);
    try std.testing.expectEqualStrings("count", count_expr.function_call.name);

    const sum_expr = return_clause.items[1].expression;
    try std.testing.expect(sum_expr.* == .function_call);
    try std.testing.expectEqualStrings("sum", sum_expr.function_call.name);
}

test "parser: list literal in expression" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) WHERE n.id IN [1, 2, 3] RETURN n");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const where = result.query.?.clauses[1].where;
    try std.testing.expect(where.condition.* == .binary);
    try std.testing.expectEqual(BinaryOp.in_, where.condition.binary.operator);
    try std.testing.expect(where.condition.binary.right.* == .list);
    try std.testing.expectEqual(@as(usize, 3), where.condition.binary.right.list.elements.len);
}

test "parser: ORDER BY with DESC" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) RETURN n ORDER BY n.name DESC");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 3), result.query.?.clauses.len);
    try std.testing.expect(result.query.?.clauses[2] == .order_by);

    const order_by = result.query.?.clauses[2].order_by;
    try std.testing.expectEqual(@as(usize, 1), order_by.items.len);
    try std.testing.expect(order_by.items[0].descending);
}

test "parser: LIMIT and SKIP" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) RETURN n LIMIT 10 SKIP 5");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 4), result.query.?.clauses.len);
    try std.testing.expect(result.query.?.clauses[2] == .limit);
    try std.testing.expect(result.query.?.clauses[3] == .skip);
}

test "parser: RETURN DISTINCT" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) RETURN DISTINCT n.name");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const return_clause = result.query.?.clauses[1].return_;
    try std.testing.expect(return_clause.distinct);
}

test "parser: alias with AS" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) RETURN n.name AS name");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const return_clause = result.query.?.clauses[1].return_;
    try std.testing.expectEqual(@as(usize, 1), return_clause.items.len);
    try std.testing.expectEqualStrings("name", return_clause.items[0].alias.?);
}

test "parser: syntax error gives error" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n RETURN n"); // missing )
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.errors.len > 0);
}

test "parser: IS NULL and IS NOT NULL" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) WHERE n.x IS NULL OR n.y IS NOT NULL RETURN n");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);
}

test "parser: multiple labels on node" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n:Person:Employee) RETURN n");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const node = result.query.?.clauses[0].match.patterns[0].elements[0].node;
    try std.testing.expectEqual(@as(usize, 2), node.labels.len);
    try std.testing.expectEqualStrings("Person", node.labels[0]);
    try std.testing.expectEqualStrings("Employee", node.labels[1]);
}

test "parser: bidirectional edge" {
    var parser = Parser.init(std.testing.allocator, "MATCH (a)-[r]-(b) RETURN a, b");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const edge = result.query.?.clauses[0].match.patterns[0].elements[1].edge;
    try std.testing.expectEqual(ast.EdgeDirection.both, edge.direction);
}

test "parser: incoming edge" {
    var parser = Parser.init(std.testing.allocator, "MATCH (a)<-[:KNOWS]-(b) RETURN a, b");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);

    const edge = result.query.?.clauses[0].match.patterns[0].elements[1].edge;
    try std.testing.expectEqual(ast.EdgeDirection.incoming, edge.direction);
}

// ============================================================================
// Executor Tests
// ============================================================================

test "executor: row slot operations" {
    var row = Row.init();

    // Initially all slots empty
    try std.testing.expect(!row.hasSlot(0));
    try std.testing.expect(!row.hasSlot(5));
    try std.testing.expect(row.getSlot(0) == null);

    // Set a node reference
    row.setSlot(0, .{ .node_ref = 42 });
    try std.testing.expect(row.hasSlot(0));
    try std.testing.expectEqual(@as(u64, 42), row.getSlot(0).?.asNodeId().?);

    // Set a property value
    row.setSlot(1, .{ .property = .{ .int_val = 100 } });
    try std.testing.expect(row.hasSlot(1));
    try std.testing.expectEqual(@as(i64, 100), row.getSlot(1).?.asProperty().?.int_val);
}

test "executor: row distances for vector search" {
    var row = Row.init();

    row.setSlot(0, .{ .node_ref = 1 });
    row.setDistance(0, 0.25);

    try std.testing.expectEqual(@as(f32, 0.25), row.getDistance(0));
}

test "executor: row scores for FTS" {
    var row = Row.init();

    row.setSlot(0, .{ .node_ref = 1 });
    row.setScore(0, 2.5);

    try std.testing.expectEqual(@as(f32, 2.5), row.getScore(0));
}

test "executor: row clone preserves data" {
    var row = Row.init();
    row.setSlot(0, .{ .node_ref = 100 });
    row.setSlot(3, .{ .property = .{ .bool_val = true } });
    row.setDistance(0, 0.5);
    row.setScore(3, 1.5);

    const cloned = row.clone();

    try std.testing.expectEqual(@as(u64, 100), cloned.getSlot(0).?.asNodeId().?);
    try std.testing.expectEqual(true, cloned.getSlot(3).?.asProperty().?.bool_val);
    try std.testing.expectEqual(@as(f32, 0.5), cloned.getDistance(0));
    try std.testing.expectEqual(@as(f32, 1.5), cloned.getScore(3));
}

test "executor: row copyFrom merges slots" {
    var row1 = Row.init();
    row1.setSlot(0, .{ .node_ref = 1 });

    var row2 = Row.init();
    row2.setSlot(1, .{ .node_ref = 2 });

    row1.copyFrom(&row2);

    try std.testing.expect(row1.hasSlot(0));
    try std.testing.expect(row1.hasSlot(1));
    try std.testing.expectEqual(@as(u64, 1), row1.getSlot(0).?.asNodeId().?);
    try std.testing.expectEqual(@as(u64, 2), row1.getSlot(1).?.asNodeId().?);
}

test "executor: row clear resets all slots" {
    var row = Row.init();
    row.setSlot(0, .{ .node_ref = 1 });
    row.setSlot(5, .{ .node_ref = 2 });

    row.clear();

    try std.testing.expect(!row.hasSlot(0));
    try std.testing.expect(!row.hasSlot(5));
}

test "executor: context parameter operations" {
    const allocator = std.testing.allocator;
    var ctx = ExecutionContext.init(allocator);
    defer ctx.deinit();

    try ctx.setParameter("name", .{ .string_val = "Alice" });
    try ctx.setParameter("age", .{ .int_val = 30 });

    const name = ctx.getParameter("name").?;
    try std.testing.expectEqualStrings("Alice", name.string_val);

    const age = ctx.getParameter("age").?;
    try std.testing.expectEqual(@as(i64, 30), age.int_val);

    try std.testing.expect(ctx.getParameter("nonexistent") == null);
}

test "executor: context variable registration" {
    const allocator = std.testing.allocator;
    var ctx = ExecutionContext.init(allocator);
    defer ctx.deinit();

    try ctx.registerVariable("n", 0);
    try ctx.registerVariable("r", 1);
    try ctx.registerVariable("m", 2);

    try std.testing.expectEqual(@as(u8, 0), ctx.getVariableSlot("n").?);
    try std.testing.expectEqual(@as(u8, 1), ctx.getVariableSlot("r").?);
    try std.testing.expectEqual(@as(u8, 2), ctx.getVariableSlot("m").?);
    try std.testing.expect(ctx.getVariableSlot("x") == null);
}

test "executor: context row allocation" {
    const allocator = std.testing.allocator;
    var ctx = ExecutionContext.init(allocator);
    defer ctx.deinit();

    const row1 = try ctx.allocRow();
    const row2 = try ctx.allocRow();

    // Both should be valid and different
    try std.testing.expect(row1 != row2);

    row1.setSlot(0, .{ .node_ref = 1 });
    row2.setSlot(0, .{ .node_ref = 2 });

    try std.testing.expectEqual(@as(u64, 1), row1.getSlot(0).?.asNodeId().?);
    try std.testing.expectEqual(@as(u64, 2), row2.getSlot(0).?.asNodeId().?);
}

test "executor: context row arena reset" {
    const allocator = std.testing.allocator;
    var ctx = ExecutionContext.init(allocator);
    defer ctx.deinit();

    _ = try ctx.allocRow();
    _ = try ctx.allocRow();

    // Reset should work without issues
    ctx.resetRowArena();

    // Should be able to allocate again
    const row = try ctx.allocRow();
    row.setSlot(0, .{ .node_ref = 100 });
    try std.testing.expectEqual(@as(u64, 100), row.getSlot(0).?.asNodeId().?);
}

test "executor: query result operations" {
    const allocator = std.testing.allocator;
    var result = QueryResult.init(allocator);
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), result.rowCount());

    var row1 = Row.init();
    row1.setSlot(0, .{ .node_ref = 1 });
    try result.addRow(row1);

    var row2 = Row.init();
    row2.setSlot(0, .{ .node_ref = 2 });
    try result.addRow(row2);

    try std.testing.expectEqual(@as(usize, 2), result.rowCount());
}

test "executor: slot value type checks" {
    const node_val = SlotValue{ .node_ref = 42 };
    try std.testing.expect(node_val.asNodeId() != null);
    try std.testing.expect(node_val.asEdgeId() == null);
    try std.testing.expect(node_val.asProperty() == null);
    try std.testing.expect(!node_val.isEmpty());

    const edge_val = SlotValue{ .edge_ref = 100 };
    try std.testing.expect(edge_val.asNodeId() == null);
    try std.testing.expect(edge_val.asEdgeId() != null);
    try std.testing.expect(edge_val.asProperty() == null);

    const prop_val = SlotValue{ .property = .{ .int_val = 50 } };
    try std.testing.expect(prop_val.asNodeId() == null);
    try std.testing.expect(prop_val.asEdgeId() == null);
    try std.testing.expect(prop_val.asProperty() != null);

    const empty_val = SlotValue{ .empty = {} };
    try std.testing.expect(empty_val.isEmpty());
}

// ============================================================================
// CREATE/DELETE Parsing Tests
// ============================================================================

test "parser: CREATE (n:Person) parses" {
    var parser = Parser.init(std.testing.allocator, "CREATE (n:Person)");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);
    try std.testing.expectEqual(@as(usize, 1), result.query.?.clauses.len);
    try std.testing.expect(result.query.?.clauses[0] == .create);
}

test "parser: CREATE with properties parses" {
    var parser = Parser.init(std.testing.allocator, "CREATE (n:Person {name: \"Alice\", age: 30})");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);

    const create = result.query.?.clauses[0].create;
    try std.testing.expectEqual(@as(usize, 1), create.patterns.len);

    const pattern = create.patterns[0];
    try std.testing.expectEqual(@as(usize, 1), pattern.elements.len);

    const node = pattern.elements[0].node;
    try std.testing.expect(node.variable != null);
    try std.testing.expectEqualStrings("n", node.variable.?);
    try std.testing.expectEqual(@as(usize, 1), node.labels.len);
    try std.testing.expectEqualStrings("Person", node.labels[0]);
    try std.testing.expect(node.properties != null);
    try std.testing.expectEqual(@as(usize, 2), node.properties.?.len);
}

test "parser: DELETE n parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n:Person) DELETE n");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);
    try std.testing.expectEqual(@as(usize, 2), result.query.?.clauses.len);

    // Second clause is DELETE
    try std.testing.expect(result.query.?.clauses[1] == .delete);
    const delete = result.query.?.clauses[1].delete;
    try std.testing.expect(!delete.detach);
    try std.testing.expectEqual(@as(usize, 1), delete.expressions.len);
}

test "parser: DETACH DELETE parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n:Person) DETACH DELETE n");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);

    // Second clause is DELETE with detach=true
    const delete = result.query.?.clauses[1].delete;
    try std.testing.expect(delete.detach);
}

test "parser: DELETE multiple variables parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (a), (b) DELETE a, b");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);

    const delete = result.query.?.clauses[1].delete;
    try std.testing.expectEqual(@as(usize, 2), delete.expressions.len);
}

test "lexer: DETACH keyword recognized" {
    var lexer = Lexer.init("DETACH DELETE");

    const t1 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.kw_detach, t1.token_type);

    const t2 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.kw_delete, t2.token_type);
}

test "parser: CREATE with edge pattern parses" {
    var parser = Parser.init(std.testing.allocator, "CREATE (a:Person)-[:KNOWS]->(b:Person)");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);
    try std.testing.expectEqual(@as(usize, 1), result.query.?.clauses.len);
    try std.testing.expect(result.query.?.clauses[0] == .create);

    const create = result.query.?.clauses[0].create;
    try std.testing.expectEqual(@as(usize, 1), create.patterns.len);

    // Pattern should have: node, edge, node
    const pattern = create.patterns[0];
    try std.testing.expectEqual(@as(usize, 3), pattern.elements.len);
    try std.testing.expect(pattern.elements[0] == .node);
    try std.testing.expect(pattern.elements[1] == .edge);
    try std.testing.expect(pattern.elements[2] == .node);

    // Check edge type
    const edge = pattern.elements[1].edge;
    try std.testing.expectEqual(@as(usize, 1), edge.types.len);
    try std.testing.expectEqualStrings("KNOWS", edge.types[0]);
}

test "parser: CREATE edge between existing nodes parses" {
    // This pattern is used after MATCH to create edge between matched nodes
    var parser = Parser.init(std.testing.allocator, "MATCH (a:Person), (b:Person) CREATE (a)-[:KNOWS]->(b)");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);
    try std.testing.expectEqual(@as(usize, 2), result.query.?.clauses.len);

    // First clause is MATCH
    try std.testing.expect(result.query.?.clauses[0] == .match);
    // Second clause is CREATE
    try std.testing.expect(result.query.?.clauses[1] == .create);
}

test "parser: DELETE edge variable parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (a)-[r:KNOWS]->(b) DELETE r");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);
    try std.testing.expectEqual(@as(usize, 2), result.query.?.clauses.len);

    // Second clause is DELETE
    const delete = result.query.?.clauses[1].delete;
    try std.testing.expectEqual(@as(usize, 1), delete.expressions.len);
    try std.testing.expect(delete.expressions[0].* == .variable);
    try std.testing.expectEqualStrings("r", delete.expressions[0].variable.name);
}

test "parser: CREATE with incoming edge direction parses" {
    var parser = Parser.init(std.testing.allocator, "CREATE (a:Person)<-[:KNOWS]-(b:Person)");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);

    const create = result.query.?.clauses[0].create;
    const pattern = create.patterns[0];
    const edge = pattern.elements[1].edge;

    // Check it's an incoming edge
    try std.testing.expectEqual(parser_mod.EdgeDirection.incoming, edge.direction);
}

// ============================================================================
// SET Clause Tests
// ============================================================================

test "parser: SET property parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n:Person) SET n.age = 30");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);
    try std.testing.expectEqual(@as(usize, 2), result.query.?.clauses.len);

    // Second clause is SET
    try std.testing.expect(result.query.?.clauses[1] == .set);
    const set = result.query.?.clauses[1].set;
    try std.testing.expectEqual(@as(usize, 1), set.items.len);

    // First item is a property assignment
    const item = set.items[0];
    try std.testing.expect(item == .property);
    try std.testing.expectEqualStrings("age", item.property.property_name);
}

test "parser: SET multiple properties parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n:Person) SET n.age = 30, n.name = \"Alice\"");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);

    const set = result.query.?.clauses[1].set;
    try std.testing.expectEqual(@as(usize, 2), set.items.len);

    // Both items are property assignments
    try std.testing.expect(set.items[0] == .property);
    try std.testing.expect(set.items[1] == .property);
    try std.testing.expectEqualStrings("age", set.items[0].property.property_name);
    try std.testing.expectEqualStrings("name", set.items[1].property.property_name);
}

test "parser: SET labels parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n:Person) SET n:Admin:Verified");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);

    const set = result.query.?.clauses[1].set;
    try std.testing.expectEqual(@as(usize, 1), set.items.len);

    // Item is a labels assignment
    const item = set.items[0];
    try std.testing.expect(item == .labels);
    try std.testing.expectEqual(@as(usize, 2), item.labels.label_names.len);
    try std.testing.expectEqualStrings("Admin", item.labels.label_names[0]);
    try std.testing.expectEqualStrings("Verified", item.labels.label_names[1]);
}

test "parser: SET replace properties parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n:Person) SET n = {name: \"Alice\", age: 30}");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);

    const set = result.query.?.clauses[1].set;
    try std.testing.expectEqual(@as(usize, 1), set.items.len);

    // Item is a replace_properties assignment
    const item = set.items[0];
    try std.testing.expect(item == .replace_properties);
    try std.testing.expect(item.replace_properties.map.* == .map);
}

test "parser: SET merge properties parses" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n:Person) SET n += {email: \"alice@example.com\"}");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);

    const set = result.query.?.clauses[1].set;
    try std.testing.expectEqual(@as(usize, 1), set.items.len);

    // Item is a merge_properties assignment
    const item = set.items[0];
    try std.testing.expect(item == .merge_properties);
    try std.testing.expect(item.merge_properties.map.* == .map);
}

test "lexer: += tokenized as single operator" {
    var lexer = Lexer.init("n += {a: 1}");

    const t1 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.identifier, t1.token_type);

    const t2 = lexer.nextToken();
    try std.testing.expectEqual(TokenType.plus_equal, t2.token_type);
    try std.testing.expectEqualStrings("+=", t2.text);
}

// ============================================================================
// Expression Semantics Tests
// ============================================================================

const ExpressionEvaluator = lattice.query.expression.ExpressionEvaluator;
const EvalResult = lattice.query.expression.EvalResult;

/// Evaluate a Cypher expression made of literals only.
///
/// The expression is parsed as the condition of a WHERE clause, the smallest
/// query that carries an arbitrary expression, and evaluated against an empty
/// row. Everything lives in `arena`, which the caller frees.
fn evalCypher(arena: std.mem.Allocator, expr_source: []const u8) !EvalResult {
    const source = try std.fmt.allocPrint(arena, "MATCH (n) WHERE {s} RETURN n", .{expr_source});
    var parser = Parser.init(arena, source);
    const parsed = parser.parse();
    const query = parsed.query orelse return error.ParseFailed;
    const condition = query.clauses[1].where.condition;

    var evaluator = ExpressionEvaluator.init(arena);
    var row = Row.init();
    var ctx = ExecutionContext.init(arena);
    return evaluator.evaluate(condition, &row, &ctx);
}

fn expectCypherNull(expr_source: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const result = try evalCypher(arena.allocator(), expr_source);
    if (!result.isNull()) {
        std.debug.print("expected `{s}` to be null, got {any}\n", .{ expr_source, result });
        return error.TestExpectedNull;
    }
}

fn expectCypherBool(expr_source: []const u8, expected: bool) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const result = try evalCypher(arena.allocator(), expr_source);
    if (result != .bool_val or result.bool_val != expected) {
        std.debug.print("expected `{s}` to be {}, got {any}\n", .{ expr_source, expected, result });
        return error.TestUnexpectedResult;
    }
}

test "expression: comparison with a null operand is null" {
    try expectCypherNull("null = null");
    try expectCypherNull("null <> null");
    try expectCypherNull("null = 1");
    try expectCypherNull("1 = null");
    try expectCypherNull("null <> 1");
    try expectCypherNull("'a' <> null");
    try expectCypherNull("null < 1");
    try expectCypherNull("null <= 1");
    try expectCypherNull("1 > null");
    try expectCypherNull("1 >= null");
}

test "expression: NOT null is null" {
    try expectCypherNull("NOT null");
    try expectCypherNull("NOT (null > 3)");
    try expectCypherBool("NOT false", true);
    try expectCypherBool("NOT true", false);
}

test "expression: AND, OR and XOR follow three-valued logic" {
    try expectCypherBool("false AND null", false);
    try expectCypherBool("null AND false", false);
    try expectCypherNull("true AND null");
    try expectCypherNull("null AND true");
    try expectCypherNull("null AND null");
    try expectCypherBool("true AND true", true);

    try expectCypherBool("true OR null", true);
    try expectCypherBool("null OR true", true);
    try expectCypherNull("false OR null");
    try expectCypherNull("null OR false");
    try expectCypherNull("null OR null");
    try expectCypherBool("false OR false", false);

    try expectCypherNull("true XOR null");
    try expectCypherNull("null XOR false");
    try expectCypherBool("true XOR false", true);
    try expectCypherBool("true XOR true", false);
}

test "expression: IS NULL and IS NOT NULL stay two-valued" {
    try expectCypherBool("null IS NULL", true);
    try expectCypherBool("null IS NOT NULL", false);
    try expectCypherBool("(null = 1) IS NULL", true);
    try expectCypherBool("1 IS NULL", false);
    try expectCypherBool("1 IS NOT NULL", true);
}

test "expression: IN with nulls follows three-valued logic" {
    try expectCypherBool("1 IN [1, null]", true);
    try expectCypherNull("2 IN [1, null]");
    try expectCypherNull("null IN [1, 2]");
    try expectCypherNull("1 IN null");
    try expectCypherBool("3 IN [1, 2]", false);
    try expectCypherBool("null IN []", false);
}

test "expression: string operators and arithmetic propagate null" {
    try expectCypherNull("null STARTS WITH 'a'");
    try expectCypherNull("'abc' STARTS WITH null");
    try expectCypherNull("null ENDS WITH 'c'");
    try expectCypherNull("'abc' CONTAINS null");
    try expectCypherNull("null + 1");
    try expectCypherNull("1 - null");
    try expectCypherNull("null * 2");
    try expectCypherNull("null / 2");
    try expectCypherNull("2 % null");
    try expectCypherNull("-null");
}

fn expectCypherInt(expr_source: []const u8, expected: i64) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const result = try evalCypher(arena.allocator(), expr_source);
    if (result != .int_val or result.int_val != expected) {
        std.debug.print("expected `{s}` to be {d}, got {any}\n", .{ expr_source, expected, result });
        return error.TestUnexpectedResult;
    }
}

fn expectCypherFloat(expr_source: []const u8, expected: f64) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const result = try evalCypher(arena.allocator(), expr_source);
    if (result != .float_val or @abs(result.float_val - expected) > 1e-9) {
        std.debug.print("expected `{s}` to be {d}, got {any}\n", .{ expr_source, expected, result });
        return error.TestUnexpectedResult;
    }
}

fn expectCypherError(expr_source: []const u8, expected: anyerror) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    if (evalCypher(arena.allocator(), expr_source)) |result| {
        std.debug.print("expected `{s}` to fail with {s}, got {any}\n", .{ expr_source, @errorName(expected), result });
        return error.TestExpectedError;
    } else |err| {
        try std.testing.expectEqual(expected, err);
    }
}

test "expression: % takes the sign of the dividend" {
    try expectCypherInt("-7 % 2", -1);
    try expectCypherInt("7 % -2", 1);
    try expectCypherInt("-7 % -2", -1);
    try expectCypherInt("7 % 2", 1);
    try expectCypherInt("-6 % 3", 0);
    try expectCypherFloat("7.5 % 2", 1.5);
    try expectCypherFloat("-7.5 % 2", -1.5);
    try expectCypherFloat("7 % 2.5", 2.0);
    try expectCypherFloat("-7 % 2.5", -2.0);
}

test "expression: the smallest integer % -1 is 0" {
    try expectCypherInt("(-9223372036854775807 - 1) % -1", 0);
}

test "expression: division or remainder by zero is an error" {
    try expectCypherError("7 % 0", error.DivisionByZero);
    try expectCypherError("7 / 0", error.DivisionByZero);
    try expectCypherError("7.5 % 0", error.DivisionByZero);
    try expectCypherError("7 % 0.0", error.DivisionByZero);
}

test "parser: count(*) parses as an argument-less count" {
    var parser = Parser.init(std.testing.allocator, "MATCH (n) RETURN count(*), COUNT(*) AS c");
    defer parser.deinit();

    const result = parser.parse();
    try std.testing.expect(result.query != null);
    try std.testing.expectEqual(@as(usize, 0), result.errors.len);

    const ret = result.query.?.clauses[1].return_;
    for (ret.items) |item| {
        const call = item.expression.function_call;
        try std.testing.expect(call.star);
        try std.testing.expect(!call.distinct);
        try std.testing.expectEqual(@as(usize, 0), call.arguments.len);
    }
}

test "parser: * is not an argument to anything but count" {
    const sources = [_][]const u8{
        "MATCH (n) RETURN sum(*)",
        "MATCH (n) RETURN count(DISTINCT *)",
        "MATCH (n) RETURN count(*, n)",
    };
    for (sources) |source| {
        var parser = Parser.init(std.testing.allocator, source);
        defer parser.deinit();
        const result = parser.parse();
        try std.testing.expect(result.query == null);
    }
}

test "expression: integer overflow is an error" {
    try expectCypherError("9223372036854775807 + 1", error.IntegerOverflow);
    try expectCypherError("(-9223372036854775807 - 1) - 1", error.IntegerOverflow);
    try expectCypherError("4611686018427387904 * 2", error.IntegerOverflow);
    try expectCypherError("-(-9223372036854775807 - 1)", error.IntegerOverflow);
    try expectCypherError("abs(-9223372036854775807 - 1)", error.IntegerOverflow);
    try expectCypherError("(-9223372036854775807 - 1) / -1", error.IntegerOverflow);
}

test "expression: integer arithmetic at the edge of the range still works" {
    try expectCypherInt("9223372036854775806 + 1", 9223372036854775807);
    try expectCypherInt("-9223372036854775807 - 1", -9223372036854775807 - 1);
    try expectCypherInt("4611686018427387903 * 2", 9223372036854775806);
    try expectCypherInt("-(-9223372036854775807)", 9223372036854775807);
    try expectCypherInt("abs(-9223372036854775807)", 9223372036854775807);
    try expectCypherInt("(-9223372036854775807 - 1) / 1", -9223372036854775807 - 1);
    try expectCypherInt("-7 / 2", -3);
}

// ============================================================================
// Float-to-integer conversion
// ============================================================================

test "expression: floats outside the i64 range do not convert to integers" {
    const expression = lattice.query.expression;

    try std.testing.expectEqual(@as(?i64, 2), expression.floatToInt(2.9));
    try std.testing.expectEqual(@as(?i64, -2), expression.floatToInt(-2.9));
    try std.testing.expectEqual(@as(?i64, std.math.minInt(i64)), expression.floatToInt(-9223372036854775808.0));
    try std.testing.expectEqual(@as(?i64, null), expression.floatToInt(9223372036854775808.0));
    try std.testing.expectEqual(@as(?i64, null), expression.floatToInt(1e300));
    try std.testing.expectEqual(@as(?i64, null), expression.floatToInt(-1e300));
    try std.testing.expectEqual(@as(?i64, null), expression.floatToInt(std.math.nan(f64)));
    try std.testing.expectEqual(@as(?i64, null), expression.floatToInt(std.math.inf(f64)));

    const huge: expression.EvalResult = .{ .float_val = 1e300 };
    try std.testing.expectEqual(@as(?i64, null), huge.toInt());
}

// ============================================================================
// First-Class Temporal Cypher (`MATCH ... AS OF <expr>`)
// ============================================================================

test "temporal cypher: MATCH ... AS OF enforces half-open [valid_from, valid_to) across nodes, edges, var-length, shortestPath, OPTIONAL MATCH, and ISO-8601" {
    const allocator = std.testing.allocator;
    const Database = lattice.storage.database.Database;
    const PropertyValue = lattice.core.types.PropertyValue;

    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // 1. Employment history with half-open intervals [1000, 2000) -> [2000, null)
    {
        var r = try db.query(
            \\CREATE (alice:Person {name: 'Alice', valid_from: 1000}),
            \\       (bob:Person {name: 'Bob', valid_from: 1000, valid_to: 1800}),
            \\       (acme:Company {name: 'Acme', valid_from: 500}),
            \\       (beta:Company {name: 'Beta', valid_from: 1500}),
            \\       (alice)-[:WORKS_AT {role: 'Engineer', valid_from: 1000, valid_to: 2000}]->(acme),
            \\       (alice)-[:WORKS_AT {role: 'CTO', valid_from: 2000}]->(beta)
        );
        defer r.deinit();
    }

    // Boundary checks on anonymous relationship pattern:
    // At t = 999: Alice not yet valid -> 0 rows
    {
        var r999 = try db.query("MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF 999 RETURN c.name");
        defer r999.deinit();
        try std.testing.expectEqual(@as(usize, 0), r999.rows.len);
    }
    // At t = 1000: [1000, 2000) includes 1000 -> Acme
    {
        var r1000 = try db.query("MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF 1000 RETURN c.name");
        defer r1000.deinit();
        try std.testing.expectEqual(@as(usize, 1), r1000.rows.len);
        try std.testing.expectEqualStrings("Acme", r1000.rows[0].values[0].string_val);
    }
    // At t = 1999: still Acme
    {
        var r1999 = try db.query("MATCH (p:Person {name: 'Alice'})-[r:WORKS_AT]->(c:Company) AS OF 1999 RETURN c.name, r.role");
        defer r1999.deinit();
        try std.testing.expectEqual(@as(usize, 1), r1999.rows.len);
        try std.testing.expectEqualStrings("Acme", r1999.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("Engineer", r1999.rows[0].values[1].string_val);
    }
    // At t = 2000: [1000, 2000) expired cleanly, [2000, inf) active -> Beta
    {
        var params = std.StringHashMap(PropertyValue).init(allocator);
        defer params.deinit();
        try params.put("ts", .{ .int_val = 2000 });

        var r2000 = try db.queryWithParams(
            "MATCH (p:Person {name: 'Alice'})-[r:WORKS_AT]->(c:Company) AS OF $ts RETURN c.name, r.role",
            &params,
        );
        defer r2000.deinit();
        try std.testing.expectEqual(@as(usize, 1), r2000.rows.len);
        try std.testing.expectEqualStrings("Beta", r2000.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("CTO", r2000.rows[0].values[1].string_val);
    }

    // 2. OPTIONAL MATCH ... AS OF preserves outer row with null when expired
    {
        var ropt = try db.query(
            \\MATCH (p:Person {name: 'Alice'})
            \\OPTIONAL MATCH (p)-[:WORKS_AT]->(c:Company) AS OF 950
            \\RETURN p.name, c.name
        );
        defer ropt.deinit();
        try std.testing.expectEqual(@as(usize, 1), ropt.rows.len);
        try std.testing.expectEqualStrings("Alice", ropt.rows[0].values[0].string_val);
        try std.testing.expect(ropt.rows[0].values[1] == .null_val);
    }

    // 3. Variable-length traversal & shortestPath prune expired intermediate shortcuts inline!
    // Graph:
    //   n1 -> mid_expired (valid_to: 1500) -> n4   (2 hops, expired at t=1600)
    //   n1 -> n2 -> n3 -> n4                        (3 hops, active at t=1600; n2->n3 edge valid_from: 1200)
    {
        var rc = try db.query(
            \\CREATE (n1:Hop {code: 'S'}),
            \\       (me:Hop {code: 'EXP', valid_from: 1000, valid_to: 1500}),
            \\       (n2:Hop {code: 'A', valid_from: 1000}),
            \\       (n3:Hop {code: 'B', valid_from: 1000}),
            \\       (n4:Hop {code: 'T', valid_from: 1000}),
            \\       (n1)-[:ROUTE {valid_from: 1000}]->(me),
            \\       (me)-[:ROUTE {valid_from: 1000}]->(n4),
            \\       (n1)-[:ROUTE {valid_from: 1000}]->(n2),
            \\       (n2)-[:ROUTE {valid_from: 1200}]->(n3),
            \\       (n3)-[:ROUTE {valid_from: 1000}]->(n4)
        );
        defer rc.deinit();

        // At t = 1100: 2-hop via EXP is valid (3-hop n2->n3 not yet valid)
        var sp1100 = try db.query(
            "MATCH p = shortestPath((s:Hop {code: 'S'})-[:ROUTE*]->(t:Hop {code: 'T'})) AS OF 1100 RETURN length(p)",
        );
        defer sp1100.deinit();
        try std.testing.expectEqual(@as(usize, 1), sp1100.rows.len);
        try std.testing.expectEqual(@as(i64, 2), sp1100.rows[0].values[0].int_val);

        // At t = 1600: 2-hop via EXP is pruned during BFS, so shortestPath finds the 3-hop path!
        var sp1600 = try db.query(
            "MATCH p = shortestPath((s:Hop {code: 'S'})-[:ROUTE*]->(t:Hop {code: 'T'})) AS OF 1600 RETURN length(p)",
        );
        defer sp1600.deinit();
        try std.testing.expectEqual(@as(usize, 1), sp1600.rows.len);
        try std.testing.expectEqual(@as(i64, 3), sp1600.rows[0].values[0].int_val);

        // Variable-length *1..2 at t = 1600 cannot reach T (since 2-hop is expired and active path is 3 hops)
        var vl2 = try db.query(
            "MATCH (s:Hop {code: 'S'})-[:ROUTE*1..2]->(x:Hop) AS OF 1600 RETURN DISTINCT x.code ORDER BY x.code",
        );
        defer vl2.deinit();
        try std.testing.expectEqual(@as(usize, 2), vl2.rows.len);
        try std.testing.expectEqualStrings("A", vl2.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("B", vl2.rows[1].values[0].string_val);
    }

    // 4. ISO-8601 strings work in both stored properties and AS OF expressions + EXPLAIN
    {
        var ri = try db.query(
            \\CREATE (f1:IsoFact {val: 'v1', valid_from: '2025-01-01T00:00:00Z', valid_to: '2026-01-01T00:00:00Z'}),
            \\       (f2:IsoFact {val: 'v2', valid_from: '2026-01-01T00:00:00Z'})
        );
        defer ri.deinit();

        var q2025 = try db.query("MATCH (f:IsoFact) AS OF '2025-06-15' RETURN f.val");
        defer q2025.deinit();
        try std.testing.expectEqual(@as(usize, 1), q2025.rows.len);
        try std.testing.expectEqualStrings("v1", q2025.rows[0].values[0].string_val);

        var q2026 = try db.query("MATCH (f:IsoFact) AS OF '2026-01-01T02:00:00+02:00' RETURN f.val");
        defer q2026.deinit();
        try std.testing.expectEqual(@as(usize, 1), q2026.rows.len);
        try std.testing.expectEqualStrings("v2", q2026.rows[0].values[0].string_val);

        var exp = try db.query("EXPLAIN MATCH (f:IsoFact) AS OF '2026-01-01' RETURN f.val");
        defer exp.deinit();
        var saw_temporal_op = false;
        for (exp.rows) |row| {
            if (std.mem.indexOf(u8, row.values[0].string_val, "TemporalAsOfFilter") != null) {
                saw_temporal_op = true;
            }
        }
        try std.testing.expect(saw_temporal_op);
    }
}
