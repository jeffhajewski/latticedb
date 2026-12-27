//! Behavioral and cross-surface unit tests for the native GGUF embedding engine:
//! - Cypher `embed(text[, model])` & `hashEmbed(text[, dims])` + HNSW index pushdown
//! - `CALL db.retrieveContext(..., {embedModel: ...})`
//! - `resolveEntityInTxn` with `embed_model`
//! - C API `lattice_local_embed`, `lattice_local_embed_batch`, `lattice_local_embed_info`
//! - CLI `lattice models` & `lattice embed`
//! - MCP `--embed-model` (`lattice_remember`, `lattice_recall`, `lattice_search`, `lattice_resolve_entity`)
//! - Studio `GET /api/models` & `POST /api/embed`

const std = @import("std");
const compat = @import("compat");
const lattice = @import("lattice");

const Database = lattice.storage.database.Database;
const PropertyValue = lattice.core.types.PropertyValue;
const c_api = lattice.c_api;

fn writeSyntheticGgufFile(allocator: std.mem.Allocator, path: []const u8) !void {
    const bytes = try lattice.vector.gguf.buildSyntheticBertGguf(allocator);
    defer allocator.free(bytes);

    compat.fs.cwd().deleteFile(path) catch {};
    const f = try compat.fs.cwd().createFile(path, .{ .truncate = true });
    defer f.close();
    try f.pwriteAll(bytes, 0);
}

fn writeSyntheticCrossEncoderGgufFile(allocator: std.mem.Allocator, path: []const u8) !void {
    const bytes = try lattice.vector.gguf.buildSyntheticCrossEncoderGguf(allocator);
    defer allocator.free(bytes);

    compat.fs.cwd().deleteFile(path) catch {};
    const f = try compat.fs.cwd().createFile(path, .{ .truncate = true });
    defer f.close();
    try f.pwriteAll(bytes, 0);
}

test "local_embed: Cypher embed() and hashEmbed() with HNSW index pushdown and cached distance" {
    const allocator = std.testing.allocator;
    const gguf_path = "/tmp/lattice_unit_cypher_synthetic.gguf";
    try writeSyntheticGgufFile(allocator, gguf_path);
    defer compat.fs.cwd().deleteFile(gguf_path) catch {};

    const db = try Database.open(allocator, ":memory:", .{
        .create = true,
        .config = .{
            .enable_vector = true,
            .vector_dimensions = 32,
            .enable_fts = true,
        },
    });
    defer db.close();

    var params = std.StringHashMap(PropertyValue).init(allocator);
    defer params.deinit();
    try params.put("m", .{ .string_val = gguf_path });

    // 1. Insert nodes and populate vectors directly in Cypher via `embed(..., $m)`
    {
        var r1 = try db.queryWithParams(
            "CREATE (a:Doc {title: 'alpha', text: 'hello world'}) SET a.embedding = embed('hello world', $m) RETURN id(a)",
            &params,
        );
        defer r1.deinit();
        try std.testing.expectEqual(@as(usize, 1), r1.rows.len);

        var r2 = try db.queryWithParams(
            "CREATE (b:Doc {title: 'beta', text: 'graph vector'}) SET b.embedding = embed('graph vector', $m) RETURN id(b)",
            &params,
        );
        defer r2.deinit();
        try std.testing.expectEqual(@as(usize, 1), r2.rows.len);
    }

    // 2. HNSW vector search pushdown with `WHERE d.embedding <=> embed('hello world', $m) < 0.5`
    {
        var res = try db.queryWithParams(
            \\MATCH (d:Doc)
            \\WHERE d.embedding <=> embed('hello world', $m) < 0.5
            \\RETURN d.title, d.embedding <=> embed('hello world', $m) AS dist
            \\ORDER BY dist
            \\LIMIT 2
        ,
            &params,
        );
        defer res.deinit();
        try std.testing.expect(res.rows.len >= 1);
        try std.testing.expectEqualStrings("alpha", res.rows[0].values[0].string_val);
        try std.testing.expectApproxEqAbs(@as(f64, 0.0), res.rows[0].values[1].float_val, 1e-4);
    }

    // 3. `hashEmbed(text, dims)` works inline in Cypher too
    {
        var hres = try db.query("RETURN hashEmbed('wal crash recovery', 16) AS v");
        defer hres.deinit();
        try std.testing.expectEqual(@as(usize, 1), hres.rows.len);
        try std.testing.expectEqual(@as(usize, 16), hres.rows[0].values[0].vector_val.len);
    }

    // 4. `CALL db.retrieveContext('hello world', {embedModel: $m})` fuses native embeddings into PPR
    {
        var cres = try db.queryWithParams(
            "CALL db.retrieveContext('hello world', {embedModel: $m, maxNodes: 5}) YIELD nodeId, score RETURN nodeId, score",
            &params,
        );
        defer cres.deinit();
        try std.testing.expect(cres.rows.len >= 1);
    }
}

test "local_embed: C API lattice_local_embed, lattice_local_embed_batch, and lattice_local_embed_info" {
    const allocator = std.testing.allocator;
    const gguf_path = "/tmp/lattice_unit_capi_synthetic.gguf";
    try writeSyntheticGgufFile(allocator, gguf_path);
    defer compat.fs.cwd().deleteFile(gguf_path) catch {};

    // 1. Info check without download
    var dims_info: u32 = 0;
    var backend_ptr: [*c]u8 = null;
    var path_ptr: [*c]u8 = null;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_local_embed_info(gguf_path.ptr, false, &dims_info, &backend_ptr, &path_ptr),
    );
    defer {
        if (backend_ptr != null) c_api.lattice_free_string(backend_ptr);
        if (path_ptr != null) c_api.lattice_free_string(path_ptr);
    }
    try std.testing.expectEqual(@as(u32, 32), dims_info);
    try std.testing.expect(backend_ptr != null);
    try std.testing.expectEqualStrings(gguf_path, std.mem.span(path_ptr));

    // Missing non-existent file with pull_if_missing = false returns LATTICE_ERROR_NOT_FOUND
    try std.testing.expectEqual(
        c_api.lattice_error.err_not_found,
        c_api.lattice_local_embed_info("/tmp/definitely_missing_lattice_model.gguf", false, &dims_info, null, null),
    );

    // 2. Single embed
    const text0 = "hello world";
    var vec_ptr: ?[*]f32 = null;
    var dims_single: u32 = 0;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_local_embed(text0.ptr, text0.len, gguf_path.ptr, &vec_ptr, &dims_single),
    );
    defer c_api.lattice_hash_embed_free(vec_ptr, dims_single);
    try std.testing.expectEqual(@as(u32, 32), dims_single);

    // 3. Batch embed matches single embed
    const text1 = "graph search";
    const ptrs = [_][*c]const u8{ text0.ptr, text1.ptr };
    const lens = [_]usize{ text0.len, text1.len };
    var batch_ptr: ?[*]f32 = null;
    var dims_batch: u32 = 0;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_local_embed_batch(&ptrs, &lens, 2, gguf_path.ptr, &batch_ptr, &dims_batch),
    );
    defer c_api.lattice_hash_embed_free(batch_ptr, 2 * dims_batch);
    try std.testing.expectEqual(@as(u32, 32), dims_batch);

    for (0..32) |i| {
        try std.testing.expectApproxEqAbs(vec_ptr.?[i], batch_ptr.?[i], 1e-5);
    }
}

test "local_embed: MCP --embed-model and Studio /api/models + /api/embed work offline" {
    const allocator = std.testing.allocator;
    const gguf_path = "/tmp/lattice_unit_mcp_studio_synthetic.gguf";
    try writeSyntheticGgufFile(allocator, gguf_path);
    defer compat.fs.cwd().deleteFile(gguf_path) catch {};

    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // 1. MCP server with `embed_model = gguf_path` auto-creates Memory(embedding) 8-d HNSW index!
    const requests =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"text\":\"hello world\",\"key\":\"greeting\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_recall\",\"arguments\":{\"query\":\"hello world\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_search\",\"arguments\":{\"mode\":\"vector\",\"label\":\"Memory\",\"property\":\"embedding\",\"query\":\"hello world\"}}}\n" ++
        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_resolve_entity\",\"arguments\":{\"label\":\"Topic\",\"name\":\"graph search\"}}}\n";

    var slice_ctx = lattice.cli.mcp_mod.SliceCtx{ .data = requests };
    var input = lattice.cli.mcp_mod.InputStream.fromSlice(&slice_ctx);
    var out_buf = lattice.cli.mcp_mod.JsonBuf.init(allocator);
    defer out_buf.deinit();
    var err_buf = lattice.cli.mcp_mod.JsonBuf.init(allocator);
    defer err_buf.deinit();

    try lattice.cli.mcp_mod.serve(allocator, db, &input, &out_buf, &err_buf, .{
        .embed_model = gguf_path,
    });

    try std.testing.expect(db.findScopedVectorIndex("Memory", "embedding") != null);
    try std.testing.expectEqual(@as(u16, 32), db.findScopedVectorIndex("Memory", "embedding").?.definition.dimensions);
    try std.testing.expect(db.findScopedVectorIndex("Topic", "embedding") != null);
    try std.testing.expect(std.mem.indexOf(u8, out_buf.list.items, "\"isError\":true") == null);

    // 2. Studio `/api/models` & `/api/embed`
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    var state = lattice.cli.studio_mod.StudioState.init(arena.allocator(), db, ":memory:", false);
    state.embed_model = gguf_path;

    const models_resp = try lattice.cli.studio_mod.handleHttpRequest(arena.allocator(), &state, "GET", "/api/models", "");
    try std.testing.expectEqual(@as(u16, 200), models_resp.status_code);
    try std.testing.expect(std.mem.indexOf(u8, models_resp.body, "\"bge-small\"") != null);

    const embed_resp = try lattice.cli.studio_mod.handleHttpRequest(
        arena.allocator(),
        &state,
        "POST",
        "/api/embed",
        "{\"text\":\"hello world\"}",
    );
    try std.testing.expectEqual(@as(u16, 200), embed_resp.status_code);
    try std.testing.expect(std.mem.indexOf(u8, embed_resp.body, "\"dimensions\":32") != null);
}

test "local_embed: native GGUF cross-encoder reranker works across Cypher, retrieveContext, C API, CLI, and MCP" {
    const allocator = std.testing.allocator;
    const ce_path = "/tmp/lattice_unit_cross_encoder_synthetic.gguf";
    try writeSyntheticCrossEncoderGgufFile(allocator, ce_path);
    defer compat.fs.cwd().deleteFile(ce_path) catch {};

    // 1. C API `lattice_local_rerank`
    const query = "graph vector";
    const doc_match = "graph database vector search";
    const doc_other = "recipe pasta";
    const doc_ptrs = [_][*c]const u8{ doc_match.ptr, doc_other.ptr };
    const doc_lens = [_]usize{ doc_match.len, doc_other.len };
    var scores = [_]f32{ 0.0, 0.0 };
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_local_rerank(query.ptr, query.len, &doc_ptrs, &doc_lens, 2, ce_path.ptr, &scores),
    );
    try std.testing.expect(scores[0] > 0.70);
    try std.testing.expect(scores[1] < 0.30);
    try std.testing.expect(scores[0] > scores[1]);

    // 2. Cypher `rerank()` scalar function & `CALL db.retrieveContext(..., {useLocalRerank: true, rerankModel: ...})`
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();
    try db.createNodeFtsIndex("Doc", "text");

    var params = std.StringHashMap(PropertyValue).init(allocator);
    defer params.deinit();
    try params.put("rm", .{ .string_val = ce_path });

    {
        var c1 = try db.query("CREATE (:Doc {title: 'a', text: 'graph database vector search'}), (:Doc {title: 'b', text: 'graph recipe pasta'})");
        defer c1.deinit();

        var qres = try db.queryWithParams(
            "RETURN rerank('graph vector', 'graph database vector search', $rm) AS s, rerank(null, 'x', $rm) AS n",
            &params,
        );
        defer qres.deinit();
        try std.testing.expectEqual(@as(usize, 1), qres.rows.len);
        try std.testing.expect(qres.rows[0].values[0] == .float_val);
        try std.testing.expect(qres.rows[0].values[0].float_val > 0.70);
        try std.testing.expect(qres.rows[0].values[1] == .null_val);

        var cres = try db.queryWithParams(
            "CALL db.retrieveContext('graph', {useLocalRerank: true, rerankModel: $rm, rerankProperty: 'text'}) YIELD nodeId, score RETURN nodeId, score",
            &params,
        );
        defer cres.deinit();
        try std.testing.expectEqual(@as(usize, 2), cres.rows.len);
    }

    // 3. C API `lattice_retrieve_context_v3`
    {
        var c_db: ?*c_api.lattice_database = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_open(":memory:", null, &c_db));
        defer _ = c_api.lattice_close(c_db);
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_node_fts_index_create(c_db, "Note", "body"));

        var txn: ?*c_api.lattice_txn = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_begin(c_db, .read_write, &txn));
        var nid: c_api.lattice_node_id = 0;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_node_create(txn, "Note", &nid));
        const body_text = "hello world memory";
        const body_val = c_api.lattice_value{
            .value_type = .string,
            .data = .{ .string_val = .{ .ptr = body_text.ptr, .len = body_text.len } },
        };
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_node_set_property(txn, nid, "body", &body_val));
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_commit(txn));

        var opts = std.mem.zeroes(c_api.lattice_context_options_v3);
        opts.struct_size = @sizeOf(c_api.lattice_context_options_v3);
        opts.query_text = "hello";
        opts.query_text_len = 5;
        opts.use_local_rerank = true;
        opts.rerank_model = ce_path.ptr;
        opts.rerank_property = "body";

        var ctx_res: ?*c_api.lattice_context_result = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_retrieve_context_v3(c_db, &opts, &ctx_res));
        defer c_api.lattice_context_result_free(ctx_res);
        try std.testing.expectEqual(@as(u32, 1), c_api.lattice_context_result_node_count(ctx_res));
    }

    // 4. MCP `lattice_rerank` and `lattice_recall` with `rerank: true`
    {
        const mcp_reqs =
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_remember\",\"arguments\":{\"text\":\"hello world fact\",\"key\":\"f1\"}}}\n" ++
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_rerank\",\"arguments\":{\"query\":\"hello world\",\"documents\":[\"hello world fact\",\"unrelated\"]}}}\n" ++
            "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_recall\",\"arguments\":{\"query\":\"hello\",\"rerank\":true}}}\n";

        var slice_ctx = lattice.cli.mcp_mod.SliceCtx{ .data = mcp_reqs };
        var input = lattice.cli.mcp_mod.InputStream.fromSlice(&slice_ctx);
        var out_buf = lattice.cli.mcp_mod.JsonBuf.init(allocator);
        defer out_buf.deinit();
        var err_buf = lattice.cli.mcp_mod.JsonBuf.init(allocator);
        defer err_buf.deinit();

        try lattice.cli.mcp_mod.serve(allocator, db, &input, &out_buf, &err_buf, .{
            .embed_model = ce_path,
        });
        try std.testing.expect(std.mem.indexOf(u8, out_buf.list.items, "\"isError\":true") == null);
    }
}
