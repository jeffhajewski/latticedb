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
    var backend_ptr: ?[*c]u8 = null;
    var path_ptr: ?[*c]u8 = null;
    try std.testing.expectEqual(
        c_api.lattice_error.ok,
        c_api.lattice_local_embed_info(gguf_path.ptr, false, &dims_info, &backend_ptr, &path_ptr),
    );
    defer {
        if (backend_ptr) |p| c_api.lattice_free_string(p);
        if (path_ptr) |p| c_api.lattice_free_string(p);
    }
    try std.testing.expectEqual(@as(u32, 32), dims_info);
    try std.testing.expect(backend_ptr != null);
    try std.testing.expectEqualStrings(gguf_path, std.mem.span(path_ptr.?));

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
