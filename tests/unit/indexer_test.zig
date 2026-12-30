//! Unit tests for the incremental directory, codebase, and Markdown graph indexer.

const std = @import("std");
const lattice = @import("lattice");
const compat = @import("compat");

const Database = lattice.storage.database.Database;
const c_api = lattice.c_api;

fn writeTestFile(path: []const u8, content: []const u8) !void {
    const file = try compat.fs.cwd().createFile(path, .{ .truncate = true });
    defer file.close();
    try file.deprecatedWriter().writeAll(content);
}

test "indexer: incrementally indexes Markdown vault + Zig repo, links symbols, embeds sections, and prunes deletions" {
    const allocator = std.testing.allocator;
    const root = "/tmp/lattice_unit_indexer_repo";
    compat.fs.cwd().deleteTree(root) catch {};
    defer compat.fs.cwd().deleteTree(root) catch {};

    try compat.fs.cwd().makePath(root ++ "/docs");
    try compat.fs.cwd().makePath(root ++ "/src");

    const gguf_path = "/tmp/lattice_unit_indexer_bert.gguf";
    const gguf_bytes = try lattice.vector.gguf.buildSyntheticBertGguf(allocator);
    defer allocator.free(gguf_bytes);
    try writeTestFile(gguf_path, gguf_bytes);
    defer compat.fs.cwd().deleteFile(gguf_path) catch {};

    try writeTestFile(root ++ "/.gitignore", "ignored.md\nscratch/\n");
    try writeTestFile(root ++ "/ignored.md", "# Should Not Be Indexed\n");

    try writeTestFile(root ++ "/docs/architecture.md",
        \\---
        \\title: Storage Architecture
        \\tags: [storage, wal]
        \\---
        \\# Overview
        \\LatticeDB coordinates durability through `WalManager` and [[recovery]].
        \\
        \\## Write Path
        \\See [WAL Source](../src/wal.zig) for frame checksums and graph database vector search.
        \\
    );
    try writeTestFile(root ++ "/docs/recovery.md",
        \\# Crash Recovery
        \\ARIES redo replays committed frames from the last checkpoint.
        \\
    );
    try writeTestFile(root ++ "/src/wal.zig",
        \\const page = @import("page.zig");
        \\
        \\pub const WalManager = struct {
        \\    frame_size: u32,
        \\};
        \\
        \\pub fn replayLog(start_lsn: u64) void {
        \\    _ = start_lsn;
        \\}
        \\
    );
    try writeTestFile(root ++ "/src/page.zig",
        \\pub const PageHeader = struct {
        \\    lsn: u64,
        \\};
        \\
    );

    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // 1. Initial index pass with native local GGUF embeddings
    const st1 = try db.indexDirectory(allocator, root, .{
        .use_local_embed = true,
        .embed_model = gguf_path,
    });
    try std.testing.expectEqual(@as(u64, 4), st1.files_added);
    try std.testing.expectEqual(@as(u64, 0), st1.files_updated);
    try std.testing.expectEqual(@as(u64, 0), st1.files_unchanged);
    try std.testing.expect(st1.sections_created >= 5);
    try std.testing.expectEqual(@as(u64, 3), st1.symbols_created);
    try std.testing.expect(st1.links_created >= 4); // [[recovery]], ../src/wal.zig, @import("page.zig"), `WalManager`
    try std.testing.expectEqual(st1.sections_created, st1.embeddings_computed);

    // Verify graph edges: WikiLink + Markdown link -> :LINKS_TO, @import -> :IMPORTS, backtick -> :MENTIONS
    {
        var links_q = try db.query(
            "MATCH (a:Document {path: 'docs/architecture.md'})-[:LINKS_TO]->(b:Document) RETURN b.path ORDER BY b.path",
        );
        defer links_q.deinit();
        try std.testing.expectEqual(@as(usize, 2), links_q.rows.len);
        try std.testing.expectEqualStrings("docs/recovery.md", links_q.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("src/wal.zig", links_q.rows[1].values[0].string_val);

        var imp_q = try db.query(
            "MATCH (a:Document {path: 'src/wal.zig'})-[:IMPORTS]->(b:Document) RETURN b.path",
        );
        defer imp_q.deinit();
        try std.testing.expectEqual(@as(usize, 1), imp_q.rows.len);
        try std.testing.expectEqualStrings("src/page.zig", imp_q.rows[0].values[0].string_val);

        var men_q = try db.query(
            "MATCH (:Document {path: 'docs/architecture.md'})-[:HAS_SECTION]->(:Section)-[:MENTIONS]->(s:Symbol) RETURN s.name",
        );
        defer men_q.deinit();
        try std.testing.expectEqual(@as(usize, 1), men_q.rows.len);
        try std.testing.expectEqualStrings("WalManager", men_q.rows[0].values[0].string_val);

        // Verify Document.content, Section.text, and Symbol.body share one content-addressed blob!
        var span_q = try db.query(
            "MATCH (d:Document {path: 'src/wal.zig'})-[:HAS_SECTION]->(sec:Section), (d)-[:DEFINES]->(sym:Symbol {name: 'WalManager'}) " ++
                "RETURN d.content, sec.text, sym.body, text(sym.body) ORDER BY sec.ordinal LIMIT 1",
        );
        defer span_q.deinit();
        try std.testing.expectEqual(@as(usize, 1), span_q.rows.len);
        const doc_sp = span_q.rows[0].values[0].span_val;
        const sec_sp = span_q.rows[0].values[1].span_val;
        const sym_sp = span_q.rows[0].values[2].span_val;
        try std.testing.expectEqual(doc_sp.blob_id, sec_sp.blob_id);
        try std.testing.expectEqual(doc_sp.blob_id, sym_sp.blob_id);
        try std.testing.expect(std.mem.indexOf(u8, span_q.rows[0].values[3].string_val, "frame_size: u32") != null);
    }

    // Verify hybrid retrieveContext over the indexed repo graph (hydrating finalist UTF-8 spans)!
    {
        var ctx = try db.retrieveContext(allocator, .{
            .query_text = "graph database vector search",
            .fts_label = "Section",
            .fts_property = "text",
            .vector_label = "Section",
            .vector_property = "embedding",
            .use_local_embed = true,
            .embed_model = gguf_path,
            .max_hops = 2,
            .max_nodes = 10,
        });
        defer ctx.deinit();
        try std.testing.expect(ctx.nodes.len >= 2);
        try std.testing.expect(std.mem.indexOf(u8, ctx.rendered_text, "graph database vector search") != null);
    }

    // 2. Second pass with zero file modifications -> 100% O(1) SHA-256 skip!
    const st2 = try db.indexDirectory(allocator, root, .{
        .use_local_embed = true,
        .embed_model = gguf_path,
    });
    try std.testing.expectEqual(@as(u64, 0), st2.files_added);
    try std.testing.expectEqual(@as(u64, 0), st2.files_updated);
    try std.testing.expectEqual(@as(u64, 4), st2.files_unchanged);
    try std.testing.expectEqual(@as(u64, 0), st2.embeddings_computed);

    // 3. Modify `docs/recovery.md` -> updates in place AND preserves incoming `:LINKS_TO` from untouched `docs/architecture.md`!
    try writeTestFile(root ++ "/docs/recovery.md",
        \\# Crash Recovery v2
        \\Updated redo and undo phases with fuzzy checkpointing.
        \\
    );
    const st3 = try db.indexDirectory(allocator, root, .{
        .use_local_embed = true,
        .embed_model = gguf_path,
    });
    try std.testing.expectEqual(@as(u64, 1), st3.files_updated);
    try std.testing.expectEqual(@as(u64, 3), st3.files_unchanged);
    {
        var incoming_q = try db.query(
            "MATCH (a:Document {path: 'docs/architecture.md'})-[:LINKS_TO]->(b:Document {path: 'docs/recovery.md'}) RETURN b.title",
        );
        defer incoming_q.deinit();
        try std.testing.expectEqual(@as(usize, 1), incoming_q.rows.len);
        try std.testing.expectEqualStrings("Crash Recovery v2", incoming_q.rows[0].values[0].string_val);
    }

    // 4. Delete `src/page.zig` -> automatically pruned!
    try compat.fs.cwd().deleteFile(root ++ "/src/page.zig");
    const st4 = try db.indexDirectory(allocator, root, .{
        .use_local_embed = true,
        .embed_model = gguf_path,
    });
    try std.testing.expectEqual(@as(u64, 1), st4.files_deleted);
    try std.testing.expectEqual(@as(u64, 3), st4.files_unchanged);
    {
        var gone_q = try db.query("MATCH (d:Document {path: 'src/page.zig'}) RETURN d");
        defer gone_q.deinit();
        try std.testing.expectEqual(@as(usize, 0), gone_q.rows.len);
    }

    // 5. C API `lattice_index_directory` & MCP `lattice_index_directory`
    {
        var c_db: ?*c_api.lattice_database = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_open(":memory:", null, &c_db));
        defer _ = c_api.lattice_close(c_db);

        var c_opts = c_api.lattice_index_options{
            .use_hash_embed = true,
            .hash_embed_dims = 64,
        };
        var c_stats = c_api.lattice_index_stats{};
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_index_directory(c_db, root, &c_opts, &c_stats),
        );
        try std.testing.expectEqual(@as(u64, 3), c_stats.files_added);
        try std.testing.expect(c_stats.embeddings_computed >= 3);
    }
    {
        const mcp_db = try Database.open(allocator, ":memory:", .{ .create = true });
        defer mcp_db.close();

        const req = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"lattice_index_directory\",\"arguments\":{\"dir\":\"" ++ root ++ "\",\"use_hash_embed\":true}}}\n";
        var slice_ctx = lattice.cli.mcp_mod.SliceCtx{ .data = req };
        var input = lattice.cli.mcp_mod.InputStream.fromSlice(&slice_ctx);
        var out_buf = lattice.cli.mcp_mod.JsonBuf.init(allocator);
        defer out_buf.deinit();
        var err_buf = lattice.cli.mcp_mod.JsonBuf.init(allocator);
        defer err_buf.deinit();

        try lattice.cli.mcp_mod.serve(allocator, mcp_db, &input, &out_buf, &err_buf, .{});
        try std.testing.expect(std.mem.indexOf(u8, out_buf.list.items, "\"isError\":false") != null);
        try std.testing.expect(std.mem.indexOf(u8, out_buf.list.items, "\\\"files_added\\\":3") != null);
    }
}
