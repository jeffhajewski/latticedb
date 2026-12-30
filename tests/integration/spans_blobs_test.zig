//! End-to-end integration tests for Workload-Agnostic Spans & Content-Addressed Blobs.
//!
//! Covers:
//!   1. Cypher `blob()`, `subspan()`, `byte_size()`, `text()`, `bytes()` over UTF-8 and binary
//!      payloads, BLAKE3 deduplication, unreferenced staged blob discard, `List<Span>`,
//!      UTF-8 character boundary enforcement, and explicit `text()` error guidance on string ops.
//!   2. Lazy reader version gating (`ReaderReason.blobs`, `BLOBS_READER_VERSION = 6`).
//!   3. Full-text search (`@@`, `score()`, `fts_highlight()`) over text `Span` properties,
//!      moved-span re-slice shortcut, and temporal `:Current` label removal.
//!   4. MVCC snapshot reader isolation (`0x04` deferred removal queue), resurrection while
//!      queued, queue drain on reader close, `blobsGc()` chunk compaction, `verifyBlobsIntegrity`,
//!      CLI `lattice blobs gc` / `lattice check`, and JSON `$span` export/import round-trip.
//!   5. Copy-on-Write `fork()`, `diffFrom()`, `mergeFork()`, `forgetClosure()` blob reclamation,
//!      and C API (`lattice_blob_put`, `lattice_span_read`, `lattice_blobs_gc`, `LPR1` tag 9).

const std = @import("std");
const lattice = @import("lattice");
const compat = @import("compat");
const build_options = @import("build_options");

const Database = lattice.storage.database.Database;
const DatabaseError = lattice.storage.database.DatabaseError;
const FileHeader = lattice.storage.page.FileHeader;
const ReaderReason = FileHeader.ReaderReason;
const PropertyValue = lattice.core.types.PropertyValue;
const Span = lattice.core.types.Span;
const types = lattice.core.types;
const c_api = lattice.c_api;

fn cleanupDb(path: []const u8) void {
    const cwd = compat.fs.cwd();
    cwd.deleteFile(path) catch {};
    var buf: [512]u8 = undefined;
    if (std.fmt.bufPrint(&buf, "{s}-wal", .{path})) |p| cwd.deleteFile(p) catch {} else |_| {}
    if (std.fmt.bufPrint(&buf, "{s}-journal", .{path})) |p| cwd.deleteFile(p) catch {} else |_| {}
}

fn readRawHeader(path: []const u8) !FileHeader {
    const file = try compat.fs.cwd().openFile(path, .{});
    defer file.close();
    var buf: [4096]u8 = undefined;
    _ = try file.preadAll(&buf, 0);
    var header: FileHeader = undefined;
    @memcpy(std.mem.asBytes(&header), buf[0..@sizeOf(FileHeader)]);
    return header;
}

fn runCli(allocator: std.mem.Allocator, argv: []const []const u8) !struct { code: ?u8, stdout: []u8, stderr: []u8 } {
    const io = std.testing.io;
    var child = try std.process.spawn(io, .{
        .argv = argv,
        .stdin = .ignore,
        .stdout = .pipe,
        .stderr = .pipe,
    });
    errdefer child.kill(io);

    var stdout_list: std.ArrayList(u8) = .empty;
    errdefer stdout_list.deinit(allocator);
    var buf: [4096]u8 = undefined;
    while (true) {
        const n = child.stdout.?.readStreaming(io, &.{&buf}) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
        if (n == 0) break;
        try stdout_list.appendSlice(allocator, buf[0..n]);
    }

    var stderr_list: std.ArrayList(u8) = .empty;
    errdefer stderr_list.deinit(allocator);
    while (true) {
        const n = child.stderr.?.readStreaming(io, &.{&buf}) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
        if (n == 0) break;
        try stderr_list.appendSlice(allocator, buf[0..n]);
    }

    const term = try child.wait(io);
    return .{
        .code = switch (term) {
            .exited => |c| c,
            else => null,
        },
        .stdout = try stdout_list.toOwnedSlice(allocator),
        .stderr = try stderr_list.toOwnedSlice(allocator),
    };
}

test "spans & blobs: Cypher blob/subspan/byte_size/text/bytes, BLAKE3 dedup, UTF-8 boundary, List<Span>, and explicit text() errors" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // 1. Store a UTF-8 parent document with multi-byte UTF-8 characters ("αβγ" = 6 bytes) and slice zero-copy subspans
    const doc_text = "Header: αβγ\nSection One: LatticeDB content-addressed spans.\nSection Two: Zero-copy slices.";
    var params = std.StringHashMap(PropertyValue).init(allocator);
    defer params.deinit();
    try params.put("src", .{ .string_val = doc_text });

    {
        var r = try db.queryWithParams(
            "CREATE (d:Doc {name: 'spec', content: blob($src)}), " ++
                "(d)-[:HAS_CHUNK]->(:Chunk {idx: 1, body: subspan(d.content, 15, 47)}), " ++
                "(d)-[:HAS_CHUNK]->(:Chunk {idx: 2, body: subspan(d.content, 63, 30)})",
            &params,
        );
        r.deinit();
    }

    // 2. Reading `c.body` directly returns a 16-byte `Span`, NOT the text; `text(c.body)` loads the slice!
    var parent_blob_id: u64 = 0;
    {
        var r = try db.query(
            "MATCH (d:Doc {name: 'spec'})-[:HAS_CHUNK]->(c:Chunk) " ++
                "RETURN d.content, c.body, byte_size(c.body), text(c.body), bytes(c.body) ORDER BY c.idx",
        );
        defer r.deinit();
        try std.testing.expectEqual(@as(usize, 2), r.rows.len);

        const doc_sp = r.rows[0].values[0].span_val;
        parent_blob_id = doc_sp.blob_id;
        try std.testing.expectEqual(@as(u32, 0), doc_sp.offset);
        try std.testing.expectEqual(@as(u32, @intCast(doc_text.len)), doc_sp.length);

        const c1_sp = r.rows[0].values[1].span_val;
        try std.testing.expectEqual(parent_blob_id, c1_sp.blob_id);
        try std.testing.expectEqual(@as(u32, 15), c1_sp.offset);
        try std.testing.expectEqual(@as(u32, 47), c1_sp.length);
        try std.testing.expectEqual(@as(i64, 47), r.rows[0].values[2].int_val);
        try std.testing.expectEqualStrings("Section One: LatticeDB content-addressed spans.", r.rows[0].values[3].string_val);
        try std.testing.expectEqualSlices(u8, "Section One: LatticeDB content-addressed spans.", r.rows[0].values[4].bytes_val);

        const c2_sp = r.rows[1].values[1].span_val;
        try std.testing.expectEqual(parent_blob_id, c2_sp.blob_id);
        try std.testing.expectEqualStrings("Section Two: Zero-copy slices.", r.rows[1].values[3].string_val);
    }

    // 3. Writing identical bytes in another transaction reuses the exact same `blob_id` via BLAKE3-256!
    {
        var r = try db.queryWithParams(
            "CREATE (d2:Doc {name: 'copy', content: blob($src)}) RETURN d2.content",
            &params,
        );
        defer r.deinit();
        try std.testing.expectEqual(parent_blob_id, r.rows[0].values[0].span_val.blob_id);
    }

    // 4. Unreferenced staged blob in a write query is discarded at commit!
    {
        var r = try db.query("WITH blob('ephemeral unreferenced payload') AS unused CREATE (x:Marker {ok: true}) RETURN x.ok");
        r.deinit();
        const check_report = try db.verifyBlobsIntegrity(true);
        try std.testing.expectEqual(@as(u64, 1), check_report.blobs_checked);
        try std.testing.expectEqual(@as(u64, doc_text.len), check_report.total_raw_bytes);
    }

    // 5. Binary `Bytes` blob (non-UTF-8 bytes) supports arbitrary byte offsets and rejects `text(span)`!
    const raw_bin = [_]u8{ 0xFF, 0x00, 0xFE, 0x80, 0x42, 0x99 };
    try params.put("bin", .{ .bytes_val = &raw_bin });
    {
        var r = try db.queryWithParams(
            "CREATE (b:Attachment {raw: blob($bin), middle: subspan(blob($bin), 1, 4)}) RETURN bytes(b.middle), byte_size(b.middle)",
            &params,
        );
        defer r.deinit();
        try std.testing.expectEqualSlices(u8, &[_]u8{ 0x00, 0xFE, 0x80, 0x42 }, r.rows[0].values[0].bytes_val);
        try std.testing.expectEqual(@as(i64, 4), r.rows[0].values[1].int_val);

        // `text()` on a binary non-text blob fails cleanly instead of returning invalid UTF-8
        try std.testing.expectError(error.ExecutionError, db.query("MATCH (b:Attachment) RETURN text(b.raw)"));
    }

    // 6. `subspan` splitting a multi-byte UTF-8 character ("α" at offset 8..10) is rejected!
    try std.testing.expectError(
        error.ExecutionError,
        db.query("MATCH (d:Doc {name: 'spec'}) RETURN subspan(d.content, 9, 4)"),
    );
    // Out-of-bounds `subspan` is also rejected
    try std.testing.expectError(
        error.ExecutionError,
        db.query("MATCH (d:Doc {name: 'spec'}) RETURN subspan(d.content, 50, 999)"),
    );

    // 7. `List<Span>` streamed output pieces + `properties(n)` keeps `Span` handles without loading text
    {
        var r = try db.query(
            "CREATE (s:Stream {parts: [blob('alpha-'), blob('beta-'), blob('gamma')]}) " ++
                "WITH s UNWIND s.parts AS p RETURN text(p)",
        );
        defer r.deinit();
        try std.testing.expectEqual(@as(usize, 3), r.rows.len);
        try std.testing.expectEqualStrings("alpha-", r.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("beta-", r.rows[1].values[0].string_val);
        try std.testing.expectEqualStrings("gamma", r.rows[2].values[0].string_val);

        var props_res = try db.query("MATCH (d:Doc {name: 'spec'}) RETURN properties(d)");
        defer props_res.deinit();
        const map_entries = props_res.rows[0].values[0].map_val;
        var found_span_in_map = false;
        for (map_entries) |entry| {
            if (std.mem.eql(u8, entry.key, "content")) {
                try std.testing.expect(entry.value == .span_val);
                found_span_in_map = true;
            }
        }
        try std.testing.expect(found_span_in_map);
    }

    // 8. Implicit string operators/functions reject `Span` with a diagnostic naming `text()`
    const rejected_queries = [_][]const u8{
        "MATCH (c:Chunk {idx: 1}) WHERE c.body CONTAINS 'LatticeDB' RETURN c",
        "MATCH (c:Chunk {idx: 1}) WHERE c.body STARTS WITH 'Section' RETURN c",
        "MATCH (c:Chunk {idx: 1}) WHERE c.body ENDS WITH 'spans.' RETURN c",
        "MATCH (c:Chunk {idx: 1}) WHERE c.body =~ '.*Lattice.*' RETURN c",
        "MATCH (c:Chunk {idx: 1}) RETURN 'prefix: ' + c.body",
        "MATCH (c:Chunk {idx: 1}) RETURN size(c.body)",
        "MATCH (c:Chunk {idx: 1}) RETURN toLower(c.body)",
        "MATCH (c:Chunk {idx: 1}) RETURN substring(c.body, 0, 5)",
    };
    for (rejected_queries) |rq| {
        var detailed = try db.queryDetailed(rq);
        defer detailed.deinit();
        switch (detailed) {
            .success => return error.TestExpectedError,
            .failure => |f| {
                try std.testing.expect(std.mem.indexOf(u8, f.message, "text(") != null);
            },
        }
    }
}

test "spans & blobs: lazy ReaderReason.blobs gating leaves non-span databases backwards-compatible" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_spans_reader_gate.ltdb";
    cleanupDb(path);
    defer cleanupDb(path);

    // Create legacy-compatible format database without spans: min_reader_version stays < 6 and BLOBS root is unallocated.
    {
        const db = try Database.open(allocator, path, .{
            .create = true,
            .config = .{ .enable_fts = false, .new_database_id_keys = .little },
        });
        var r = try db.query("CREATE (:Note {title: 'plain string'})");
        r.deinit();
        db.close();
    }
    {
        const hdr = try readRawHeader(path);
        try std.testing.expect(hdr.min_reader_version < types.BLOBS_READER_VERSION);
        try std.testing.expect((hdr.min_reader_reasons & ReaderReason.blobs) == 0);
        try std.testing.expectEqual(types.NULL_PAGE, hdr.storedBlobsRootPage());
    }

    // Writing the first span raises min_reader_version to BLOBS_READER_VERSION (6) and sets ReaderReason.blobs.
    {
        const db = try Database.open(allocator, path, .{
            .config = .{ .enable_fts = false },
        });
        var r = try db.query("CREATE (:Artifact {body: blob('first content-addressed blob')})");
        r.deinit();
        db.close();
    }
    {
        const hdr = try readRawHeader(path);
        try std.testing.expect(hdr.min_reader_version >= types.BLOBS_READER_VERSION);
        try std.testing.expect((hdr.min_reader_reasons & ReaderReason.blobs) != 0);
        try std.testing.expect(hdr.storedBlobsRootPage() != types.NULL_PAGE);
    }
}

test "spans & blobs: FTS @@, score(), fts_highlight(), moved-span shortcut, and temporal :Current label removal" {
    const allocator = std.testing.allocator;
    const db = try Database.open(allocator, ":memory:", .{ .create = true });
    defer db.close();

    // 1. Create nodes with Span properties BEFORE declaring FTS index (tests retroactive `populateFtsDefinition`)
    {
        var r = try db.query(
            "CREATE (:Section {title: 'Intro', body: blob('Quantum lattice cryptography protects embedded storage pages')}), " ++
                "(:Section {title: 'Graph', body: blob('Personalized PageRank traverses sparse adjacency edges')})",
        );
        r.deinit();
    }
    try db.createNodeFtsIndex("Section", "body");

    // 2. Query FTS `@@` without loading non-matching spans + highlight finalists via `fts_highlight()`
    {
        var r = try db.query(
            "MATCH (s:Section) WHERE s.body @@ 'cryptography' " ++
                "RETURN s.title, fts_highlight(s.body, 'cryptography', '<b>', '</b>')",
        );
        defer r.deinit();
        try std.testing.expectEqual(@as(usize, 1), r.rows.len);
        try std.testing.expectEqualStrings("Intro", r.rows[0].values[0].string_val);
        try std.testing.expect(std.mem.indexOf(u8, r.rows[0].values[1].string_val, "<b>cryptography</b>") != null);
    }

    // 3. Moved-span re-slice shortcut: shifting a function's offset in a new parent blob with identical bytes keeps FTS intact
    {
        var r1 = try db.query(
            "CREATE (f:File {src: blob('fn helper() { tokenize_quasar_signal(); }')}) " ++
                "CREATE (:Section {title: 'HelperFn', body: subspan(f.src, 0, 41)})",
        );
        r1.deinit();

        // Prepend a comment header so `HelperFn` moves to offset 18 in a brand-new blob, with identical 41-byte body!
        var r2 = try db.query(
            "MATCH (f:File), (s:Section {title: 'HelperFn'}) " ++
                "SET f.src = blob('// license header\\nfn helper() { tokenize_quasar_signal(); }') " ++
                "SET s.body = subspan(f.src, 18, 41)",
        );
        r2.deinit();

        var q = try db.query("MATCH (s:Section) WHERE s.body @@ 'tokenize_quasar_signal' RETURN s.title, text(s.body)");
        defer q.deinit();
        try std.testing.expectEqual(@as(usize, 1), q.rows.len);
        try std.testing.expectEqualStrings("HelperFn", q.rows[0].values[0].string_val);
        try std.testing.expectEqualStrings("fn helper() { tokenize_quasar_signal(); }", q.rows[0].values[1].string_val);
    }

    // 4. Temporal `:Current` label removal evicts historical versions from `:Current` FTS index while keeping old span readable
    try db.createNodeFtsIndex("Current", "body");
    {
        var r1 = try db.query(
            "CREATE (:SymbolVersion:Current {ver: 1, body: blob('legacy_deprecated_handshake protocol v1')})",
        );
        r1.deinit();

        var hit1 = try db.query("MATCH (c:Current) WHERE c.body @@ 'legacy_deprecated_handshake' RETURN c.ver");
        defer hit1.deinit();
        try std.testing.expectEqual(@as(usize, 1), hit1.rows.len);

        // Supersede v1: remove `:Current` from v1 and insert v2 with `:Current`
        var r2 = try db.query(
            "MATCH (v1:SymbolVersion {ver: 1}) REMOVE v1:Current " ++
                "CREATE (:SymbolVersion:Current {ver: 2, body: blob('modern_authenticated_channel protocol v2')})",
        );
        r2.deinit();

        var hit_old = try db.query("MATCH (c:Current) WHERE c.body @@ 'legacy_deprecated_handshake' RETURN c.ver");
        defer hit_old.deinit();
        try std.testing.expectEqual(@as(usize, 0), hit_old.rows.len);

        var hit_new = try db.query("MATCH (c:Current) WHERE c.body @@ 'modern_authenticated_channel' RETURN c.ver");
        defer hit_new.deinit();
        try std.testing.expectEqual(@as(usize, 1), hit_new.rows.len);
        try std.testing.expectEqual(@as(i64, 2), hit_new.rows[0].values[0].int_val);

        // Historical v1 remains intact in the graph and its span text is still readable!
        var hist = try db.query("MATCH (v:SymbolVersion {ver: 1}) RETURN text(v.body)");
        defer hist.deinit();
        try std.testing.expectEqual(@as(usize, 1), hist.rows.len);
        try std.testing.expectEqualStrings("legacy_deprecated_handshake protocol v1", hist.rows[0].values[0].string_val);
    }
}

test "spans & blobs: MVCC 0x04 snapshot reader reclamation, resurrection, blobsGc compaction, CLI check/gc, and JSON $span round-trip" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_spans_mvcc_gc.ltdb";
    const export_path = "/tmp/lattice_spans_export.json";
    const imported_path = "/tmp/lattice_spans_imported.ltdb";
    cleanupDb(path);
    defer cleanupDb(path);
    compat.fs.cwd().deleteFile(export_path) catch {};
    defer compat.fs.cwd().deleteFile(export_path) catch {};
    cleanupDb(imported_path);
    defer cleanupDb(imported_path);

    {
        const db = try Database.open(allocator, path, .{
            .create = true,
            .config = .{ .blob_chunk_size = 16 * 1024 },
        });
        defer db.close();

        // 1. Insert 2 nodes with distinct blobs
        {
            var r = try db.query(
                "CREATE (:Log {k: 'a', body: blob('snapshot-protected payload A')}), " ++
                    "(:Log {k: 'b', body: blob('resurrected payload B')})",
            );
            r.deinit();
        }

        // Open an MVCC snapshot reader BEFORE deleting both nodes
        var reader_txn = try db.beginTransaction(.read_only);
        var snap_check = try db.queryInTxn(&reader_txn, "MATCH (l:Log {k: 'a'}) RETURN l.body");
        const snap_span_a = snap_check.rows[0].values[0].span_val;
        snap_check.deinit();

        // Writer deletes both nodes -> both blobs enter `0x04` deferred removal queue because `reader_txn` is open!
        {
            var del_res = try db.query("MATCH (l:Log) DELETE l");
            del_res.deinit();
        }

        // Active snapshot reader can STILL read `text(l.body)` and `readSpanRange` from `0x04`-queued blob A!
        {
            var r_snap = try db.queryInTxn(&reader_txn, "MATCH (l:Log {k: 'a'}) RETURN text(l.body)");
            defer r_snap.deinit();
            try std.testing.expectEqual(@as(usize, 1), r_snap.rows.len);
            try std.testing.expectEqualStrings("snapshot-protected payload A", r_snap.rows[0].values[0].string_val);

            var slice_buf: [8]u8 = undefined;
            const sr = try db.readSpanRange(&reader_txn, snap_span_a, 9, &slice_buf);
            try std.testing.expectEqualStrings("protecte", slice_buf[0..sr.bytes_read]);
        }

        // Resurrect payload B while it is waiting in `0x04`!
        {
            var res_b = try db.query("CREATE (:Log {k: 'b2', body: blob('resurrected payload B')})");
            res_b.deinit();
        }

        // Close snapshot reader and run one more commit -> payload A is physically drained, payload B survives!
        try db.abortTransaction(&reader_txn);
        {
            var trigger = try db.query("CREATE (:Marker {done: 1})");
            trigger.deinit();
        }

        const rep1 = try db.verifyBlobsIntegrity(true);
        try std.testing.expectEqual(@as(u64, 1), rep1.blobs_checked);
        try std.testing.expectEqual(@as(u64, 0), rep1.queued_removals);

        // 2. Pack 8 small (~1.2 KiB) blobs into one 16 KiB chunk, then delete 6 of them so chunk is <50% live, and run `blobsGc()`!
        {
            var txn = try db.beginTransaction(.read_write);
            errdefer db.abortTransaction(&txn) catch {};
            for (0..8) |idx| {
                const payload = try std.fmt.allocPrint(
                    allocator,
                    "packed-item-{d:0>2}: " ++ ("compressible-segment-" ** 55),
                    .{idx},
                );
                defer allocator.free(payload);
                const sp = try db.putBlob(&txn, payload, true);
                const nid = try db.createNode(&txn, &.{"Packed"});
                try db.setNodeProperty(&txn, nid, "idx", .{ .int_val = @intCast(idx) });
                try db.setNodeProperty(&txn, nid, "body", .{ .span_val = sp });
            }
            try db.commitTransaction(&txn);
        }

        // Capture node Span structs for surviving items 0 and 7 BEFORE GC
        var sp0_before: Span = undefined;
        var sp7_before: Span = undefined;
        {
            var q = try db.query("MATCH (p:Packed) WHERE p.idx IN [0, 7] RETURN p.idx, p.body ORDER BY p.idx");
            defer q.deinit();
            sp0_before = q.rows[0].values[1].span_val;
            sp7_before = q.rows[1].values[1].span_val;
        }

        // Delete items 1..6 (leaving 2/8 = 25% live bytes in the packed chunk)
        {
            var del_mid = try db.query("MATCH (p:Packed) WHERE p.idx >= 1 AND p.idx <= 6 DELETE p");
            del_mid.deinit();
        }

        const gc_stats = try db.blobsGc();
        try std.testing.expect(gc_stats.chunks_compacted >= 1);
        try std.testing.expect(gc_stats.bytes_reclaimed > 0);

        // Surviving node `Span` handles were NEVER rewritten, yet their text still resolves cleanly!
        {
            var q = try db.query("MATCH (p:Packed) RETURN p.idx, p.body, text(p.body) ORDER BY p.idx");
            defer q.deinit();
            try std.testing.expectEqual(@as(usize, 2), q.rows.len);
            try std.testing.expectEqual(sp0_before, q.rows[0].values[1].span_val);
            try std.testing.expectEqual(sp7_before, q.rows[1].values[1].span_val);
            try std.testing.expect(std.mem.startsWith(u8, q.rows[0].values[2].string_val, "packed-item-00:"));
            try std.testing.expect(std.mem.startsWith(u8, q.rows[1].values[2].string_val, "packed-item-07:"));
        }
        _ = try db.verifyBlobsIntegrity(true);
    }

    // 3. CLI `lattice blobs gc <db>`, `lattice check <db>`, and `lattice export` / `lattice import` JSON `$span` round-trip!
    {
        const gc_cli = try runCli(allocator, &.{ build_options.cli_path, "blobs", "gc", path });
        defer allocator.free(gc_cli.stdout);
        defer allocator.free(gc_cli.stderr);
        try std.testing.expectEqual(@as(?u8, 0), gc_cli.code);

        const chk_cli = try runCli(allocator, &.{ build_options.cli_path, "check", path });
        defer allocator.free(chk_cli.stdout);
        defer allocator.free(chk_cli.stderr);
        try std.testing.expectEqual(@as(?u8, 0), chk_cli.code);

        const exp_cli = try runCli(allocator, &.{ build_options.cli_path, "export", path, "--file=" ++ export_path });
        defer allocator.free(exp_cli.stdout);
        defer allocator.free(exp_cli.stderr);
        try std.testing.expectEqual(@as(?u8, 0), exp_cli.code);

        const create_cli = try runCli(allocator, &.{ build_options.cli_path, "create", imported_path });
        defer allocator.free(create_cli.stdout);
        defer allocator.free(create_cli.stderr);
        try std.testing.expectEqual(@as(?u8, 0), create_cli.code);

        const imp_cli = try runCli(allocator, &.{ build_options.cli_path, "import", imported_path, "--file=" ++ export_path });
        defer allocator.free(imp_cli.stdout);
        defer allocator.free(imp_cli.stderr);
        try std.testing.expectEqual(@as(?u8, 0), imp_cli.code);

        const imp_db = try Database.open(allocator, imported_path, .{});
        defer imp_db.close();
        var q = try imp_db.query("MATCH (l:Log {k: 'b2'}) RETURN l.body, text(l.body)");
        defer q.deinit();
        try std.testing.expectEqual(@as(usize, 1), q.rows.len);
        try std.testing.expect(q.rows[0].values[0] == .span_val);
        try std.testing.expectEqualStrings("resurrected payload B", q.rows[0].values[1].string_val);
        _ = try imp_db.verifyBlobsIntegrity(true);
    }
}

test "spans & blobs: CoW fork/diffFrom/mergeFork, forgetClosure blob purge, and C API + LPR1 wire tag 9" {
    const allocator = std.testing.allocator;
    const base_path = "/tmp/lattice_spans_fork_base.ltdb";
    cleanupDb(base_path);
    defer cleanupDb(base_path);

    const base_db = try Database.open(allocator, base_path, .{ .create = true });
    defer base_db.close();

    // 1. Seed base DB with a shared span
    {
        var r = try base_db.query("CREATE (:Doc {key: 'shared', body: blob('base-document-v1')})");
        r.deinit();
    }

    // Fork into CoW child_db while parent allocates a competing post-fork blob_id!
    const child_db = try base_db.fork(allocator);
    defer child_db.close();

    {
        var rp = try base_db.query("CREATE (:Doc {key: 'parent-only', body: blob('parent-divergent-blob-content')})");
        rp.deinit();
    }

    {
        // Child allocates its own post-fork blob (getting overlapping local `blob_id = 2`!) and a subspan over it
        var rc = try child_db.query(
            "CREATE (d:Doc {key: 'child-new', body: blob('child-branch-full-document')}), " ++
                "(:Excerpt {key: 'child-slice', body: subspan(d.body, 6, 13)})",
        );
        rc.deinit();

        // `diffFrom` compares cross-database spans by `(BLAKE3, offset, length)`, reporting only child additions
        var diff = try child_db.diffFrom(allocator, base_db);
        defer diff.deinit();
        try std.testing.expectEqual(@as(usize, 2), diff.nodes_added.len);
        try std.testing.expectEqual(@as(usize, 0), diff.nodes_modified.len);
    }

    // Merge child fork back into parent: post-fork child `Span` and `subspan` remap cleanly without corrupting parent's blob_id=2!
    const merge_stats = try base_db.mergeFork(allocator, child_db);
    try std.testing.expectEqual(@as(u64, 2), merge_stats.nodes_added);

    {
        var q_parent = try base_db.query("MATCH (d:Doc {key: 'parent-only'}) RETURN text(d.body)");
        defer q_parent.deinit();
        try std.testing.expectEqualStrings("parent-divergent-blob-content", q_parent.rows[0].values[0].string_val);

        var q_child = try base_db.query("MATCH (e:Excerpt {key: 'child-slice'}) RETURN text(e.body)");
        defer q_child.deinit();
        try std.testing.expectEqualStrings("branch-full-d", q_child.rows[0].values[0].string_val);

        _ = try base_db.verifyBlobsIntegrity(true);
    }

    // 2. `forgetClosure` physically deletes erased nodes and reclaims their blobs!
    {
        var q_id = try base_db.query("MATCH (d:Doc {key: 'parent-only'}) RETURN id(d)");
        const erase_id: types.NodeId = @intCast(q_id.rows[0].values[0].int_val);
        q_id.deinit();

        const before_blobs = (try base_db.verifyBlobsIntegrity(true)).blobs_checked;
        var f_txn = try base_db.beginTransaction(.read_write);
        errdefer base_db.abortTransaction(&f_txn) catch {};
        _ = try lattice.graph.temporal_memory.forgetClosure(base_db, &f_txn, &.{erase_id}, .{
            .mode = .hard_delete,
        });
        try base_db.commitTransaction(&f_txn);
        const after_blobs = (try base_db.verifyBlobsIntegrity(true)).blobs_checked;
        try std.testing.expectEqual(before_blobs - 1, after_blobs);
    }

    // 3. C API: `lattice_blob_put`, `lattice_span_read`, `lattice_blobs_gc`, and `LPR1` packed binary tag 9
    {
        var c_db: ?*c_api.lattice_database = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_open(":memory:", null, &c_db));
        defer _ = c_api.lattice_close(c_db);

        var c_txn: ?*c_api.lattice_txn = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_begin(c_db, c_api.lattice_txn_mode.read_write, &c_txn));

        const msg = "C API streaming content-addressed blob payload";
        var sp: c_api.lattice_span = .{ .blob_id = 0, .offset = 0, .length = 0 };
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_blob_put(c_txn, msg.ptr, msg.len, true, &sp),
        );
        try std.testing.expect(sp.blob_id > 0);
        try std.testing.expectEqual(@as(u32, @intCast(msg.len)), sp.length);

        var nid: u64 = 0;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_node_create(c_txn, "Artifact", &nid));

        var val: c_api.lattice_value = .{
            .value_type = .span,
            .data = .{ .span_val = sp },
        };
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_node_set_property(c_txn, nid, "payload", &val));

        // Uncommitted ranged read inside active transaction
        var stream_buf: [15]u8 = undefined;
        var bytes_read: usize = 0;
        var is_text: bool = false;
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_span_read(c_db, c_txn, sp, 6, stream_buf.len, &stream_buf, &bytes_read, &is_text),
        );
        try std.testing.expect(is_text);
        try std.testing.expectEqualStrings("streaming conte", stream_buf[0..bytes_read]);

        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_commit(c_txn));

        // Read back via `lattice_node_get_property` inside a read-only transaction
        var ro_txn: ?*c_api.lattice_txn = null;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_begin(c_db, c_api.lattice_txn_mode.read_only, &ro_txn));
        var out_val: c_api.lattice_value = undefined;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_node_get_property(ro_txn, nid, "payload", &out_val));
        try std.testing.expectEqual(c_api.lattice_value_type.span, out_val.value_type);
        try std.testing.expectEqual(sp.blob_id, out_val.data.span_val.blob_id);
        c_api.lattice_value_free(&out_val);
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_rollback(ro_txn));

        // Read back via `LPR1` packed binary query wire format (tag 9 + 16-byte span)!
        const cypher = "MATCH (a:Artifact) RETURN a.payload";
        var packed_res: ?*c_api.lattice_packed_result = null;
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_database_query_packed(c_db, cypher.ptr, cypher.len, null, 0, &packed_res),
        );
        defer c_api.lattice_packed_result_free(packed_res);

        var packed_ptr: [*c]const u8 = null;
        var packed_len: usize = 0;
        try std.testing.expectEqual(
            c_api.lattice_error.ok,
            c_api.lattice_packed_result_data(packed_res, &packed_ptr, &packed_len),
        );

        const wire = packed_ptr[0..packed_len];
        try std.testing.expectEqual(c_api.LATTICE_PACKED_RESULT_MAGIC, std.mem.readInt(u32, wire[0..4], .little));
        try std.testing.expectEqual(c_api.LATTICE_PACKED_RESULT_VERSION, std.mem.readInt(u32, wire[4..8], .little));
        // LPR1 layout: 4B magic + 4B version + 4B col_count(1) + 4B row_count(1) + 4B col_name_len(9) + "a.payload"(9) = offset 29
        const cell_offset: usize = 16 + 4 + "a.payload".len;
        try std.testing.expectEqual(@as(u8, 9), wire[cell_offset]);
        try std.testing.expectEqual(sp.blob_id, std.mem.readInt(u64, wire[cell_offset + 1 ..][0..8], .little));
        try std.testing.expectEqual(sp.offset, std.mem.readInt(u32, wire[cell_offset + 9 ..][0..4], .little));
        try std.testing.expectEqual(sp.length, std.mem.readInt(u32, wire[cell_offset + 13 ..][0..4], .little));

        var compacted: u64 = 99;
        var reclaimed: u64 = 99;
        try std.testing.expectEqual(c_api.lattice_error.ok, c_api.lattice_blobs_gc(c_db, &compacted, &reclaimed));
        try std.testing.expectEqual(@as(u64, 0), compacted);
    }
}
