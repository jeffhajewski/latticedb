//! Behavioral tests for the C API.
//!
//! These tests verify the C API works correctly end-to-end, including:
//! - Database lifecycle (open/close)
//! - Transaction semantics
//! - Node/Edge CRUD operations
//! - Query execution
//! - Vector and FTS search
//! - Proper error handling
//! - Memory management

const std = @import("std");
const lattice = @import("lattice");

const c_api = lattice.c_api;
const CoreDatabase = lattice.storage.database.Database;
const CoreFileHeader = lattice.storage.page.FileHeader;
const CorePropertyValue = lattice.PropertyValue;

// Import C API types
const lattice_database = c_api.lattice_database;
const lattice_txn = c_api.lattice_txn;
const lattice_query = c_api.lattice_query;
const lattice_result = c_api.lattice_result;
const lattice_vector_result = c_api.lattice_vector_result;
const lattice_fts_result = c_api.lattice_fts_result;
const lattice_edge_result = c_api.lattice_edge_result;
const lattice_stream_batch = c_api.lattice_stream_batch;
const lattice_error = c_api.lattice_error;
const lattice_list = c_api.lattice_list;
const lattice_map = c_api.lattice_map;
const lattice_map_entry = c_api.lattice_map_entry;
const lattice_value = c_api.lattice_value;
const lattice_value_type = c_api.lattice_value_type;
const lattice_open_options = c_api.lattice_open_options;
const lattice_open_options_v2 = c_api.lattice_open_options_v2;
const lattice_open_options_v3 = c_api.lattice_open_options_v3;
const lattice_txn_mode = c_api.lattice_txn_mode;
const lattice_node_id = c_api.lattice_node_id;
const lattice_edge_id = c_api.lattice_edge_id;
const lattice_query_error_stage = c_api.lattice_query_error_stage;

fn expectSingleIntCell(result: ?*lattice_result, expected: i64) !void {
    try std.testing.expect(c_api.lattice_result_next(result));
    var value: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_result_get(result, 0, &value));
    try std.testing.expectEqual(lattice_value_type.int, value.value_type);
    try std.testing.expectEqual(expected, value.data.int_val);
    try std.testing.expect(!c_api.lattice_result_next(result));
}

// ============================================================================
// Database Lifecycle Tests
// ============================================================================

test "c_api: open options ABI layout is stable" {
    try std.testing.expectEqual(@as(usize, 16), @sizeOf(lattice_open_options));
    try std.testing.expectEqual(@as(usize, 0), @offsetOf(lattice_open_options, "create"));
    try std.testing.expectEqual(@as(usize, 1), @offsetOf(lattice_open_options, "read_only"));
    try std.testing.expectEqual(@as(usize, 4), @offsetOf(lattice_open_options, "cache_size_mb"));
    try std.testing.expectEqual(@as(usize, 8), @offsetOf(lattice_open_options, "page_size"));
    try std.testing.expectEqual(@as(usize, 12), @offsetOf(lattice_open_options, "enable_vector"));
    try std.testing.expectEqual(@as(usize, 14), @offsetOf(lattice_open_options, "vector_dimensions"));

    try std.testing.expectEqual(@as(usize, 32), @sizeOf(lattice_open_options_v2));
    try std.testing.expectEqual(@as(usize, 0), @offsetOf(lattice_open_options_v2, "struct_size"));
    try std.testing.expectEqual(@as(usize, 8), @offsetOf(lattice_open_options_v2, "create"));
    try std.testing.expectEqual(@as(usize, 9), @offsetOf(lattice_open_options_v2, "read_only"));
    try std.testing.expectEqual(@as(usize, 12), @offsetOf(lattice_open_options_v2, "cache_size_mb"));
    try std.testing.expectEqual(@as(usize, 16), @offsetOf(lattice_open_options_v2, "page_size"));
    try std.testing.expectEqual(@as(usize, 20), @offsetOf(lattice_open_options_v2, "enable_vector"));
    try std.testing.expectEqual(@as(usize, 22), @offsetOf(lattice_open_options_v2, "vector_dimensions"));
    try std.testing.expectEqual(@as(usize, 24), @offsetOf(lattice_open_options_v2, "enable_wal"));

    try std.testing.expectEqual(@as(usize, 32), @sizeOf(lattice_open_options_v3));
    try std.testing.expectEqual(@as(usize, 0), @offsetOf(lattice_open_options_v3, "struct_size"));
    try std.testing.expectEqual(@as(usize, 8), @offsetOf(lattice_open_options_v3, "create"));
    try std.testing.expectEqual(@as(usize, 9), @offsetOf(lattice_open_options_v3, "read_only"));
    try std.testing.expectEqual(@as(usize, 12), @offsetOf(lattice_open_options_v3, "cache_size_mb"));
    try std.testing.expectEqual(@as(usize, 16), @offsetOf(lattice_open_options_v3, "page_size"));
    try std.testing.expectEqual(@as(usize, 20), @offsetOf(lattice_open_options_v3, "enable_vector"));
    try std.testing.expectEqual(@as(usize, 22), @offsetOf(lattice_open_options_v3, "vector_dimensions"));
    try std.testing.expectEqual(@as(usize, 24), @offsetOf(lattice_open_options_v3, "enable_wal"));
    try std.testing.expectEqual(@as(usize, 25), @offsetOf(lattice_open_options_v3, "enable_adjacency_cache"));
}

test "c_api: open and close database" {
    const path = "/tmp/lattice_capi_open_test.db";

    // Clean up from previous runs
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    // Open database
    const open_result = c_api.lattice_open(path, &options, &db);
    try std.testing.expectEqual(lattice_error.ok, open_result);
    try std.testing.expect(db != null);

    // Close database
    const close_result = c_api.lattice_close(db);
    try std.testing.expectEqual(lattice_error.ok, close_result);

    // Cleanup
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
}

test "c_api: open page_size option is applied to new database files" {
    const path = "/tmp/lattice_capi_page_size_option_test.db";

    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 32768,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        if (db != null) _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Doc".ptr, &node_id));

    var value_buf: [128]u8 = undefined;
    @memset(&value_buf, 'x');
    const key = "payload";
    const property = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = value_buf[0..].ptr, .len = value_buf.len } },
    };
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_set_property(txn, node_id, key.ptr, &property),
    );
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    // The header is read once the database has let go of the file: the lock an
    // open database holds is mandatory on Windows, so a second handle cannot
    // read a byte of it.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    db = null;

    var file = try @import("compat").fs.cwd().openFile(path, .{});
    defer file.close();
    var header: CoreFileHeader = undefined;
    const header_bytes = std.mem.asBytes(&header);
    try std.testing.expectEqual(header_bytes.len, try file.preadAll(header_bytes, 0));
    try std.testing.expectEqual(@as(u32, 32768), header.page_size);
}

test "c_api: zero page_size in open options keeps default page size" {
    const path = "/tmp/lattice_capi_zero_page_size_option_test.db";

    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 0,
        .page_size = 0,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        if (db != null) _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    // Closed before the header is read, for the reason the page_size test above
    // gives.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    db = null;

    var file = try @import("compat").fs.cwd().openFile(path, .{});
    defer file.close();
    var header: CoreFileHeader = undefined;
    const header_bytes = std.mem.asBytes(&header);
    try std.testing.expectEqual(header_bytes.len, try file.preadAll(header_bytes, 0));
    try std.testing.expectEqual(@as(u32, 4096), header.page_size);
}

test "c_api: oversized first-write node properties fit on default pages" {
    const path = "/tmp/lattice_capi_first_write_value_too_large_test.db";

    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    errdefer _ = c_api.lattice_rollback(txn);

    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Doc".ptr, &node_id));

    const qid_key = "qid";
    const qid_value = "lme-q-000001";
    const qid_property = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = qid_value.ptr, .len = qid_value.len } },
    };
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_set_property(txn, node_id, qid_key.ptr, &qid_property),
    );

    var large_json: [8192]u8 = undefined;
    @memset(&large_json, 'x');
    const json_key = "properties_json";
    const json_property = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = large_json[0..].ptr, .len = large_json.len } },
    };
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_set_property(txn, node_id, json_key.ptr, &json_property),
    );
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
}

test "c_api: LongMemEval-shaped first write succeeds with larger page size" {
    const path = "/tmp/lattice_capi_first_write_large_page_test.db";

    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 32768,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    errdefer _ = c_api.lattice_rollback(txn);

    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Doc".ptr, &node_id));

    const qid_key = "qid";
    const qid_value = "lme-q-000001";
    const qid_property = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = qid_value.ptr, .len = qid_value.len } },
    };
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_set_property(txn, node_id, qid_key.ptr, &qid_property),
    );

    var large_json: [12000]u8 = undefined;
    @memset(&large_json, 'x');
    const json_key = "properties_json";
    const json_property = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = large_json[0..].ptr, .len = large_json.len } },
    };
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_set_property(txn, node_id, json_key.ptr, &json_property),
    );
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
}

test "c_api: open v2 can disable WAL and still has transactions" {
    const path = "/tmp/lattice_capi_open_v2_no_wal_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options_v2{
        .struct_size = @sizeOf(lattice_open_options_v2),
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
        .enable_wal = false,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open_v2(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    // Without a log a write transaction works as it does with one; it is
    // only not logged.
    var write_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &write_txn));
    var payload = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = "payload".ptr, .len = "payload".len } },
    };
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_publish(write_txn, "events".ptr, "events".len, null, 0, &payload),
    );
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(write_txn));
    try std.testing.expectError(error.FileNotFound, @import("compat").fs.cwd().access(path ++ "-wal", .{}));

    // A read transaction refuses stream writes because it reads.
    var read_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &read_txn));
    try std.testing.expectEqual(
        lattice_error.err_read_only,
        c_api.lattice_stream_publish(read_txn, "events".ptr, "events".len, null, 0, &payload),
    );
    try std.testing.expectEqual(
        lattice_error.err_read_only,
        c_api.lattice_stream_set_offset(
            read_txn,
            "events".ptr,
            "events".len,
            "worker".ptr,
            "worker".len,
            1,
        ),
    );
    try std.testing.expectEqual(
        lattice_error.err_read_only,
        c_api.lattice_stream_trim(read_txn, "events".ptr, "events".len, 1),
    );
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(read_txn));
}

test "c_api: open v3 can enable adjacency cache and traverse graph" {
    const path = "/tmp/lattice_capi_open_v3_adjacency_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options_v3{
        .struct_size = @sizeOf(lattice_open_options_v3),
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
        .enable_wal = true,
        .enable_adjacency_cache = true,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open_v3(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));

    var edge_id: lattice_edge_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "KNOWS", &edge_id));

    var edges: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edges));
    defer c_api.lattice_edge_result_free(edges);
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_edge_result_count(edges));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
}

test "c_api: open nonexistent file without create fails" {
    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = false,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    const result = c_api.lattice_open("/nonexistent/path/db.ltdb", &options, &db);
    try std.testing.expectEqual(lattice_error.err_not_found, result);
    try std.testing.expect(db == null);
}

test "c_api: close null handle returns error" {
    const result = c_api.lattice_close(null);
    try std.testing.expectEqual(lattice_error.err_invalid_arg, result);
}

test "c_api: committed transaction handle is rejected deterministically" {
    const path = "/tmp/lattice_capi_committed_txn_rejected_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    try std.testing.expectEqual(lattice_error.err_txn_aborted, c_api.lattice_commit(txn));
    try std.testing.expectEqual(lattice_error.err_txn_aborted, c_api.lattice_rollback(txn));

    var payload = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = "payload".ptr, .len = "payload".len } },
    };
    try std.testing.expectEqual(
        lattice_error.err_txn_aborted,
        c_api.lattice_stream_publish(txn, "events".ptr, "events".len, null, 0, &payload),
    );
}

test "c_api: close rejects active transaction handles" {
    const path = "/tmp/lattice_capi_close_active_txn_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_close(db));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    db = null;
}

test "c_api: reopen existing database" {
    const path = "/tmp/lattice_capi_reopen_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    // Create database
    {
        var db: ?*lattice_database = null;
        const options = lattice_open_options{
            .create = true,
            .read_only = false,
            .cache_size_mb = 4,
            .page_size = 4096,
            .enable_vector = false,
            .vector_dimensions = 0,
        };

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    }

    // Reopen without create flag
    {
        var db: ?*lattice_database = null;
        const options = lattice_open_options{
            .create = false,
            .read_only = false,
            .cache_size_mb = 4,
            .page_size = 4096,
            .enable_vector = false,
            .vector_dimensions = 0,
        };

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    }

    @import("compat").fs.cwd().deleteFile(path) catch {};
}

// ============================================================================
// Transaction Tests
// ============================================================================

test "c_api: begin and commit transaction" {
    const path = "/tmp/lattice_capi_txn_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    // Begin transaction
    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    try std.testing.expect(txn != null);

    // Commit transaction
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
}

test "c_api: begin and rollback transaction" {
    const path = "/tmp/lattice_capi_rollback_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Rollback
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
}

test "c_api: second writer receives lock timeout until first writer ends" {
    const path = "/tmp/lattice_capi_single_writer_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var first_writer: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &first_writer));

    var blocked_writer: ?*lattice_txn = null;
    try std.testing.expectEqual(
        lattice_error.err_lock_timeout,
        c_api.lattice_begin(db, .read_write, &blocked_writer),
    );
    try std.testing.expect(blocked_writer == null);

    var reader: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &reader));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(reader));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(first_writer));

    var next_writer: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &next_writer));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(next_writer));
}

test "c_api: read-only transaction prevents writes" {
    const path = "/tmp/lattice_capi_readonly_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    // Begin read-only transaction
    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));

    // Try to create node - should fail
    var node_id: lattice_node_id = 0;
    const result = c_api.lattice_node_create(txn, "TestLabel", &node_id);
    try std.testing.expectEqual(lattice_error.err_read_only, result);

    _ = c_api.lattice_commit(txn);
}

test "c_api: rollback undoes node creation" {
    const path = "/tmp/lattice_capi_rollback_node_create.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    // Begin transaction and create node
    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));

    // Verify node exists within transaction
    var exists: bool = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node_id, &exists));
    try std.testing.expect(exists);

    // Rollback transaction
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));

    // Start new transaction to verify node doesn't exist
    var txn2: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn2));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn2, node_id, &exists));
    try std.testing.expect(!exists); // Node should NOT exist after rollback

    _ = c_api.lattice_commit(txn2);
}

test "c_api: rollback undoes node deletion" {
    const path = "/tmp/lattice_capi_rollback_node_delete.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    // First, create and commit a node
    var node_id: lattice_node_id = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    // Now delete the node in a new transaction but rollback
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

        // Verify node exists before delete
        var exists: bool = false;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node_id, &exists));
        try std.testing.expect(exists);

        // Delete node
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_delete(txn, node_id));

        // Verify node doesn't exist after delete (within same txn)
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node_id, &exists));
        try std.testing.expect(!exists);

        // Rollback
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
    }

    // Verify node still exists after rollback
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));

        var exists: bool = false;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node_id, &exists));
        try std.testing.expect(exists); // Node should still exist after rollback

        _ = c_api.lattice_commit(txn);
    }
}

test "c_api: rollback undoes property changes" {
    const path = "/tmp/lattice_capi_rollback_property.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    // Create node with initial property
    var node_id: lattice_node_id = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));

        var age_value = lattice_value{
            .value_type = .int,
            .data = .{ .int_val = 25 },
        };
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, node_id, "age", &age_value));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    // Modify property but rollback
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

        // Change age to 30
        var new_age = lattice_value{
            .value_type = .int,
            .data = .{ .int_val = 30 },
        };
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, node_id, "age", &new_age));

        // Verify new value is visible within transaction
        var retrieved: lattice_value = undefined;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_property(txn, node_id, "age", &retrieved));
        try std.testing.expectEqual(@as(i64, 30), retrieved.data.int_val);
        c_api.lattice_value_free(&retrieved);

        // Rollback
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
    }

    // Verify original value is restored after rollback
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));

        var retrieved: lattice_value = undefined;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_property(txn, node_id, "age", &retrieved));
        try std.testing.expectEqual(@as(i64, 25), retrieved.data.int_val); // Original value restored
        c_api.lattice_value_free(&retrieved);

        _ = c_api.lattice_commit(txn);
    }
}

test "c_api: committed changes persist across transactions" {
    const path = "/tmp/lattice_capi_commit_persist.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var node_id: lattice_node_id = 0;

    // Create node and set property, then commit
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));

        const name = "Alice";
        var name_value = lattice_value{
            .value_type = .string,
            .data = .{ .string_val = .{ .ptr = name.ptr, .len = name.len } },
        };
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, node_id, "name", &name_value));

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    // Verify in new transaction that changes persisted
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));

        // Node should exist
        var exists: bool = false;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node_id, &exists));
        try std.testing.expect(exists);

        // Property should be set
        var retrieved: lattice_value = undefined;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_property(txn, node_id, "name", &retrieved));
        try std.testing.expectEqual(lattice_value_type.string, retrieved.value_type);
        c_api.lattice_value_free(&retrieved);

        _ = c_api.lattice_commit(txn);
    }
}

test "c_api: rollback undoes edge creation" {
    const path = "/tmp/lattice_capi_rollback_edge.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    // Create two nodes first (committed)
    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    // Create edge but rollback
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

        var edge_id: u64 = 0;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "KNOWS", &edge_id));

        // Verify edge exists within transaction
        var edge_result: ?*c_api.lattice_edge_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
        const count = c_api.lattice_edge_result_count(edge_result);
        try std.testing.expectEqual(@as(u32, 1), count);
        c_api.lattice_edge_result_free(edge_result);

        // Rollback
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
    }

    // Verify edge doesn't exist after rollback
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));

        var edge_result: ?*c_api.lattice_edge_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
        const count = c_api.lattice_edge_result_count(edge_result);
        try std.testing.expectEqual(@as(u32, 0), count); // No edges after rollback
        c_api.lattice_edge_result_free(edge_result);

        _ = c_api.lattice_commit(txn);
    }
}

// ============================================================================
// Node Operations Tests
// ============================================================================

test "c_api: create and check node exists" {
    const path = "/tmp/lattice_capi_node_create_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Create node
    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));
    try std.testing.expect(node_id > 0);

    // Check exists
    var exists: bool = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node_id, &exists));
    try std.testing.expect(exists);

    // Check nonexistent
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, 99999, &exists));
    try std.testing.expect(!exists);

    _ = c_api.lattice_commit(txn);
}

test "c_api: node properties set and get" {
    const path = "/tmp/lattice_capi_node_props_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Create node
    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));

    // Set string property
    const name = "Alice";
    var name_value = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = name.ptr, .len = name.len } },
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, node_id, "name", &name_value));

    // Set int property
    var age_value = lattice_value{
        .value_type = .int,
        .data = .{ .int_val = 30 },
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, node_id, "age", &age_value));

    // Set bytes property
    const blob = [_]u8{ 1, 2, 3 };
    var blob_value = lattice_value{
        .value_type = .bytes,
        .data = .{ .bytes_val = .{ .ptr = blob[0..].ptr, .len = blob.len } },
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, node_id, "blob", &blob_value));

    // Set vector property
    const embedding = [_]f32{ 0.1, 0.2, 0.3 };
    var embedding_value = lattice_value{
        .value_type = .vector,
        .data = .{ .vector_val = .{ .ptr = embedding[0..].ptr, .dimensions = embedding.len } },
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, node_id, "embedding", &embedding_value));

    // Get string property
    var retrieved_name: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_property(txn, node_id, "name", &retrieved_name));
    try std.testing.expectEqual(lattice_value_type.string, retrieved_name.value_type);
    c_api.lattice_value_free(&retrieved_name);

    // Get int property
    var retrieved_age: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_property(txn, node_id, "age", &retrieved_age));
    try std.testing.expectEqual(lattice_value_type.int, retrieved_age.value_type);
    try std.testing.expectEqual(@as(i64, 30), retrieved_age.data.int_val);
    c_api.lattice_value_free(&retrieved_age);

    // Get bytes property
    var retrieved_blob: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_property(txn, node_id, "blob", &retrieved_blob));
    try std.testing.expectEqual(lattice_value_type.bytes, retrieved_blob.value_type);
    try std.testing.expectEqualSlices(u8, blob[0..], retrieved_blob.data.bytes_val.ptr[0..retrieved_blob.data.bytes_val.len]);
    c_api.lattice_value_free(&retrieved_blob);

    // Get vector property
    var retrieved_embedding: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_property(txn, node_id, "embedding", &retrieved_embedding));
    try std.testing.expectEqual(lattice_value_type.vector, retrieved_embedding.value_type);
    try std.testing.expectEqualSlices(f32, embedding[0..], retrieved_embedding.data.vector_val.ptr[0..retrieved_embedding.data.vector_val.dimensions]);
    c_api.lattice_value_free(&retrieved_embedding);

    // Get nonexistent property
    var no_prop: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_node_get_property(txn, node_id, "nonexistent", &no_prop));

    _ = c_api.lattice_commit(txn);
}

test "c_api: setting a property to null removes it, as Cypher's SET n.x = null does" {
    // Up to 0.18.0 both calls stored the null as a property.
    const path = "/tmp/lattice_capi_null_property_test.db";
    const db = try openScratchDb(path);
    defer removeScratchDb(path);
    defer _ = c_api.lattice_close(db);

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    var a: lattice_node_id = 0;
    var b: lattice_node_id = 0;
    var edge: lattice_edge_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &a));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &b));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, a, b, "R", &edge));
    var one = lattice_value{ .value_type = .int, .data = .{ .int_val = 1 } };
    var null_value = lattice_value{ .value_type = .null, .data = .{ .int_val = 0 } };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, a, "x", &one));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_set_property(txn, edge, "x", &one));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    // A present key is removed; an absent one is not an error.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, a, "x", &null_value));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, a, "absent", &null_value));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_set_property(txn, edge, "x", &null_value));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_set_property(txn, edge, "absent", &null_value));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    // A node or edge that does not exist is still not found.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_node_set_property(txn, 999_999, "x", &null_value));
    try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_edge_set_property(txn, 999_999, "x", &null_value));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));
    defer _ = c_api.lattice_rollback(txn);
    var out: lattice_value = undefined;
    for ([_][*:0]const u8{ "x", "absent" }) |key| {
        try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_node_get_property(txn, a, key, &out));
        try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_edge_get_property(txn, edge, key, &out));
    }
}

/// The int stored under `key` in a map value, or null.
fn mapInt(value: *const lattice_value, key: []const u8) ?i64 {
    const map = value.data.map_val orelse return null;
    if (map.len == 0) return null;
    for (map.entries[0..map.len]) |entry| {
        if (std.mem.eql(u8, entry.key[0..entry.key_len], key)) return entry.value.data.int_val;
    }
    return null;
}

test "c_api: every property of a node and an edge reads back as a map" {
    const path = "/tmp/lattice_capi_all_properties_test.db";
    const db = try openScratchDb(path);
    defer removeScratchDb(path);
    defer _ = c_api.lattice_close(db);

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    var a: lattice_node_id = 0;
    var b: lattice_node_id = 0;
    var edge: lattice_edge_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &a));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &b));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, a, b, "R", &edge));
    for ([_][*:0]const u8{ "x", "y" }, 1..) |key, i| {
        var value = lattice_value{ .value_type = .int, .data = .{ .int_val = @intCast(i) } };
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, a, key, &value));
        value.data.int_val += 10;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_set_property(txn, edge, key, &value));
    }

    // Once in the transaction that wrote them, once after its commit.
    for (0..2) |round| {
        var out: lattice_value = undefined;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_properties(txn, a, &out));
        try std.testing.expectEqual(lattice_value_type.map, out.value_type);
        try std.testing.expectEqual(@as(usize, 2), out.data.map_val.?.len);
        try std.testing.expectEqual(@as(?i64, 1), mapInt(&out, "x"));
        try std.testing.expectEqual(@as(?i64, 2), mapInt(&out, "y"));
        c_api.lattice_value_free(&out);

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_properties(txn, edge, &out));
        try std.testing.expectEqual(@as(usize, 2), out.data.map_val.?.len);
        try std.testing.expectEqual(@as(?i64, 11), mapInt(&out, "x"));
        try std.testing.expectEqual(@as(?i64, 12), mapInt(&out, "y"));
        c_api.lattice_value_free(&out);

        // A node without properties has an empty map; a missing one has none.
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_properties(txn, b, &out));
        try std.testing.expectEqual(lattice_value_type.map, out.value_type);
        try std.testing.expectEqual(@as(usize, 0), out.data.map_val.?.len);
        c_api.lattice_value_free(&out);
        try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_node_get_properties(txn, 999_999, &out));
        try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_edge_get_properties(txn, 999_999, &out));

        if (round == 0) {
            try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
            try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        }
    }

    // Deleted in this transaction: gone for it at once.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_detach_delete(txn, a));
    var out: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_node_get_properties(txn, a, &out));
    try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_edge_get_properties(txn, edge, &out));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
}

test "c_api: delete node" {
    const path = "/tmp/lattice_capi_node_delete_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Create and delete node
    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "ToDelete", &node_id));

    var exists: bool = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node_id, &exists));
    try std.testing.expect(exists);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_delete(txn, node_id));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node_id, &exists));
    try std.testing.expect(!exists);

    _ = c_api.lattice_commit(txn);
}

test "c_api: get node labels" {
    const path = "/tmp/lattice_capi_labels_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));

    // Get labels
    var labels: [*c]u8 = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_labels(txn, node_id, &labels));
    try std.testing.expect(labels != null);

    // Verify label string
    const label_str = std.mem.sliceTo(labels, 0);
    try std.testing.expectEqualStrings("Person", label_str);

    // Free the string
    c_api.lattice_free_string(labels);

    _ = c_api.lattice_commit(txn);
}

test "c_api: unlabeled nodes and multi-label mutation" {
    const path = "/tmp/lattice_capi_multilabel_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, null, &node_id));

    var labels: [*c]u8 = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_labels(txn, node_id, &labels));
    try std.testing.expect(labels != null);
    try std.testing.expectEqual(@as(usize, 0), std.mem.sliceTo(labels, 0).len);
    c_api.lattice_free_string(labels);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_add_label(txn, node_id, "Person"));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_add_label(txn, node_id, "Employee"));

    labels = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_labels(txn, node_id, &labels));
    try std.testing.expectEqualStrings("Person,Employee", std.mem.sliceTo(labels, 0));
    c_api.lattice_free_string(labels);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_remove_label(txn, node_id, "Person"));

    labels = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_labels(txn, node_id, &labels));
    try std.testing.expectEqualStrings("Employee", std.mem.sliceTo(labels, 0));
    c_api.lattice_free_string(labels);

    _ = c_api.lattice_commit(txn);
}

// ============================================================================
// Edge Operations Tests
// ============================================================================

test "c_api: create edge" {
    const path = "/tmp/lattice_capi_edge_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Create two nodes
    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));

    // Create edge
    var edge_id: u64 = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "KNOWS", &edge_id));
    try std.testing.expectEqual(@as(u64, 1), edge_id);

    _ = c_api.lattice_commit(txn);
}

test "c_api: edge property CRUD and traversal exposes stable edge IDs" {
    const path = "/tmp/lattice_capi_edge_props_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));

    var edge_id: lattice_edge_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "KNOWS", &edge_id));

    var since_value = lattice_value{
        .value_type = .int,
        .data = .{ .int_val = 2020 },
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_set_property(txn, edge_id, "since", &since_value));

    const status = "active";
    var status_value = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = status.ptr, .len = status.len } },
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_set_property(txn, edge_id, "status", &status_value));

    var retrieved_since: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_property(txn, edge_id, "since", &retrieved_since));
    try std.testing.expectEqual(lattice_value_type.int, retrieved_since.value_type);
    try std.testing.expectEqual(@as(i64, 2020), retrieved_since.data.int_val);
    c_api.lattice_value_free(&retrieved_since);

    var edge_result: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
    defer c_api.lattice_edge_result_free(edge_result);

    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_edge_result_count(edge_result));

    var traversed_edge_id: lattice_edge_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_result_get_id(edge_result, 0, &traversed_edge_id));
    try std.testing.expectEqual(edge_id, traversed_edge_id);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_remove_property(txn, edge_id, "status"));

    var missing_status: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_edge_get_property(txn, edge_id, "status", &missing_status));

    _ = c_api.lattice_commit(txn);
}

test "c_api: get outgoing edges" {
    const path = "/tmp/lattice_capi_outgoing_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Create nodes and edges
    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    var charlie: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &charlie));

    var edge_id: u64 = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "KNOWS", &edge_id));
    try std.testing.expectEqual(@as(u64, 1), edge_id);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, charlie, "LIKES", &edge_id));
    try std.testing.expectEqual(@as(u64, 2), edge_id);

    // Get outgoing edges from alice
    var edge_result: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
    try std.testing.expect(edge_result != null);

    // Check count
    const count = c_api.lattice_edge_result_count(edge_result);
    try std.testing.expectEqual(@as(u32, 2), count);

    // Free result
    c_api.lattice_edge_result_free(edge_result);

    _ = c_api.lattice_commit(txn);
}

test "c_api: typed edge traversal and native edge scan" {
    const path = "/tmp/lattice_capi_typed_edge_scan_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    var charlie: lattice_node_id = 0;
    var dana: lattice_node_id = 0;
    var erin: lattice_node_id = 0;

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &charlie));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &dana));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &erin));

        var edge_id: lattice_edge_id = 0;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "KNOWS", &edge_id));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, charlie, "KNOWS", &edge_id));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, erin, "LIKES", &edge_id));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, bob, alice, "KNOWS", &edge_id));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var edge_id: lattice_edge_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, dana, "KNOWS", &edge_id));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, charlie, alice, "KNOWS", &edge_id));

    var outgoing_knows: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_edge_get_outgoing_by_type(txn, alice, "KNOWS", 0, &outgoing_knows),
    );
    defer c_api.lattice_edge_result_free(outgoing_knows);
    try std.testing.expectEqual(@as(u32, 3), c_api.lattice_edge_result_count(outgoing_knows));

    var source: lattice_node_id = 0;
    var target: lattice_node_id = 0;
    var edge_type_ptr: [*c]const u8 = null;
    var edge_type_len: u32 = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_edge_result_get(outgoing_knows, 0, &source, &target, &edge_type_ptr, &edge_type_len),
    );
    try std.testing.expectEqual(alice, source);
    try std.testing.expectEqual(bob, target);
    try std.testing.expectEqualStrings("KNOWS", edge_type_ptr[0..edge_type_len]);

    var outgoing_limited: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_edge_get_outgoing_by_type(txn, alice, "KNOWS", 2, &outgoing_limited),
    );
    defer c_api.lattice_edge_result_free(outgoing_limited);
    try std.testing.expectEqual(@as(u32, 2), c_api.lattice_edge_result_count(outgoing_limited));

    var incoming_knows: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_edge_get_incoming_by_type(txn, alice, "KNOWS", 1, &incoming_knows),
    );
    defer c_api.lattice_edge_result_free(incoming_knows);
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_edge_result_count(incoming_knows));

    var incoming_unlimited: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_edge_get_incoming_by_type(txn, alice, "KNOWS", 0, &incoming_unlimited),
    );
    defer c_api.lattice_edge_result_free(incoming_unlimited);
    try std.testing.expectEqual(@as(u32, 2), c_api.lattice_edge_result_count(incoming_unlimited));

    var knows_scan: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_scan(txn, "KNOWS", 3, &knows_scan));
    defer c_api.lattice_edge_result_free(knows_scan);
    try std.testing.expectEqual(@as(u32, 3), c_api.lattice_edge_result_count(knows_scan));

    var knows_scan_unlimited: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_scan(txn, "KNOWS", 0, &knows_scan_unlimited));
    defer c_api.lattice_edge_result_free(knows_scan_unlimited);
    try std.testing.expectEqual(@as(u32, 5), c_api.lattice_edge_result_count(knows_scan_unlimited));

    var all_scan: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_scan(txn, null, 0, &all_scan));
    defer c_api.lattice_edge_result_free(all_scan);
    try std.testing.expectEqual(@as(u32, 6), c_api.lattice_edge_result_count(all_scan));

    var all_scan_limited: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_scan(txn, null, 2, &all_scan_limited));
    defer c_api.lattice_edge_result_free(all_scan_limited);
    try std.testing.expectEqual(@as(u32, 2), c_api.lattice_edge_result_count(all_scan_limited));

    var missing_scan: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_scan(txn, "MISSING", 0, &missing_scan));
    defer c_api.lattice_edge_result_free(missing_scan);
    try std.testing.expectEqual(@as(u32, 0), c_api.lattice_edge_result_count(missing_scan));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
}

test "c_api: edge IDs stay monotonic across rollback and parallel creates" {
    const path = "/tmp/lattice_capi_edge_id_monotonic_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    var rolled_back_id: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &rolled_back_id));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
    }

    var edge1: u64 = 0;
    var edge2: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge1));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge2));
        try std.testing.expect(edge1 > rolled_back_id);
        try std.testing.expect(edge2 > edge1);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));
        var edge_result: ?*c_api.lattice_edge_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
        try std.testing.expectEqual(@as(u32, 2), c_api.lattice_edge_result_count(edge_result));
        c_api.lattice_edge_result_free(edge_result);
        _ = c_api.lattice_commit(txn);
    }
}

test "c_api: edge ID allocator persists across reopen" {
    const path = "/tmp/lattice_capi_edge_id_reopen_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var db: ?*lattice_database = null;
    var options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    var edge1: u64 = 0;
    var edge2: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge1));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge2));
        try std.testing.expect(edge2 > edge1);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    db = null;

    options.create = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer _ = c_api.lattice_close(db);

    var edge3: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge3));
        try std.testing.expect(edge3 > edge2);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));
        var edge_result: ?*c_api.lattice_edge_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
        try std.testing.expectEqual(@as(u32, 3), c_api.lattice_edge_result_count(edge_result));
        c_api.lattice_edge_result_free(edge_result);
        _ = c_api.lattice_commit(txn);
    }
}

test "c_api: endpoint delete on parallel edges keeps allocator monotonic" {
    const path = "/tmp/lattice_capi_endpoint_delete_parallel_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    var edge1: u64 = 0;
    var edge2: u64 = 0;
    var edge3: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge1));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge2));
        try std.testing.expect(edge2 > edge1);

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_delete(txn, alice, bob, "REL"));

        var edge_result: ?*c_api.lattice_edge_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
        try std.testing.expectEqual(@as(u32, 1), c_api.lattice_edge_result_count(edge_result));
        c_api.lattice_edge_result_free(edge_result);

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge3));
        try std.testing.expect(edge3 > edge2);

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
        try std.testing.expectEqual(@as(u32, 2), c_api.lattice_edge_result_count(edge_result));
        c_api.lattice_edge_result_free(edge_result);

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }
}

test "c_api: endpoint delete behavior persists across reopen" {
    const path = "/tmp/lattice_capi_endpoint_delete_reopen_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var db: ?*lattice_database = null;
    var options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    var edge1: u64 = 0;
    var edge2: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge1));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge2));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_delete(txn, alice, bob, "REL"));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    db = null;

    options.create = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer _ = c_api.lattice_close(db);

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));
        var edge_result: ?*c_api.lattice_edge_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
        try std.testing.expectEqual(@as(u32, 1), c_api.lattice_edge_result_count(edge_result));
        c_api.lattice_edge_result_free(edge_result);
        _ = c_api.lattice_commit(txn);
    }

    var edge3: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge3));
        try std.testing.expect(edge3 > edge2);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }
}

test "c_api: rollback of endpoint delete keeps both parallel edges" {
    const path = "/tmp/lattice_capi_endpoint_delete_rollback_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer _ = c_api.lattice_close(db);

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    var edge1: u64 = 0;
    var edge2: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge1));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge2));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_delete(txn, alice, bob, "REL"));

        var edge_result: ?*c_api.lattice_edge_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
        try std.testing.expectEqual(@as(u32, 1), c_api.lattice_edge_result_count(edge_result));
        c_api.lattice_edge_result_free(edge_result);

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
    }

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));
        var edge_result: ?*c_api.lattice_edge_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, alice, &edge_result));
        try std.testing.expectEqual(@as(u32, 2), c_api.lattice_edge_result_count(edge_result));
        c_api.lattice_edge_result_free(edge_result);
        _ = c_api.lattice_commit(txn);
    }
}

test "c_api: edge ids are not reused after deleting all edges and reopen" {
    const path = "/tmp/lattice_capi_edge_id_no_reuse_reopen_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var db: ?*lattice_database = null;
    var options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    var edge1: u64 = 0;
    var edge2: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge1));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge2));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_delete(txn, alice, bob, "REL"));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_delete(txn, alice, bob, "REL"));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    db = null;

    options.create = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer _ = c_api.lattice_close(db);

    var edge3: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge3));
        try std.testing.expect(edge3 > edge2);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }
}

test "c_api: deleting nonexistent edge returns not_found" {
    const path = "/tmp/lattice_capi_delete_nonexistent_edge_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer _ = c_api.lattice_close(db);

    var alice: lattice_node_id = 0;
    var bob: lattice_node_id = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &alice));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &bob));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(
            lattice_error.err_not_found,
            c_api.lattice_edge_delete(txn, alice, bob, "REL"),
        );
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    var edge_id: u64 = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, alice, bob, "REL", &edge_id));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_delete(txn, alice, bob, "REL"));
        try std.testing.expectEqual(
            lattice_error.err_not_found,
            c_api.lattice_edge_delete(txn, alice, bob, "REL"),
        );
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }
}

// ============================================================================
// Query Tests
// ============================================================================

test "c_api: prepare and execute query" {
    const path = "/tmp/lattice_capi_query_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Create test data
    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Company", &node_id));

    // Prepare query
    var query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n:Person) RETURN n", &query));
    try std.testing.expect(query != null);

    // Execute query
    var result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, txn, &result));
    try std.testing.expect(result != null);
    try std.testing.expectEqual(lattice_query_error_stage.none, c_api.lattice_query_last_error_stage(query));
    try std.testing.expect(c_api.lattice_query_last_error_message(query) == null);
    try std.testing.expect(c_api.lattice_query_last_error_code(query) == null);
    try std.testing.expect(!c_api.lattice_query_last_error_has_location(query));

    // Iterate results
    var row_count: usize = 0;
    while (c_api.lattice_result_next(result)) {
        row_count += 1;
    }
    try std.testing.expectEqual(@as(usize, 2), row_count); // 2 Person nodes

    // Check column count
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_result_column_count(result));

    // Free resources
    c_api.lattice_result_free(result);
    c_api.lattice_query_free(query);

    _ = c_api.lattice_commit(txn);
}

test "c_api: prepared query copies and replaces string parameters" {
    const path = "/tmp/lattice_capi_query_bind_copy_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    {
        var write_txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &write_txn));

        var alice: lattice_node_id = 0;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(write_txn, "Person", &alice));
        const alice_name = "Alice";
        var alice_name_value = lattice_value{
            .value_type = .string,
            .data = .{ .string_val = .{ .ptr = alice_name.ptr, .len = alice_name.len } },
        };
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(write_txn, alice, "name", &alice_name_value));
        var alice_age_value = lattice_value{
            .value_type = .int,
            .data = .{ .int_val = 30 },
        };
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(write_txn, alice, "age", &alice_age_value));

        var bob: lattice_node_id = 0;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(write_txn, "Person", &bob));
        const bob_name = "Bob";
        var bob_name_value = lattice_value{
            .value_type = .string,
            .data = .{ .string_val = .{ .ptr = bob_name.ptr, .len = bob_name.len } },
        };
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(write_txn, bob, "name", &bob_name_value));
        var bob_age_value = lattice_value{
            .value_type = .int,
            .data = .{ .int_val = 25 },
        };
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(write_txn, bob, "age", &bob_age_value));

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(write_txn));
    }

    var read_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &read_txn));
    defer _ = c_api.lattice_commit(read_txn);

    var query: ?*lattice_query = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_query_prepare(db, "MATCH (n:Person) WHERE n.name = $name RETURN n.age", &query),
    );
    defer c_api.lattice_query_free(query);

    var name_buf = [_]u8{ 'A', 'l', 'i', 'c', 'e' };
    var param = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = name_buf[0..].ptr, .len = name_buf.len } },
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_bind(query, "name", &param));
    @memcpy(name_buf[0..], "XXXXX");

    {
        var result: ?*lattice_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, read_txn, &result));
        defer c_api.lattice_result_free(result);

        try std.testing.expect(c_api.lattice_result_next(result));
        var value: lattice_value = undefined;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_result_get(result, 0, &value));
        try std.testing.expectEqual(lattice_value_type.int, value.value_type);
        try std.testing.expectEqual(@as(i64, 30), value.data.int_val);
        try std.testing.expect(!c_api.lattice_result_next(result));
    }

    var bob_buf = [_]u8{ 'B', 'o', 'b' };
    param.data.string_val.ptr = bob_buf[0..].ptr;
    param.data.string_val.len = bob_buf.len;

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_bind(query, "name", &param));
    @memcpy(bob_buf[0..], "Tom");

    {
        var result: ?*lattice_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, read_txn, &result));
        defer c_api.lattice_result_free(result);

        try std.testing.expect(c_api.lattice_result_next(result));
        var value: lattice_value = undefined;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_result_get(result, 0, &value));
        try std.testing.expectEqual(lattice_value_type.int, value.value_type);
        try std.testing.expectEqual(@as(i64, 25), value.data.int_val);
        try std.testing.expect(!c_api.lattice_result_next(result));
    }
}

test "c_api: nested values round-trip on input and output" {
    const path = "/tmp/lattice_capi_nested_values_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    defer _ = c_api.lattice_rollback(txn);

    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Thing", &node_id));

    var tag_items = [_]lattice_value{
        .{
            .value_type = .string,
            .data = .{ .string_val = .{ .ptr = "alpha".ptr, .len = "alpha".len } },
        },
        .{
            .value_type = .int,
            .data = .{ .int_val = 7 },
        },
    };
    var tag_list = lattice_list{
        .items = tag_items[0..].ptr,
        .len = tag_items.len,
    };
    var tags_value = lattice_value{
        .value_type = .list,
        .data = .{ .list_val = &tag_list },
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, node_id, "tags", &tags_value));

    var retrieved: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_property(txn, node_id, "tags", &retrieved));
    defer c_api.lattice_value_free(&retrieved);

    try std.testing.expectEqual(lattice_value_type.list, retrieved.value_type);
    try std.testing.expect(retrieved.data.list_val != null);
    try std.testing.expectEqual(@as(usize, 2), retrieved.data.list_val.?.len);
    const retrieved_items = retrieved.data.list_val.?.items[0..retrieved.data.list_val.?.len];
    try std.testing.expectEqual(lattice_value_type.string, retrieved_items[0].value_type);
    try std.testing.expectEqualStrings("alpha", retrieved_items[0].data.string_val.ptr[0..retrieved_items[0].data.string_val.len]);
    try std.testing.expectEqual(lattice_value_type.int, retrieved_items[1].value_type);
    try std.testing.expectEqual(@as(i64, 7), retrieved_items[1].data.int_val);

    var query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n) RETURN $vals", &query));
    defer c_api.lattice_query_free(query);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_bind(query, "vals", &tags_value));

    var param_result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, txn, &param_result));
    defer c_api.lattice_result_free(param_result);

    try std.testing.expect(c_api.lattice_result_next(param_result));
    var param_value: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_result_get(param_result, 0, &param_value));
    try std.testing.expectEqual(lattice_value_type.list, param_value.value_type);
    try std.testing.expectEqual(@as(usize, 2), param_value.data.list_val.?.len);

    var stored_query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n:Thing) RETURN n.tags", &stored_query));
    defer c_api.lattice_query_free(stored_query);

    var stored_result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(stored_query, txn, &stored_result));
    defer c_api.lattice_result_free(stored_result);

    try std.testing.expect(c_api.lattice_result_next(stored_result));
    var stored_value: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_result_get(stored_result, 0, &stored_value));
    try std.testing.expectEqual(lattice_value_type.list, stored_value.value_type);
    try std.testing.expectEqual(@as(usize, 2), stored_value.data.list_val.?.len);
}

test "c_api: invalid nested values fail explicitly on input" {
    const path = "/tmp/lattice_capi_invalid_nested_input_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    defer _ = c_api.lattice_rollback(txn);

    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Thing", &node_id));

    var invalid_value = std.mem.zeroes(lattice_value);
    invalid_value.value_type = .list;
    invalid_value.data.list_val = null;
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_node_set_property(txn, node_id, "tags", &invalid_value));

    var dup_entries = [_]lattice_map_entry{
        .{
            .key = "city".ptr,
            .key_len = "city".len,
            .value = .{
                .value_type = .string,
                .data = .{ .string_val = .{ .ptr = "Portland".ptr, .len = "Portland".len } },
            },
        },
        .{
            .key = "city".ptr,
            .key_len = "city".len,
            .value = .{
                .value_type = .int,
                .data = .{ .int_val = 97201 },
            },
        },
    };
    var dup_map = lattice_map{
        .entries = dup_entries[0..].ptr,
        .len = dup_entries.len,
    };
    var dup_value = lattice_value{
        .value_type = .map,
        .data = .{ .map_val = &dup_map },
    };

    var query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "RETURN $vals", &query));
    defer c_api.lattice_query_free(query);
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_query_bind(query, "vals", &dup_value));
}

// ============================================================================
// Stream Operations Tests
// ============================================================================

test "c_api: stream publish read offset trim and free batch" {
    const path = "/tmp/lattice_capi_stream_roundtrip_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

        const payload_text = "first";
        var first_payload = lattice_value{
            .value_type = .string,
            .data = .{ .string_val = .{ .ptr = payload_text.ptr, .len = payload_text.len } },
        };
        var published_sequence: u64 = 0;
        try std.testing.expectEqual(
            lattice_error.ok,
            c_api.lattice_stream_publish_get_sequence(
                txn,
                "events".ptr,
                "events".len,
                "created".ptr,
                "created".len,
                &first_payload,
                &published_sequence,
            ),
        );
        try std.testing.expectEqual(@as(u64, 1), published_sequence);

        var second_payload = lattice_value{
            .value_type = .int,
            .data = .{ .int_val = 42 },
        };
        try std.testing.expectEqual(
            lattice_error.ok,
            c_api.lattice_stream_publish_get_sequence(
                txn,
                "events".ptr,
                "events".len,
                null,
                0,
                &second_payload,
                &published_sequence,
            ),
        );
        try std.testing.expectEqual(@as(u64, 2), published_sequence);

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    var last_sequence: u64 = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_get_last_sequence(db, "events".ptr, "events".len, &last_sequence),
    );
    try std.testing.expectEqual(@as(u64, 2), last_sequence);

    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_get_last_sequence(db, "missing".ptr, "missing".len, &last_sequence),
    );
    try std.testing.expectEqual(@as(u64, 0), last_sequence);

    var batch: ?*lattice_stream_batch = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_read(db, "events".ptr, "events".len, 0, 10, 0, &batch),
    );
    defer c_api.lattice_stream_batch_free(batch);
    try std.testing.expect(batch != null);
    try std.testing.expectEqual(@as(usize, 2), c_api.lattice_stream_batch_count(batch));
    try std.testing.expectEqual(@as(usize, 0), c_api.lattice_stream_batch_count(null));

    var sequence: u64 = 0;
    var kind_ptr: [*c]const u8 = null;
    var kind_len: usize = 0;
    var payload: ?*const lattice_value = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_batch_get(batch, 0, &sequence, &kind_ptr, &kind_len, &payload),
    );
    try std.testing.expectEqual(@as(u64, 1), sequence);
    try std.testing.expectEqualStrings("created", kind_ptr[0..kind_len]);
    try std.testing.expect(payload != null);
    try std.testing.expectEqual(lattice_value_type.string, payload.?.value_type);
    try std.testing.expectEqualStrings(
        "first",
        payload.?.data.string_val.ptr[0..payload.?.data.string_val.len],
    );

    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_batch_get(batch, 1, &sequence, &kind_ptr, &kind_len, &payload),
    );
    try std.testing.expectEqual(@as(u64, 2), sequence);
    try std.testing.expectEqualStrings("message", kind_ptr[0..kind_len]);
    try std.testing.expect(payload != null);
    try std.testing.expectEqual(lattice_value_type.int, payload.?.value_type);
    try std.testing.expectEqual(@as(i64, 42), payload.?.data.int_val);

    try std.testing.expectEqual(
        lattice_error.err_invalid_arg,
        c_api.lattice_stream_batch_get(batch, 2, &sequence, &kind_ptr, &kind_len, &payload),
    );
    try std.testing.expectEqual(
        lattice_error.err_invalid_arg,
        c_api.lattice_stream_batch_get(null, 0, &sequence, &kind_ptr, &kind_len, &payload),
    );

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(
            lattice_error.ok,
            c_api.lattice_stream_set_offset(
                txn,
                "events".ptr,
                "events".len,
                "worker-a".ptr,
                "worker-a".len,
                2,
            ),
        );
        try std.testing.expectEqual(
            lattice_error.ok,
            c_api.lattice_stream_trim(txn, "events".ptr, "events".len, 1),
        );
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    var exists = false;
    var offset_sequence: u64 = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_get_offset(
            db,
            "events".ptr,
            "events".len,
            "worker-a".ptr,
            "worker-a".len,
            &exists,
            &offset_sequence,
        ),
    );
    try std.testing.expect(exists);
    try std.testing.expectEqual(@as(u64, 2), offset_sequence);

    var trimmed_batch: ?*lattice_stream_batch = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_read(db, "events".ptr, "events".len, 0, 10, 0, &trimmed_batch),
    );
    defer c_api.lattice_stream_batch_free(trimmed_batch);
    try std.testing.expectEqual(@as(usize, 1), c_api.lattice_stream_batch_count(trimmed_batch));
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_batch_get(
            trimmed_batch,
            0,
            &sequence,
            &kind_ptr,
            &kind_len,
            &payload,
        ),
    );
    try std.testing.expectEqual(@as(u64, 2), sequence);
}

test "c_api: stream rollback read-only and reserved names" {
    const path = "/tmp/lattice_capi_stream_reject_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var payload = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = "hidden".ptr, .len = "hidden".len } },
    };

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        var published_sequence: u64 = 0;
        try std.testing.expectEqual(
            lattice_error.ok,
            c_api.lattice_stream_publish_get_sequence(
                txn,
                "events".ptr,
                "events".len,
                null,
                0,
                &payload,
                &published_sequence,
            ),
        );
        try std.testing.expectEqual(@as(u64, 1), published_sequence);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
    }

    var batch: ?*lattice_stream_batch = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_stream_read(db, "events".ptr, "events".len, 0, 10, 0, &batch),
    );
    defer c_api.lattice_stream_batch_free(batch);
    try std.testing.expectEqual(@as(usize, 0), c_api.lattice_stream_batch_count(batch));

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        var published_sequence: u64 = 0;
        try std.testing.expectEqual(
            lattice_error.ok,
            c_api.lattice_stream_publish_get_sequence(
                txn,
                "events".ptr,
                "events".len,
                null,
                0,
                &payload,
                &published_sequence,
            ),
        );
        try std.testing.expectEqual(@as(u64, 1), published_sequence);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(
            lattice_error.err_invalid_arg,
            c_api.lattice_stream_publish(
                txn,
                "__lattice_user".ptr,
                "__lattice_user".len,
                null,
                0,
                &payload,
            ),
        );
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
    }

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));
        try std.testing.expectEqual(
            lattice_error.err_read_only,
            c_api.lattice_stream_publish(txn, "events".ptr, "events".len, null, 0, &payload),
        );
        try std.testing.expectEqual(
            lattice_error.err_read_only,
            c_api.lattice_stream_set_offset(
                txn,
                "events".ptr,
                "events".len,
                "reader".ptr,
                "reader".len,
                1,
            ),
        );
        try std.testing.expectEqual(
            lattice_error.err_read_only,
            c_api.lattice_stream_trim(txn, "events".ptr, "events".len, 1),
        );
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }
}

test "c_api: query with invalid syntax returns error" {
    const path = "/tmp/lattice_capi_bad_query_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Prepare query with bad syntax
    var query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n RETURN n", &query));

    // Execute should fail
    var result: ?*lattice_result = null;
    const exec_result = c_api.lattice_query_execute(query, txn, &result);
    try std.testing.expectEqual(lattice_error.err_invalid_arg, exec_result);
    try std.testing.expectEqual(lattice_query_error_stage.parse, c_api.lattice_query_last_error_stage(query));
    try std.testing.expect(c_api.lattice_query_last_error_has_location(query));
    try std.testing.expect(c_api.lattice_query_last_error_line(query) >= 1);
    try std.testing.expect(c_api.lattice_query_last_error_column(query) >= 1);
    try std.testing.expect(c_api.lattice_query_last_error_length(query) >= 1);

    const msg = c_api.lattice_query_last_error_message(query);
    try std.testing.expect(msg != null);
    try std.testing.expect(std.mem.sliceTo(msg, 0).len > 0);
    try std.testing.expect(c_api.lattice_query_last_error_code(query) == null);

    c_api.lattice_query_free(query);
    _ = c_api.lattice_commit(txn);
}

test "c_api: semantic query error diagnostics include code and location" {
    const path = "/tmp/lattice_capi_semantic_diag_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var query: ?*lattice_query = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_query_prepare(db, "MATCH (a)-[:REL*3..1]->(b) RETURN b", &query),
    );

    var result: ?*lattice_result = null;
    const exec_result = c_api.lattice_query_execute(query, txn, &result);
    try std.testing.expectEqual(lattice_error.err_invalid_arg, exec_result);
    try std.testing.expectEqual(lattice_query_error_stage.semantic, c_api.lattice_query_last_error_stage(query));
    try std.testing.expect(c_api.lattice_query_last_error_has_location(query));
    try std.testing.expect(c_api.lattice_query_last_error_line(query) >= 1);
    try std.testing.expect(c_api.lattice_query_last_error_column(query) >= 1);

    const msg = c_api.lattice_query_last_error_message(query);
    try std.testing.expect(msg != null);
    try std.testing.expect(std.mem.sliceTo(msg, 0).len > 0);

    const code = c_api.lattice_query_last_error_code(query);
    try std.testing.expect(code != null);
    try std.testing.expect(std.mem.sliceTo(code, 0).len > 0);

    c_api.lattice_query_free(query);
    _ = c_api.lattice_commit(txn);
}

/// Run `cypher` in a transaction of its own; the error code, and the
/// diagnostic code when it failed, written into `code_buf`.
fn lqsExecute(db: ?*lattice_database, cypher: [*:0]const u8, code_buf: []u8) !struct { err: lattice_error, code: []const u8 } {
    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    var query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, cypher, &query));
    defer c_api.lattice_query_free(query);
    var result: ?*lattice_result = null;
    const err = c_api.lattice_query_execute(query, txn, &result);
    var len: usize = 0;
    if (err == .ok) {
        c_api.lattice_result_free(result);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    } else {
        const code_ptr = c_api.lattice_query_last_error_code(query);
        try std.testing.expect(code_ptr != null);
        const code = std.mem.sliceTo(code_ptr, 0);
        @memcpy(code_buf[0..code.len], code);
        len = code.len;
        _ = c_api.lattice_rollback(txn);
    }
    return .{ .err = err, .code = code_buf[0..len] };
}

test "lqs c_api: a query refused by the delete or endpoint rule returns the direct call's code" {
    const path = "/tmp/lattice_capi_lqs_rule_codes_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var buf: [64]u8 = undefined;
    const created = try lqsExecute(db, "CREATE (:D {i: 1})-[:R]->(:D {i: 2}), (:D {i: 3})", &buf);
    try std.testing.expectEqual(lattice_error.ok, created.err);

    // lattice_node_delete returns err_has_relationships for this node.
    const refused = try lqsExecute(db, "MATCH (a:D {i: 1}) DELETE a", &buf);
    try std.testing.expectEqual(lattice_error.err_has_relationships, refused.err);
    try std.testing.expectEqualStrings("NodeHasRelationships", refused.code);

    // lattice_edge_create returns err_not_found for an end that is gone.
    const missing = try lqsExecute(db, "MATCH (a:D {i: 3}), (b:D {i: 2}) DELETE a CREATE (b)-[:R]->(a)", &buf);
    try std.testing.expectEqual(lattice_error.err_not_found, missing.err);
    try std.testing.expectEqualStrings("NotFound", missing.code);

    // Any other execution failure keeps the generic code.
    const other = try lqsExecute(db, "RETURN 1 / 0", &buf);
    try std.testing.expectEqual(lattice_error.err, other.err);
}

test "c_api: txn-scoped graph reads and queries hide uncommitted changes" {
    const path = "/tmp/lattice_capi_txn_graph_snapshot_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var seed_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &seed_txn));
    var company: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(seed_txn, "Company", &company));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(seed_txn));

    var write_txn: ?*lattice_txn = null;
    var read_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &write_txn));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &read_txn));

    var alice: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(write_txn, "Person", &alice));
    var name_value = lattice_value{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = "Alice".ptr, .len = "Alice".len } },
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(write_txn, alice, "name", &name_value));

    var edge_id: lattice_edge_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(write_txn, alice, company, "WORKS_AT", &edge_id));

    var exists = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(write_txn, alice, &exists));
    try std.testing.expect(exists);

    var prop_value: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_property(write_txn, alice, "name", &prop_value));
    defer c_api.lattice_value_free(&prop_value);
    try std.testing.expectEqual(lattice_value_type.string, prop_value.value_type);
    try std.testing.expectEqualStrings("Alice", prop_value.data.string_val.ptr[0..prop_value.data.string_val.len]);

    var writer_ids: ?[*]lattice_node_id = null;
    var writer_count: usize = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_get_nodes_by_label_txn(write_txn, "Person", "Person".len, &writer_ids, &writer_count),
    );
    defer c_api.lattice_free_node_ids(writer_ids, writer_count);
    try std.testing.expectEqual(@as(usize, 1), writer_count);
    try std.testing.expectEqual(alice, writer_ids.?[0]);

    var writer_all_ids: ?[*]lattice_node_id = null;
    var writer_all_count: usize = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_get_all_nodes_txn(write_txn, &writer_all_ids, &writer_all_count),
    );
    defer c_api.lattice_free_node_ids(writer_all_ids, writer_all_count);
    try std.testing.expectEqual(@as(usize, 2), writer_all_count);

    var writer_edges: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_incoming(write_txn, company, &writer_edges));
    defer c_api.lattice_edge_result_free(writer_edges);
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_edge_result_count(writer_edges));

    var invisible_prop: lattice_value = undefined;
    try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_node_get_property(read_txn, alice, "name", &invisible_prop));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(read_txn, alice, &exists));
    try std.testing.expect(!exists);

    var read_ids: ?[*]lattice_node_id = null;
    var read_count: usize = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_get_nodes_by_label_txn(read_txn, "Person", "Person".len, &read_ids, &read_count),
    );
    defer c_api.lattice_free_node_ids(read_ids, read_count);
    try std.testing.expectEqual(@as(usize, 0), read_count);

    var read_all_ids: ?[*]lattice_node_id = null;
    var read_all_count: usize = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_get_all_nodes_txn(read_txn, &read_all_ids, &read_all_count),
    );
    defer c_api.lattice_free_node_ids(read_all_ids, read_all_count);
    try std.testing.expectEqual(@as(usize, 1), read_all_count);
    try std.testing.expectEqual(company, read_all_ids.?[0]);

    var public_ids: ?[*]lattice_node_id = null;
    var public_count: usize = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_get_nodes_by_label(db, "Person", "Person".len, &public_ids, &public_count),
    );
    defer c_api.lattice_free_node_ids(public_ids, public_count);
    try std.testing.expectEqual(@as(usize, 0), public_count);

    var read_edges: ?*c_api.lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_incoming(read_txn, company, &read_edges));
    defer c_api.lattice_edge_result_free(read_edges);
    try std.testing.expectEqual(@as(u32, 0), c_api.lattice_edge_result_count(read_edges));

    var query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n:Person) RETURN count(n)", &query));
    defer c_api.lattice_query_free(query);

    var writer_result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, write_txn, &writer_result));
    defer c_api.lattice_result_free(writer_result);
    try expectSingleIntCell(writer_result, 1);

    var read_result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, read_txn, &read_result));
    defer c_api.lattice_result_free(read_result);
    try expectSingleIntCell(read_result, 0);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(write_txn));

    var stale_result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, read_txn, &stale_result));
    defer c_api.lattice_result_free(stale_result);
    try expectSingleIntCell(stale_result, 0);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(read_txn));

    var after_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &after_txn));
    defer _ = c_api.lattice_commit(after_txn);

    var after_result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, after_txn, &after_result));
    defer c_api.lattice_result_free(after_result);
    try expectSingleIntCell(after_result, 1);
}

test "c_api: txn-scoped vector and fts searches hide uncommitted changes" {
    const path = "/tmp/lattice_capi_txn_search_snapshot_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = true,
        .vector_dimensions = 4,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_fts_index_create(db, "Document", "text"),
    );

    var write_txn: ?*lattice_txn = null;
    var read_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &write_txn));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &read_txn));

    var doc: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(write_txn, "Document", &doc));

    const query_vector = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_set_vector(write_txn, doc, "embedding", &query_vector, query_vector.len),
    );
    const fts_val = lattice_value{ .value_type = .string, .data = .{ .string_val = .{
        .ptr = "machine learning systems",
        .len = "machine learning systems".len,
    } } };
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_set_property(write_txn, doc, "text", &fts_val),
    );

    var writer_vector: ?*lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_vector_search_txn(write_txn, &query_vector, query_vector.len, 5, 0, &writer_vector),
    );
    defer c_api.lattice_vector_result_free(writer_vector);
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_vector_result_count(writer_vector));

    var writer_fts: ?*lattice_fts_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_fts_search_txn(write_txn, "Document", "text", "machine learning", "machine learning".len, 5, &writer_fts),
    );
    defer c_api.lattice_fts_result_free(writer_fts);
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_fts_result_count(writer_fts));

    var read_vector: ?*lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_vector_search_txn(read_txn, &query_vector, query_vector.len, 5, 0, &read_vector),
    );
    defer c_api.lattice_vector_result_free(read_vector);
    try std.testing.expectEqual(@as(u32, 0), c_api.lattice_vector_result_count(read_vector));

    var public_vector: ?*lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_vector_search(db, &query_vector, query_vector.len, 5, 0, &public_vector),
    );
    defer c_api.lattice_vector_result_free(public_vector);
    try std.testing.expectEqual(@as(u32, 0), c_api.lattice_vector_result_count(public_vector));

    var read_fts: ?*lattice_fts_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_fts_search_txn(read_txn, "Document", "text", "machine learning", "machine learning".len, 5, &read_fts),
    );
    defer c_api.lattice_fts_result_free(read_fts);
    try std.testing.expectEqual(@as(u32, 0), c_api.lattice_fts_result_count(read_fts));

    var public_fts: ?*lattice_fts_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_fts_search(db, "Document", "text", "machine learning", "machine learning".len, 5, &public_fts),
    );
    defer c_api.lattice_fts_result_free(public_fts);
    try std.testing.expectEqual(@as(u32, 0), c_api.lattice_fts_result_count(public_fts));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(write_txn));

    var stale_vector: ?*lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_vector_search_txn(read_txn, &query_vector, query_vector.len, 5, 0, &stale_vector),
    );
    defer c_api.lattice_vector_result_free(stale_vector);
    try std.testing.expectEqual(@as(u32, 0), c_api.lattice_vector_result_count(stale_vector));

    var stale_fts: ?*lattice_fts_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_fts_search_txn(read_txn, "Document", "text", "machine learning", "machine learning".len, 5, &stale_fts),
    );
    defer c_api.lattice_fts_result_free(stale_fts);
    try std.testing.expectEqual(@as(u32, 0), c_api.lattice_fts_result_count(stale_fts));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(read_txn));

    var after_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &after_txn));
    defer _ = c_api.lattice_commit(after_txn);

    var after_vector: ?*lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_vector_search_txn(after_txn, &query_vector, query_vector.len, 5, 0, &after_vector),
    );
    defer c_api.lattice_vector_result_free(after_vector);
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_vector_result_count(after_vector));

    var after_fts: ?*lattice_fts_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_fts_search_txn(after_txn, "Document", "text", "machine learning", "machine learning".len, 5, &after_fts),
    );
    defer c_api.lattice_fts_result_free(after_fts);
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_fts_result_count(after_fts));
}

test "c_api: vector dimension validation returns invalid argument" {
    const zero_path = "/tmp/lattice_capi_vector_zero_dims_test.db";
    @import("compat").fs.cwd().deleteFile(zero_path) catch {};
    defer @import("compat").fs.cwd().deleteFile(zero_path) catch {};

    var db: ?*lattice_database = null;
    const zero_options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = true,
        .vector_dimensions = 0,
    };
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_open(zero_path, &zero_options, &db));
    try std.testing.expect(db == null);

    const too_large_path = "/tmp/lattice_capi_vector_too_large_dims_test.db";
    @import("compat").fs.cwd().deleteFile(too_large_path) catch {};
    defer @import("compat").fs.cwd().deleteFile(too_large_path) catch {};

    const too_large_options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = true,
        .vector_dimensions = 4097,
    };
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_open(too_large_path, &too_large_options, &db));
    try std.testing.expect(db == null);

    const path = "/tmp/lattice_capi_vector_wrong_dims_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = true,
        .vector_dimensions = 4,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    defer _ = c_api.lattice_rollback(txn);

    var node: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Document", &node));

    const short_vector = [_]f32{ 1.0, 2.0, 3.0 };
    try std.testing.expectEqual(
        lattice_error.err_invalid_arg,
        c_api.lattice_node_set_vector(txn, node, "embedding", &short_vector, short_vector.len),
    );

    const dummy: f32 = 1.0;
    var result: ?*lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.err_invalid_arg,
        c_api.lattice_vector_search(db, &dummy, 4097, 1, 0, &result),
    );
    try std.testing.expect(result == null);
}

test "c_api: vector search supports large vectors" {
    const path = "/tmp/lattice_capi_large_vector_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 8,
        .page_size = 4096,
        .enable_vector = true,
        .vector_dimensions = 1536,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var node: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Document", &node));

    var embedding: [1536]f32 = [_]f32{0.0} ** 1536;
    embedding[0] = 1.0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_set_vector(txn, node, "embedding", &embedding, embedding.len),
    );
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    var result: ?*lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_vector_search(db, &embedding, embedding.len, 1, 0, &result),
    );
    defer c_api.lattice_vector_result_free(result);

    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_vector_result_count(result));
    var found_node: lattice_node_id = 0;
    var distance: f32 = 0.0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_vector_result_get(result, 0, &found_node, &distance));
    try std.testing.expectEqual(node, found_node);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), distance, 0.001);
}

// ============================================================================
// Utility Function Tests
// ============================================================================

test "c_api: version returns valid string" {
    const version = c_api.lattice_version();
    try std.testing.expect(version != null);
    const ver_str = std.mem.sliceTo(version, 0);
    try std.testing.expectEqualStrings(lattice.VERSION, ver_str);
}

test "c_api: error messages are valid" {
    // Test all error codes have messages
    const errors = [_]lattice_error{
        .ok,
        .err,
        .err_io,
        .err_corruption,
        .err_not_found,
        .err_already_exists,
        .err_invalid_arg,
        .err_txn_aborted,
        .err_lock_timeout,
        .err_read_only,
        .err_full,
        .err_version_mismatch,
        .err_checksum,
        .err_out_of_memory,
        .err_unsupported,
        .err_value_too_large,
    };

    for (errors) |err| {
        const msg = c_api.lattice_error_message(err);
        try std.testing.expect(msg != null);
        const msg_str = std.mem.sliceTo(msg, 0);
        try std.testing.expect(msg_str.len > 0);
    }
}

test "c_api: null argument handling" {
    // Various null argument tests
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_close(null));

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_begin(null, .read_write, null));
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_begin(null, .read_write, &txn));
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_commit(null));
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_rollback(null));

    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_node_create(null, "Label", &node_id));
}

// ============================================================================
// Memory Management Tests
// ============================================================================

test "c_api: string allocation and free" {
    const path = "/tmp/lattice_capi_string_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Create node and get labels multiple times to test memory management
    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "TestLabel", &node_id));

    // Get and free labels multiple times
    for (0..10) |_| {
        var labels: [*c]u8 = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_labels(txn, node_id, &labels));
        c_api.lattice_free_string(labels);
    }

    // Free null should be safe
    c_api.lattice_free_string(null);

    _ = c_api.lattice_commit(txn);
}

test "c_api: result set iteration and cleanup" {
    const path = "/tmp/lattice_capi_result_cleanup_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    // Create test data
    for (0..5) |_| {
        var node_id: lattice_node_id = 0;
        _ = c_api.lattice_node_create(txn, "Item", &node_id);
    }

    // Execute multiple queries to test cleanup
    for (0..3) |_| {
        var query: ?*lattice_query = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n:Item) RETURN n", &query));

        var result: ?*lattice_result = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, txn, &result));

        // Iterate through results
        while (c_api.lattice_result_next(result)) {
            var value: lattice_value = undefined;
            _ = c_api.lattice_result_get(result, 0, &value);
        }

        c_api.lattice_result_free(result);
        c_api.lattice_query_free(query);
    }

    _ = c_api.lattice_commit(txn);
}

// ============================================================================
// Concurrency: database-level calls against writers and close
// ============================================================================

const ConcurrentAccessState = struct {
    db: ?*lattice_database,
    writer_done: std.atomic.Value(bool) = .init(false),
    failures: std.atomic.Value(u32) = .init(0),
    reads: std.atomic.Value(u32) = .init(0),

    fn fail(self: *ConcurrentAccessState) void {
        _ = self.failures.fetchAdd(1, .monotonic);
    }
};

fn concurrentVectorWriter(state: *ConcurrentAccessState, iterations: usize) void {
    defer state.writer_done.store(true, .release);
    var i: usize = 0;
    while (i < iterations) : (i += 1) {
        var txn: ?*lattice_txn = null;
        if (c_api.lattice_begin(state.db, .read_write, &txn) != .ok) return state.fail();
        var node: lattice_node_id = 0;
        if (c_api.lattice_node_create(txn, "Doc", &node) != .ok) return state.fail();
        const vector = [_]f32{
            @floatFromInt(i % 7),
            1.0,
            @floatFromInt(i % 3),
            @as(f32, @floatFromInt(i % 11)) / 11.0,
        };
        if (c_api.lattice_node_set_vector(txn, node, "embedding", &vector, vector.len) != .ok) return state.fail();
        var payload = lattice_value{ .value_type = .int, .data = .{ .int_val = @intCast(i) } };
        if (c_api.lattice_stream_publish(txn, "events".ptr, "events".len, null, 0, &payload) != .ok) return state.fail();
        if (c_api.lattice_commit(txn) != .ok) return state.fail();
    }
}

fn concurrentDatabaseReader(state: *ConcurrentAccessState) void {
    const query = [_]f32{ 1.0, 1.0, 1.0, 0.5 };
    while (!state.writer_done.load(.acquire)) {
        var vector_result: ?*lattice_vector_result = null;
        if (c_api.lattice_vector_search(state.db, &query, query.len, 5, 0, &vector_result) != .ok) return state.fail();
        c_api.lattice_vector_result_free(vector_result);

        var ids: ?[*]lattice_node_id = null;
        var count: usize = 0;
        if (c_api.lattice_get_nodes_by_label(state.db, "Doc", 3, &ids, &count) != .ok) return state.fail();
        c_api.lattice_free_node_ids(ids, count);

        var batch: ?*lattice_stream_batch = null;
        if (c_api.lattice_stream_read(state.db, "events".ptr, "events".len, 0, 16, 0, &batch) != .ok) return state.fail();
        c_api.lattice_stream_batch_free(batch);

        var last: u64 = 0;
        if (c_api.lattice_stream_get_last_sequence(state.db, "events".ptr, "events".len, &last) != .ok) return state.fail();
        var exists = false;
        var offset: u64 = 0;
        if (c_api.lattice_stream_get_offset(state.db, "events".ptr, "events".len, "reader".ptr, "reader".len, &exists, &offset) != .ok) return state.fail();

        var entries: u32 = 0;
        if (c_api.lattice_query_cache_stats(state.db, &entries, null, null) != .ok) return state.fail();
        if (c_api.lattice_query_cache_clear(state.db) != .ok) return state.fail();

        _ = state.reads.fetchAdd(1, .monotonic);
    }
}

test "c_api: database-level reads are safe against a concurrent writer" {
    const path = "/tmp/lattice_capi_concurrent_db_reads_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 16,
        .page_size = 4096,
        .enable_vector = true,
        .vector_dimensions = 4,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    const writer_commits = 60;
    var state = ConcurrentAccessState{ .db = db };
    var readers: [2]std.Thread = undefined;
    for (&readers) |*reader| {
        reader.* = try std.Thread.spawn(.{}, concurrentDatabaseReader, .{&state});
    }
    const writer = try std.Thread.spawn(.{}, concurrentVectorWriter, .{ &state, writer_commits });
    writer.join();
    for (readers) |reader| reader.join();

    try std.testing.expectEqual(@as(u32, 0), state.failures.load(.monotonic));
    try std.testing.expect(state.reads.load(.monotonic) > 0);

    var ids: ?[*]lattice_node_id = null;
    var count: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_get_nodes_by_label(db, "Doc", 3, &ids, &count));
    defer c_api.lattice_free_node_ids(ids, count);
    try std.testing.expectEqual(@as(usize, writer_commits), count);
}

const BlockedStreamReader = struct {
    db: ?*lattice_database,
    started: std.atomic.Value(bool) = .init(false),
    rc: lattice_error = .ok,
    elapsed_ms: i64 = 0,

    fn run(self: *BlockedStreamReader) void {
        self.started.store(true, .release);
        const start = @import("compat").milliTimestamp();
        var batch: ?*lattice_stream_batch = null;
        self.rc = c_api.lattice_stream_read(self.db, "events".ptr, "events".len, 0, 10, 5000, &batch);
        self.elapsed_ms = @import("compat").milliTimestamp() - start;
        c_api.lattice_stream_batch_free(batch);
    }
};

test "c_api: close wakes a stream reader blocked on the database" {
    const path = "/tmp/lattice_capi_close_wakes_stream_reader_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));

    var reader = BlockedStreamReader{ .db = db };
    const thread = try std.Thread.spawn(.{}, BlockedStreamReader.run, .{&reader});
    while (!reader.started.load(.acquire)) std.atomic.spinLoopHint();
    // Let the reader reach its wait. Closing must neither free the database
    // under it nor be refused because of it: the reader is woken and leaves.
    @import("compat").sleep(200 * std.time.ns_per_ms);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    thread.join();

    try std.testing.expectEqual(lattice_error.err_invalid_arg, reader.rc);
    try std.testing.expect(reader.elapsed_ms < 4000);
}

// ============================================================================
// Transaction handles after the transaction ends
// ============================================================================

fn openScratchDb(comptime path: [:0]const u8) !?*lattice_database {
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    return db;
}

fn removeScratchDb(comptime path: [:0]const u8) void {
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
}

test "c_api: a finished transaction handle never reaches a later transaction" {
    const path = "/tmp/lattice_capi_stale_txn_no_alias_test.db";
    const db = try openScratchDb(path);
    defer removeScratchDb(path);

    var first: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &first));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(first));

    // Begin and finish many more, keeping the last one open. However the
    // allocator reuses memory, the first handle must stay dead.
    var live: ?*lattice_txn = null;
    for (0..500) |i| {
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &live));
        if (i == 499) break;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(live));
    }
    try std.testing.expect(live != first);

    var node: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.err_txn_aborted, c_api.lattice_node_create(first, "Stale", &node));
    try std.testing.expectEqual(lattice_error.err_txn_aborted, c_api.lattice_commit(first));
    try std.testing.expectEqual(lattice_error.err_txn_aborted, c_api.lattice_rollback(first));

    var query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "RETURN 1", &query));
    var result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.err_txn_aborted, c_api.lattice_query_execute(query, first, &result));
    c_api.lattice_query_free(query);

    // The live transaction is untouched by all of that.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(live, "Live", &node));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(live));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    // Still recognised as an ended transaction after the database is gone,
    // while an arbitrary pointer is not a transaction at all.
    try std.testing.expectEqual(lattice_error.err_txn_aborted, c_api.lattice_commit(first));
    var not_a_handle: u64 = 0;
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_commit(@ptrCast(&not_a_handle)));
}

const TxnUser = struct {
    txn: ?*lattice_txn,
    stop: std.atomic.Value(bool) = .init(false),
    ok_calls: std.atomic.Value(u32) = .init(0),
    unexpected: std.atomic.Value(u32) = .init(0),

    fn run(self: *TxnUser) void {
        var saw_end = false;
        while (!self.stop.load(.acquire)) {
            var exists = false;
            switch (c_api.lattice_node_exists(self.txn, 1, &exists)) {
                .ok => {
                    if (saw_end) _ = self.unexpected.fetchAdd(1, .monotonic);
                    _ = self.ok_calls.fetchAdd(1, .monotonic);
                },
                .err_txn_aborted => saw_end = true,
                else => _ = self.unexpected.fetchAdd(1, .monotonic),
            }
        }
    }
};

test "c_api: ending a transaction while another thread uses it is safe" {
    const path = "/tmp/lattice_capi_txn_end_while_used_test.db";
    const db = try openScratchDb(path);
    defer removeScratchDb(path);

    for (0..20) |_| {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));

        var users = [_]TxnUser{ .{ .txn = txn }, .{ .txn = txn } };
        var threads: [users.len]std.Thread = undefined;
        for (&users, &threads) |*user, *thread| thread.* = try std.Thread.spawn(.{}, TxnUser.run, .{user});
        while (users[0].ok_calls.load(.monotonic) == 0 or users[1].ok_calls.load(.monotonic) == 0) {
            std.atomic.spinLoopHint();
        }

        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(txn));
        for (&users) |*user| user.stop.store(true, .release);
        for (threads) |thread| thread.join();
        for (users) |user| try std.testing.expectEqual(@as(u32, 0), user.unexpected.load(.monotonic));
    }

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
}

test "c_api: a freed handle never reaches a later handle of the same kind" {
    // An allocator that reuses memory puts the second handle where the first
    // one was. Freeing or using the first again must not touch the second.
    const path = "/tmp/lattice_capi_stale_handle_no_alias_test.db";
    const db = try openScratchDb(path);
    defer removeScratchDb(path);

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    var node: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node));
    var other: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Thing", &other));
    var edge: lattice_edge_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, node, other, "OWNS", &edge));

    var first_query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n:Person) RETURN n", &first_query));
    var first_result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(first_query, txn, &first_result));
    c_api.lattice_result_free(first_result);
    c_api.lattice_query_free(first_query);

    var query: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n:Person) RETURN n", &query));
    var result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, txn, &result));
    try std.testing.expect(query != first_query);
    try std.testing.expect(result != first_result);

    // Stale handles: rejected, and freeing them again does nothing.
    try std.testing.expect(!c_api.lattice_result_next(first_result));
    try std.testing.expectEqual(@as(u32, 0), c_api.lattice_result_column_count(first_result));
    var stale_result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_query_execute(first_query, txn, &stale_result));
    c_api.lattice_result_free(first_result);
    c_api.lattice_query_free(first_query);

    var edges_first: ?*lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, node, &edges_first));
    c_api.lattice_edge_result_free(edges_first);
    var edges: ?*lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, node, &edges));
    c_api.lattice_edge_result_free(edges_first);
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_edge_result_count(edges));
    c_api.lattice_edge_result_free(edges);

    // The live handles still work.
    try std.testing.expectEqual(@as(u32, 1), c_api.lattice_result_column_count(result));
    try std.testing.expect(c_api.lattice_result_next(result));
    try std.testing.expect(!c_api.lattice_result_next(result));
    c_api.lattice_result_free(result);
    c_api.lattice_query_free(query);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    // A closed database handle stays closed when another is opened.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
    const second_path = "/tmp/lattice_capi_stale_handle_no_alias_second_test.db";
    const second = try openScratchDb(second_path);
    defer removeScratchDb(second_path);
    try std.testing.expect(second != db);
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_close(db));
    var second_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_begin(db, .read_only, &second_txn));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(second, .read_only, &second_txn));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(second_txn));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(second));
}

test "c_api: edge result types are NUL-terminated" {
    const path = "/tmp/lattice_capi_edge_type_nul_test.db";
    const db = try openScratchDb(path);
    defer removeScratchDb(path);
    defer _ = c_api.lattice_close(db);

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    var a: lattice_node_id = 0;
    var b: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &a));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &b));
    // Lengths that land on and off an allocation boundary.
    const types = [_][:0]const u8{ "KNOWS", "KNOWS", "EIGHTCHR", "SIXTEEN_CHARS_AB", "KNOWS" };
    for (types) |edge_type| {
        var edge: lattice_edge_id = 0;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, a, b, edge_type.ptr, &edge));
    }

    var edges: ?*lattice_edge_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_get_outgoing(txn, a, &edges));
    defer c_api.lattice_edge_result_free(edges);
    const count = c_api.lattice_edge_result_count(edges);
    try std.testing.expectEqual(@as(u32, types.len), count);

    var seen = [_]usize{0} ** types.len;
    for (0..count) |i| {
        var source: lattice_node_id = 0;
        var target: lattice_node_id = 0;
        var type_ptr: [*c]const u8 = null;
        var type_len: c_uint = 0;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_result_get(edges, @intCast(i), &source, &target, &type_ptr, &type_len));
        try std.testing.expectEqual(@as(u8, 0), type_ptr[type_len]);
        try std.testing.expectEqual(@as(usize, type_len), std.mem.len(type_ptr));
        for (types, 0..) |edge_type, t| {
            if (std.mem.eql(u8, edge_type, type_ptr[0..type_len])) seen[t] += 1;
        }
    }
    // KNOWS matches its three entries each time; the others once.
    try std.testing.expectEqual([_]usize{ 3, 3, 1, 1, 3 }, seen);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
}

test "c_api: embedding client keeps its own copy of the config strings" {
    // Bind a one-shot loopback HTTP server so we both verify the copied
    // URI/model/api_key over the wire and avoid closed-port
    // `STATUS_CONNECTION_REFUSED` (`NTSTATUS=0xc0000236`) crashes in Zig 0.16's
    // Windows stdlib (`netConnectIpWindows`). Skip cleanly in networkless sandboxes.
    const io = std.testing.io;
    const listen_addr = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    var server = listen_addr.listen(io, .{ .reuse_address = true }) catch return error.SkipZigTest;
    defer server.deinit(io);

    const ServerCtx = struct {
        server: *std.Io.net.Server,
        io: std.Io,
        saw_path: bool = false,
        saw_model: bool = false,
        saw_auth: bool = false,

        fn run(ctx: *@This()) void {
            var stream = ctx.server.accept(ctx.io) catch return;
            defer stream.close(ctx.io);

            var req_buf: [2048]u8 = undefined;
            var total: usize = 0;
            while (total < req_buf.len) {
                var dest: [1][]u8 = .{req_buf[total..]};
                const n = ctx.io.vtable.netRead(ctx.io.userdata, stream.socket.handle, &dest) catch break;
                if (n == 0) break;
                total += n;
                if (std.mem.indexOf(u8, req_buf[0..total], "\r\n\r\n")) |hdr_end| {
                    if (std.mem.indexOf(u8, req_buf[hdr_end + 4 .. total], "nomic-embed-text") != null) break;
                }
            }
            const received = req_buf[0..total];
            ctx.saw_path = std.mem.indexOf(u8, received, "POST /api/embeddings ") != null;
            ctx.saw_model = std.mem.indexOf(u8, received, "\"nomic-embed-text\"") != null;
            ctx.saw_auth = std.mem.indexOf(u8, received, "Bearer test-secret-key") != null;

            const resp =
                "HTTP/1.1 200 OK\r\n" ++
                "Content-Type: application/json\r\n" ++
                "Content-Length: 26\r\n" ++
                "Connection: close\r\n\r\n" ++
                "{\"embedding\":[0.25,-0.75]}";
            var w_buf: [256]u8 = undefined;
            var writer = stream.writer(ctx.io, &w_buf);
            writer.interface.writeAll(resp) catch return;
            writer.interface.flush() catch return;
        }
    };

    const port: u16 = server.socket.address.getPort();
    var server_ctx = ServerCtx{
        .server = &server,
        .io = io,
    };
    const server_thread = try std.Thread.spawn(.{}, ServerCtx.run, .{&server_ctx});
    defer server_thread.join();

    var url_buf: [96]u8 = undefined;
    const url_str = try std.fmt.bufPrint(&url_buf, "http://127.0.0.1:{d}/api/embeddings", .{port});
    const endpoint = try std.testing.allocator.dupeZ(u8, url_str);
    const model = try std.testing.allocator.dupeZ(u8, "nomic-embed-text");
    const api_key = try std.testing.allocator.dupeZ(u8, "test-secret-key");
    const config = c_api.lattice_embedding_config{
        .endpoint = endpoint.ptr,
        .model = model.ptr,
        .api_format = .ollama,
        .api_key = api_key.ptr,
        .timeout_ms = 2000,
    };
    var client: ?*c_api.lattice_embedding_client = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_embedding_client_create(&config, &client));
    defer c_api.lattice_embedding_client_free(client);

    @memset(endpoint, ' ');
    @memset(model, ' ');
    @memset(api_key, ' ');
    std.testing.allocator.free(endpoint);
    std.testing.allocator.free(model);
    std.testing.allocator.free(api_key);

    var vector: ?[*]f32 = null;
    var dims: u32 = 0;
    const text = "hello";
    const rc = c_api.lattice_embedding_client_embed(client, text, text.len, &vector, &dims);
    defer if (vector) |v| c_api.lattice_hash_embed_free(v, dims);

    try std.testing.expectEqual(lattice_error.ok, rc);
    try std.testing.expectEqual(@as(u32, 2), dims);
    try std.testing.expectApproxEqAbs(@as(f32, 0.25), vector.?[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, -0.75), vector.?[1], 1e-6);
    try std.testing.expect(server_ctx.saw_path);
    try std.testing.expect(server_ctx.saw_model);
    try std.testing.expect(server_ctx.saw_auth);
}

test "c_api: enum values a C caller made up are rejected, not trusted" {
    // C can pass any int where the header names an enum. Call the exports
    // the way C does, with plain ints.
    const error_message: *const fn (c_int) callconv(.c) [*c]const u8 = @ptrCast(&c_api.lattice_error_message);
    try std.testing.expectEqualStrings("Unknown error", std.mem.span(error_message(-999)));
    try std.testing.expectEqualStrings("Not found", std.mem.span(error_message(-4)));

    const path = "/tmp/lattice_capi_unknown_enum_test.db";
    const db = try openScratchDb(path);
    defer removeScratchDb(path);
    defer _ = c_api.lattice_close(db);

    const begin: *const fn (?*lattice_database, c_int, ?*?*lattice_txn) callconv(.c) lattice_error = @ptrCast(&c_api.lattice_begin);
    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.err_invalid_arg, begin(db, 7, &txn));
    try std.testing.expect(txn == null);
    try std.testing.expectEqual(lattice_error.ok, begin(db, 1, &txn));

    var node: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &node));
    var bogus: lattice_value = undefined;
    @memset(std.mem.asBytes(&bogus), 0);
    @as(*c_int, @ptrCast(&bogus.value_type)).* = 99;
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_node_set_property(txn, node, "k", &bogus));
    c_api.lattice_value_free(&bogus); // nothing to free; must not crash
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    var config = c_api.lattice_embedding_config{
        .endpoint = "http://127.0.0.1:9/api/embeddings",
        .model = "m",
        .api_format = .ollama,
        .api_key = null,
        .timeout_ms = 0,
    };
    @as(*c_int, @ptrCast(&config.api_format)).* = 5;
    var client: ?*c_api.lattice_embedding_client = null;
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_embedding_client_create(&config, &client));
    try std.testing.expect(client == null);
}

test "c_api: batch insert treats an empty label as no label" {
    const path = "/tmp/lattice_capi_batch_empty_label_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = true,
        .vector_dimensions = 2,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer removeScratchDb(path);
    defer _ = c_api.lattice_close(db);

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    const vec = [_]f32{ 1, 0 };
    const specs = [_]c_api.lattice_node_with_vector{
        .{ .label = "", .vector = &vec, .dimensions = 2 },
        .{ .label = "Doc", .vector = &vec, .dimensions = 2 },
    };
    var ids: [2]lattice_node_id = undefined;
    var created: u32 = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_batch_insert(txn, &specs, 2, &ids, &created));
    try std.testing.expectEqual(@as(u32, 2), created);

    const expected = [_][]const u8{ "", "Doc" };
    for (ids, expected) |id, want| {
        var labels: [*c]u8 = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_labels(txn, id, &labels));
        defer c_api.lattice_free_string(labels);
        try std.testing.expectEqualStrings(want, std.mem.span(labels));
    }
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    // No node carries a label named "".
    var empty_ids: ?[*]lattice_node_id = null;
    var empty_count: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_get_nodes_by_label(db, "", 0, &empty_ids, &empty_count));
    defer c_api.lattice_free_node_ids(empty_ids, empty_count);
    try std.testing.expectEqual(@as(usize, 0), empty_count);
}

test "c_api: set_vector rejects a key other than embedding" {
    const path = "/tmp/lattice_capi_set_vector_key_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = true,
        .vector_dimensions = 2,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer removeScratchDb(path);
    defer _ = c_api.lattice_close(db);

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    var node: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &node));
    const first = [_]f32{ 1, 0 };
    const second = [_]f32{ 0, 1 };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, node, "embedding", &first, 2));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, node, "", &first, 2));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, node, null, &first, 2));
    // Used to succeed and overwrite the one vector the node has.
    try std.testing.expectEqual(lattice_error.err_unsupported, c_api.lattice_node_set_vector(txn, node, "title_vec", &second, 2));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    var results: ?*lattice_vector_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_vector_search(db, &first, 2, 1, 0, &results));
    defer c_api.lattice_vector_result_free(results);
    var found: lattice_node_id = 0;
    var distance: f32 = 1;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_vector_result_get(results, 0, &found, &distance));
    try std.testing.expectEqual(node, found);
    try std.testing.expect(distance < 1e-3);
}

fn expectNoVector(txn: ?*lattice_txn, node: lattice_node_id) !void {
    var vector: ?[*]f32 = null;
    var dims: u32 = 99;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_vector(txn, node, "embedding", &vector, &dims));
    try std.testing.expect(vector == null);
    try std.testing.expectEqual(@as(u32, 0), dims);
}

fn expectVector(txn: ?*lattice_txn, node: lattice_node_id, expected: []const f32) !void {
    var vector: ?[*]f32 = null;
    var dims: u32 = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_vector(txn, node, null, &vector, &dims));
    defer c_api.lattice_free_vector(vector, dims);
    try std.testing.expectEqual(@as(u32, @intCast(expected.len)), dims);
    for (expected, vector.?[0..dims]) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
}

fn vectorSearchCount(db: ?*lattice_database, query: []const f32) !u32 {
    var results: ?*lattice_vector_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_vector_search(db, query.ptr, @intCast(query.len), 10, 0, &results));
    defer c_api.lattice_vector_result_free(results);
    return c_api.lattice_vector_result_count(results);
}

test "c_api: get_vector and remove_vector" {
    const path = "/tmp/lvc_capi_vector_crud_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = true,
        .vector_dimensions = 2,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer removeScratchDb(path);
    defer _ = c_api.lattice_close(db);

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    var node: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &node));
    try expectNoVector(txn, node);
    // An uncommitted vector reads back as written...
    const vector = [_]f32{ 3, 4 };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, node, "embedding", &vector, 2));
    try expectVector(txn, node, &vector);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    // ...and a committed one normalised, under the default cosine metric.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));
    try expectVector(txn, node, &.{ 0.6, 0.8 });
    var missing: ?[*]f32 = null;
    var missing_dims: u32 = 0;
    try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_node_get_vector(txn, node + 100, "", &missing, &missing_dims));
    try std.testing.expect(missing == null);
    try std.testing.expectEqual(lattice_error.err_unsupported, c_api.lattice_node_get_vector(txn, node, "title_vec", &missing, &missing_dims));
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_node_get_vector(txn, node, null, null, &missing_dims));
    try std.testing.expectEqual(lattice_error.err_read_only, c_api.lattice_node_remove_vector(txn, node, "embedding"));
    _ = c_api.lattice_rollback(txn);
    try std.testing.expectEqual(@as(u32, 1), try vectorSearchCount(db, &vector));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    try std.testing.expectEqual(lattice_error.err_unsupported, c_api.lattice_node_remove_vector(txn, node, "title_vec"));
    try std.testing.expectEqual(lattice_error.err_not_found, c_api.lattice_node_remove_vector(txn, node + 100, null));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_remove_vector(txn, node, "embedding"));
    try expectNoVector(txn, node);
    // Removing it again changes nothing.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_remove_vector(txn, node, ""));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    try std.testing.expectEqual(@as(u32, 0), try vectorSearchCount(db, &vector));

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));
    try expectNoVector(txn, node);
    var exists = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node, &exists));
    try std.testing.expect(exists);
    _ = c_api.lattice_rollback(txn);
}

test "c_api: vector calls on a database without a vector index return UNSUPPORTED, not IO" {
    const path = "/tmp/lattice_capi_no_vector_index_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer removeScratchDb(path);
    var options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 2,
    };
    const vector = [_]f32{ 1, 0 };
    var node: lattice_node_id = 0;
    {
        var db: ?*lattice_database = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
        defer _ = c_api.lattice_close(db);

        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "N", &node));
        // These returned LATTICE_ERROR_IO, which reads like a disk fault.
        try std.testing.expectEqual(lattice_error.err_unsupported, c_api.lattice_node_set_vector(txn, node, "embedding", &vector, 2));
        try std.testing.expectEqual(lattice_error.err_unsupported, c_api.lattice_node_set_vector(txn, node, null, &vector, 2));
        // Whatever the length: the missing index is the answer, not the size.
        const long = [_]f32{ 1, 0, 0 };
        try std.testing.expectEqual(lattice_error.err_unsupported, c_api.lattice_node_set_vector(txn, node, "", &long, 3));

        // Refused before it creates a node.
        const specs = [_]c_api.lattice_node_with_vector{
            .{ .label = "N", .vector = &vector, .dimensions = 2 },
            .{ .label = "N", .vector = &vector, .dimensions = 2 },
        };
        var ids = [_]lattice_node_id{ 0, 0 };
        var created: u32 = 99;
        try std.testing.expectEqual(lattice_error.err_unsupported, c_api.lattice_batch_insert(txn, &specs, specs.len, &ids, &created));
        try std.testing.expectEqual(@as(u32, 0), created);
        var exists = true;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(txn, node + 1, &exists));
        try std.testing.expect(!exists);

        // Reading finds no vector and removing has nothing to remove, as before.
        try expectNoVector(txn, node);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_remove_vector(txn, node, "embedding"));

        var results: ?*lattice_vector_result = null;
        try std.testing.expectEqual(lattice_error.err_unsupported, c_api.lattice_vector_search_txn(txn, &vector, 2, 1, 0, &results));
        try std.testing.expect(results == null);
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
        try std.testing.expectEqual(lattice_error.err_unsupported, c_api.lattice_vector_search(db, &vector, 2, 1, 0, &results));
        try std.testing.expect(results == null);
    }

    // Opening it with vectors on adds the index, and the same call succeeds.
    options.create = false;
    options.enable_vector = true;
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer _ = c_api.lattice_close(db);
    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, node, "embedding", &vector, 2));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    try std.testing.expectEqual(@as(u32, 1), try vectorSearchCount(db, &vector));
}

fn cacheEntries(db: ?*lattice_database) !u32 {
    var entries: u32 = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_cache_stats(db, &entries, null, null));
    return entries;
}

fn runCount(db: ?*lattice_database, query: ?*lattice_query) !usize {
    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &txn));
    defer _ = c_api.lattice_rollback(txn);
    var result: ?*lattice_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(query, txn, &result));
    defer c_api.lattice_result_free(result);
    var rows: usize = 0;
    while (c_api.lattice_result_next(result)) rows += 1;
    return rows;
}

test "c_api: a prepared query is parsed once and outlives cache clears and eviction" {
    const path = "/tmp/lattice_capi_prepared_once_test.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};

    var db: ?*lattice_database = null;
    const options = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 0,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &options, &db));
    defer {
        _ = c_api.lattice_close(db);
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    var node_id: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Person", &node_id));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    var read: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n:Person) RETURN n", &read));
    defer c_api.lattice_query_free(read);
    var write: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "CREATE (n:Person) RETURN n", &write));
    defer c_api.lattice_query_free(write);
    try std.testing.expect(!c_api.lattice_query_writes(read));
    try std.testing.expect(c_api.lattice_query_writes(write));

    // Prepare parsed and cached it; executing it twice looks nothing up.
    var hits: u64 = 0;
    var misses: u64 = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_cache_stats(db, null, &hits, &misses));
    try std.testing.expectEqual(@as(u64, 2), misses);
    try std.testing.expectEqual(@as(usize, 2), try runCount(db, read));
    try std.testing.expectEqual(@as(usize, 2), try runCount(db, read));
    var hits_after: u64 = 0;
    var misses_after: u64 = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_cache_stats(db, null, &hits_after, &misses_after));
    try std.testing.expectEqual(hits, hits_after);
    try std.testing.expectEqual(misses, misses_after);

    // A clear keeps what open queries hold, and frees it once they close.
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_cache_clear(db));
    try std.testing.expectEqual(@as(u32, 2), try cacheEntries(db));
    try std.testing.expectEqual(@as(usize, 2), try runCount(db, read));

    // Many other queries evict everything else; the prepared one still runs.
    var buf: [64]u8 = undefined;
    for (0..300) |i| {
        const cypher = try std.fmt.bufPrintZ(&buf, "UNWIND [{d}] AS x RETURN x", .{i});
        var other: ?*lattice_query = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, cypher.ptr, &other));
        try std.testing.expectEqual(@as(usize, 1), try runCount(db, other));
        c_api.lattice_query_free(other);
    }
    try std.testing.expectEqual(@as(usize, 2), try runCount(db, read));

    // A query that does not parse still prepares, reads as not writing, and
    // reports its error with a location when it runs.
    var broken: ?*lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, "MATCH (n RETURN n", &broken));
    defer c_api.lattice_query_free(broken);
    try std.testing.expect(!c_api.lattice_query_writes(broken));
    var ro: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &ro));
    defer _ = c_api.lattice_rollback(ro);
    var result: ?*lattice_result = null;
    try std.testing.expect(c_api.lattice_query_execute(broken, ro, &result) != .ok);
    try std.testing.expectEqual(lattice_query_error_stage.parse, c_api.lattice_query_last_error_stage(broken));
    try std.testing.expect(c_api.lattice_query_last_error_has_location(broken));
}

fn intVal(v: i64) lattice_value {
    return .{
        .value_type = .int,
        .data = .{ .int_val = v },
    };
}

fn stringVal(s: []const u8) lattice_value {
    return .{
        .value_type = .string,
        .data = .{ .string_val = .{ .ptr = s.ptr, .len = s.len } },
    };
}

test "c_api: parallel multi-core readers execute concurrently alongside interleaved writers" {
    const path = "/tmp/lattice_capi_parallel_rwlock_stress.ltdb";
    removeScratchDb(path);
    defer removeScratchDb(path);

    const dims: u16 = 32;
    const options = lattice_open_options_v2{
        .struct_size = @sizeOf(lattice_open_options_v2),
        .create = true,
        .read_only = false,
        .page_size = 4096,
        // Small cache (1 MB) forces concurrent buffer-pool clean-frame evictions
        // and cold/hot vector page fetches across threads.
        .cache_size_mb = 1,
        .enable_wal = true,
        .enable_vector = true,
        .vector_dimensions = dims,
    };

    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open_v2(path, &options, &db));
    defer _ = c_api.lattice_close(db);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_property_index_create(db, "Doc", "seq"));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_fts_index_create(db, "Doc", "body"));

    const initial_nodes: usize = 64;
    var base_ids: [initial_nodes]lattice_node_id = undefined;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        for (0..initial_nodes) |i| {
            var nid: lattice_node_id = 0;
            try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Doc", &nid));
            base_ids[i] = nid;

            var seq_val = intVal(@intCast(i));
            try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, nid, "seq", &seq_val));

            var body_buf: [64]u8 = undefined;
            const body = try std.fmt.bufPrint(&body_buf, "parallel lattice document token{d}", .{i % 8});
            var body_val = stringVal(body);
            try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, nid, "body", &body_val));

            var vec = [_]f32{0.0} ** dims;
            vec[i % dims] = 1.0;
            vec[(i + 1) % dims] = 0.25;
            try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, nid, "embedding", &vec, dims));

            if (i > 0) {
                var eid: c_api.lattice_edge_id = 0;
                try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, base_ids[i - 1], nid, "NEXT", &eid));
            }
        }
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    const SharedCtx = struct {
        db: ?*lattice_database,
        base_ids: []const lattice_node_id,
        failed: std.atomic.Value(bool) = .init(false),
        writers_done: std.atomic.Value(bool) = .init(false),
        total_reads: std.atomic.Value(usize) = .init(0),

        fn readerMain(ctx: *@This(), tid: usize) void {
            var q_cypher: ?*lattice_query = null;
            if (c_api.lattice_query_prepare(
                ctx.db,
                "MATCH (d:Doc)-[:NEXT]->(n:Doc) WHERE d.seq >= $low RETURN d.seq, n.seq ORDER BY d.seq LIMIT 8",
                &q_cypher,
            ) != .ok) {
                ctx.failed.store(true, .release);
                return;
            }
            defer c_api.lattice_query_free(q_cypher);

            var probe = [_]f32{0.0} ** dims;
            probe[tid % dims] = 1.0;
            probe[(tid + 1) % dims] = 0.25;

            var iter: usize = 0;
            while (iter < 40 or !ctx.writers_done.load(.acquire)) : (iter += 1) {
                // 1. Direct HNSW two-tier SQ8+f32 vector search under shared lock
                var vres: ?*c_api.lattice_vector_result = null;
                if (c_api.lattice_vector_search(ctx.db, &probe, dims, 5, 32, &vres) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }
                if (c_api.lattice_vector_result_count(vres) < 5) {
                    c_api.lattice_vector_result_free(vres);
                    ctx.failed.store(true, .release);
                    return;
                }
                c_api.lattice_vector_result_free(vres);

                // 2. Direct FTS search under shared lock
                const fts_q = "parallel";
                var fres: ?*c_api.lattice_fts_result = null;
                if (c_api.lattice_fts_search(ctx.db, "Doc", "body", fts_q.ptr, fts_q.len, 10, &fres) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }
                if (c_api.lattice_fts_result_count(fres) == 0) {
                    c_api.lattice_fts_result_free(fres);
                    ctx.failed.store(true, .release);
                    return;
                }
                c_api.lattice_fts_result_free(fres);

                // 3. Read-only transaction executing Cypher + property index + edge + node property reads
                var low_val = intVal(@intCast((iter + tid) % 30));
                if (c_api.lattice_query_bind(q_cypher, "low", &low_val) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }

                var ro_txn: ?*lattice_txn = null;
                if (c_api.lattice_begin(ctx.db, .read_only, &ro_txn) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }

                var qres: ?*lattice_result = null;
                if (c_api.lattice_query_execute(q_cypher, ro_txn, &qres) != .ok) {
                    _ = c_api.lattice_rollback(ro_txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                var rows: usize = 0;
                while (c_api.lattice_result_next(qres)) : (rows += 1) {
                    var v0: lattice_value = undefined;
                    if (c_api.lattice_result_get(qres, 0, &v0) != .ok or v0.value_type != .int) {
                        c_api.lattice_result_free(qres);
                        _ = c_api.lattice_rollback(ro_txn);
                        ctx.failed.store(true, .release);
                        return;
                    }
                }
                c_api.lattice_result_free(qres);
                if (rows == 0) {
                    _ = c_api.lattice_rollback(ro_txn);
                    ctx.failed.store(true, .release);
                    return;
                }

                // Direct node + property index + outgoing edges read inside the same read_only txn
                const target_nid = ctx.base_ids[(iter + tid) % (ctx.base_ids.len - 1)];
                var prop_out: lattice_value = undefined;
                if (c_api.lattice_node_get_property(ro_txn, target_nid, "body", &prop_out) != .ok) {
                    _ = c_api.lattice_rollback(ro_txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                c_api.lattice_value_free(&prop_out);

                var eres: ?*c_api.lattice_edge_result = null;
                if (c_api.lattice_edge_get_outgoing(ro_txn, target_nid, &eres) != .ok) {
                    _ = c_api.lattice_rollback(ro_txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                if (c_api.lattice_edge_result_count(eres) == 0) {
                    c_api.lattice_edge_result_free(eres);
                    _ = c_api.lattice_rollback(ro_txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                c_api.lattice_edge_result_free(eres);

                var seek_val = intVal(@intCast(tid % 16));
                var found_ids: ?[*]lattice_node_id = null;
                var found_count: usize = 0;
                if (c_api.lattice_nodes_find_by_label_property(ro_txn, "Doc", "seq", &seek_val, 4, &found_ids, &found_count) != .ok or found_count == 0) {
                    if (found_ids != null) c_api.lattice_free_node_ids(found_ids, found_count);
                    _ = c_api.lattice_rollback(ro_txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                c_api.lattice_free_node_ids(found_ids, found_count);

                if (c_api.lattice_rollback(ro_txn) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }

                // 4. Concurrent non-blocking changefeed poll
                const cf = "__lattice_changes";
                var batch: ?*c_api.lattice_stream_batch = null;
                if (c_api.lattice_stream_read(ctx.db, cf.ptr, cf.len, 0, 8, 0, &batch) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }
                c_api.lattice_stream_batch_free(batch);

                _ = ctx.total_reads.fetchAdd(1, .monotonic);
            }
        }

        fn writerMain(ctx: *@This()) void {
            defer ctx.writers_done.store(true, .release);
            for (0..24) |w| {
                var txn: ?*lattice_txn = null;
                if (c_api.lattice_begin(ctx.db, .read_write, &txn) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }
                var nid: lattice_node_id = 0;
                if (c_api.lattice_node_create(txn, "Doc", &nid) != .ok) {
                    _ = c_api.lattice_rollback(txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                var seq_val = intVal(@intCast(1000 + w));
                if (c_api.lattice_node_set_property(txn, nid, "seq", &seq_val) != .ok) {
                    _ = c_api.lattice_rollback(txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                var body_val = stringVal("parallel writer document");
                if (c_api.lattice_node_set_property(txn, nid, "body", &body_val) != .ok) {
                    _ = c_api.lattice_rollback(txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                var vec = [_]f32{0.0} ** dims;
                vec[w % dims] = 1.0;
                if (c_api.lattice_node_set_vector(txn, nid, "embedding", &vec, dims) != .ok) {
                    _ = c_api.lattice_rollback(txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                var eid: c_api.lattice_edge_id = 0;
                if (c_api.lattice_edge_create(txn, ctx.base_ids[w % ctx.base_ids.len], nid, "NEXT", &eid) != .ok) {
                    _ = c_api.lattice_rollback(txn);
                    ctx.failed.store(true, .release);
                    return;
                }
                if (c_api.lattice_commit(txn) != .ok) {
                    _ = c_api.lattice_rollback(txn);
                    ctx.failed.store(true, .release);
                    return;
                }
            }
        }
    };

    var shared = SharedCtx{
        .db = db,
        .base_ids = &base_ids,
    };

    const reader_count = 6;
    var reader_threads: [reader_count]std.Thread = undefined;
    for (0..reader_count) |t| {
        reader_threads[t] = try std.Thread.spawn(.{}, SharedCtx.readerMain, .{ &shared, t });
    }
    const writer_thread = try std.Thread.spawn(.{}, SharedCtx.writerMain, .{&shared});

    writer_thread.join();
    for (reader_threads) |th| th.join();

    try std.testing.expect(!shared.failed.load(.acquire));
    try std.testing.expect(shared.total_reads.load(.acquire) >= reader_count * 40);
}

test "c_api: packed batch query FFI encodes LPR1 wire format, diagnostics, and mutations" {
    const path = "/tmp/lattice_capi_packed_query.ltdb";
    removeScratchDb(path);
    defer removeScratchDb(path);

    const options = lattice_open_options_v2{
        .struct_size = @sizeOf(lattice_open_options_v2),
        .create = true,
        .read_only = false,
        .page_size = 4096,
        .cache_size_mb = 4,
        .enable_wal = true,
        .enable_vector = true,
        .vector_dimensions = 3,
    };

    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open_v2(path, &options, &db));
    defer _ = c_api.lattice_close(db);

    // 1. Mutating query via lattice_database_query_packed with parameters
    const vec_vals = [_]f32{ 1.0, 0.0, 0.0 };
    const create_cypher = "CREATE (n:Item {name: $name, score: $score, flag: $flag, embedding: $vec}) RETURN n, n.name, n.score, n.flag, n.embedding, [1, 'x'], {k: 42}, null";
    const params = [_]c_api.lattice_query_param{
        .{ .name = "name", .value = stringVal("alpha") },
        .{ .name = "score", .value = .{ .value_type = .float, .data = .{ .float_val = 3.5 } } },
        .{ .name = "flag", .value = .{ .value_type = .bool, .data = .{ .bool_val = true } } },
        .{
            .name = "vec",
            .value = .{
                .value_type = .vector,
                .data = .{ .vector_val = .{ .ptr = &vec_vals, .dimensions = 3 } },
            },
        },
    };

    var packed_res: ?*c_api.lattice_packed_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_database_query_packed(db, create_cypher.ptr, create_cypher.len, &params, params.len, &packed_res),
    );
    defer c_api.lattice_packed_result_free(packed_res);

    var raw_ptr: [*c]const u8 = null;
    var raw_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_packed_result_data(packed_res, &raw_ptr, &raw_len));
    try std.testing.expect(raw_ptr != null and raw_len > 16);

    const buf = raw_ptr[0..raw_len];
    try std.testing.expectEqual(c_api.LATTICE_PACKED_RESULT_MAGIC, std.mem.readInt(u32, buf[0..4], .little));
    try std.testing.expectEqual(c_api.LATTICE_PACKED_RESULT_VERSION, std.mem.readInt(u32, buf[4..8], .little));
    try std.testing.expectEqual(@as(u32, 8), std.mem.readInt(u32, buf[8..12], .little));
    try std.testing.expectEqual(@as(u32, 1), std.mem.readInt(u32, buf[12..16], .little));

    // 2. Read-only query via lattice_query_execute_packed verifies persisted write
    var ro_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &ro_txn));
    defer _ = c_api.lattice_rollback(ro_txn);

    var q: ?*lattice_query = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_query_prepare(db, "MATCH (n:Item) RETURN n.name, n.score", &q),
    );
    defer c_api.lattice_query_free(q);

    var ro_packed: ?*c_api.lattice_packed_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute_packed(q, ro_txn, &ro_packed));
    defer c_api.lattice_packed_result_free(ro_packed);

    var ro_ptr: [*c]const u8 = null;
    var ro_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_packed_result_data(ro_packed, &ro_ptr, &ro_len));
    const ro_buf = ro_ptr[0..ro_len];
    try std.testing.expectEqual(@as(u32, 2), std.mem.readInt(u32, ro_buf[8..12], .little));
    try std.testing.expectEqual(@as(u32, 1), std.mem.readInt(u32, ro_buf[12..16], .little));

    // 3. Parse failure returns structured diagnostics on lattice_packed_result
    const bad_cypher = "MATCH (n RETURN n";
    var err_packed: ?*c_api.lattice_packed_result = null;
    try std.testing.expect(
        c_api.lattice_database_query_packed(db, bad_cypher.ptr, bad_cypher.len, null, 0, &err_packed) != .ok,
    );
    defer c_api.lattice_packed_result_free(err_packed);
    try std.testing.expect(err_packed != null);
    try std.testing.expectEqual(lattice_query_error_stage.parse, c_api.lattice_packed_result_error_stage(err_packed));
    try std.testing.expect(c_api.lattice_packed_result_error_message(err_packed) != null);
    var line: u32 = 0;
    var col: u32 = 0;
    var span: u32 = 0;
    try std.testing.expect(c_api.lattice_packed_result_error_has_location(err_packed, &line, &col, &span));
    try std.testing.expect(line >= 1 and col >= 1);
}

test "c_api: scoped per-(Label, property) vector indexes create, set/get/remove, search, and drop" {
    const path = "/tmp/lattice_c_api_scoped_vectors.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var options = c_api.lattice_open_options_v2{
        .create = true,
        .enable_vector = false,
    };
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open_v2(path, &options, &db));
    defer _ = c_api.lattice_close(db);

    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_vector_index_create(db, "Doc", "title_vec", 4, @intFromEnum(c_api.lattice_vector_metric.cosine), 16, 128),
    );
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_vector_index_create(db, "Doc", "body_vec", 3, @intFromEnum(c_api.lattice_vector_metric.euclidean), 12, 100),
    );

    var exists = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_vector_index_exists(db, "Doc", "title_vec", &exists));
    try std.testing.expect(exists);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_vector_index_exists(db, "Doc", "missing", &exists));
    try std.testing.expect(!exists);

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
    var n1: c_api.lattice_node_id = 0;
    var n2: c_api.lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Doc", &n1));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Doc", &n2));

    const t1 = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    const t2 = [_]f32{ 0.0, 1.0, 0.0, 0.0 };
    const b1 = [_]f32{ 0.0, 0.0, 0.0 };
    const b2 = [_]f32{ 5.0, 0.0, 0.0 };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, n1, "title_vec", &t1, 4));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, n2, "title_vec", &t2, 4));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, n1, "body_vec", &b1, 3));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, n2, "body_vec", &b2, 3));

    // Read-your-own-writes search inside txn
    const q_body = [_]f32{ 4.9, 0.0, 0.0 };
    var txn_res: ?*c_api.lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_vector_search_index_txn(txn, "Doc", "body_vec", &q_body, 3, 2, 0, &txn_res),
    );
    defer c_api.lattice_vector_result_free(txn_res);
    try std.testing.expectEqual(@as(u32, 2), c_api.lattice_vector_result_count(txn_res));
    var top_id: c_api.lattice_node_id = 0;
    var top_dist: f32 = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_vector_result_get(txn_res, 0, &top_id, &top_dist));
    try std.testing.expectEqual(n2, top_id);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    // Committed search and get_vector / remove_vector
    var db_res: ?*c_api.lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_vector_search_index(db, "Doc", "title_vec", &t1, 4, 2, 0, &db_res),
    );
    defer c_api.lattice_vector_result_free(db_res);
    try std.testing.expectEqual(@as(u32, 2), c_api.lattice_vector_result_count(db_res));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_vector_result_get(db_res, 0, &top_id, &top_dist));
    try std.testing.expectEqual(n1, top_id);

    var ro_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &ro_txn));
    defer _ = c_api.lattice_rollback(ro_txn);
    var vec_out: ?[*]f32 = null;
    var dims_out: u32 = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_vector(ro_txn, n2, "body_vec", &vec_out, &dims_out));
    defer c_api.lattice_free_vector(vec_out, dims_out);
    try std.testing.expectEqual(@as(u32, 3), dims_out);
    try std.testing.expectApproxEqAbs(@as(f32, 5.0), vec_out.?[0], 1e-4);

    _ = c_api.lattice_rollback(ro_txn);
    ro_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_vector_index_drop(db, "Doc", "body_vec"));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_vector_index_exists(db, "Doc", "body_vec", &exists));
    try std.testing.expect(!exists);
}

test "c_api: online hot backup runs concurrently with multi-threaded readers and open read-only txn" {
    const src_path = "/tmp/lattice_c_api_hot_backup_src.ltdb";
    const src_wal = "/tmp/lattice_c_api_hot_backup_src.ltdb-wal";
    const dst_path = "/tmp/lattice_c_api_hot_backup_dst.ltdb";
    const dst_wal = "/tmp/lattice_c_api_hot_backup_dst.ltdb-wal";

    for ([_][]const u8{ src_path, src_wal, dst_path, dst_wal }) |p| {
        @import("compat").fs.cwd().deleteFile(p) catch {};
    }
    defer for ([_][]const u8{ src_path, src_wal, dst_path, dst_wal }) |p| {
        @import("compat").fs.cwd().deleteFile(p) catch {};
    };

    var opts = c_api.lattice_open_options_v2{
        .create = true,
        .enable_vector = false,
    };
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open_v2(src_path, &opts, &db));
    defer _ = c_api.lattice_close(db);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_set_auto_checkpoint(db, 0, 0));
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_vector_index_create(db, "Doc", "emb", 4, @intFromEnum(c_api.lattice_vector_metric.cosine), 12, 64),
    );
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_fts_index_create(db, "Doc", "body"));

    // Populate committed WAL + HNSW + FTS state.
    for (0..80) |i| {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        var nid: c_api.lattice_node_id = 0;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Doc", &nid));
        var seq_val = intVal(@intCast(i));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, nid, "seq", &seq_val));
        var body_val = stringVal("concurrent online backup verification text");
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, nid, "body", &body_val));
        const vec = [_]f32{ @floatFromInt((i % 7) + 1), 0.5, 0.25, 0.125 };
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, nid, "emb", &vec, 4));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    // Active read-write transaction causes backup to return err_lock_timeout.
    {
        var wtxn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &wtxn));
        try std.testing.expectEqual(lattice_error.err_lock_timeout, c_api.lattice_database_backup(db, dst_path, null));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(wtxn));
    }

    // Empty / same-path destination returns err_invalid_arg.
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_database_backup(db, "", null));
    try std.testing.expectEqual(lattice_error.err_invalid_arg, c_api.lattice_database_backup(db, src_path, null));

    // Keep an active read-only transaction open AND run 4 concurrent reader threads while backing up repeatedly.
    var ro_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &ro_txn));
    defer if (ro_txn != null) {
        _ = c_api.lattice_rollback(ro_txn);
    };

    const ReaderCtx = struct {
        db: ?*lattice_database,
        stop: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
        failed: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
        reads: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),

        fn run(ctx: *@This()) void {
            const probe = [_]f32{ 1.0, 0.5, 0.25, 0.125 };
            const fts_q = "verification";
            const cypher_q = "MATCH (d:Doc) RETURN count(d)";
            while (!ctx.stop.load(.acquire)) {
                var packed_res: ?*c_api.lattice_packed_result = null;
                if (c_api.lattice_database_query_packed(ctx.db, cypher_q.ptr, cypher_q.len, null, 0, &packed_res) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }
                c_api.lattice_packed_result_free(packed_res);

                var vres: ?*c_api.lattice_vector_result = null;
                if (c_api.lattice_vector_search_index(ctx.db, "Doc", "emb", &probe, 4, 5, 0, &vres) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }
                if (c_api.lattice_vector_result_count(vres) != 5) {
                    c_api.lattice_vector_result_free(vres);
                    ctx.failed.store(true, .release);
                    return;
                }
                c_api.lattice_vector_result_free(vres);

                var fres: ?*c_api.lattice_fts_result = null;
                if (c_api.lattice_fts_search(ctx.db, "Doc", "body", fts_q.ptr, fts_q.len, 5, &fres) != .ok) {
                    ctx.failed.store(true, .release);
                    return;
                }
                c_api.lattice_fts_result_free(fres);

                _ = ctx.reads.fetchAdd(1, .monotonic);
            }
        }
    };

    var ctx = ReaderCtx{ .db = db };
    var threads: [4]std.Thread = undefined;
    for (0..threads.len) |t| {
        threads[t] = try std.Thread.spawn(.{}, ReaderCtx.run, .{&ctx});
    }

    var last_stats = std.mem.zeroes(c_api.lattice_backup_stats);
    for (0..4) |_| {
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_backup(db, dst_path, &last_stats));
        try std.testing.expect(last_stats.bytes_copied > 0);
        try std.testing.expect(last_stats.pages_copied > 0);
    }

    ctx.stop.store(true, .release);
    for (threads) |th| th.join();

    try std.testing.expect(!ctx.failed.load(.acquire));
    try std.testing.expect(ctx.reads.load(.monotonic) > 0);

    _ = c_api.lattice_rollback(ro_txn);
    ro_txn = null;

    // Verify reopened backup has all 80 docs, scoped vector index, and FTS.
    var open_ro = c_api.lattice_open_options_v2{};
    var restored: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open_v2(dst_path, &open_ro, &restored));
    defer _ = c_api.lattice_close(restored);

    var exists = false;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_vector_index_exists(restored, "Doc", "emb", &exists));
    try std.testing.expect(exists);

    const probe = [_]f32{ 1.0, 0.5, 0.25, 0.125 };
    var vres: ?*c_api.lattice_vector_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_vector_search_index(restored, "Doc", "emb", &probe, 4, 5, 0, &vres));
    defer c_api.lattice_vector_result_free(vres);
    try std.testing.expectEqual(@as(u32, 5), c_api.lattice_vector_result_count(vres));
}

test "c_api: personalized pagerank and hybrid budgeted context retrieval" {
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(":memory:", null, &db));
    defer _ = c_api.lattice_close(db);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_fts_index_create(db, "Note", "body"));
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_vector_index_create(db, "Note", "vec", 4, @intFromEnum(c_api.lattice_vector_metric.cosine), 8, 32),
    );

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var n1: lattice_node_id = 0;
    var n2: lattice_node_id = 0;
    var n3: lattice_node_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Note", &n1));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Note", &n2));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Topic", &n3));

    var b1 = stringVal("forward push personalized pagerank in zig");
    var b2 = stringVal("sub-millisecond local graph context assembly");
    var t3 = stringVal("GraphRAG Architecture");
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, n1, "body", &b1));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, n2, "body", &b2));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, n3, "name", &t3));

    const v1 = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    const v2 = [_]f32{ 0.9, 0.1, 0.0, 0.0 };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, n1, "vec", &v1, 4));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_vector(txn, n2, "vec", &v2, 4));

    var e1: lattice_edge_id = 0;
    var e2: lattice_edge_id = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, n1, n3, "COVERS", &e1));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_edge_create(txn, n2, n3, "COVERS", &e2));

    // Uncommitted snapshot PPR inside active transaction works cleanly!
    const seeds = [_]lattice_node_id{n1};
    const weights = [_]f64{1.0};
    var txn_ppr: ?*c_api.lattice_ppr_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_graph_ppr_txn(txn, &seeds, &weights, 1, 0.85, 1e-4, 2, 10, true, &txn_ppr),
    );
    try std.testing.expectEqual(@as(u32, 3), c_api.lattice_ppr_result_count(txn_ppr));
    c_api.lattice_ppr_result_free(txn_ppr);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    // Invalid damping is rejected.
    var bad_ppr: ?*c_api.lattice_ppr_result = null;
    try std.testing.expectEqual(
        lattice_error.err_invalid_arg,
        c_api.lattice_graph_ppr(db, &seeds, null, 1, 1.2, 1e-4, 2, 10, true, &bad_ppr),
    );

    // Database-level PPR
    var ppr_res: ?*c_api.lattice_ppr_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_graph_ppr(db, &seeds, null, 1, 0.85, 1e-4, 2, 10, true, &ppr_res),
    );
    defer c_api.lattice_ppr_result_free(ppr_res);
    try std.testing.expectEqual(@as(u32, 3), c_api.lattice_ppr_result_count(ppr_res));

    var top_id: lattice_node_id = 0;
    var top_score: f64 = 0.0;
    var top_hop: u16 = 99;
    var top_seed = false;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_ppr_result_get(ppr_res, 0, &top_id, &top_score, &top_hop, &top_seed),
    );
    try std.testing.expectEqual(n1, top_id);
    try std.testing.expect(top_seed);
    try std.testing.expectEqual(@as(u16, 0), top_hop);
    try std.testing.expect(top_score > 0.0);

    // Hybrid retrieve_context
    const qtext = "personalized pagerank";
    const qvec = [_]f32{ 0.95, 0.05, 0.0, 0.0 };
    var ctx_opts = c_api.lattice_context_options{
        .query_text = qtext.ptr,
        .query_text_len = qtext.len,
        .query_vector = &qvec,
        .query_vector_dims = 4,
        .max_hops = 2,
        .max_nodes = 10,
        .max_tokens = 400,
        .penalize_hubs = true,
    };
    var ctx_res: ?*c_api.lattice_context_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_retrieve_context(db, &ctx_opts, &ctx_res));
    defer c_api.lattice_context_result_free(ctx_res);

    try std.testing.expectEqual(@as(u32, 3), c_api.lattice_context_result_node_count(ctx_res));
    try std.testing.expectEqual(@as(u32, 2), c_api.lattice_context_result_edge_count(ctx_res));

    var eid: lattice_edge_id = 0;
    var esrc: lattice_node_id = 0;
    var etgt: lattice_node_id = 0;
    var etype_ptr: [*c]const u8 = null;
    var etype_len: u32 = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_context_result_get_edge(ctx_res, 0, &eid, &esrc, &etgt, &etype_ptr, &etype_len),
    );
    try std.testing.expectEqualStrings("COVERS", etype_ptr[0..etype_len]);

    var text_ptr: [*c]const u8 = null;
    var text_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_context_result_text(ctx_res, &text_ptr, &text_len));
    try std.testing.expect(std.mem.indexOf(u8, text_ptr[0..text_len], "GraphRAG Architecture") != null);

    var json_ptr: [*c]const u8 = null;
    var json_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_context_result_json(ctx_res, &json_ptr, &json_len));
    try std.testing.expect(std.mem.indexOf(u8, json_ptr[0..json_len], "\"COVERS\"") != null);

    var est_tokens: u32 = 0;
    var is_trunc = true;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_context_result_stats(ctx_res, &est_tokens, &is_trunc));
    try std.testing.expect(est_tokens > 0);
    try std.testing.expect(!is_trunc);
}

test "c_api: lattice_database_fork parallel speculative branches over disk database" {
    const path = "/tmp/lattice_capi_fork_parallel.db";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var opts = c_api.lattice_open_options_v2{ .create = true };
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open_v2(path, &opts, &db));
    var db_open = true;
    defer if (db_open) {
        _ = c_api.lattice_close(db);
    };

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        for (0..25) |i| {
            var nid: lattice_node_id = 0;
            try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Item", &nid));
            var v = intVal(@intCast(i));
            try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_set_property(txn, nid, "idx", &v));
        }
        // Active write transaction blocks fork with err_lock_timeout.
        var blocked: ?*lattice_database = null;
        try std.testing.expectEqual(lattice_error.err_lock_timeout, c_api.lattice_database_fork(db, &blocked));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    // Spawn 4 speculative forks and run concurrent write workloads on 4 OS threads while parent also mutates & closes!
    var forks: [4]?*lattice_database = .{ null, null, null, null };
    for (0..4) |i| {
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_fork(db, &forks[i]));
    }
    defer for (forks) |f| {
        if (f != null) _ = c_api.lattice_close(f);
    };

    const BranchWorker = struct {
        fork_db: ?*lattice_database,
        branch_id: i64,
        ok: bool = false,

        fn run(self: *@This()) void {
            var txn: ?*lattice_txn = null;
            if (c_api.lattice_begin(self.fork_db, .read_write, &txn) != .ok) return;
            for (0..10) |_| {
                var nid: lattice_node_id = 0;
                if (c_api.lattice_node_create(txn, "Item", &nid) != .ok) return;
                var b = intVal(self.branch_id);
                if (c_api.lattice_node_set_property(txn, nid, "branch", &b) != .ok) return;
            }
            if (c_api.lattice_commit(txn) != .ok) return;

            var q: ?*lattice_query = null;
            if (c_api.lattice_query_prepare(self.fork_db, "MATCH (n:Item) RETURN count(n)", &q) != .ok) return;
            defer c_api.lattice_query_free(q);

            var rtxn: ?*lattice_txn = null;
            if (c_api.lattice_begin(self.fork_db, .read_only, &rtxn) != .ok) return;
            defer _ = c_api.lattice_rollback(rtxn);

            var res: ?*lattice_result = null;
            if (c_api.lattice_query_execute(q, rtxn, &res) != .ok) return;
            defer c_api.lattice_result_free(res);

            if (!c_api.lattice_result_next(res)) return;
            var cell: lattice_value = undefined;
            if (c_api.lattice_result_get(res, 0, &cell) != .ok) return;
            self.ok = (cell.value_type == .int and cell.data.int_val == 35);
        }
    };

    var workers: [4]BranchWorker = undefined;
    var threads: [4]std.Thread = undefined;
    for (0..4) |i| {
        workers[i] = .{ .fork_db = forks[i], .branch_id = @intCast(i + 1) };
        threads[i] = try std.Thread.spawn(.{}, BranchWorker.run, .{&workers[i]});
    }

    // Concurrently mutate & checkpoint the parent disk database, then close it!
    {
        var ptxn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &ptxn));
        var extra: lattice_node_id = 0;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(ptxn, "ParentOnly", &extra));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(ptxn));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_checkpoint(db, .truncate, null));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_close(db));
        db_open = false;
    }

    for (threads) |th| th.join();
    for (workers) |w| try std.testing.expect(w.ok);
}

test "c_api: observability metrics exporters slow-query recorder and fork diff/merge" {
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(":memory:", null, &db));
    defer _ = c_api.lattice_close(db);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_set_slow_query_threshold_us(db, 0));

    const create_q = "CREATE (a:Task {title: 'alpha'}) RETURN id(a)";
    var packed_res: ?*c_api.lattice_packed_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_query_packed(db, create_q.ptr, create_q.len, null, 0, &packed_res));
    c_api.lattice_packed_result_free(packed_res);

    // Fork, mutate fork, diff, and merge back via C API
    var fork_db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_fork(db, &fork_db));
    defer _ = c_api.lattice_close(fork_db);

    const fork_q = "MATCH (a:Task {title: 'alpha'}) SET a.done = true CREATE (b:Task {title: 'beta'})-[:NEXT]->(a)";
    var fork_res: ?*c_api.lattice_packed_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_query_packed(fork_db, fork_q.ptr, fork_q.len, null, 0, &fork_res));
    c_api.lattice_packed_result_free(fork_res);

    var diff_ptr: [*c]u8 = null;
    var diff_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_diff_json(fork_db, db, &diff_ptr, &diff_len));
    defer c_api.lattice_free_string(diff_ptr);
    try std.testing.expect(diff_len > 20);
    try std.testing.expect(std.mem.indexOf(u8, diff_ptr[0..diff_len], "\"nodes_added\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, diff_ptr[0..diff_len], "\"nodes_modified\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, diff_ptr[0..diff_len], "\"edges_added\":1") != null);

    var stats: c_api.lattice_merge_stats = .{};
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_merge_fork(db, fork_db, &stats));
    try std.testing.expectEqual(@as(u64, 1), stats.nodes_added);
    try std.testing.expectEqual(@as(u64, 1), stats.nodes_modified);
    try std.testing.expectEqual(@as(u64, 1), stats.edges_added);

    // Metrics JSON & Prometheus C API
    var m_json: [*c]u8 = null;
    var m_json_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_metrics_json(db, &m_json, &m_json_len));
    defer c_api.lattice_free_string(m_json);
    try std.testing.expect(std.mem.indexOf(u8, m_json[0..m_json_len], "\"nodes\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, m_json[0..m_json_len], "\"slow_queries\":[{") != null);

    var m_prom: [*c]u8 = null;
    var m_prom_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_metrics_prometheus(db, &m_prom, &m_prom_len));
    defer c_api.lattice_free_string(m_prom);
    try std.testing.expect(std.mem.indexOf(u8, m_prom[0..m_prom_len], "lattice_graph_nodes 2\n") != null);

    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_clear_slow_queries(db));
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_metrics_reset(db));
}

test "c_api: lattice_batch_insert_nodes creates multi-label property nodes and validates arguments" {
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(":memory:", null, &db));
    defer _ = c_api.lattice_close(db);

    var ro_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &ro_txn));
    defer _ = c_api.lattice_rollback(ro_txn);

    var created_out: u32 = 99;
    var dummy_id: c_api.lattice_node_id = 0;

    // Empty batch is a valid no-op.
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_batch_insert_nodes(ro_txn, null, 0, null, &created_out),
    );
    try std.testing.expectEqual(@as(u32, 0), created_out);

    // Null txn / count_out / nodes validation.
    const lbl_person: [*c]const u8 = "Person";
    const lbl_admin: [*c]const u8 = "Admin";
    const two_labels = [_][*c]const u8{ lbl_person, lbl_admin };
    const one_label = [_][*c]const u8{lbl_person};

    const minimal_spec = [_]c_api.lattice_node_spec{.{
        .labels = &one_label,
        .label_count = 1,
        .properties = null,
        .property_count = 0,
    }};

    try std.testing.expectEqual(
        lattice_error.err_invalid_arg,
        c_api.lattice_batch_insert_nodes(null, &minimal_spec, 1, &dummy_id, &created_out),
    );
    try std.testing.expectEqual(
        lattice_error.err_invalid_arg,
        c_api.lattice_batch_insert_nodes(ro_txn, &minimal_spec, 1, &dummy_id, null),
    );
    try std.testing.expectEqual(
        lattice_error.err_invalid_arg,
        c_api.lattice_batch_insert_nodes(ro_txn, null, 1, &dummy_id, &created_out),
    );
    try std.testing.expectEqual(
        lattice_error.err_read_only,
        c_api.lattice_batch_insert_nodes(ro_txn, &minimal_spec, 1, &dummy_id, &created_out),
    );

    var rw_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &rw_txn));

    // Empty label string in spec is rejected before mutating state.
    const empty_lbl: [*c]const u8 = "";
    const bad_labels = [_][*c]const u8{empty_lbl};
    const bad_spec = [_]c_api.lattice_node_spec{.{
        .labels = &bad_labels,
        .label_count = 1,
        .properties = null,
        .property_count = 0,
    }};
    try std.testing.expectEqual(
        lattice_error.err_invalid_arg,
        c_api.lattice_batch_insert_nodes(rw_txn, &bad_spec, 1, &dummy_id, &created_out),
    );

    // Prepare nested list + null (skipped) + scalar properties.
    var list_items = [_]c_api.lattice_value{
        .{ .value_type = .int, .data = .{ .int_val = 10 } },
        .{ .value_type = .int, .data = .{ .int_val = 20 } },
    };
    var c_list = c_api.lattice_list{
        .items = &list_items,
        .len = list_items.len,
    };

    const name_alice = "Alice";
    const props_0 = [_]c_api.lattice_property_entry{
        .{
            .key = "uid",
            .value = .{ .value_type = .int, .data = .{ .int_val = 100 } },
        },
        .{
            .key = "name",
            .value = .{
                .value_type = .string,
                .data = .{ .string_val = .{ .ptr = name_alice.ptr, .len = name_alice.len } },
            },
        },
        .{
            .key = "tags",
            .value = .{ .value_type = .list, .data = .{ .list_val = &c_list } },
        },
        .{
            .key = "skipped_null",
            .value = .{ .value_type = .null, .data = .{ .int_val = 0 } },
        },
    };

    const props_1 = [_]c_api.lattice_property_entry{
        .{
            .key = "uid",
            .value = .{ .value_type = .int, .data = .{ .int_val = 101 } },
        },
        .{
            .key = "active",
            .value = .{ .value_type = .bool, .data = .{ .bool_val = true } },
        },
    };

    const batch_specs = [_]c_api.lattice_node_spec{
        .{
            .labels = &two_labels,
            .label_count = 2,
            .properties = &props_0,
            .property_count = props_0.len,
        },
        .{
            .labels = &one_label,
            .label_count = 1,
            .properties = &props_1,
            .property_count = props_1.len,
        },
        .{
            .labels = null,
            .label_count = 0,
            .properties = null,
            .property_count = 0,
        },
    };

    var out_ids: [3]c_api.lattice_node_id = undefined;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_batch_insert_nodes(rw_txn, &batch_specs, batch_specs.len, &out_ids, &created_out),
    );
    try std.testing.expectEqual(@as(u32, 3), created_out);
    try std.testing.expect(out_ids[0] < out_ids[1] and out_ids[1] < out_ids[2]);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(rw_txn));

    // Verify stored labels, properties (null omitted), and Cypher visibility.
    var check_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &check_txn));
    defer _ = c_api.lattice_rollback(check_txn);

    var labels_str: [*c]u8 = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_get_labels(check_txn, out_ids[0], &labels_str));
    defer c_api.lattice_free_string(labels_str);
    try std.testing.expectEqualStrings("Person,Admin", std.mem.span(labels_str));

    var null_check: c_api.lattice_value = undefined;
    try std.testing.expectEqual(
        lattice_error.err_not_found,
        c_api.lattice_node_get_property(check_txn, out_ids[0], "skipped_null", &null_check),
    );

    var name_val: c_api.lattice_value = undefined;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_node_get_property(check_txn, out_ids[0], "name", &name_val),
    );
    defer c_api.lattice_value_free(&name_val);
    try std.testing.expectEqual(c_api.lattice_value_type.string, name_val.value_type);
    try std.testing.expectEqualStrings("Alice", name_val.data.string_val.ptr[0..name_val.data.string_val.len]);

    // Rollback of a subsequent batch leaves zero persisted nodes.
    var abort_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &abort_txn));
    var abort_id: c_api.lattice_node_id = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_batch_insert_nodes(abort_txn, &minimal_spec, 1, &abort_id, &created_out),
    );
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(abort_txn));

    var verify_txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &verify_txn));
    defer _ = c_api.lattice_rollback(verify_txn);
    var exists = true;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_exists(verify_txn, abort_id, &exists));
    try std.testing.expect(!exists);
}

test "c_api: lattice_cli_run executes embedded CLI commands" {
    if (@import("builtin").os.tag == .windows) {
        const bad_argv = [_]?[*:0]const u8{ "lattice", "version", "--nonexistent-flag" };
        try std.testing.expectEqual(@as(c_int, 1), c_api.lattice_cli_run(bad_argv.len, &bad_argv));
        return;
    }

    const posix_dup = struct {
        extern "c" fn dup(fd: c_int) c_int;
        extern "c" fn dup2(oldfd: c_int, newfd: c_int) c_int;
        extern "c" fn close(fd: c_int) c_int;
    };

    const path = "/tmp/lattice_capi_cli_run_test.ltdb";
    const out_path = "/tmp/lattice_capi_cli_run_stdout.txt";
    removeScratchDb(path);
    defer removeScratchDb(path);
    @import("compat").fs.cwd().deleteFile(out_path) catch {};
    defer @import("compat").fs.cwd().deleteFile(out_path) catch {};

    const out_file = try @import("compat").fs.cwd().createFile(out_path, .{ .read = true, .truncate = true });
    defer out_file.close();

    // Zig's `zig build test` runner uses fd 1 (stdout) for binary test IPC;
    // redirect fd 1 & fd 2 to a scratch file while exercising lattice_cli_run.
    const saved_stdout = posix_dup.dup(1);
    try std.testing.expect(saved_stdout >= 0);
    defer _ = posix_dup.close(saved_stdout);

    const saved_stderr = posix_dup.dup(2);
    try std.testing.expect(saved_stderr >= 0);
    defer _ = posix_dup.close(saved_stderr);

    try std.testing.expect(posix_dup.dup2(out_file.file.handle, 1) >= 0);
    defer _ = posix_dup.dup2(saved_stdout, 1);
    try std.testing.expect(posix_dup.dup2(out_file.file.handle, 2) >= 0);
    defer _ = posix_dup.dup2(saved_stderr, 2);

    const create_argv = [_]?[*:0]const u8{ "lattice", "create", path };
    try std.testing.expectEqual(@as(c_int, 0), c_api.lattice_cli_run(create_argv.len, &create_argv));

    const exec_argv = [_]?[*:0]const u8{
        "lattice",
        "exec",
        path,
        "--query=CREATE (a:Agent {name: 'EmbeddedCLI'})",
        "--format=json",
    };
    try std.testing.expectEqual(@as(c_int, 0), c_api.lattice_cli_run(exec_argv.len, &exec_argv));

    const check_argv = [_]?[*:0]const u8{ "lattice", "check", path, "--format=json" };
    try std.testing.expectEqual(@as(c_int, 0), c_api.lattice_cli_run(check_argv.len, &check_argv));

    // Verify invalid flag returns non-zero exit code instead of crashing
    const bad_argv = [_]?[*:0]const u8{ "lattice", "version", "--nonexistent-flag" };
    try std.testing.expectEqual(@as(c_int, 1), c_api.lattice_cli_run(bad_argv.len, &bad_argv));

    var captured: [1024]u8 = undefined;
    const n = try out_file.preadAll(&captured, 0);
    try std.testing.expect(std.mem.indexOf(u8, captured[0..n], "pages_checked") != null);
}

test "c_api: lattice_batch_insert_edges, lattice_resolve_entity, and wave-parallel lattice_batch_insert" {
    var db: ?*lattice_database = null;
    const open_opts = lattice_open_options{
        .create = true,
        .enable_vector = true,
        .vector_dimensions = 8,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(":memory:", &open_opts, &db));
    defer _ = c_api.lattice_close(db);

    // 1. Entity resolution + batch edge insert
    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));

    var res_a = c_api.lattice_resolve_entity_result{};
    const opts_a = c_api.lattice_resolve_entity_options{
        .label = "Entity",
        .name = "PostgreSQL",
        .create_if_missing = true,
        .record_alias = true,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_resolve_entity(txn, &opts_a, &res_a));
    try std.testing.expect(res_a.created);

    var res_a2 = c_api.lattice_resolve_entity_result{};
    const opts_a2 = c_api.lattice_resolve_entity_options{
        .label = "Entity",
        .name = "PostgrSQL",
        .create_if_missing = true,
        .record_alias = true,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_resolve_entity(txn, &opts_a2, &res_a2));
    try std.testing.expect(!res_a2.created);
    try std.testing.expectEqual(res_a.node_id, res_a2.node_id);
    try std.testing.expectEqual(c_api.lattice_entity_match_kind.fuzzy, res_a2.match_kind);

    var res_b = c_api.lattice_resolve_entity_result{};
    const opts_b = c_api.lattice_resolve_entity_options{
        .label = "Entity",
        .name = "LatticeDB",
        .create_if_missing = true,
        .record_alias = true,
    };
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_resolve_entity(txn, &opts_b, &res_b));
    try std.testing.expect(res_b.created);

    const edge_props = [_]c_api.lattice_property_entry{
        .{
            .key = "weight",
            .value = .{ .value_type = .float, .data = .{ .float_val = 0.95 } },
        },
        .{
            .key = "omitted",
            .value = .{ .value_type = .null, .data = .{ .bool_val = false } },
        },
    };
    const edge_specs = [_]c_api.lattice_edge_spec{
        .{
            .source = res_b.node_id,
            .target = res_a.node_id,
            .edge_type = "OUTPERFORMS",
            .properties = &edge_props,
            .property_count = edge_props.len,
        },
    };
    var edge_ids: [1]c_api.lattice_edge_id = undefined;
    var edges_created: u32 = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_batch_insert_edges(txn, &edge_specs, edge_specs.len, &edge_ids, &edges_created),
    );
    try std.testing.expectEqual(@as(u32, 1), edges_created);

    // Missing endpoint is rejected before creating partial edges
    const bad_edges = [_]c_api.lattice_edge_spec{
        .{
            .source = res_b.node_id,
            .target = 999_999,
            .edge_type = "BROKEN",
            .properties = null,
            .property_count = 0,
        },
    };
    try std.testing.expectEqual(
        lattice_error.err_not_found,
        c_api.lattice_batch_insert_edges(txn, &bad_edges, bad_edges.len, &edge_ids, &edges_created),
    );
    try std.testing.expectEqual(@as(u32, 0), edges_created);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));

    // 2. Wave-parallel batch vector insert (220 vectors >= 128 seed + 64 wave threshold)
    var vtxn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &vtxn));
    const vec_count = 220;
    var raw_vecs: [vec_count][8]f32 = undefined;
    var vec_specs: [vec_count]c_api.lattice_node_with_vector = undefined;
    var vec_ids: [vec_count]c_api.lattice_node_id = undefined;

    for (0..vec_count) |idx| {
        const fi: f32 = @floatFromInt(idx + 1);
        raw_vecs[idx] = .{
            @sin(fi * 0.13),
            @cos(fi * 0.13),
            @sin(fi * 0.29),
            @cos(fi * 0.29),
            @sin(fi * 0.47),
            @cos(fi * 0.47),
            @sin(fi * 0.71),
            @cos(fi * 0.71),
        };
        vec_specs[idx] = .{
            .label = "VecDoc",
            .vector = &raw_vecs[idx],
            .dimensions = 8,
        };
    }
    var vec_created: u32 = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_batch_insert(vtxn, &vec_specs, vec_count, &vec_ids, &vec_created),
    );
    try std.testing.expectEqual(@as(u32, vec_count), vec_created);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(vtxn));

    // Exact self-query on a wave-inserted node (index 200) must find itself as top-1 hit!
    var vres: ?*lattice_vector_result = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        c_api.lattice_vector_search(db, &raw_vecs[200], 8, 5, 64, &vres),
    );
    defer c_api.lattice_vector_result_free(vres);
    try std.testing.expect(c_api.lattice_vector_result_count(vres) >= 1);
    var top_id: c_api.lattice_node_id = 0;
    var top_dist: f32 = 1.0;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_vector_result_get(vres, 0, &top_id, &top_dist));
    try std.testing.expectEqual(vec_ids[200], top_id);
    try std.testing.expect(top_dist < 1e-4);
}

test "c_api: read-only database handle rejects lattice_begin read_write with LATTICE_ERROR_READ_ONLY" {
    const path = "/tmp/lattice_capi_ro_begin_guard_test.ltdb";
    removeScratchDb(path);
    defer removeScratchDb(path);

    {
        var opts = c_api.lattice_open_options{
            .create = true,
            .read_only = false,
            .cache_size_mb = 4,
            .page_size = 4096,
            .enable_vector = false,
            .vector_dimensions = 128,
        };
        var db: ?*c_api.lattice_database = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &opts, &db));
        defer _ = c_api.lattice_close(db);

        var txn: ?*c_api.lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_write, &txn));
        var nid: c_api.lattice_node_id = 0;
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_node_create(txn, "Doc", &nid));
        try std.testing.expectEqual(lattice_error.ok, c_api.lattice_commit(txn));
    }

    var ro_opts = c_api.lattice_open_options{
        .create = false,
        .read_only = true,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 128,
    };
    var ro_db: ?*c_api.lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &ro_opts, &ro_db));
    defer _ = c_api.lattice_close(ro_db);

    var wtxn: ?*c_api.lattice_txn = null;
    try std.testing.expectEqual(lattice_error.err_read_only, c_api.lattice_begin(ro_db, .read_write, &wtxn));
    try std.testing.expect(wtxn == null);

    var rtxn: ?*c_api.lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(ro_db, .read_only, &rtxn));
    try std.testing.expect(rtxn != null);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_rollback(rtxn));
}

test "c_api: merge_fork tracks touched entities and preserves concurrent post-fork parent mutations" {
    const path = "/tmp/lattice_capi_merge_fork_concurrent_parent_test.ltdb";
    removeScratchDb(path);
    defer removeScratchDb(path);

    var opts = c_api.lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 4,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 128,
    };
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_open(path, &opts, &db));
    defer _ = c_api.lattice_close(db);

    // 1. Seed pre-fork graph
    const seed_q =
        "CREATE (a:Task {name: 'alpha', state: 'init'}), " ++
        "(b:Task {name: 'bravo', state: 'init'}), " ++
        "(a)-[:LINK {w: 1}]->(b), " ++
        "(b)-[:KEEP {w: 7}]->(a)";
    var res: ?*c_api.lattice_packed_result = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_query_packed(db, seed_q.ptr, seed_q.len, null, 0, &res));
    c_api.lattice_packed_result_free(res);

    // 2. Fork isolated branch
    var fork_db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_fork(db, &fork_db));
    defer _ = c_api.lattice_close(fork_db);

    // 3. Mutate `alpha` + `LINK` + create `fork_child` on the fork
    const fork_q1 = "MATCH (a:Task {name: 'alpha'})-[r:LINK]->(b:Task {name: 'bravo'}) SET a.state = 'from_fork', r.w = 42";
    res = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_query_packed(fork_db, fork_q1.ptr, fork_q1.len, null, 0, &res));
    c_api.lattice_packed_result_free(res);

    const fork_q2 = "MATCH (a:Task {name: 'alpha'}) CREATE (a)-[:SPAWNED]->(:Task {name: 'fork_child', state: 'fork_new'})";
    res = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_query_packed(fork_db, fork_q2.ptr, fork_q2.len, null, 0, &res));
    c_api.lattice_packed_result_free(res);

    // 4. Concurrently mutate untouched `bravo` + `KEEP` + create colliding-ID `parent_child` on live parent `db`
    const parent_q1 = "MATCH (b:Task {name: 'bravo'})-[k:KEEP]->(a:Task {name: 'alpha'}) SET b.state = 'from_parent', k.w = 99";
    res = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_query_packed(db, parent_q1.ptr, parent_q1.len, null, 0, &res));
    c_api.lattice_packed_result_free(res);

    const parent_q2 = "MATCH (b:Task {name: 'bravo'}) CREATE (b)-[:PARENT_EDGE]->(:Task {name: 'parent_child', state: 'parent_new'})";
    res = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_query_packed(db, parent_q2.ptr, parent_q2.len, null, 0, &res));
    c_api.lattice_packed_result_free(res);

    // 5. O(|touched|) diff & merge_fork must report ONLY fork-touched mutations and preserve `bravo` & `KEEP`!
    var stats: c_api.lattice_merge_stats = .{};
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_database_merge_fork(db, fork_db, &stats));
    try std.testing.expectEqual(@as(u64, 1), stats.nodes_added);
    try std.testing.expectEqual(@as(u64, 1), stats.nodes_modified);
    try std.testing.expectEqual(@as(u64, 0), stats.nodes_deleted);
    try std.testing.expectEqual(@as(u64, 1), stats.edges_added);
    try std.testing.expectEqual(@as(u64, 1), stats.edges_modified);
    try std.testing.expectEqual(@as(u64, 0), stats.edges_deleted);

    // Verify merged parent graph state via Cypher
    const verify_q =
        "MATCH (a:Task {name: 'alpha'})-[r:LINK]->(b:Task {name: 'bravo'})-[k:KEEP]->(a), " ++
        "(a)-[:SPAWNED]->(fc:Task {name: 'fork_child'}), " ++
        "(b)-[:PARENT_EDGE]->(pc:Task {name: 'parent_child'}) " ++
        "WHERE a.state = 'from_fork' AND b.state = 'from_parent' AND r.w = 42 AND k.w = 99 " ++
        "RETURN a.name";
    var rtxn: ?*c_api.lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_begin(db, .read_only, &rtxn));
    defer _ = c_api.lattice_rollback(rtxn);
    var qres: ?*c_api.lattice_result = null;
    var qhandle: ?*c_api.lattice_query = null;
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_prepare(db, verify_q, &qhandle));
    defer c_api.lattice_query_free(qhandle);
    try std.testing.expectEqual(lattice_error.ok, c_api.lattice_query_execute(qhandle, rtxn, &qres));
    defer c_api.lattice_result_free(qres);
    try std.testing.expect(c_api.lattice_result_next(qres));
    try std.testing.expect(!c_api.lattice_result_next(qres));
}
