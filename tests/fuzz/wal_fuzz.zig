//! Fuzz testing for WAL payload serialization/deserialization.
//!
//! The WAL system must handle corrupt or malformed data without:
//! - Crashing (panics, segfaults)
//! - Memory corruption
//! - Reading past buffer bounds
//! - Memory leaks
//!
//! Deserialization should either succeed or return an error gracefully.

const std = @import("std");
const lattice = @import("lattice");

const wal_payload = lattice.transaction.wal_payload;
const PropertyValue = lattice.core.types.PropertyValue;

// ============================================================================
// Fuzz Functions
// ============================================================================

/// Fuzz node insert payload deserialization
pub fn fuzzNodeInsert(input: []const u8) !void {
    _ = wal_payload.deserializeNodeInsert(input) catch {
        // Errors are expected for malformed input
        return;
    };
}

/// Fuzz node delete payload deserialization
pub fn fuzzNodeDelete(input: []const u8) !void {
    _ = wal_payload.deserializeNodeDelete(input) catch {
        // Errors are expected for malformed input
        return;
    };
}

/// Fuzz edge insert payload deserialization
pub fn fuzzEdgeInsert(input: []const u8) !void {
    _ = wal_payload.deserializeEdgeInsert(input) catch {
        // Errors are expected for malformed input
        return;
    };
}

/// Fuzz edge delete payload deserialization
pub fn fuzzEdgeDelete(input: []const u8) !void {
    _ = wal_payload.deserializeEdgeDelete(input) catch {
        // Errors are expected for malformed input
        return;
    };
}

/// Fuzz property update payload deserialization
pub fn fuzzPropertyUpdate(input: []const u8) !void {
    _ = wal_payload.deserializePropertyUpdate(input) catch {
        // Errors are expected for malformed input
        return;
    };
}

/// Fuzz property array deserialization
pub fn fuzzProperties(allocator: std.mem.Allocator, input: []const u8) !void {
    const props = wal_payload.deserializeProperties(allocator, input) catch {
        // Errors are expected for malformed input
        return;
    };

    // If deserialization succeeded, ensure we can access all properties
    for (props) |prop| {
        // Access the value to ensure it's valid
        switch (prop.value) {
            .null_val => {},
            .bool_val => |v| _ = v,
            .int_val => |v| _ = v,
            .float_val => |v| _ = v,
            .string_val => |v| _ = v.len,
            .bytes_val => |v| _ = v.len,
            .list_val => |v| _ = v.len,
            .map_val => |v| _ = v.len,
            .vector_val => |v| _ = v.len,
            .span_val => |v| _ = v.length,
        }
    }

    // Free allocated memory
    for (props) |*prop| {
        var val = prop.value;
        val.deinit(allocator);
    }
    allocator.free(props);
}

/// Fuzz property value deserialization
pub fn fuzzPropertyValue(allocator: std.mem.Allocator, input: []const u8) !void {
    const val = wal_payload.deserializePropertyValueFromBytes(allocator, input) catch {
        // Errors are expected for malformed input
        return;
    };

    // If deserialization succeeded, validate and free
    switch (val) {
        .null_val => {},
        .bool_val => |v| _ = v,
        .int_val => |v| _ = v,
        .float_val => |v| _ = v,
        .string_val => |v| {
            _ = v.len;
            allocator.free(v);
        },
        .bytes_val => |v| {
            _ = v.len;
            allocator.free(v);
        },
        .list_val => |v| {
            for (v) |*item| {
                var i = item.*;
                i.deinit(allocator);
            }
            allocator.free(v);
        },
        .map_val => |v| {
            for (v) |*entry| {
                allocator.free(entry.key);
                var ev = entry.value;
                ev.deinit(allocator);
            }
            allocator.free(v);
        },
        .vector_val => |v| {
            allocator.free(v);
        },
        .span_val => |v| _ = v,
    }
}

/// Fuzz serialization roundtrip for properties
pub fn fuzzPropertyRoundtrip(allocator: std.mem.Allocator, input: []const u8) !void {
    // Try to interpret input as property data and roundtrip it
    const props = wal_payload.deserializeProperties(allocator, input) catch return;
    defer {
        for (props) |*prop| {
            var val = prop.value;
            val.deinit(allocator);
        }
        allocator.free(props);
    }

    // Serialize back
    const serialized = wal_payload.serializeProperties(allocator, props) catch return;
    defer allocator.free(serialized);

    // Deserialize again
    const props2 = wal_payload.deserializeProperties(allocator, serialized) catch return;
    defer {
        for (props2) |*prop| {
            var val = prop.value;
            val.deinit(allocator);
        }
        allocator.free(props2);
    }

    // Verify same count
    std.debug.assert(props.len == props2.len);
}

// ============================================================================
// Fuzz Runners
// ============================================================================

fn nodeInsertRunner(_: std.mem.Allocator, smith: *std.testing.Smith) !void {
    var input: [4096]u8 = undefined;
    const len = smith.slice(&input);
    try fuzzNodeInsert(input[0..len]);
}

fn nodeDeleteRunner(_: std.mem.Allocator, smith: *std.testing.Smith) !void {
    var input: [4096]u8 = undefined;
    const len = smith.slice(&input);
    try fuzzNodeDelete(input[0..len]);
}

fn edgeInsertRunner(_: std.mem.Allocator, smith: *std.testing.Smith) !void {
    var input: [4096]u8 = undefined;
    const len = smith.slice(&input);
    try fuzzEdgeInsert(input[0..len]);
}

fn edgeDeleteRunner(_: std.mem.Allocator, smith: *std.testing.Smith) !void {
    var input: [4096]u8 = undefined;
    const len = smith.slice(&input);
    try fuzzEdgeDelete(input[0..len]);
}

fn propertyUpdateRunner(_: std.mem.Allocator, smith: *std.testing.Smith) !void {
    var input: [4096]u8 = undefined;
    const len = smith.slice(&input);
    try fuzzPropertyUpdate(input[0..len]);
}

fn propertiesRunner(allocator: std.mem.Allocator, smith: *std.testing.Smith) !void {
    var input: [4096]u8 = undefined;
    const len = smith.slice(&input);
    try fuzzProperties(allocator, input[0..len]);
}

fn propertyValueRunner(allocator: std.mem.Allocator, smith: *std.testing.Smith) !void {
    var input: [4096]u8 = undefined;
    const len = smith.slice(&input);
    try fuzzPropertyValue(allocator, input[0..len]);
}

// ============================================================================
// Fuzz Tests using std.testing.fuzz
// ============================================================================

test "fuzz: node insert deserialization" {
    const allocator = std.testing.allocator;
    try std.testing.fuzz(allocator, nodeInsertRunner, .{});
}

test "fuzz: node delete deserialization" {
    const allocator = std.testing.allocator;
    try std.testing.fuzz(allocator, nodeDeleteRunner, .{});
}

test "fuzz: edge insert deserialization" {
    const allocator = std.testing.allocator;
    try std.testing.fuzz(allocator, edgeInsertRunner, .{});
}

test "fuzz: edge delete deserialization" {
    const allocator = std.testing.allocator;
    try std.testing.fuzz(allocator, edgeDeleteRunner, .{});
}

test "fuzz: property update deserialization" {
    const allocator = std.testing.allocator;
    try std.testing.fuzz(allocator, propertyUpdateRunner, .{});
}

test "fuzz: properties array deserialization" {
    const allocator = std.testing.allocator;
    try std.testing.fuzz(allocator, propertiesRunner, .{});
}

test "fuzz: property value deserialization" {
    const allocator = std.testing.allocator;
    try std.testing.fuzz(allocator, propertyValueRunner, .{});
}

// ============================================================================
// Corpus-based tests (known edge cases)
// ============================================================================

test "wal: handles empty input" {
    try fuzzNodeInsert(&[_]u8{});
    try fuzzNodeDelete(&[_]u8{});
    try fuzzEdgeInsert(&[_]u8{});
    try fuzzEdgeDelete(&[_]u8{});
    try fuzzPropertyUpdate(&[_]u8{});
}

test "wal: handles truncated headers" {
    // Payloads with just type byte but no data
    try fuzzNodeInsert(&[_]u8{0x01});
    try fuzzNodeDelete(&[_]u8{0x02});
    try fuzzEdgeInsert(&[_]u8{0x03});
    try fuzzEdgeDelete(&[_]u8{0x04});
}

test "wal: handles wrong type markers" {
    // Node insert with edge delete type marker
    var buf: [20]u8 = undefined;
    @memset(&buf, 0);
    buf[0] = 0xFF; // Invalid type
    try fuzzNodeInsert(&buf);
}

test "wal: handles maximum length claims" {
    const allocator = std.testing.allocator;

    // Payload claiming huge length but with small buffer
    var buf: [10]u8 = undefined;
    buf[0] = 0x01; // Type
    std.mem.writeInt(u64, buf[1..9], 0xFFFFFFFFFFFFFFFF, .little); // Huge length
    try fuzzProperties(allocator, &buf);
}

test "wal: handles null bytes in middle" {
    const allocator = std.testing.allocator;
    try fuzzProperties(allocator, &[_]u8{ 0x00, 0x00, 0x00, 0x00, 0x00 });
}

test "wal: handles valid-looking but corrupt data" {
    const allocator = std.testing.allocator;

    // Property count = 1, but data is truncated
    var buf: [10]u8 = undefined;
    std.mem.writeInt(u16, buf[0..2], 1, .little); // 1 property
    std.mem.writeInt(u16, buf[2..4], 0, .little); // key_id = 0
    buf[4] = 0x01; // type = bool
    // Missing value byte
    try fuzzProperties(allocator, buf[0..5]);
}
