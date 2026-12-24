//! Symbol Table for String Interning.
//!
//! Stores strings (labels, property keys, edge types) as compact u16 IDs.
//! Two B+Trees maintain the bidirectional mapping:
//!   - SYMBOLS: string -> symbol_id
//!   - SYMBOLS_REVERSE: symbol_id -> string
//!
//! Symbol ID ranges:
//!   - 0: Reserved (null/invalid)
//!   - 1-999: Reserved for system use
//!   - 1000-65534: User-defined symbols (65535 is never handed out)

const std = @import("std");
const lattice = @import("lattice");

const Allocator = std.mem.Allocator;

const btree = lattice.storage.btree;
const BTree = btree.BTree;
const BTreeError = btree.BTreeError;

/// Symbol identifier type
pub const SymbolId = u16;

/// Invalid/null symbol
pub const NULL_SYMBOL: SymbolId = 0;

/// First user-defined symbol ID
pub const USER_SYMBOL_START: SymbolId = 1000;

/// Maximum symbol ID
pub const MAX_SYMBOL_ID: SymbolId = 65535;

/// Symbol table errors
pub const SymbolError = error{
    /// Symbol table is full (65535 symbols)
    TableFull,
    /// Symbol not found
    NotFound,
    /// Invalid symbol ID
    InvalidSymbol,
    /// I/O error
    IoError,
    /// Out of memory
    OutOfMemory,
    /// B+Tree error
    BTreeError,
};

/// Symbol table for string interning
pub const SymbolTable = struct {
    allocator: Allocator,
    /// Forward mapping: string -> symbol_id
    forward: *BTree,
    /// Reverse mapping: symbol_id -> string
    reverse: *BTree,
    /// Next available symbol ID
    next_id: SymbolId,
    /// Thread-safe in-memory bidirectional cache
    cache_mutex: @import("compat").Mutex = .{},
    /// Cached string -> symbol_id (keys alias `by_id` values)
    by_name: std.StringHashMapUnmanaged(SymbolId) = .empty,
    /// Cached symbol_id -> owned heap string (stable until `deinit`)
    by_id: std.AutoHashMapUnmanaged(SymbolId, []u8) = .empty,
    /// True when `by_name` and `by_id` hold every symbol in the B+Trees
    cache_complete: bool = false,

    const Self = @This();

    /// Initialize symbol table with existing B+Trees
    pub fn init(allocator: Allocator, forward: *BTree, reverse: *BTree) Self {
        var self = Self{
            .allocator = allocator,
            .forward = forward,
            .reverse = reverse,
            .next_id = USER_SYMBOL_START,
        };
        self.next_id = self.loadNextId() catch blk: {
            self.cache_complete = false;
            break :blk USER_SYMBOL_START;
        };
        return self;
    }

    /// `init` for trees that are known to hold a database's symbols.
    ///
    /// `init` starts the counter at the first user id when the id -> name
    /// tree cannot be scanned, which is right for trees that do not exist yet
    /// and wrong for ones that do: the next string interned would take an id
    /// already in use, and a new label or property name would silently become
    /// another name for an existing one. Here a failed scan is an error.
    pub fn initChecked(allocator: Allocator, forward: *BTree, reverse: *BTree) SymbolError!Self {
        var self = Self{
            .allocator = allocator,
            .forward = forward,
            .reverse = reverse,
            .next_id = USER_SYMBOL_START,
        };
        errdefer self.deinit();
        self.next_id = try self.loadNextId();
        return self;
    }

    pub fn deinit(self: *Self) void {
        var it = self.by_id.valueIterator();
        while (it.next()) |owned| {
            self.allocator.free(owned.*);
        }
        self.by_name.deinit(self.allocator);
        self.by_id.deinit(self.allocator);
        self.cache_complete = false;
    }

    fn cacheEntryLocked(self: *Self, id: SymbolId, name: []const u8) bool {
        if (self.by_id.contains(id)) return true;
        const owned = self.allocator.dupe(u8, name) catch return false;
        self.by_id.put(self.allocator, id, owned) catch {
            self.allocator.free(owned);
            return false;
        };
        self.by_name.put(self.allocator, owned, id) catch {
            _ = self.by_id.remove(id);
            self.allocator.free(owned);
            return false;
        };
        return true;
    }

    fn cacheEntry(self: *Self, id: SymbolId, name: []const u8) void {
        self.cache_mutex.lock();
        defer self.cache_mutex.unlock();
        if (!self.cacheEntryLocked(id, name)) {
            self.cache_complete = false;
        }
    }

    /// The next free id, found by walking the id -> name tree, which also
    /// warms the in-memory symbol cache in one sequential pass.
    fn loadNextId(self: *Self) SymbolError!SymbolId {
        var max_id: SymbolId = USER_SYMBOL_START - 1;
        var all_cached = true;
        var iter = self.reverse.range(null, null) catch |err| {
            return mapBTreeError(err);
        };
        defer iter.deinit();

        while (iter.next() catch |err| {
            return mapBTreeError(err);
        }) |entry| {
            if (entry.key.len != 2) continue;
            const symbol_id = std.mem.readInt(u16, entry.key[0..2], .little);
            if (symbol_id >= USER_SYMBOL_START and symbol_id > max_id) {
                max_id = symbol_id;
            }
            if (symbol_id != NULL_SYMBOL) {
                if (!self.cacheEntryLocked(symbol_id, entry.value)) {
                    all_cached = false;
                }
            }
        }

        self.cache_complete = all_cached;
        if (max_id < USER_SYMBOL_START) return USER_SYMBOL_START;
        return max_id + 1;
    }

    /// Get or create a symbol ID for a string
    /// Returns the existing ID if the string is already interned,
    /// or creates a new symbol and returns its ID
    pub fn intern(self: *Self, string: []const u8) SymbolError!SymbolId {
        // Check if already interned
        if (self.lookup(string)) |existing_id| {
            return existing_id;
        } else |err| {
            if (err != SymbolError.NotFound) return err;
        }

        // Allocate new symbol ID (committed only after both B+Trees succeed)
        if (self.next_id == MAX_SYMBOL_ID) {
            return SymbolError.TableFull;
        }

        const new_id = self.next_id;

        // Insert into forward table (string -> id)
        var id_bytes: [2]u8 = undefined;
        std.mem.writeInt(u16, &id_bytes, new_id, .little);

        self.forward.insert(string, &id_bytes) catch |err| {
            return mapBTreeError(err);
        };

        // Insert into reverse table (id -> string); roll back forward on error
        self.reverse.insert(&id_bytes, string) catch |err| {
            self.forward.delete(string) catch {};
            return mapBTreeError(err);
        };

        self.next_id = new_id + 1;
        self.cacheEntry(new_id, string);

        return new_id;
    }

    /// Look up a symbol ID by string
    pub fn lookup(self: *Self, string: []const u8) SymbolError!SymbolId {
        {
            self.cache_mutex.lock();
            defer self.cache_mutex.unlock();
            if (self.by_name.get(string)) |cached_id| {
                return cached_id;
            }
            if (self.cache_complete) {
                return SymbolError.NotFound;
            }
        }

        const result = self.forward.getBorrowed(string) catch |err| {
            return mapBTreeError(err);
        };

        if (result) |borrowed| {
            var value = borrowed;
            defer value.release();
            if (value.bytes.len == 2) {
                const id = std.mem.readInt(u16, value.bytes[0..2], .little);
                self.cacheEntry(id, string);
                return id;
            }
        }

        return SymbolError.NotFound;
    }

    /// Return a borrowed slice for `id` when present in the in-memory cache
    /// (valid for the lifetime of `SymbolTable`), or `null` if uncached and
    /// `cache_complete` is false so the caller must fall back to `resolve`.
    pub fn resolveBorrowed(self: *Self, id: SymbolId) SymbolError!?[]const u8 {
        if (id == NULL_SYMBOL) {
            return SymbolError.InvalidSymbol;
        }
        self.cache_mutex.lock();
        defer self.cache_mutex.unlock();
        if (self.by_id.get(id)) |cached| {
            return cached;
        }
        if (self.cache_complete) {
            return SymbolError.NotFound;
        }
        return null;
    }

    /// Resolve a symbol ID to its string (caller owns returned slice)
    pub fn resolve(self: *Self, id: SymbolId) SymbolError![]const u8 {
        if (try self.resolveBorrowed(id)) |cached| {
            return self.allocator.dupe(u8, cached) catch return SymbolError.OutOfMemory;
        }

        var id_bytes: [2]u8 = undefined;
        std.mem.writeInt(u16, &id_bytes, id, .little);

        const result = self.reverse.get(&id_bytes) catch |err| {
            return mapBTreeError(err);
        };

        if (result) |value| {
            defer self.reverse.freeValue(value);
            self.cacheEntry(id, value);
            const copy = self.allocator.alloc(u8, value.len) catch {
                return SymbolError.OutOfMemory;
            };
            @memcpy(copy, value);
            return copy;
        }

        return SymbolError.NotFound;
    }

    /// Check if a string is already interned
    pub fn contains(self: *Self, string: []const u8) bool {
        if (self.lookup(string)) |_| {
            return true;
        } else |_| {
            return false;
        }
    }

    /// Get the number of interned symbols
    pub fn count(self: *Self) u32 {
        if (self.next_id <= USER_SYMBOL_START) return 0;
        return @as(u32, self.next_id) - USER_SYMBOL_START;
    }

    /// Free a resolved string (allocated by resolve)
    pub fn freeString(self: *Self, string: []const u8) void {
        self.allocator.free(string);
    }
};

/// Map B+Tree errors to Symbol errors
fn mapBTreeError(err: BTreeError) SymbolError {
    return switch (err) {
        BTreeError.KeyNotFound => SymbolError.NotFound,
        BTreeError.OutOfMemory => SymbolError.OutOfMemory,
        else => SymbolError.BTreeError,
    };
}

// ============================================================================
// Tests
// ============================================================================

test "symbol table intern and lookup" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_symbol_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    // Create two B+Trees for symbol table
    var forward_tree = try BTree.init(allocator, &bp);

    var reverse_tree = try BTree.init(allocator, &bp);

    var symbols = SymbolTable.init(allocator, &forward_tree, &reverse_tree);
    defer symbols.deinit();

    // Intern some strings
    const id1 = try symbols.intern("Person");
    const id2 = try symbols.intern("name");
    const id3 = try symbols.intern("KNOWS");

    // IDs should be sequential starting from USER_SYMBOL_START
    try std.testing.expectEqual(USER_SYMBOL_START, id1);
    try std.testing.expectEqual(USER_SYMBOL_START + 1, id2);
    try std.testing.expectEqual(USER_SYMBOL_START + 2, id3);

    // Lookup should return same IDs
    try std.testing.expectEqual(id1, try symbols.lookup("Person"));
    try std.testing.expectEqual(id2, try symbols.lookup("name"));
    try std.testing.expectEqual(id3, try symbols.lookup("KNOWS"));

    // Interning again should return existing ID
    try std.testing.expectEqual(id1, try symbols.intern("Person"));

    // Resolve should return original strings
    const resolved = try symbols.resolve(id1);
    defer symbols.freeString(resolved);
    try std.testing.expectEqualStrings("Person", resolved);

    // Count should be 3
    try std.testing.expectEqual(@as(u32, 3), symbols.count());
}

test "symbol table not found" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_symbol_notfound_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var forward_tree = try BTree.init(allocator, &bp);

    var reverse_tree = try BTree.init(allocator, &bp);

    var symbols = SymbolTable.init(allocator, &forward_tree, &reverse_tree);
    defer symbols.deinit();

    // Lookup non-existent symbol
    try std.testing.expectError(SymbolError.NotFound, symbols.lookup("nonexistent"));

    // Resolve invalid symbol
    try std.testing.expectError(SymbolError.InvalidSymbol, symbols.resolve(NULL_SYMBOL));
    try std.testing.expectError(SymbolError.NotFound, symbols.resolve(12345));
}

test "symbol table reload continues symbol ids" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_symbol_reload_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var forward_tree = try BTree.init(allocator, &bp);
    var reverse_tree = try BTree.init(allocator, &bp);

    var symbols = SymbolTable.init(allocator, &forward_tree, &reverse_tree);
    defer symbols.deinit();
    try std.testing.expectEqual(USER_SYMBOL_START, try symbols.intern("Person"));

    var reopened = try SymbolTable.initChecked(allocator, &forward_tree, &reverse_tree);
    defer reopened.deinit();
    try std.testing.expectEqualStrings("Person", (try reopened.resolveBorrowed(USER_SYMBOL_START)).?);
    try std.testing.expectError(SymbolError.NotFound, reopened.lookup("Missing"));
    try std.testing.expectEqual(USER_SYMBOL_START + 1, try reopened.intern("Company"));
}

test "symbol table intern rolls back forward tree and preserves next_id on reverse insert error" {
    const allocator = std.testing.allocator;

    const vfs = lattice.storage.vfs;
    const buffer_pool = lattice.storage.buffer_pool;
    const page_manager = lattice.storage.page_manager;

    var posix_vfs = vfs.PosixVfs.init(allocator);
    const vfs_impl = posix_vfs.vfs();

    const db_path = "/tmp/lattice_symbol_rollback_test.db";
    vfs_impl.delete(db_path) catch {};

    var pm = try page_manager.PageManager.init(allocator, vfs_impl, db_path, .{ .create = true });
    defer {
        pm.deinit();
        vfs_impl.delete(db_path) catch {};
    }

    var bp = try buffer_pool.BufferPool.init(allocator, &pm, 64 * 4096);
    defer bp.deinit();

    var forward_tree = try BTree.init(allocator, &bp);
    var reverse_tree = try BTree.init(allocator, &bp);

    var symbols = SymbolTable.init(allocator, &forward_tree, &reverse_tree);
    defer symbols.deinit();

    // Force reverse.insert for USER_SYMBOL_START to fail with DuplicateKey.
    var occupied_id: [2]u8 = undefined;
    std.mem.writeInt(u16, &occupied_id, USER_SYMBOL_START, .little);
    try reverse_tree.insert(&occupied_id, "conflict");

    try std.testing.expectError(SymbolError.BTreeError, symbols.intern("Person"));
    try std.testing.expectEqual(USER_SYMBOL_START, symbols.next_id);
    try std.testing.expect(!try forward_tree.contains("Person"));
}
