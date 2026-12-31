//! C API bindings for Lattice database.
//!
//! Provides the stable C ABI interface for language bindings.
//! This is the primary API exposed to C/C++ applications and serves
//! as the foundation for Python and TypeScript bindings.

const std = @import("std");
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const compat = @import("compat");
const Mutex = compat.Mutex;
const RwLock = compat.RwLock;

const lattice = @import("lattice");

const types = lattice.core.types;
const PropertyValue = types.PropertyValue;
const database = lattice.storage.database;
const Database = database.Database;
const DatabaseError = database.DatabaseError;
const QueryError = database.QueryError;
const QueryResult = database.QueryResult;
const ResultValue = database.ResultValue;
const QueryFailure = database.QueryFailure;
const QueryFailureStage = database.QueryFailureStage;
const OpenOptions = database.OpenOptions;
const DatabaseConfig = database.DatabaseConfig;
const VectorSearchResult = database.VectorSearchResult;
const checkpoint_mod = lattice.storage.checkpoint;
const FtsSearchResult = database.FtsSearchResult;
const StreamBatch = database.StreamBatch;
const hash_embed_mod = lattice.vector.hash_embed;
const embedding_mod = lattice.vector.embedding;
const model_registry_mod = lattice.vector.model_registry;
const apple_accel_mod = lattice.vector.apple_accel;
const node_mod = lattice.graph.node;
const context_mod = lattice.graph.context;
const entity_resolution_mod = lattice.graph.entity_resolution;
const indexer_mod = lattice.graph.indexer;
const temporal_memory_mod = lattice.graph.temporal_memory;
const community_hierarchy_mod = lattice.graph.community_hierarchy;
const snapshot_delta_mod = lattice.storage.snapshot_delta;
const changefeed_mod = lattice.stream.changefeed;
const txn_mod = lattice.transaction.manager;
const Transaction = txn_mod.Transaction;
const TxnMode = txn_mod.TxnMode;

// ============================================================================
// Global Allocator
// ============================================================================

/// Global general-purpose allocator for C API.
/// C callers cannot provide Zig allocators, so we use a global one, and it
/// becomes the allocator for the whole engine behind every binding.
///
/// Debug builds use DebugAllocator: it never reuses an address, so a double
/// free or a use after free in this layer or a binding traps instead of
/// corrupting memory. That safety costs a global mutex and bookkeeping on
/// every allocation, about 25x per property read, so every other build uses
/// smp_allocator. Both are thread-safe, which the bindings need: they call in
/// from several threads at once.
var gpa: std.heap.DebugAllocator(.{ .thread_safe = true }) = .init;
/// On Windows, `lattice.dll` is loaded dynamically via `LoadLibraryW` (e.g. by
/// Node.js/Koffi or Python/ctypes) after host worker threads already exist.
/// Zig 0.16's `SmpAllocator` relies on PE implicit `.tls` (`threadlocal`) and
/// `PageAllocator` (`NtAllocateVirtualMemory`), whereas `c_allocator` delegates
/// directly to the linked UCRT thread-safe heap across any foreign thread pool.
const global_allocator: Allocator = if (builtin.cpu.arch.isWasm())
    std.heap.wasm_allocator
else if (builtin.mode == .Debug)
    gpa.allocator()
else if (builtin.os.tag == .windows)
    std.heap.c_allocator
else
    std.heap.smp_allocator;

// ============================================================================
// Opaque Handle Types
// ============================================================================

const HandleMagic: u64 = 0x4c44544243415049; // "LDTBCAPI"

const HandleKind = enum {
    database,
    txn,
    query,
    result,
    vector_result,
    fts_result,
    edge_result,
    stream_batch,
    embedding_client,
    packed_result,
    ppr_result,
    context_result,
};

const HandleState = enum {
    active,
    closed,
};

const HandleHeader = struct {
    magic: u64,
    kind: HandleKind,
    state: HandleState,
    /// Calls currently inside the C API holding this handle. Only database
    /// and transaction handles are pinned. Guarded by `handle_registry_mutex`.
    pins: u32,
    /// The handle has left the registry; the last unpin frees its memory.
    /// Guarded by `handle_registry_mutex`.
    detached: bool,
    /// What the caller holds in place of this handle's address; see
    /// "Handle tokens". Set by `registerHandle`.
    token: usize,

    fn init(kind: HandleKind) HandleHeader {
        return .{
            .magic = HandleMagic,
            .kind = kind,
            .state = .active,
            .pins = 0,
            .detached = false,
            .token = 0,
        };
    }
};

var handle_registry_mutex: Mutex = .{};

/// Reader-writer lock with a non-blocking backup downgrade mode: during the
/// streaming file-copy phase of `lattice_database_backup`, concurrent shared
/// readers (`lockShared`) execute freely in parallel while exclusive callers
/// (`lock`) wait cleanly on `backup_cond` without any lock-order inversion.
const DbRwLock = struct {
    inner: RwLock = .{},
    backup_mutex: Mutex = .{},
    backup_cond: compat.Condition = .{},
    active_backups: u32 = 0,

    pub fn lock(self: *DbRwLock) void {
        while (true) {
            self.backup_mutex.lock();
            while (self.active_backups > 0) {
                self.backup_cond.wait(&self.backup_mutex);
            }
            self.backup_mutex.unlock();

            self.inner.lock();

            self.backup_mutex.lock();
            const racing_backup = self.active_backups > 0;
            self.backup_mutex.unlock();
            if (!racing_backup) return;

            self.inner.unlock();
        }
    }

    pub fn unlock(self: *DbRwLock) void {
        self.inner.unlock();
    }

    pub fn lockShared(self: *DbRwLock) void {
        self.inner.lockShared();
    }

    pub fn unlockShared(self: *DbRwLock) void {
        self.inner.unlockShared();
    }

    pub fn downgradeToBackupShared(self: *DbRwLock) void {
        self.backup_mutex.lock();
        self.active_backups += 1;
        self.backup_mutex.unlock();
        self.inner.unlock();
        self.inner.lockShared();
    }

    pub fn unlockBackupShared(self: *DbRwLock) void {
        self.inner.unlockShared();
        self.backup_mutex.lock();
        self.active_backups -= 1;
        if (self.active_backups == 0) {
            self.backup_cond.broadcast();
        }
        self.backup_mutex.unlock();
    }
};

/// Internal database handle wrapping the Zig Database
const DatabaseHandle = struct {
    header: HandleHeader,
    db: *Database,
    /// Writer-preferring RwLock with online backup downgrade support: parallel
    /// read-only calls run concurrently under `lockShared`; mutations, DDL,
    /// and transaction begin/end take exclusive access under `lock`.
    rwlock: DbRwLock,
    active_children: std.atomic.Value(usize),
    /// Calls inside `lattice_stream_read`, which wait without holding `rwlock`.
    /// Close wakes them and waits for them to leave.
    stream_readers: std.atomic.Value(usize),
    /// Set by close so waiting stream readers stop waiting.
    closing: std.atomic.Value(bool),
};

/// Internal transaction handle wrapping actual Transaction
const TxnHandle = struct {
    header: HandleHeader,
    db_handle: *DatabaseHandle,
    txn: Transaction, // Actual Transaction struct from TxnManager
    counted_child: bool,
};

/// Internal query handle storing prepared query state
const QueryHandle = struct {
    header: HandleHeader,
    mutex: Mutex = .{},
    cypher: []const u8,
    cypher_owned: bool,
    db_handle: *DatabaseHandle,
    counted_child: bool,
    /// Bound parameters (name -> value)
    parameters: std.StringHashMap(PropertyValue),
    last_error_stage: lattice_query_error_stage,
    last_error_message: ?[:0]u8,
    last_error_code: ?[:0]u8,
    last_error_has_location: bool,
    last_error_line: u32,
    last_error_column: u32,
    last_error_length: u32,
    /// The parsed query, pinned in the database's query cache, so prepare
    /// parses once and lattice_query_writes and every execute reuse it.
    /// Null when it could not be cached; those calls then parse the text.
    prepared: ?Database.PreparedQuery = null,
    /// Cached at prepare time so `lattice_query_execute` and
    /// `lattice_query_writes` know without re-parsing whether the query mutates.
    writes_data: bool = false,

    fn init(cypher: []const u8, cypher_owned: bool, db_handle: *DatabaseHandle) QueryHandle {
        return .{
            .header = HandleHeader.init(.query),
            .cypher = cypher,
            .cypher_owned = cypher_owned,
            .db_handle = db_handle,
            .counted_child = true,
            .parameters = std.StringHashMap(PropertyValue).init(global_allocator),
            .last_error_stage = .none,
            .last_error_message = null,
            .last_error_code = null,
            .last_error_has_location = false,
            .last_error_line = 0,
            .last_error_column = 0,
            .last_error_length = 0,
        };
    }

    fn clearLastError(self: *QueryHandle) void {
        if (self.last_error_message) |msg| {
            global_allocator.free(msg);
        }
        if (self.last_error_code) |code| {
            global_allocator.free(code);
        }

        self.last_error_stage = .none;
        self.last_error_message = null;
        self.last_error_code = null;
        self.last_error_has_location = false;
        self.last_error_line = 0;
        self.last_error_column = 0;
        self.last_error_length = 0;
    }

    fn setLastError(self: *QueryHandle, failure: QueryFailure) lattice_error {
        self.clearLastError();
        self.last_error_stage = mapQueryFailureStage(failure.stage);
        self.last_error_message = global_allocator.dupeZ(u8, failure.message) catch return .err_out_of_memory;

        if (failure.code) |code| {
            self.last_error_code = global_allocator.dupeZ(u8, code) catch {
                self.clearLastError();
                return .err_out_of_memory;
            };
        }

        if (failure.location) |loc| {
            self.last_error_has_location = true;
            self.last_error_line = loc.line;
            self.last_error_column = loc.column;
            self.last_error_length = loc.length;
        }

        return .ok;
    }

    fn storeOwnedParameter(self: *QueryHandle, name: []const u8, value: PropertyValue) lattice_error {
        const gop = self.parameters.getOrPut(name) catch {
            var owned_value = value;
            owned_value.deinit(global_allocator);
            return .err_out_of_memory;
        };

        if (gop.found_existing) {
            var old_value = gop.value_ptr.*;
            old_value.deinit(global_allocator);
            gop.value_ptr.* = value;
            return .ok;
        }

        const name_copy = global_allocator.dupe(u8, name) catch {
            _ = self.parameters.remove(name);
            var owned_value = value;
            owned_value.deinit(global_allocator);
            return .err_out_of_memory;
        };

        gop.key_ptr.* = name_copy;
        gop.value_ptr.* = value;
        return .ok;
    }

    fn deinit(self: *QueryHandle) void {
        self.clearLastError();

        // Free parameter keys and values (we own copies of them)
        var iter = self.parameters.iterator();
        while (iter.next()) |entry| {
            global_allocator.free(entry.key_ptr.*);
            var value = entry.value_ptr.*;
            value.deinit(global_allocator);
        }
        self.parameters.deinit();
    }
};

/// Internal result handle wrapping query results
const ResultHandle = struct {
    header: HandleHeader,
    result: QueryResult,
    column_names_z: []const [:0]u8,
    current_row: usize,
    started: bool,
    borrowed_value_arena: std.heap.ArenaAllocator,
};

/// Internal vector search result handle
const VectorResultHandle = struct {
    header: HandleHeader,
    results: []VectorSearchResult,
    count: usize,
};

/// Internal FTS search result handle
const FtsResultHandle = struct {
    header: HandleHeader,
    results: []FtsSearchResult,
    count: usize,
    db_handle: *DatabaseHandle,
    counted_child: bool,
};

/// Internal edge result handle for edge traversal
const EdgeResultHandle = struct {
    header: HandleHeader,
    edges: []Database.EdgeInfo,
    /// NUL-terminated copies of the edge types, one per edge, sharing a copy
    /// between neighbouring edges of the same type. The engine's strings carry
    /// no terminator, and bindings that read a `const char*` would run past
    /// them. Allocated in `type_arena`.
    edge_types_z: [][:0]const u8,
    type_arena: std.heap.ArenaAllocator,
    count: usize,
    db_handle: *DatabaseHandle,
    counted_child: bool,
};

/// Internal stream batch handle
const StreamBatchHandle = struct {
    header: HandleHeader,
    batch: StreamBatch,
    c_values: []lattice_value,
};

/// Internal embedding client handle
const EmbeddingClientHandle = struct {
    header: HandleHeader,
    client: embedding_mod.EmbeddingClient,
    /// The client's endpoint, model and API key, copied out of the caller's
    /// config: the client keeps slices of them, and the caller's buffers need
    /// not outlive the create call.
    config_arena: std.heap.ArenaAllocator,
};

/// Internal packed query result handle (LPR1 binary buffer or query diagnostics)
const PackedResultHandle = struct {
    header: HandleHeader,
    data: []u8,
    error_stage: lattice_query_error_stage = .none,
    error_message: ?[:0]u8 = null,
    error_code: ?[:0]u8 = null,
    error_has_location: bool = false,
    error_line: u32 = 0,
    error_column: u32 = 0,
    error_length: u32 = 0,

    fn deinit(self: *PackedResultHandle) void {
        if (self.data.len > 0) global_allocator.free(self.data);
        if (self.error_message) |msg| global_allocator.free(msg);
        if (self.error_code) |code| global_allocator.free(code);
    }
};

const PprResultHandle = struct {
    header: HandleHeader,
    nodes: []context_mod.PprNode,

    fn deinit(self: *PprResultHandle) void {
        global_allocator.free(self.nodes);
    }
};

const ContextResultHandle = struct {
    header: HandleHeader,
    result: context_mod.ContextResult,
    edge_types_z: [][:0]u8,
    text_z: [:0]u8,
    json_z: [:0]u8,

    fn deinit(self: *ContextResultHandle) void {
        for (self.edge_types_z) |et| global_allocator.free(et);
        global_allocator.free(self.edge_types_z);
        global_allocator.free(self.text_z);
        global_allocator.free(self.json_z);
        self.result.deinit();
    }
};

// ============================================================================
// C-Exposed Opaque Types
// ============================================================================

/// Opaque database handle for C API
pub const lattice_database = opaque {};

/// Opaque transaction handle for C API
pub const lattice_txn = opaque {};

/// Opaque query handle for C API
pub const lattice_query = opaque {};

/// Opaque result set handle for C API
pub const lattice_result = opaque {};

/// Opaque packed batch result handle for C API
pub const lattice_packed_result = opaque {};

/// Opaque Personalized PageRank result handle for C API
pub const lattice_ppr_result = opaque {};

/// Opaque GraphRAG context retrieval result handle for C API
pub const lattice_context_result = opaque {};

/// Options for lattice_retrieve_context
pub const lattice_context_options = extern struct {
    query_text: [*c]const u8 = null,
    query_text_len: usize = 0,
    fts_label: [*c]const u8 = null,
    fts_property: [*c]const u8 = null,
    query_vector: [*c]const f32 = null,
    query_vector_dims: u32 = 0,
    vector_label: [*c]const u8 = null,
    vector_property: [*c]const u8 = null,
    seed_node_ids: [*c]const lattice_node_id = null,
    seed_count: usize = 0,
    damping: f64 = 0.85,
    epsilon: f64 = 1e-4,
    max_hops: u16 = 2,
    max_nodes: u32 = 25,
    max_tokens: u32 = 2000,
    penalize_hubs: bool = true,
    use_hash_embed: bool = false,
    active_only: bool = false,
    has_as_of_ms: bool = false,
    as_of_ms: i64 = 0,
};

/// Extended options for lattice_retrieve_context_v2
pub const lattice_context_options_v2 = extern struct {
    struct_size: usize = @sizeOf(lattice_context_options_v2),
    query_text: [*c]const u8 = null,
    query_text_len: usize = 0,
    fts_label: [*c]const u8 = null,
    fts_property: [*c]const u8 = null,
    query_vector: [*c]const f32 = null,
    query_vector_dims: u32 = 0,
    vector_label: [*c]const u8 = null,
    vector_property: [*c]const u8 = null,
    seed_node_ids: [*c]const lattice_node_id = null,
    seed_count: usize = 0,
    damping: f64 = 0.85,
    epsilon: f64 = 1e-4,
    max_hops: u16 = 2,
    max_nodes: u32 = 25,
    max_tokens: u32 = 2000,
    penalize_hubs: bool = true,
    use_hash_embed: bool = false,
    active_only: bool = false,
    has_as_of_ms: bool = false,
    as_of_ms: i64 = 0,
    recency_half_life_ms: u64 = 0,
    has_reference_time_ms: bool = false,
    reference_time_ms: i64 = 0,
    recency_property: [*c]const u8 = null,
    importance_property: [*c]const u8 = null,
    importance_weight: f64 = 0.0,
};

/// Extended options for lattice_retrieve_context_v3
pub const lattice_context_options_v3 = extern struct {
    struct_size: usize = @sizeOf(lattice_context_options_v3),
    query_text: [*c]const u8 = null,
    query_text_len: usize = 0,
    fts_label: [*c]const u8 = null,
    fts_property: [*c]const u8 = null,
    query_vector: [*c]const f32 = null,
    query_vector_dims: u32 = 0,
    vector_label: [*c]const u8 = null,
    vector_property: [*c]const u8 = null,
    seed_node_ids: [*c]const lattice_node_id = null,
    seed_count: usize = 0,
    damping: f64 = 0.85,
    epsilon: f64 = 1e-4,
    max_hops: u16 = 2,
    max_nodes: u32 = 25,
    max_tokens: u32 = 2000,
    penalize_hubs: bool = true,
    use_hash_embed: bool = false,
    active_only: bool = false,
    has_as_of_ms: bool = false,
    as_of_ms: i64 = 0,
    recency_half_life_ms: u64 = 0,
    has_reference_time_ms: bool = false,
    reference_time_ms: i64 = 0,
    recency_property: [*c]const u8 = null,
    importance_property: [*c]const u8 = null,
    importance_weight: f64 = 0.0,
    use_local_embed: bool = false,
    embed_model: [*c]const u8 = null,
    use_local_rerank: bool = false,
    rerank_model: [*c]const u8 = null,
    rerank_property: [*c]const u8 = null,
};

/// Extended options for lattice_retrieve_context_v4
pub const lattice_context_options_v4 = extern struct {
    struct_size: usize = @sizeOf(lattice_context_options_v4),
    query_text: [*c]const u8 = null,
    query_text_len: usize = 0,
    fts_label: [*c]const u8 = null,
    fts_property: [*c]const u8 = null,
    query_vector: [*c]const f32 = null,
    query_vector_dims: u32 = 0,
    vector_label: [*c]const u8 = null,
    vector_property: [*c]const u8 = null,
    seed_node_ids: [*c]const lattice_node_id = null,
    seed_count: usize = 0,
    damping: f64 = 0.85,
    epsilon: f64 = 1e-4,
    max_hops: u16 = 2,
    max_nodes: u32 = 25,
    max_tokens: u32 = 2000,
    penalize_hubs: bool = true,
    use_hash_embed: bool = false,
    active_only: bool = false,
    has_as_of_ms: bool = false,
    as_of_ms: i64 = 0,
    recency_half_life_ms: u64 = 0,
    has_reference_time_ms: bool = false,
    reference_time_ms: i64 = 0,
    recency_property: [*c]const u8 = null,
    importance_property: [*c]const u8 = null,
    importance_weight: f64 = 0.0,
    use_local_embed: bool = false,
    embed_model: [*c]const u8 = null,
    use_local_rerank: bool = false,
    rerank_model: [*c]const u8 = null,
    rerank_property: [*c]const u8 = null,
    has_window_start: bool = false,
    window_start_ms: i64 = 0,
    has_window_end: bool = false,
    window_end_ms: i64 = 0,
    window_strict: bool = false,
    filter_property: [*c]const u8 = null,
    filter_value: lattice_value = std.mem.zeroes(lattice_value),
};

pub const lattice_temporal_edge_options = extern struct {
    struct_size: usize = @sizeOf(lattice_temporal_edge_options),
    source_id: lattice_node_id = 0,
    target_id: lattice_node_id = 0,
    edge_type: [*c]const u8 = null,
    valid_from_ms: i64 = 0,
    properties: [*c]const lattice_property_entry = null,
    property_count: u32 = 0,
    disable_supersede_active: bool = false,
    disable_coalesce_same_target: bool = false,
    valid_from_key: [*c]const u8 = null,
    valid_to_key: [*c]const u8 = null,
};

pub const lattice_forget_mode = enum(c_int) {
    hard_delete = 0,
    tombstone = 1,
};

pub const lattice_forget_closure_options = extern struct {
    struct_size: usize = @sizeOf(lattice_forget_closure_options),
    mode: lattice_forget_mode = .tombstone,
    child_edge_types: [*c]const [*c]const u8 = null,
    child_edge_type_count: usize = 0,
    use_custom_child_edge_types: bool = false,
    provenance_edge_types: [*c]const [*c]const u8 = null,
    provenance_edge_type_count: usize = 0,
    use_custom_provenance_edge_types: bool = false,
    preserve_property: [*c]const u8 = null,
    remove_labels: [*c]const [*c]const u8 = null,
    remove_label_count: usize = 0,
    has_timestamp_ms: bool = false,
    timestamp_ms: i64 = 0,
};

pub const lattice_entity_match_kind = enum(c_int) {
    none = 0,
    exact = 1,
    alias = 2,
    fuzzy = 3,
    semantic = 4,
    created = 5,
};

pub const lattice_resolve_entity_options = extern struct {
    struct_size: usize = @sizeOf(lattice_resolve_entity_options),
    label: [*c]const u8 = null,
    name: [*c]const u8 = null,
    name_len: usize = 0,
    name_property: [*c]const u8 = null,
    aliases_property: [*c]const u8 = null,
    vector_property: [*c]const u8 = null,
    query_vector: [*c]const f32 = null,
    query_vector_dims: u32 = 0,
    max_edit_distance: u32 = 0,
    max_vector_distance: f32 = 0.0,
    disable_fuzzy: bool = false,
    use_hash_embed: bool = false,
    create_if_missing: bool = false,
    record_alias: bool = false,
};

pub const lattice_resolve_entity_result = extern struct {
    found: bool = false,
    created: bool = false,
    node_id: lattice_node_id = 0,
    match_kind: lattice_entity_match_kind = .none,
    confidence: f64 = 0.0,
};

pub const lattice_index_options = extern struct {
    struct_size: usize = @sizeOf(lattice_index_options),
    max_file_bytes: usize = 0,
    chunk_max_chars: usize = 0,
    embed_model: [*c]const u8 = null,
    hash_embed_dims: u16 = 0,
    disable_prune_deleted: bool = false,
    disable_gitignore: bool = false,
    use_hash_embed: bool = false,
    use_local_embed: bool = false,
};

pub const lattice_index_stats = extern struct {
    files_scanned: u64 = 0,
    files_added: u64 = 0,
    files_updated: u64 = 0,
    files_unchanged: u64 = 0,
    files_deleted: u64 = 0,
    files_skipped: u64 = 0,
    sections_created: u64 = 0,
    symbols_created: u64 = 0,
    links_created: u64 = 0,
    embeddings_computed: u64 = 0,
    duration_ns: u64 = 0,
};

/// Named query parameter for one-shot packed query execution
pub const lattice_query_param = extern struct {
    name: [*c]const u8,
    value: lattice_value,
};

pub const LATTICE_PACKED_RESULT_MAGIC: u32 = 0x4C50_5231;
pub const LATTICE_PACKED_RESULT_VERSION: u32 = 1;

/// Opaque vector search result handle for C API
pub const lattice_vector_result = opaque {};

/// Opaque FTS search result handle for C API
pub const lattice_fts_result = opaque {};

/// Opaque edge result handle for C API
pub const lattice_edge_result = opaque {};

/// Opaque stream batch handle for C API
pub const lattice_stream_batch = opaque {};

/// Opaque embedding client handle for C API
pub const lattice_embedding_client = opaque {};

/// Node ID type for C API
pub const lattice_node_id = types.NodeId;

/// Edge ID type for C API
pub const lattice_edge_id = types.EdgeId;

// ============================================================================
// Error Codes
// ============================================================================

/// Error codes matching lattice.h
pub const lattice_error = enum(c_int) {
    ok = 0,
    err = -1,
    err_io = -2,
    err_corruption = -3,
    err_not_found = -4,
    err_already_exists = -5,
    err_invalid_arg = -6,
    err_txn_aborted = -7,
    err_lock_timeout = -8,
    err_read_only = -9,
    err_full = -10,
    /// The database file, or its log, was written by a newer release in a
    /// format this one cannot read, read-only or not.
    err_version_mismatch = -11,
    err_checksum = -12,
    err_out_of_memory = -13,
    err_unsupported = -14,
    err_value_too_large = -15,
    /// Another process holds the database. Distinct from err_lock_timeout,
    /// which is about a second writer inside this process.
    err_database_locked = -16,
    /// lattice_node_delete was asked to delete a node that still has
    /// relationships; lattice_node_detach_delete removes them with it.
    err_has_relationships = -17,
    /// The open options contradict the vector index configuration the file
    /// records (dimensions, metric or HNSW parameters).
    err_config_mismatch = -18,
    /// The file was written by a newer release that does not let this one
    /// write it. Open it read-only, or with that release.
    err_needs_newer_writer = -19,
};

/// Query diagnostic stage for prepared query execution failures.
pub const lattice_query_error_stage = enum(c_int) {
    none = 0,
    parse = 1,
    semantic = 2,
    plan = 3,
    execution = 4,
};

/// Map Zig database errors to C error codes
fn mapDatabaseError(err: DatabaseError) lattice_error {
    return switch (err) {
        DatabaseError.FileNotFound => .err_not_found,
        DatabaseError.PermissionDenied => .err_read_only,
        DatabaseError.InvalidDatabase => .err_corruption,
        DatabaseError.IoError => .err_io,
        DatabaseError.OutOfMemory => .err_out_of_memory,
        DatabaseError.BufferPoolFull => .err_full,
        DatabaseError.TreeInitFailed => .err_io,
        DatabaseError.AlreadyExists => .err_already_exists,
        DatabaseError.ReadOnly => .err_read_only,
        DatabaseError.NotFound => .err_not_found,
        DatabaseError.InvalidArgument => .err_invalid_arg,
        DatabaseError.TransactionNotActive => .err_invalid_arg,
        DatabaseError.TransactionReadOnly => .err_read_only,
        DatabaseError.TransactionConflict => .err_lock_timeout,
        DatabaseError.TransactionsNotEnabled => .err_invalid_arg,
        DatabaseError.ValueTooLarge => .err_value_too_large,
        DatabaseError.MissingIndex => .err_unsupported,
        DatabaseError.DatabaseLocked => .err_database_locked,
        DatabaseError.NodeHasRelationships => .err_has_relationships,
        DatabaseError.VectorConfigMismatch => .err_config_mismatch,
        DatabaseError.NeedsNewerWriter => .err_needs_newer_writer,
        // The changefeed dropped the events after the reader's position.
        DatabaseError.ChangesTrimmed => .err_not_found,
        // The changefeed's retention policy is off.
        DatabaseError.ChangefeedOff => .err_unsupported,
        DatabaseError.VersionTooNew => .err_version_mismatch,
    };
}

/// Map Zig query errors to C error codes
fn mapQueryError(err: QueryError) lattice_error {
    return switch (err) {
        QueryError.ParseError => .err_invalid_arg,
        QueryError.SemanticError => .err_invalid_arg,
        QueryError.PlanError => .err,
        QueryError.ExecutionError => .err,
        QueryError.OutOfMemory => .err_out_of_memory,
    };
}

fn mapQueryFailureStage(stage: QueryFailureStage) lattice_query_error_stage {
    return switch (stage) {
        .parse => .parse,
        .semantic => .semantic,
        .plan => .plan,
        .execution => .execution,
    };
}

fn mapQueryFailureToError(failure: QueryFailure) lattice_error {
    // A failure of the database underneath a query is not the query's
    // fault, and a caller deciding whether to retry or fix the query has
    // to be able to tell the two apart.
    switch (failure.cause) {
        .query => {},
        .storage => return .err_io,
        .out_of_memory => return .err_out_of_memory,
    }
    // One condition, one error code, whichever path reached it: a Cypher
    // DELETE refused for a node with relationships returns what
    // lattice_node_delete does, and a write to a node or relationship that
    // does not exist (CREATE of a relationship whose end was deleted earlier
    // in the query) what lattice_edge_create does. The diagnostic code and
    // message stay as they are.
    if (failure.stage == .execution) {
        if (failure.code) |code| {
            if (std.mem.eql(u8, code, "NodeHasRelationships")) return .err_has_relationships;
            if (std.mem.eql(u8, code, "NotFound")) return .err_not_found;
        }
    }
    return switch (failure.stage) {
        .parse, .semantic => .err_invalid_arg,
        .plan, .execution => .err,
    };
}

/// Map an error from a function whose error set is inferred. An error the
/// database's own set names gets the code `mapDatabaseError` gives it, so an
/// I/O failure is err_io and a missing node err_not_found whichever function
/// reported it; only an error outside that set is the generic err.
fn mapAnyError(err: anyerror) lattice_error {
    inline for (@typeInfo(DatabaseError).error_set.?) |e| {
        if (err == @field(anyerror, e.name)) return mapDatabaseError(@field(DatabaseError, e.name));
    }
    return .err;
}

// ============================================================================
// Transaction Mode
// ============================================================================

/// Transaction mode for C API
pub const lattice_txn_mode = enum(c_int) {
    read_only = 0,
    read_write = 1,
};

// ============================================================================
// Value Types
// ============================================================================

/// Property value type tags
pub const lattice_value_type = enum(c_int) {
    null = 0,
    bool = 1,
    int = 2,
    float = 3,
    string = 4,
    bytes = 5,
    vector = 6,
    list = 7,
    map = 8,
    span = 9,
};

pub const lattice_span = extern struct {
    blob_id: u64 = 0,
    offset: u32 = 0,
    length: u32 = 0,
};

pub const lattice_list = extern struct {
    items: [*c]lattice_value,
    len: usize,
};

pub const lattice_value = extern struct {
    value_type: lattice_value_type,
    data: extern union {
        bool_val: bool,
        int_val: i64,
        float_val: f64,
        string_val: extern struct {
            ptr: [*c]const u8,
            len: usize,
        },
        bytes_val: extern struct {
            ptr: [*c]const u8,
            len: usize,
        },
        vector_val: extern struct {
            ptr: [*c]const f32,
            dimensions: u32,
        },
        list_val: ?*lattice_list,
        map_val: ?*lattice_map,
        span_val: lattice_span,
    },
};

comptime {
    std.debug.assert(@sizeOf(lattice_span) == 16);
    if (@sizeOf(usize) == 8) {
        std.debug.assert(@sizeOf(lattice_value) == 24);
    }
}

pub const lattice_map_entry = extern struct {
    key: [*c]const u8,
    key_len: usize,
    value: lattice_value,
};

pub const lattice_map = extern struct {
    entries: [*c]lattice_map_entry,
    len: usize,
};

const ValueConversionError = error{
    InvalidValue,
    DuplicateMapKey,
    OutOfMemory,
};

/// Open options for C API
pub const lattice_open_options = extern struct {
    create: bool = false,
    read_only: bool = false,
    cache_size_mb: u32 = 100,
    page_size: u32 = 4096,
    enable_vector: bool = false,
    vector_dimensions: u16 = 128,
};

/// Versioned open options for C API.
/// New fields must be added through a new versioned struct to preserve the
/// ABI of lattice_open_options.
pub const lattice_open_options_v2 = extern struct {
    struct_size: usize = @sizeOf(lattice_open_options_v2),
    create: bool = false,
    read_only: bool = false,
    cache_size_mb: u32 = 100,
    page_size: u32 = 4096,
    enable_vector: bool = false,
    vector_dimensions: u16 = 128,
    enable_wal: bool = true,
};

/// Versioned open options for adjacency cache exposure.
pub const lattice_open_options_v3 = extern struct {
    struct_size: usize = @sizeOf(lattice_open_options_v3),
    create: bool = false,
    read_only: bool = false,
    cache_size_mb: u32 = 100,
    page_size: u32 = 4096,
    enable_vector: bool = false,
    vector_dimensions: u16 = 128,
    enable_wal: bool = true,
    /// Keep an in-memory adjacency cache. Nothing in this API reads it:
    /// queries and the edge functions go to the B+Tree either way.
    enable_adjacency_cache: bool = false,
};

/// Versioned open options that can turn the file lock off.
pub const lattice_open_options_v4 = extern struct {
    struct_size: usize = @sizeOf(lattice_open_options_v4),
    create: bool = false,
    read_only: bool = false,
    cache_size_mb: u32 = 100,
    page_size: u32 = 4096,
    enable_vector: bool = false,
    vector_dimensions: u16 = 128,
    enable_wal: bool = true,
    /// Keep an in-memory adjacency cache. Nothing in this API reads it:
    /// queries and the edge functions go to the B+Tree either way.
    enable_adjacency_cache: bool = false,
    /// Take a lock on the file so two processes cannot tread on each other.
    ///
    /// Defaults to true. Turn it off only where locking does not work, such as
    /// some network filesystems; it does not make concurrent access safe.
    lock: bool = true,
};

/// Values of lattice_open_options_v5.sync_mode.
pub const lattice_sync_mode = enum(u8) {
    /// LATTICE_SYNC_MODE from the environment if set, else full.
    default = 0,
    full = 1,
    normal = 2,
    _,
};

/// Values of lattice_open_options_v5.full_fsync.
pub const lattice_full_fsync = enum(u8) {
    /// LATTICE_FULL_FSYNC from the environment if set, else off.
    default = 0,
    off = 1,
    on = 2,
    _,
};

/// Values of lattice_checkpoint's mode.
pub const lattice_checkpoint_mode = enum(c_int) {
    passive = 0,
    full = 1,
    truncate = 2,
    _,
};

/// What lattice_checkpoint reports.
pub const lattice_checkpoint_stats = extern struct {
    pages_flushed: u32,
    duration_ns: u64,
    checkpoint_lsn: u64,
    wal_truncated: bool,
};

pub const lattice_backup_stats = extern struct {
    bytes_copied: u64,
    pages_copied: u32,
    pages_flushed: u32,
    duration_ns: u64,
};

comptime {
    std.debug.assert(@sizeOf(lattice_backup_stats) == 24);
}

/// Values of lattice_open_options_v5.vector_metric.
pub const lattice_vector_metric = enum(u8) {
    /// The file's metric, or cosine for a new index.
    default = 0,
    cosine = 1,
    euclidean = 2,
    dot_product = 3,
    _,
};

/// Values of lattice_open_options_v6.vector_quantization and lattice_node_vector_index_options.quantization.
pub const lattice_vector_quantization = enum(u8) {
    /// The file's quantization, or sq8 for a new index.
    default = 0,
    sq8 = 1,
    sq4 = 2,
    bq1 = 3,
    f32 = 4,
    _,
};

/// Versioned open options with durability settings and the vector index's
/// metric and build parameters. Every field of v4 keeps its meaning.
pub const lattice_open_options_v5 = extern struct {
    struct_size: usize = @sizeOf(lattice_open_options_v5),
    create: bool = false,
    read_only: bool = false,
    cache_size_mb: u32 = 100,
    page_size: u32 = 4096,
    enable_vector: bool = false,
    vector_dimensions: u16 = 128,
    enable_wal: bool = true,
    /// Carried forward from v3 unchanged.
    enable_adjacency_cache: bool = false,
    lock: bool = true,
    /// A lattice_sync_mode. An explicit value wins over LATTICE_SYNC_MODE.
    sync_mode: u8 = 0,
    /// A lattice_full_fsync. An explicit value wins over LATTICE_FULL_FSYNC.
    full_fsync: u8 = 0,
    /// A lattice_vector_metric, for a new vector index.
    vector_metric: u8 = 0,
    /// HNSW connections per node, 2..32, for a new index; 0 for the file's or 16.
    vector_m: u16 = 0,
    /// HNSW build candidate list size, 1..4096, for a new index; 0 for the
    /// file's or 200.
    vector_ef_construction: u16 = 0,
    /// A lattice_changefeed_retention; 0 keeps the file's policy.
    changefeed_retention: u8 = 0,
    /// The number of events (LAST) or milliseconds (AGE) to keep.
    changefeed_retention_value: u64 = 0,
};

pub const lattice_open_options_v6 = extern struct {
    struct_size: usize = @sizeOf(lattice_open_options_v6),
    create: bool = false,
    read_only: bool = false,
    cache_size_mb: u32 = 100,
    page_size: u32 = 4096,
    enable_vector: bool = false,
    vector_dimensions: u16 = 128,
    enable_wal: bool = true,
    enable_adjacency_cache: bool = false,
    lock: bool = true,
    sync_mode: u8 = 0,
    full_fsync: u8 = 0,
    vector_metric: u8 = 0,
    vector_m: u16 = 0,
    vector_ef_construction: u16 = 0,
    changefeed_retention: u8 = 0,
    changefeed_retention_value: u64 = 0,
    vector_quantization: u8 = 0,
};

pub const lattice_node_vector_index_options = extern struct {
    dimensions: u16 = 0,
    metric: u8 = 0,
    quantization: u8 = 0,
    m: u16 = 0,
    ef_construction: u16 = 0,
};

comptime {
    std.debug.assert(@sizeOf(lattice_node_vector_index_options) == 8);
    std.debug.assert(@offsetOf(lattice_open_options_v6, "vector_quantization") == @sizeOf(lattice_open_options_v5));
}

/// Values of lattice_open_options_v5.changefeed_retention.
pub const lattice_changefeed_retention = enum(u8) {
    /// The policy the file records; keep everything if it records none
    /// (LATTICE_CHANGEFEED_RETENTION from the environment for a new file).
    default = 0,
    all = 1,
    last = 2,
    age = 3,
    off = 4,
    _,
};

comptime {
    // The offsets the bindings mirror. A change here is an ABI break.
    std.debug.assert(@offsetOf(lattice_open_options_v5, "create") == @sizeOf(usize));
    std.debug.assert(@offsetOf(lattice_open_options_v5, "cache_size_mb") == @sizeOf(usize) + 4);
    std.debug.assert(@offsetOf(lattice_open_options_v5, "vector_dimensions") == @sizeOf(usize) + 14);
    std.debug.assert(@offsetOf(lattice_open_options_v5, "lock") == @sizeOf(usize) + 18);
    std.debug.assert(@offsetOf(lattice_open_options_v5, "sync_mode") == @sizeOf(usize) + 19);
    std.debug.assert(@offsetOf(lattice_open_options_v5, "full_fsync") == @sizeOf(usize) + 20);
    std.debug.assert(@offsetOf(lattice_open_options_v5, "vector_metric") == @sizeOf(usize) + 21);
    std.debug.assert(@offsetOf(lattice_open_options_v5, "vector_m") == @sizeOf(usize) + 22);
    std.debug.assert(@offsetOf(lattice_open_options_v5, "vector_ef_construction") == @sizeOf(usize) + 24);
    std.debug.assert(@offsetOf(lattice_open_options_v5, "changefeed_retention") == @sizeOf(usize) + 26);
    std.debug.assert(@offsetOf(lattice_open_options_v5, "changefeed_retention_value") ==
        std.mem.alignForward(usize, @sizeOf(usize) + 27, @alignOf(u64)));
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Convert C string to Zig slice
fn cStrToSlice(c_str: [*c]const u8) ?[]const u8 {
    if (c_str == null) return null;
    return std.mem.sliceTo(c_str, 0);
}

fn emptyCValue(c_val: *lattice_value) void {
    c_val.* = std.mem.zeroes(lattice_value);
    c_val.value_type = .null;
}

fn byteSlicePtrOrNull(slice: []const u8) [*c]const u8 {
    return if (slice.len == 0) null else slice.ptr;
}

fn floatSlicePtrOrNull(slice: []const f32) [*c]const f32 {
    return if (slice.len == 0) null else slice.ptr;
}

fn cBytesToSlice(ptr: [*c]const u8, len: usize) ValueConversionError![]const u8 {
    if (len == 0) return &[_]u8{};
    if (ptr == null) return error.InvalidValue;
    return ptr[0..len];
}

fn cArgBytes(ptr: [*c]const u8, len: usize) ?[]const u8 {
    if (len == 0) return &[_]u8{};
    if (ptr == null) return null;
    return ptr[0..len];
}

fn cVectorToSlice(ptr: [*c]const f32, dimensions: u32) ValueConversionError![]const f32 {
    if (dimensions == 0) return &[_]f32{};
    if (ptr == null) return error.InvalidValue;
    return ptr[0..dimensions];
}

fn isValidEmbeddingDimensions(dimensions: u32) bool {
    return types.isValidVectorDimensions(dimensions);
}

fn cEmbeddingVectorToSlice(ptr: [*c]const f32, dimensions: u32) ?[]const f32 {
    if (ptr == null or !isValidEmbeddingDimensions(dimensions)) return null;
    return ptr[0..dimensions];
}

/// Read a C enum the caller filled in, without trusting it to hold a declared
/// value. Zig treats an exhaustive enum holding any other value as illegal
/// behaviour (a panic in safe builds, undefined in ReleaseFast), so its raw
/// integer is checked first. Null means the value is not one of `E`'s.
fn checkedEnum(comptime E: type, field: *const E) ?E {
    comptime std.debug.assert(@sizeOf(E) == @sizeOf(c_int));
    const raw: c_int = @as(*const c_int, @ptrCast(field)).*;
    return std.enums.fromInt(E, raw);
}

fn freeOwnedCValue(c_val: *lattice_value) void {
    // An unknown type owns nothing this library allocated.
    const value_type = checkedEnum(lattice_value_type, &c_val.value_type) orelse return;
    switch (value_type) {
        .string => {
            if (c_val.data.string_val.ptr != null and c_val.data.string_val.len > 0) {
                global_allocator.free(c_val.data.string_val.ptr[0..c_val.data.string_val.len]);
            }
        },
        .bytes => {
            if (c_val.data.bytes_val.ptr != null and c_val.data.bytes_val.len > 0) {
                global_allocator.free(c_val.data.bytes_val.ptr[0..c_val.data.bytes_val.len]);
            }
        },
        .vector => {
            if (c_val.data.vector_val.ptr != null and c_val.data.vector_val.dimensions > 0) {
                global_allocator.free(c_val.data.vector_val.ptr[0..c_val.data.vector_val.dimensions]);
            }
        },
        .list => {
            if (c_val.data.list_val) |list_ptr| {
                if (list_ptr.items != null and list_ptr.len > 0) {
                    const items = list_ptr.items[0..list_ptr.len];
                    for (items) |*item| {
                        freeOwnedCValue(item);
                    }
                    global_allocator.free(items);
                }
                global_allocator.destroy(list_ptr);
            }
        },
        .map => {
            if (c_val.data.map_val) |map_ptr| {
                if (map_ptr.entries != null and map_ptr.len > 0) {
                    const entries = map_ptr.entries[0..map_ptr.len];
                    for (entries) |*entry| {
                        if (entry.key != null and entry.key_len > 0) {
                            global_allocator.free(entry.key[0..entry.key_len]);
                        }
                        freeOwnedCValue(&entry.value);
                    }
                    global_allocator.free(entries);
                }
                global_allocator.destroy(map_ptr);
            }
        },
        else => {},
    }
}

fn zigValueToOwnedCValue(zig_val: PropertyValue, c_val: *lattice_value) ValueConversionError!void {
    emptyCValue(c_val);
    errdefer {
        freeOwnedCValue(c_val);
        emptyCValue(c_val);
    }

    switch (zig_val) {
        .null_val => c_val.value_type = .null,
        .bool_val => |b| {
            c_val.value_type = .bool;
            c_val.data.bool_val = b;
        },
        .int_val => |i| {
            c_val.value_type = .int;
            c_val.data.int_val = i;
        },
        .float_val => |f| {
            c_val.value_type = .float;
            c_val.data.float_val = f;
        },
        .string_val => |s| {
            c_val.value_type = .string;
            if (s.len == 0) {
                c_val.data.string_val.ptr = null;
                c_val.data.string_val.len = 0;
            } else {
                const owned = global_allocator.dupe(u8, s) catch return error.OutOfMemory;
                c_val.data.string_val.ptr = owned.ptr;
                c_val.data.string_val.len = owned.len;
            }
        },
        .bytes_val => |b| {
            c_val.value_type = .bytes;
            if (b.len == 0) {
                c_val.data.bytes_val.ptr = null;
                c_val.data.bytes_val.len = 0;
            } else {
                const owned = global_allocator.dupe(u8, b) catch return error.OutOfMemory;
                c_val.data.bytes_val.ptr = owned.ptr;
                c_val.data.bytes_val.len = owned.len;
            }
        },
        .vector_val => |v| {
            c_val.value_type = .vector;
            if (v.len == 0) {
                c_val.data.vector_val.ptr = null;
                c_val.data.vector_val.dimensions = 0;
            } else {
                const owned = global_allocator.dupe(f32, v) catch return error.OutOfMemory;
                c_val.data.vector_val.ptr = owned.ptr;
                c_val.data.vector_val.dimensions = @intCast(owned.len);
            }
        },
        .list_val => |list| {
            c_val.value_type = .list;
            const list_ptr = global_allocator.create(lattice_list) catch return error.OutOfMemory;
            list_ptr.* = .{
                .items = null,
                .len = list.len,
            };
            c_val.data.list_val = list_ptr;

            if (list.len > 0) {
                const items = global_allocator.alloc(lattice_value, list.len) catch return error.OutOfMemory;
                list_ptr.items = items.ptr;
                for (items) |*item| emptyCValue(item);

                for (list, 0..) |item, i| {
                    try zigValueToOwnedCValue(item, &items[i]);
                }
            }
        },
        .map_val => |map| {
            c_val.value_type = .map;
            const map_ptr = global_allocator.create(lattice_map) catch return error.OutOfMemory;
            map_ptr.* = .{
                .entries = null,
                .len = map.len,
            };
            c_val.data.map_val = map_ptr;

            if (map.len > 0) {
                const entries = global_allocator.alloc(lattice_map_entry, map.len) catch return error.OutOfMemory;
                map_ptr.entries = entries.ptr;
                for (entries) |*entry| {
                    entry.* = std.mem.zeroes(lattice_map_entry);
                    emptyCValue(&entry.value);
                }

                for (map, 0..) |entry, i| {
                    if (entry.key.len == 0) {
                        entries[i].key = null;
                        entries[i].key_len = 0;
                    } else {
                        const owned_key = global_allocator.dupe(u8, entry.key) catch return error.OutOfMemory;
                        entries[i].key = owned_key.ptr;
                        entries[i].key_len = owned_key.len;
                    }
                    try zigValueToOwnedCValue(entry.value, &entries[i].value);
                }
            }
        },
        .span_val => |sp| {
            c_val.value_type = .span;
            c_val.data.span_val = .{
                .blob_id = sp.blob_id,
                .offset = sp.offset,
                .length = sp.length,
            };
        },
    }
}

fn resultValueToBorrowedCValue(result_val: ResultValue, c_val: *lattice_value, allocator: Allocator) ValueConversionError!void {
    emptyCValue(c_val);

    switch (result_val) {
        .null_val => c_val.value_type = .null,
        .bool_val => |b| {
            c_val.value_type = .bool;
            c_val.data.bool_val = b;
        },
        .int_val => |i| {
            c_val.value_type = .int;
            c_val.data.int_val = i;
        },
        .float_val => |f| {
            c_val.value_type = .float;
            c_val.data.float_val = f;
        },
        .string_val => |s| {
            c_val.value_type = .string;
            c_val.data.string_val.ptr = byteSlicePtrOrNull(s);
            c_val.data.string_val.len = s.len;
        },
        .node_id => |id| {
            c_val.value_type = .int;
            c_val.data.int_val = @intCast(id);
        },
        .edge_id => |id| {
            c_val.value_type = .int;
            c_val.data.int_val = @intCast(id);
        },
        .bytes_val => |b| {
            c_val.value_type = .bytes;
            c_val.data.bytes_val.ptr = byteSlicePtrOrNull(b);
            c_val.data.bytes_val.len = b.len;
        },
        .vector_val => |v| {
            c_val.value_type = .vector;
            c_val.data.vector_val.ptr = floatSlicePtrOrNull(v);
            c_val.data.vector_val.dimensions = @intCast(v.len);
        },
        .list_val => |list| {
            c_val.value_type = .list;
            const list_ptr = allocator.create(lattice_list) catch return error.OutOfMemory;
            list_ptr.* = .{
                .items = null,
                .len = list.len,
            };
            c_val.data.list_val = list_ptr;

            if (list.len > 0) {
                const items = allocator.alloc(lattice_value, list.len) catch return error.OutOfMemory;
                list_ptr.items = items.ptr;
                for (list, 0..) |item, i| {
                    try resultValueToBorrowedCValue(item, &items[i], allocator);
                }
            }
        },
        .map_val => |map| {
            c_val.value_type = .map;
            const map_ptr = allocator.create(lattice_map) catch return error.OutOfMemory;
            map_ptr.* = .{
                .entries = null,
                .len = map.len,
            };
            c_val.data.map_val = map_ptr;

            if (map.len > 0) {
                const entries = allocator.alloc(lattice_map_entry, map.len) catch return error.OutOfMemory;
                map_ptr.entries = entries.ptr;

                for (map, 0..) |entry, i| {
                    entries[i].key = byteSlicePtrOrNull(entry.key);
                    entries[i].key_len = entry.key.len;
                    try resultValueToBorrowedCValue(entry.value, &entries[i].value, allocator);
                }
            }
        },
        .span_val => |sp| {
            c_val.value_type = .span;
            c_val.data.span_val = .{
                .blob_id = sp.blob_id,
                .offset = sp.offset,
                .length = sp.length,
            };
        },
    }
}

const ReadOnlyZigValue = struct {
    value: PropertyValue,
    owns_heap: bool,

    fn deinit(self: *ReadOnlyZigValue, allocator: Allocator) void {
        if (self.owns_heap) {
            self.value.deinit(allocator);
        }
        self.* = undefined;
    }
};

/// Convert a C `lattice_value` into a read-only `PropertyValue` valid for the
/// duration of the current C API call. Flat scalar and slice payloads borrow
/// the caller's memory directly without heap allocation; nested lists/maps
/// fall back to `cValueToOwnedZigValue`.
fn cValueToReadOnlyZigValue(c_val: *const lattice_value, allocator: Allocator) ValueConversionError!ReadOnlyZigValue {
    const value_type = checkedEnum(lattice_value_type, &c_val.value_type) orelse return error.InvalidValue;
    return switch (value_type) {
        .null => .{ .value = .{ .null_val = {} }, .owns_heap = false },
        .bool => .{ .value = .{ .bool_val = c_val.data.bool_val }, .owns_heap = false },
        .int => .{ .value = .{ .int_val = c_val.data.int_val }, .owns_heap = false },
        .float => .{ .value = .{ .float_val = c_val.data.float_val }, .owns_heap = false },
        .string => blk: {
            const slice = try cBytesToSlice(c_val.data.string_val.ptr, c_val.data.string_val.len);
            break :blk .{ .value = .{ .string_val = slice }, .owns_heap = false };
        },
        .bytes => blk: {
            const slice = try cBytesToSlice(c_val.data.bytes_val.ptr, c_val.data.bytes_val.len);
            break :blk .{ .value = .{ .bytes_val = slice }, .owns_heap = false };
        },
        .vector => blk: {
            const slice = try cVectorToSlice(c_val.data.vector_val.ptr, c_val.data.vector_val.dimensions);
            break :blk .{ .value = .{ .vector_val = slice }, .owns_heap = false };
        },
        .list, .map => .{
            .value = try cValueToOwnedZigValue(c_val, allocator),
            .owns_heap = true,
        },
        .span => .{
            .value = .{ .span_val = .{
                .blob_id = c_val.data.span_val.blob_id,
                .offset = c_val.data.span_val.offset,
                .length = c_val.data.span_val.length,
            } },
            .owns_heap = false,
        },
    };
}

fn cValueToOwnedZigValue(c_val: *const lattice_value, allocator: Allocator) ValueConversionError!PropertyValue {
    const value_type = checkedEnum(lattice_value_type, &c_val.value_type) orelse return error.InvalidValue;
    return switch (value_type) {
        .null => .{ .null_val = {} },
        .bool => .{ .bool_val = c_val.data.bool_val },
        .int => .{ .int_val = c_val.data.int_val },
        .float => .{ .float_val = c_val.data.float_val },
        .string => blk: {
            const slice = try cBytesToSlice(c_val.data.string_val.ptr, c_val.data.string_val.len);
            break :blk .{ .string_val = allocator.dupe(u8, slice) catch return error.OutOfMemory };
        },
        .bytes => blk: {
            const slice = try cBytesToSlice(c_val.data.bytes_val.ptr, c_val.data.bytes_val.len);
            break :blk .{ .bytes_val = allocator.dupe(u8, slice) catch return error.OutOfMemory };
        },
        .vector => blk: {
            const slice = try cVectorToSlice(c_val.data.vector_val.ptr, c_val.data.vector_val.dimensions);
            break :blk .{ .vector_val = allocator.dupe(f32, slice) catch return error.OutOfMemory };
        },
        .list => blk: {
            const list_ptr = c_val.data.list_val orelse return error.InvalidValue;
            if (list_ptr.len == 0) break :blk .{ .list_val = &[_]PropertyValue{} };
            if (list_ptr.items == null) return error.InvalidValue;

            const items = allocator.alloc(PropertyValue, list_ptr.len) catch return error.OutOfMemory;
            var initialized: usize = 0;
            errdefer {
                for (items[0..initialized]) |*item| {
                    item.deinit(allocator);
                }
                allocator.free(items);
            }

            for (list_ptr.items[0..list_ptr.len], 0..) |item, i| {
                items[i] = try cValueToOwnedZigValue(&item, allocator);
                initialized += 1;
            }

            break :blk .{ .list_val = items };
        },
        .map => blk: {
            const map_ptr = c_val.data.map_val orelse return error.InvalidValue;
            if (map_ptr.len == 0) break :blk .{ .map_val = &[_]PropertyValue.MapEntry{} };
            if (map_ptr.entries == null) return error.InvalidValue;

            const entries = allocator.alloc(PropertyValue.MapEntry, map_ptr.len) catch return error.OutOfMemory;
            var initialized: usize = 0;
            errdefer {
                for (entries[0..initialized]) |*entry| {
                    allocator.free(entry.key);
                    var value = entry.value;
                    value.deinit(allocator);
                }
                allocator.free(entries);
            }

            for (map_ptr.entries[0..map_ptr.len], 0..) |entry, i| {
                const key_slice = try cBytesToSlice(entry.key, entry.key_len);
                for (entries[0..initialized]) |existing| {
                    if (std.mem.eql(u8, existing.key, key_slice)) {
                        return error.DuplicateMapKey;
                    }
                }

                const key = allocator.dupe(u8, key_slice) catch return error.OutOfMemory;
                errdefer allocator.free(key);

                const value = try cValueToOwnedZigValue(&entry.value, allocator);
                errdefer {
                    var owned_value = value;
                    owned_value.deinit(allocator);
                }

                entries[i] = .{
                    .key = key,
                    .value = value,
                };
                initialized += 1;
            }

            break :blk .{ .map_val = entries };
        },
        .span => .{ .span_val = .{
            .blob_id = c_val.data.span_val.blob_id,
            .offset = c_val.data.span_val.offset,
            .length = c_val.data.span_val.length,
        } },
    };
}

fn mapValueConversionError(err: ValueConversionError) lattice_error {
    return switch (err) {
        error.InvalidValue, error.DuplicateMapKey => .err_invalid_arg,
        error.OutOfMemory => .err_out_of_memory,
    };
}

fn duplicateColumnNamesZ(columns: [][]const u8) ![][:0]u8 {
    const owned = try global_allocator.alloc([:0]u8, columns.len);
    var initialized: usize = 0;
    errdefer {
        for (owned[0..initialized]) |name| {
            global_allocator.free(name);
        }
        global_allocator.free(owned);
    }

    for (columns, 0..) |column, i| {
        owned[i] = try global_allocator.dupeZ(u8, column);
        initialized += 1;
    }

    return owned;
}

fn kindForHandle(comptime T: type) HandleKind {
    if (T == DatabaseHandle) return .database;
    if (T == TxnHandle) return .txn;
    if (T == QueryHandle) return .query;
    if (T == ResultHandle) return .result;
    if (T == VectorResultHandle) return .vector_result;
    if (T == FtsResultHandle) return .fts_result;
    if (T == EdgeResultHandle) return .edge_result;
    if (T == StreamBatchHandle) return .stream_batch;
    if (T == EmbeddingClientHandle) return .embedding_client;
    if (T == PackedResultHandle) return .packed_result;
    if (T == PprResultHandle) return .ppr_result;
    if (T == ContextResultHandle) return .context_result;
    @compileError("unknown C API handle type");
}

// ============================================================================
// Handle tokens
// ============================================================================
//
// Handles reach the caller as tokens, not as the addresses of the structs
// behind them. The registry maps a live token to its struct.
//
// The registry used to be keyed by address, and that is only a check while
// the allocator never hands a freed address out again. Allocators that do
// (std.heap.smp_allocator, for one) put the next handle of the same size at
// the address just freed, so a stale handle (a double free, a use after free,
// a transaction reused after commit) would pass the check and act on somebody
// else's handle. Tokens come from a range no allocation can occupy and are not
// reissued until the sequence wraps, so a token that is not live is always a
// handle that has gone, whatever the allocator does with the memory.
//
// On 64-bit targets a token is 1<<62 | kind<<56 | seq<<3: each kind has its
// own range, so an ended transaction is told apart from garbage, and the
// sequence wraps after 2^53 handles. Nothing dereferences a token; bindings
// only pass it back.

const token_stride: usize = 8;
const token_seq_count: usize = if (@sizeOf(usize) >= 8) 1 << 53 else 1 << 16;

/// 32-bit targets have no address range to spare, so tokens there are
/// addresses inside this array, which is never read or written. All kinds
/// share it, and tokens are reissued after 2^16 further handles.
var token_space: [if (@sizeOf(usize) >= 8) 0 else token_seq_count * token_stride]u8 align(token_stride) = undefined;

fn tokenBase(kind: HandleKind) usize {
    if (@sizeOf(usize) >= 8) return (1 << 62) | (@as(usize, @intFromEnum(kind)) << 56);
    return @intFromPtr(&token_space);
}

/// Whether `addr` lies in the token range of `kind`, live or not.
fn isTokenOf(kind: HandleKind, addr: usize) bool {
    const base = tokenBase(kind);
    if (addr < base) return false;
    const offset = addr - base;
    return offset < token_seq_count * token_stride and offset % token_stride == 0;
}

const HandleEntry = struct {
    kind: HandleKind,
    ptr: *anyopaque,
};

/// Live handles by token. Guarded by `handle_registry_mutex`.
var handle_registry: std.AutoHashMapUnmanaged(usize, HandleEntry) = .{};
var next_token_seq: usize = 0;

/// Give a new handle its token and make it live. The caller hands the
/// token out with `toOpaque`.
fn registerHandle(comptime T: type, handle: *T) lattice_error {
    const kind = kindForHandle(T);
    handle_registry_mutex.lock();
    defer handle_registry_mutex.unlock();

    // Skipping live tokens only matters once the sequence has wrapped.
    var token: usize = undefined;
    while (true) {
        token = tokenBase(kind) + (next_token_seq % token_seq_count) * token_stride;
        next_token_seq +%= 1;
        if (!handle_registry.contains(token)) break;
    }
    handle_registry.put(global_allocator, token, .{ .kind = kind, .ptr = handle }) catch {
        return .err_out_of_memory;
    };
    handle.header.token = token;
    return .ok;
}

fn unregisterHandle(comptime T: type, handle: *T) void {
    handle_registry_mutex.lock();
    defer handle_registry_mutex.unlock();

    const token = handle.header.token;
    if (handle_registry.get(token)) |entry| {
        if (entry.kind == kindForHandle(T) and entry.ptr == @as(*anyopaque, handle)) {
            _ = handle_registry.remove(token);
        }
    }
}

/// The struct behind a live token of kind `T`, or null. Called with
/// `handle_registry_mutex` held.
fn lookupLocked(comptime T: type, addr: usize) ?*T {
    const entry = handle_registry.get(addr) orelse return null;
    if (entry.kind != kindForHandle(T)) return null;
    const handle: *T = @ptrCast(@alignCast(entry.ptr));
    if (handle.header.magic != HandleMagic or handle.header.kind != kindForHandle(T)) return null;
    return handle;
}

/// Resolve an opaque C handle to its internal struct. A token that is not
/// live, or is of another kind, gives null.
fn toHandle(comptime T: type, ptr: anytype) ?*T {
    const addr = @intFromPtr(ptr);
    if (addr == 0) return null;

    handle_registry_mutex.lock();
    defer handle_registry_mutex.unlock();
    return lookupLocked(T, addr);
}

/// Atomically resolve and remove a live handle from the registry so concurrent
/// `*_free` calls on the same token cannot double-free it.
fn takeHandle(comptime T: type, ptr: anytype) ?*T {
    const addr = @intFromPtr(ptr);
    if (addr == 0) return null;

    handle_registry_mutex.lock();
    defer handle_registry_mutex.unlock();
    const handle = lookupLocked(T, addr) orelse return null;
    _ = handle_registry.remove(addr);
    return handle;
}

/// What the caller is given for `handle`: its token.
fn toOpaque(comptime T: type, handle: anytype) *T {
    std.debug.assert(handle.header.token != 0);
    return @ptrFromInt(handle.header.token);
}

/// Look up a database handle and pin it for the rest of the calling function,
/// which must `releaseDb` it.
///
/// `toHandle` checks the registry and then lets go of the registry lock, so a
/// close on another thread could free the handle between the check and the
/// caller locking `mutex`. A pin taken under the registry lock closes that
/// window: close detaches the handle, and its memory is freed only when the
/// last pinned call releases it. Such a call finds the handle closed and
/// returns without touching the database.
fn acquireDb(ptr: ?*lattice_database) ?*DatabaseHandle {
    const addr = @intFromPtr(ptr);
    if (addr == 0) return null;

    handle_registry_mutex.lock();
    defer handle_registry_mutex.unlock();
    const handle = lookupLocked(DatabaseHandle, addr) orelse return null;
    handle.header.pins += 1;
    return handle;
}

fn releaseDb(handle: *DatabaseHandle) void {
    handle_registry_mutex.lock();
    std.debug.assert(handle.header.pins > 0);
    handle.header.pins -= 1;
    const free_now = handle.header.detached and handle.header.pins == 0;
    handle_registry_mutex.unlock();

    if (free_now) global_allocator.destroy(handle);
}

/// Remove a closed database handle from the registry. Its memory goes when the
/// last pin is released, which may be the closing call's own.
fn detachDb(handle: *DatabaseHandle) void {
    handle_registry_mutex.lock();
    defer handle_registry_mutex.unlock();
    _ = handle_registry.remove(handle.header.token);
    handle.header.detached = true;
}

// ============================================================================
// Ended transactions
// ============================================================================
//
// lattice.h promises that using a transaction handle after commit or rollback
// returns LATTICE_ERROR_TXN_ABORTED. That used to be kept by holding every
// finished TxnHandle, and its registry entry, until the database closed:
// memory and registry size grew with every transaction ever run. Now the
// TxnHandle is freed when the transaction ends, and a transaction token that
// is no longer live resolves to the stand-in below.

/// Stands in for every ended transaction. A stale token resolves to it and
/// takes the path a retained closed handle used to, so callers get the same
/// errors in the same order as before. Its database is permanently closed;
/// every path checks that before touching `db`, which is never set.
var retired_db_handle: DatabaseHandle = .{
    .header = .{ .magic = HandleMagic, .kind = .database, .state = .closed, .pins = 0, .detached = false, .token = 0 },
    .db = undefined,
    .rwlock = .{},
    .active_children = .init(0),
    .stream_readers = .init(0),
    .closing = .init(true),
};
var retired_txn_handle: TxnHandle = .{
    .header = .{ .magic = HandleMagic, .kind = .txn, .state = .closed, .pins = 0, .detached = false, .token = 0 },
    .db_handle = &retired_db_handle,
    .txn = .{
        .id = 0,
        .state = .aborted,
        .mode = .read_only,
        .isolation = .snapshot,
        .start_ts = 0,
        .commit_ts = 0,
    },
    .counted_child = false,
};

/// Resolve a caller's transaction token and pin it, and its database, for the
/// rest of the calling function, which must `releaseTxn` it. An ended
/// transaction resolves to `retired_txn_handle`; anything else that is not a
/// live transaction token is rejected.
///
/// The pins are what make freeing safe: a commit on one thread can end a
/// transaction another thread is still using, and the memory stays until that
/// call is done with it.
fn acquireTxn(ptr: ?*lattice_txn) ?*TxnHandle {
    const addr = @intFromPtr(ptr);
    if (addr == 0) return null;

    handle_registry_mutex.lock();
    defer handle_registry_mutex.unlock();
    if (lookupLocked(TxnHandle, addr)) |handle| {
        handle.header.pins += 1;
        handle.db_handle.header.pins += 1;
        return handle;
    }
    // On 32-bit targets kinds share one range, and only a live token can be
    // told apart from the others.
    if (isTokenOf(.txn, addr) and !handle_registry.contains(addr)) return &retired_txn_handle;
    return null;
}

fn releaseTxn(handle: *TxnHandle) void {
    if (handle == &retired_txn_handle) return;

    handle_registry_mutex.lock();
    const db_handle = handle.db_handle;
    std.debug.assert(handle.header.pins > 0 and db_handle.header.pins > 0);
    handle.header.pins -= 1;
    db_handle.header.pins -= 1;
    const free_txn = handle.header.detached and handle.header.pins == 0;
    const free_db = db_handle.header.detached and db_handle.header.pins == 0;
    handle_registry_mutex.unlock();

    if (free_txn) global_allocator.destroy(handle);
    if (free_db) global_allocator.destroy(db_handle);
}

fn releaseDbChildLocked(db_handle: *DatabaseHandle, counted_child: *bool) void {
    if (!counted_child.*) return;
    const prev = db_handle.active_children.fetchSub(1, .acq_rel);
    std.debug.assert(prev > 0);
    counted_child.* = false;
}

/// End a transaction handle after commit or rollback. Called with the database
/// write lock held by a call that has the handle pinned; the handle leaves the
/// registry here and its memory goes when that call releases it.
fn retireTxnHandleLocked(txn_handle: *TxnHandle) void {
    const db_handle = txn_handle.db_handle;
    releaseDbChildLocked(db_handle, &txn_handle.counted_child);
    txn_handle.header.state = .closed;

    handle_registry_mutex.lock();
    defer handle_registry_mutex.unlock();
    _ = handle_registry.remove(txn_handle.header.token);
    txn_handle.header.detached = true;
}

fn ensureActiveDbLocked(db_handle: *DatabaseHandle) lattice_error {
    if (db_handle.header.state != .active) return .err_invalid_arg;
    return .ok;
}

fn ensureActiveTxnLocked(txn_handle: *TxnHandle) lattice_error {
    if (txn_handle.header.state != .active) return .err_txn_aborted;
    if (txn_handle.db_handle.header.state != .active) return .err_txn_aborted;
    return .ok;
}

const DbLockMode = enum {
    shared,
    exclusive,
};

fn lockDb(db_handle: *DatabaseHandle, mode: DbLockMode) void {
    switch (mode) {
        .shared => db_handle.rwlock.lockShared(),
        .exclusive => db_handle.rwlock.lock(),
    }
}

fn unlockDb(db_handle: *DatabaseHandle, mode: DbLockMode) void {
    switch (mode) {
        .shared => db_handle.rwlock.unlockShared(),
        .exclusive => db_handle.rwlock.unlock(),
    }
}

fn lockActiveTxnDb(txn_handle: *TxnHandle) lattice_error {
    const db_handle = txn_handle.db_handle;
    db_handle.rwlock.lock();
    const active_txn_result = ensureActiveTxnLocked(txn_handle);
    if (active_txn_result != .ok) {
        db_handle.rwlock.unlock();
        return active_txn_result;
    }
    return .ok;
}

fn unlockTxnDb(txn_handle: *TxnHandle) void {
    txn_handle.db_handle.rwlock.unlock();
}

fn lockActiveTxnDbRead(txn_handle: *TxnHandle, mode_out: *DbLockMode) lattice_error {
    const db_handle = txn_handle.db_handle;
    const mode: DbLockMode = if (txn_handle != &retired_txn_handle and txn_handle.txn.mode == .read_only)
        .shared
    else
        .exclusive;
    lockDb(db_handle, mode);
    const active_txn_result = ensureActiveTxnLocked(txn_handle);
    if (active_txn_result != .ok) {
        unlockDb(db_handle, mode);
        return active_txn_result;
    }
    mode_out.* = mode;
    return .ok;
}

/// The buffer pool size an options struct's `cache_size_mb` asks for. A size
/// set there wins over `LATTICE_BUFFER_POOL_MB`; 0 means not set, and then
/// the variable decides if it is set, else the 100 MB every options struct
/// defaults to.
fn cacheSizeBytes(cache_size_mb: u32) usize {
    const mib: usize = 1024 * 1024;
    if (cache_size_mb > 0) return @as(usize, cache_size_mb) * mib;
    if (DatabaseConfig.environmentBufferPoolSize() != null) return 0;
    return 100 * mib;
}

fn buildOpenOptionsV1(options: ?*const lattice_open_options) OpenOptions {
    var zig_options = OpenOptions{
        .create = false,
        .read_only = false,
        .config = DatabaseConfig{
            .enable_wal = true,
        },
    };

    if (options) |opts| {
        zig_options.create = opts.create;
        zig_options.read_only = opts.read_only;
        zig_options.page_size = if (opts.page_size == 0) types.DEFAULT_PAGE_SIZE else opts.page_size;
        zig_options.config.buffer_pool_size = cacheSizeBytes(opts.cache_size_mb);
        zig_options.config.enable_vector = opts.enable_vector;
        zig_options.config.vector_dimensions = opts.vector_dimensions;
    }

    return zig_options;
}

fn buildOpenOptionsV2(options: ?*const lattice_open_options_v2) DatabaseError!OpenOptions {
    var zig_options = OpenOptions{
        .create = false,
        .read_only = false,
        .config = DatabaseConfig{
            .enable_wal = true,
        },
    };

    if (options) |opts| {
        if (opts.struct_size < @sizeOf(lattice_open_options_v2)) {
            return DatabaseError.InvalidArgument;
        }

        zig_options.create = opts.create;
        zig_options.read_only = opts.read_only;
        zig_options.page_size = if (opts.page_size == 0) types.DEFAULT_PAGE_SIZE else opts.page_size;
        zig_options.config.buffer_pool_size = cacheSizeBytes(opts.cache_size_mb);
        zig_options.config.enable_vector = opts.enable_vector;
        zig_options.config.vector_dimensions = opts.vector_dimensions;
        zig_options.config.enable_wal = opts.enable_wal;
    }

    return zig_options;
}

fn buildOpenOptionsV3(options: ?*const lattice_open_options_v3) DatabaseError!OpenOptions {
    var zig_options = OpenOptions{
        .create = false,
        .read_only = false,
        .config = DatabaseConfig{
            .enable_wal = true,
        },
    };

    if (options) |opts| {
        if (opts.struct_size < @sizeOf(lattice_open_options_v3)) {
            return DatabaseError.InvalidArgument;
        }

        zig_options.create = opts.create;
        zig_options.read_only = opts.read_only;
        zig_options.page_size = if (opts.page_size == 0) types.DEFAULT_PAGE_SIZE else opts.page_size;
        zig_options.config.buffer_pool_size = cacheSizeBytes(opts.cache_size_mb);
        zig_options.config.enable_vector = opts.enable_vector;
        zig_options.config.vector_dimensions = opts.vector_dimensions;
        zig_options.config.enable_wal = opts.enable_wal;
        zig_options.config.enable_adjacency_cache = opts.enable_adjacency_cache;
    }

    return zig_options;
}

fn buildOpenOptionsV4(options: ?*const lattice_open_options_v4) DatabaseError!OpenOptions {
    var zig_options = OpenOptions{
        .create = false,
        .read_only = false,
        .config = DatabaseConfig{
            .enable_wal = true,
        },
    };

    if (options) |opts| {
        if (opts.struct_size < @sizeOf(lattice_open_options_v4)) {
            return DatabaseError.InvalidArgument;
        }

        zig_options.create = opts.create;
        zig_options.read_only = opts.read_only;
        zig_options.page_size = if (opts.page_size == 0) types.DEFAULT_PAGE_SIZE else opts.page_size;
        zig_options.config.buffer_pool_size = cacheSizeBytes(opts.cache_size_mb);
        zig_options.config.enable_vector = opts.enable_vector;
        zig_options.config.vector_dimensions = opts.vector_dimensions;
        zig_options.config.enable_wal = opts.enable_wal;
        zig_options.config.enable_adjacency_cache = opts.enable_adjacency_cache;
        zig_options.lock = opts.lock;
    }

    return zig_options;
}

fn buildOpenOptionsV5(options: ?*const lattice_open_options_v5) DatabaseError!OpenOptions {
    var zig_options = OpenOptions{
        .create = false,
        .read_only = false,
        .config = DatabaseConfig{
            .enable_wal = true,
        },
    };

    if (options) |opts| {
        if (opts.struct_size < @sizeOf(lattice_open_options_v5)) {
            return DatabaseError.InvalidArgument;
        }

        zig_options.create = opts.create;
        zig_options.read_only = opts.read_only;
        zig_options.page_size = if (opts.page_size == 0) types.DEFAULT_PAGE_SIZE else opts.page_size;
        zig_options.config.buffer_pool_size = cacheSizeBytes(opts.cache_size_mb);
        zig_options.config.enable_vector = opts.enable_vector;
        zig_options.config.vector_dimensions = opts.vector_dimensions;
        zig_options.config.enable_wal = opts.enable_wal;
        zig_options.config.enable_adjacency_cache = opts.enable_adjacency_cache;
        zig_options.lock = opts.lock;
        zig_options.config.sync_mode = switch (@as(lattice_sync_mode, @enumFromInt(opts.sync_mode))) {
            .default => null,
            .full => .full,
            .normal => .normal,
            _ => return DatabaseError.InvalidArgument,
        };
        zig_options.config.full_fsync = switch (@as(lattice_full_fsync, @enumFromInt(opts.full_fsync))) {
            .default => null,
            .off => false,
            .on => true,
            _ => return DatabaseError.InvalidArgument,
        };
        zig_options.config.vector_metric = switch (@as(lattice_vector_metric, @enumFromInt(opts.vector_metric))) {
            .default => null,
            .cosine => .cosine,
            .euclidean => .euclidean,
            .dot_product => .dot_product,
            _ => return DatabaseError.InvalidArgument,
        };
        zig_options.config.vector_m = if (opts.vector_m == 0) null else opts.vector_m;
        zig_options.config.vector_ef_construction = if (opts.vector_ef_construction == 0) null else opts.vector_ef_construction;
        zig_options.config.changefeed_retention = if (opts.changefeed_retention == 0)
            null
        else
            changefeed_mod.Retention.fromMode(opts.changefeed_retention, opts.changefeed_retention_value) orelse
                return DatabaseError.InvalidArgument;

        if (opts.struct_size >= @sizeOf(lattice_open_options_v6)) {
            const opts_v6: *const lattice_open_options_v6 = @ptrCast(opts);
            zig_options.config.vector_quantization = switch (@as(lattice_vector_quantization, @enumFromInt(opts_v6.vector_quantization))) {
                .default => null,
                .sq8 => .sq8,
                .sq4 => .sq4,
                .bq1 => .bq1,
                .f32 => .f32,
                _ => return DatabaseError.InvalidArgument,
            };
        }
    }

    return zig_options;
}

fn openDatabase(
    path: [*c]const u8,
    zig_options: OpenOptions,
    db_out: *?*lattice_database,
) lattice_error {
    db_out.* = null;

    const path_slice = cStrToSlice(path) orelse return .err_invalid_arg;

    const db = Database.open(global_allocator, path_slice, zig_options) catch |err| {
        return mapDatabaseError(err);
    };

    return adoptDatabase(db, db_out);
}

/// Wrap an already-open database in a handle the C API can hand out.
///
/// Takes ownership: on any failure the database is closed, so a caller that gets
/// an error never has to wonder whether something is still open.
fn adoptDatabase(db: *Database, db_out: *?*lattice_database) lattice_error {
    const handle = global_allocator.create(DatabaseHandle) catch {
        db.close();
        return .err_out_of_memory;
    };
    handle.* = .{
        .header = HandleHeader.init(.database),
        .db = db,
        .rwlock = .{},
        .active_children = .init(0),
        .stream_readers = .init(0),
        .closing = .init(false),
    };
    const register_result = registerHandle(DatabaseHandle, handle);
    if (register_result != .ok) {
        db.close();
        global_allocator.destroy(handle);
        return register_result;
    }

    // The default for a caller that does not choose: commits checkpoint as
    // the variable says, while open and close still fold the log in.
    if (checkpoint_mod.AutoCheckpointConfig.fromEnvironment()) |setting| {
        db.setAutoCheckpoint(setting.get());
    }

    db_out.* = toOpaque(lattice_database, handle);
    return .ok;
}

fn rejectFakeStreamTxn(txn_handle: *TxnHandle) ?lattice_error {
    if (txn_handle.header.state != .active) return .err_txn_aborted;
    if (txn_handle.txn.id == 0) return .err_unsupported;
    if (txn_handle.txn.mode == .read_only) return .err_read_only;
    return null;
}

fn mapStreamMutationError(err: DatabaseError) lattice_error {
    return switch (err) {
        DatabaseError.TransactionNotActive => .err_txn_aborted,
        DatabaseError.TransactionsNotEnabled => .err_unsupported,
        else => mapDatabaseError(err),
    };
}

// ============================================================================
// Database Operations
// ============================================================================

/// Open a database file
pub export fn lattice_open(
    path: [*c]const u8,
    options: ?*const lattice_open_options,
    db_out: *?*lattice_database,
) lattice_error {
    return openDatabase(path, buildOpenOptionsV1(options), db_out);
}

/// Open a database file with versioned options
pub export fn lattice_open_v2(
    path: [*c]const u8,
    options: ?*const lattice_open_options_v2,
    db_out: *?*lattice_database,
) lattice_error {
    const zig_options = buildOpenOptionsV2(options) catch |err| return mapDatabaseError(err);
    return openDatabase(path, zig_options, db_out);
}

/// Open a database file with v3 options
pub export fn lattice_open_v3(
    path: [*c]const u8,
    options: ?*const lattice_open_options_v3,
    db_out: *?*lattice_database,
) lattice_error {
    const zig_options = buildOpenOptionsV3(options) catch |err| return mapDatabaseError(err);
    return openDatabase(path, zig_options, db_out);
}

pub export fn lattice_open_v4(
    path: [*c]const u8,
    options: ?*const lattice_open_options_v4,
    db_out: *?*lattice_database,
) lattice_error {
    const zig_options = buildOpenOptionsV4(options) catch |err| return mapDatabaseError(err);
    return openDatabase(path, zig_options, db_out);
}

/// Open a database file with v5 options: durability settings, and the
/// vector index's metric and build parameters.
pub export fn lattice_open_v5(
    path: [*c]const u8,
    options: ?*const lattice_open_options_v5,
    db_out: *?*lattice_database,
) lattice_error {
    const zig_options = buildOpenOptionsV5(options) catch |err| return mapDatabaseError(err);
    return openDatabase(path, zig_options, db_out);
}

pub export fn lattice_open_v6(
    path: [*c]const u8,
    options: ?*const lattice_open_options_v6,
    db_out: *?*lattice_database,
) lattice_error {
    const v5_ptr: ?*const lattice_open_options_v5 = if (options) |opts| blk: {
        if (opts.struct_size < @sizeOf(lattice_open_options_v6)) return .err_invalid_arg;
        break :blk @ptrCast(opts);
    } else null;
    const zig_options = buildOpenOptionsV5(v5_ptr) catch |err| return mapDatabaseError(err);
    return openDatabase(path, zig_options, db_out);
}

/// Open or create an encrypted-at-rest database vault (XChaCha20-Poly1305 AEAD).
pub export fn lattice_open_encrypted(
    path: [*c]const u8,
    encryption_key: [*c]const u8,
    key_len: usize,
    options: ?*const lattice_open_options_v5,
    db_out: ?*?*lattice_database,
) lattice_error {
    const out = db_out orelse return .err_invalid_arg;
    out.* = null;
    if (encryption_key == null or key_len == 0) return .err_invalid_arg;
    var zig_options = buildOpenOptionsV5(options) catch |err| return mapDatabaseError(err);
    zig_options.encryption_key = encryption_key[0..key_len];
    return openDatabase(path, zig_options, out);
}

pub export fn lattice_open_encrypted_v6(
    path: [*c]const u8,
    encryption_key: [*c]const u8,
    key_len: usize,
    options: ?*const lattice_open_options_v6,
    db_out: ?*?*lattice_database,
) lattice_error {
    const v5_ptr: ?*const lattice_open_options_v5 = if (options) |opts| blk: {
        if (opts.struct_size < @sizeOf(lattice_open_options_v6)) return .err_invalid_arg;
        break :blk @ptrCast(opts);
    } else null;
    return lattice_open_encrypted(path, encryption_key, key_len, v5_ptr, db_out);
}

/// Close a database
pub export fn lattice_close(db: ?*lattice_database) lattice_error {
    const handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(handle);

    handle.rwlock.lock();
    if (handle.header.state != .active) {
        handle.rwlock.unlock();
        return .err_invalid_arg;
    }
    if (handle.active_children.load(.acquire) != 0) {
        handle.rwlock.unlock();
        return .err_invalid_arg;
    }
    handle.header.state = .closed;
    wakeStreamReadersForCloseLocked(handle);
    handle.rwlock.unlock();

    var close_error: ?lattice_error = null;
    handle.db.sync() catch {
        close_error = .err_io;
    };
    if (close_error == null) {
        handle.db.checkpointWal(.truncate) catch {
            close_error = .err_io;
        };
    }

    // Always close and free resources. The handle's own memory goes when the
    // last pinned call releases it, which is usually the deferred release above.
    handle.db.close();
    detachDb(handle);

    return close_error orelse .ok;
}

/// Fold the log into the database file now.
pub export fn lattice_checkpoint(
    db: ?*lattice_database,
    mode: lattice_checkpoint_mode,
    stats_out: ?*lattice_checkpoint_stats,
) lattice_error {
    const handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(handle);
    const zig_mode: checkpoint_mod.CheckpointMode = switch (mode) {
        .passive => .passive,
        .full => .full,
        .truncate => .truncate,
        _ => return .err_invalid_arg,
    };

    handle.rwlock.lock();
    defer handle.rwlock.unlock();
    const active = ensureActiveDbLocked(handle);
    if (active != .ok) return active;
    if (handle.db.read_only) return .err_read_only;

    const stats = handle.db.checkpoint(zig_mode) catch |err| return mapDatabaseError(err);
    if (stats_out) |out| {
        out.* = if (stats) |s| .{
            .pages_flushed = s.pages_flushed,
            .duration_ns = s.duration_ns,
            .checkpoint_lsn = s.checkpoint_lsn,
            .wal_truncated = s.wal_truncated,
        } else .{ .pages_flushed = 0, .duration_ns = 0, .checkpoint_lsn = 0, .wal_truncated = false };
    }
    return .ok;
}

/// Set how commits checkpoint from now on; 0 frames switches them off.
pub export fn lattice_set_auto_checkpoint(
    db: ?*lattice_database,
    max_wal_frames: u64,
    min_interval_ms: u64,
) lattice_error {
    const handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(handle);

    handle.rwlock.lock();
    defer handle.rwlock.unlock();
    const active = ensureActiveDbLocked(handle);
    if (active != .ok) return active;

    handle.db.setAutoCheckpoint(if (max_wal_frames == 0) null else .{
        .max_wal_frames = max_wal_frames,
        .min_interval_ns = std.math.mul(u64, min_interval_ms, std.time.ns_per_ms) catch std.math.maxInt(u64),
    });
    return .ok;
}

/// Online hot backup of `db` to `dest_path`: quiesces under exclusive lock,
/// then streams the immutable file snapshot to `<dest_path>.partial` + fsync +
/// atomic rename under a shared read lock so concurrent readers never block.
pub export fn lattice_database_backup(
    db: ?*lattice_database,
    dest_path: [*c]const u8,
    stats_out: ?*lattice_backup_stats,
) lattice_error {
    const handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(handle);
    const dest_slice = cStrToSlice(dest_path) orelse return .err_invalid_arg;
    if (dest_slice.len == 0) return .err_invalid_arg;
    if (stats_out) |out| {
        out.* = .{ .bytes_copied = 0, .pages_copied = 0, .pages_flushed = 0, .duration_ns = 0 };
    }

    handle.rwlock.lock();
    const active = ensureActiveDbLocked(handle);
    if (active != .ok) {
        handle.rwlock.unlock();
        return active;
    }
    const prepared = handle.db.prepareBackupForCopy(dest_slice) catch |err| {
        handle.rwlock.unlock();
        return mapDatabaseError(err);
    };

    handle.rwlock.downgradeToBackupShared();
    defer handle.rwlock.unlockBackupShared();

    const stats = handle.db.copyPreparedBackupToPath(dest_slice, prepared) catch |err| {
        return mapDatabaseError(err);
    };
    if (stats_out) |out| {
        out.* = .{
            .bytes_copied = stats.bytes_copied,
            .pages_copied = stats.pages_copied,
            .pages_flushed = stats.pages_flushed,
            .duration_ns = stats.duration_ns,
        };
    }
    return .ok;
}

/// Create an instant Copy-on-Write writable in-memory fork of `db`.
pub export fn lattice_database_fork(
    db: ?*lattice_database,
    fork_out: ?*?*lattice_database,
) lattice_error {
    const out = fork_out orelse return .err_invalid_arg;
    out.* = null;

    const handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(handle);

    const forked_db = blk: {
        handle.rwlock.lock();
        defer handle.rwlock.unlock();
        const active = ensureActiveDbLocked(handle);
        if (active != .ok) return active;
        break :blk handle.db.fork(global_allocator) catch |err| return mapDatabaseError(err);
    };

    return adoptDatabase(forked_db, out);
}

pub const lattice_merge_stats = extern struct {
    nodes_added: u64 = 0,
    nodes_modified: u64 = 0,
    nodes_deleted: u64 = 0,
    edges_added: u64 = 0,
    edges_modified: u64 = 0,
    edges_deleted: u64 = 0,
};

pub export fn lattice_database_diff_json(
    branch_db: ?*lattice_database,
    base_db: ?*lattice_database,
    json_out: ?*[*c]u8,
    len_out: ?*usize,
) lattice_error {
    const out = json_out orelse return .err_invalid_arg;
    out.* = null;
    if (len_out) |l| l.* = 0;

    const branch_handle = acquireDb(branch_db) orelse return .err_invalid_arg;
    defer releaseDb(branch_handle);
    const base_handle = acquireDb(base_db) orelse return .err_invalid_arg;
    defer releaseDb(base_handle);

    if (branch_handle == base_handle) {
        branch_handle.rwlock.lockShared();
    } else if (@intFromPtr(branch_handle) < @intFromPtr(base_handle)) {
        branch_handle.rwlock.lockShared();
        base_handle.rwlock.lockShared();
    } else {
        base_handle.rwlock.lockShared();
        branch_handle.rwlock.lockShared();
    }
    defer {
        if (branch_handle == base_handle) {
            branch_handle.rwlock.unlockShared();
        } else if (@intFromPtr(branch_handle) < @intFromPtr(base_handle)) {
            base_handle.rwlock.unlockShared();
            branch_handle.rwlock.unlockShared();
        } else {
            branch_handle.rwlock.unlockShared();
            base_handle.rwlock.unlockShared();
        }
    }

    const branch_active = ensureActiveDbLocked(branch_handle);
    if (branch_active != .ok) return branch_active;
    const base_active = ensureActiveDbLocked(base_handle);
    if (base_active != .ok) return base_active;

    const raw_json = branch_handle.db.diffJsonFrom(global_allocator, base_handle.db) catch |err| {
        return mapDatabaseError(err);
    };
    defer global_allocator.free(raw_json);

    const owned_z = global_allocator.dupeZ(u8, raw_json) catch return .err_out_of_memory;
    out.* = owned_z.ptr;
    if (len_out) |l| l.* = owned_z.len;
    return .ok;
}

pub export fn lattice_database_merge_fork(
    target_db: ?*lattice_database,
    fork_db: ?*lattice_database,
    stats_out: ?*lattice_merge_stats,
) lattice_error {
    if (stats_out) |s| s.* = .{};

    const target_handle = acquireDb(target_db) orelse return .err_invalid_arg;
    defer releaseDb(target_handle);
    const fork_handle = acquireDb(fork_db) orelse return .err_invalid_arg;
    defer releaseDb(fork_handle);

    if (target_handle == fork_handle) return .err_invalid_arg;

    if (@intFromPtr(target_handle) < @intFromPtr(fork_handle)) {
        target_handle.rwlock.lock();
        fork_handle.rwlock.lockShared();
    } else {
        fork_handle.rwlock.lockShared();
        target_handle.rwlock.lock();
    }
    defer {
        if (@intFromPtr(target_handle) < @intFromPtr(fork_handle)) {
            fork_handle.rwlock.unlockShared();
            target_handle.rwlock.unlock();
        } else {
            target_handle.rwlock.unlock();
            fork_handle.rwlock.unlockShared();
        }
    }

    const target_active = ensureActiveDbLocked(target_handle);
    if (target_active != .ok) return target_active;
    const fork_active = ensureActiveDbLocked(fork_handle);
    if (fork_active != .ok) return fork_active;

    const stats = target_handle.db.mergeFork(global_allocator, fork_handle.db) catch |err| {
        return mapDatabaseError(err);
    };
    if (stats_out) |s| {
        s.* = .{
            .nodes_added = stats.nodes_added,
            .nodes_modified = stats.nodes_modified,
            .nodes_deleted = stats.nodes_deleted,
            .edges_added = stats.edges_added,
            .edges_modified = stats.edges_modified,
            .edges_deleted = stats.edges_deleted,
        };
    }
    return .ok;
}

/// Wake every `lattice_stream_read` waiting on this database and wait for them
/// to leave, so the database is not freed under them. Called by close with
/// `mutex` held and the handle already marked closed, which is what the
/// readers check when they wake.
fn wakeStreamReadersForCloseLocked(handle: *DatabaseHandle) void {
    if (handle.stream_readers.load(.acquire) == 0) return;

    handle.closing.store(true, .release);
    handle.db.stream_mutex.lock();
    handle.db.stream_cond.broadcast();
    handle.db.stream_mutex.unlock();

    while (handle.stream_readers.load(.acquire) != 0) {
        handle.rwlock.unlock();
        compat.sleep(std.time.ns_per_ms);
        handle.rwlock.lock();
    }
}

// ============================================================================
// Transaction Operations
// ============================================================================

/// Begin a transaction
pub export fn lattice_begin(
    db: ?*lattice_database,
    mode: lattice_txn_mode,
    txn_out: ?*?*lattice_txn,
) lattice_error {
    const out = txn_out orelse return .err_invalid_arg;
    out.* = null;

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active_db_result = ensureActiveDbLocked(db_handle);
    if (active_db_result != .ok) return active_db_result;

    // Map C API mode to TxnMode
    const checked_mode = checkedEnum(lattice_txn_mode, &mode) orelse return .err_invalid_arg;
    const txn_mode: TxnMode = if (checked_mode == .read_only) .read_only else .read_write;

    // Actually begin a transaction in the database
    const txn = db_handle.db.beginTransaction(txn_mode) catch |err| {
        return switch (err) {
            // Only a handle opened read-only has no transactions; a database
            // opened without a log has them like any other. A read
            // transaction on a read-only handle is a stand-in that reads
            // the committed state, which nothing can change under it.
            DatabaseError.TransactionsNotEnabled => {
                if (txn_mode == .read_only) {
                    const txn_handle = global_allocator.create(TxnHandle) catch return .err_out_of_memory;
                    txn_handle.* = .{
                        .header = HandleHeader.init(.txn),
                        .db_handle = db_handle,
                        .txn = Transaction{
                            .id = 0,
                            .state = .active,
                            .mode = .read_only,
                            .isolation = .snapshot,
                            .start_ts = 0,
                            .commit_ts = 0,
                        },
                        .counted_child = true,
                    };
                    const register_result = registerHandle(TxnHandle, txn_handle);
                    if (register_result != .ok) {
                        global_allocator.destroy(txn_handle);
                        return register_result;
                    }
                    _ = db_handle.active_children.fetchAdd(1, .acq_rel);
                    out.* = toOpaque(lattice_txn, txn_handle);
                    return .ok;
                }
                return .err_unsupported;
            },
            else => mapDatabaseError(err),
        };
    };

    // Create transaction handle with real transaction
    const txn_handle = global_allocator.create(TxnHandle) catch {
        var mutable_txn = txn;
        db_handle.db.abortTransaction(&mutable_txn) catch {};
        return .err_out_of_memory;
    };
    txn_handle.* = .{
        .header = HandleHeader.init(.txn),
        .db_handle = db_handle,
        .txn = txn,
        .counted_child = true,
    };
    const register_result = registerHandle(TxnHandle, txn_handle);
    if (register_result != .ok) {
        var mutable_txn = txn;
        db_handle.db.abortTransaction(&mutable_txn) catch {};
        global_allocator.destroy(txn_handle);
        return register_result;
    }
    _ = db_handle.active_children.fetchAdd(1, .acq_rel);

    out.* = toOpaque(lattice_txn, txn_handle);
    return .ok;
}

/// Commit a transaction
pub export fn lattice_commit(txn: ?*lattice_txn) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const db_handle = txn_handle.db_handle;
    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();

    const active_result = ensureActiveTxnLocked(txn_handle);
    if (active_result != .ok) return active_result;

    // Only commit if this is a real transaction (id != 0)
    if (txn_handle.txn.id != 0) {
        txn_handle.db_handle.db.commitTransaction(&txn_handle.txn) catch |err| {
            // Don't destroy handle on error - let caller retry or rollback
            return switch (err) {
                DatabaseError.TransactionNotActive => blk: {
                    retireTxnHandleLocked(txn_handle);
                    break :blk .err_txn_aborted;
                },
                else => mapDatabaseError(err),
            };
        };
    }

    retireTxnHandleLocked(txn_handle);
    return .ok;
}

/// Rollback a transaction
pub export fn lattice_rollback(txn: ?*lattice_txn) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const db_handle = txn_handle.db_handle;
    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();

    const active_result = ensureActiveTxnLocked(txn_handle);
    if (active_result != .ok) return active_result;

    // Only abort if this is a real transaction (id != 0)
    if (txn_handle.txn.id != 0) {
        txn_handle.db_handle.db.abortTransaction(&txn_handle.txn) catch |err| {
            // Still destroy handle even on error - transaction is unusable
            retireTxnHandleLocked(txn_handle);
            return switch (err) {
                DatabaseError.TransactionNotActive => .err_txn_aborted,
                else => mapDatabaseError(err),
            };
        };
    }

    retireTxnHandleLocked(txn_handle);
    return .ok;
}

// ============================================================================
// Node Operations
// ============================================================================

/// Create a node with an optional single label.
/// Passing null or an empty string creates an unlabeled node.
pub export fn lattice_node_create(
    txn: ?*lattice_txn,
    label: [*c]const u8,
    node_out: *lattice_node_id,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const maybe_label_slice = cStrToSlice(label);
    const labels: []const []const u8 = if (maybe_label_slice) |label_slice|
        if (label_slice.len == 0) &.{} else &.{label_slice}
    else
        &.{};

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    // Pass transaction if it's a real one (id != 0)
    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const node_id = txn_handle.db_handle.db.createNode(txn_ptr, labels) catch |err| {
        return mapAnyError(err);
    };

    node_out.* = node_id;
    return .ok;
}

/// Add a label to an existing node
pub export fn lattice_node_add_label(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    label: [*c]const u8,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    if (label_slice.len == 0) return .err_invalid_arg;

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    txn_handle.db_handle.db.addNodeLabel(txn_ptr, node_id, label_slice) catch |err| {
        return mapDatabaseError(err);
    };

    return .ok;
}

/// Remove a label from an existing node
pub export fn lattice_node_remove_label(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    label: [*c]const u8,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    if (label_slice.len == 0) return .err_invalid_arg;

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    txn_handle.db_handle.db.removeNodeLabel(txn_ptr, node_id, label_slice) catch |err| {
        return mapDatabaseError(err);
    };

    return .ok;
}

/// Map an error from deleting a node or creating an edge. The two errors
/// these have of their own get their own codes; the rest map as before.
fn mapGraphWriteError(err: anyerror) lattice_error {
    return switch (err) {
        error.NotFound => .err_not_found,
        error.NodeHasRelationships => .err_has_relationships,
        else => mapAnyError(err),
    };
}

/// Delete a node. Refuses with err_has_relationships while the node still
/// has relationships the transaction can see.
pub export fn lattice_node_delete(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
) lattice_error {
    return deleteNodeFromC(txn, node_id, false);
}

/// Delete a node together with every relationship it has.
pub export fn lattice_node_detach_delete(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
) lattice_error {
    return deleteNodeFromC(txn, node_id, true);
}

fn deleteNodeFromC(txn: ?*lattice_txn, node_id: lattice_node_id, detach: bool) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    // Pass transaction if it's a real one (id != 0)
    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const db = txn_handle.db_handle.db;
    const result = if (detach) db.detachDeleteNode(txn_ptr, node_id) else db.deleteNode(txn_ptr, node_id);
    result catch |err| switch (err) {
        // Deleting a node that is not there is not an error, here as before.
        error.NotFound => {},
        else => return mapGraphWriteError(err),
    };

    return .ok;
}

/// Set a property on a node
pub export fn lattice_node_set_property(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    key: [*c]const u8,
    value: ?*const lattice_value,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const key_slice = cStrToSlice(key) orelse return .err_invalid_arg;
    const c_val = value orelse return .err_invalid_arg;

    // Borrow flat scalar/slice values directly for the duration of this call.
    var zig_value = cValueToReadOnlyZigValue(c_val, global_allocator) catch |err| return mapValueConversionError(err);
    defer zig_value.deinit(global_allocator);

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    // Pass transaction if it's a real one (id != 0)
    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    txn_handle.db_handle.db.setNodeProperty(txn_ptr, node_id, key_slice, zig_value.value) catch |err| {
        return mapDatabaseError(err);
    };

    return .ok;
}

/// Get a property from a node.
/// Heap-backed values transfer ownership to the caller and must be released
/// with lattice_value_free().
pub export fn lattice_node_get_property(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    key: [*c]const u8,
    value_out: *lattice_value,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const key_slice = cStrToSlice(key) orelse return .err_invalid_arg;

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    const maybe_value = txn_handle.db_handle.db.getNodePropertyInTxn(txn_ptr, node_id, key_slice) catch |err| {
        return mapDatabaseError(err);
    };

    if (maybe_value) |zig_value| {
        zigValueToOwnedCValue(zig_value, value_out) catch |err| {
            var owned_value = zig_value;
            owned_value.deinit(txn_handle.db_handle.db.allocator);
            return mapValueConversionError(err);
        };
        var owned_value = zig_value;
        owned_value.deinit(txn_handle.db_handle.db.allocator);
        return .ok;
    } else {
        return .err_not_found;
    }
}

/// Copy a node's or edge's properties into a map value the caller owns.
fn propertyEntriesToOwnedCMap(props: []const Database.PropertyEntry, value_out: *lattice_value) lattice_error {
    const entries = global_allocator.alloc(PropertyValue.MapEntry, props.len) catch return .err_out_of_memory;
    defer global_allocator.free(entries);
    for (props, entries) |prop, *entry| entry.* = .{ .key = prop.key, .value = prop.value };
    zigValueToOwnedCValue(.{ .map_val = entries }, value_out) catch |err| return mapValueConversionError(err);
    return .ok;
}

/// Every property of a node, as one map the caller frees with `lattice_value_free`.
pub export fn lattice_node_get_properties(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    value_out: *lattice_value,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const db = txn_handle.db_handle.db;

    // The engine lists no properties for a missing node, so ask first.
    const exists = db.nodeExistsInTxn(txn_ptr, node_id) catch |err| return mapDatabaseError(err);
    if (!exists) return .err_not_found;

    const props = db.getNodePropertiesInTxn(txn_ptr, node_id) catch |err| return mapDatabaseError(err);
    defer db.freePropertyEntries(props);
    return propertyEntriesToOwnedCMap(props, value_out);
}

/// Check if a node exists
pub export fn lattice_node_exists(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    exists_out: *bool,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    exists_out.* = txn_handle.db_handle.db.nodeExistsInTxn(txn_ptr, node_id) catch |err| {
        return mapDatabaseError(err);
    };
    return .ok;
}

/// Return every node id that currently carries `label`. On success writes
/// a heap-allocated array of node ids into `node_ids_out` and its element
/// count into `count_out`; the caller must release it with
/// `lattice_free_node_ids`. An unknown label is not an error and yields
/// `count_out = 0` with `node_ids_out = null`.
pub export fn lattice_get_nodes_by_label(
    db: ?*lattice_database,
    label: [*c]const u8,
    label_len: usize,
    node_ids_out: *?[*]lattice_node_id,
    count_out: *usize,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    if (label == null) return .err_invalid_arg;

    node_ids_out.* = null;
    count_out.* = 0;

    const label_slice = label[0..label_len];

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const owned = db_handle.db.getNodesByLabel(label_slice) catch |err| {
        return mapDatabaseError(err);
    };

    if (owned.len == 0) {
        db_handle.db.allocator.free(owned);
        return .ok;
    }

    // `getNodesByLabel` hands back a slice owned by the database allocator.
    // Copy it into a `global_allocator` buffer so `lattice_free_node_ids`
    // can release it without coupling the caller to lattice internals.
    const out = global_allocator.alloc(lattice_node_id, owned.len) catch {
        db_handle.db.allocator.free(owned);
        return .err_out_of_memory;
    };
    @memcpy(out, owned);
    db_handle.db.allocator.free(owned);

    node_ids_out.* = out.ptr;
    count_out.* = out.len;
    return .ok;
}

pub export fn lattice_get_nodes_by_label_txn(
    txn: ?*lattice_txn,
    label: [*c]const u8,
    label_len: usize,
    node_ids_out: *?[*]lattice_node_id,
    count_out: *usize,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    if (label == null) return .err_invalid_arg;

    node_ids_out.* = null;
    count_out.* = 0;

    const label_slice = label[0..label_len];

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const owned = txn_handle.db_handle.db.getNodesByLabelInTxn(txn_ptr, label_slice) catch |err| {
        return mapDatabaseError(err);
    };

    if (owned.len == 0) {
        txn_handle.db_handle.db.allocator.free(owned);
        return .ok;
    }

    const out = global_allocator.alloc(lattice_node_id, owned.len) catch {
        txn_handle.db_handle.db.allocator.free(owned);
        return .err_out_of_memory;
    };
    @memcpy(out, owned);
    txn_handle.db_handle.db.allocator.free(owned);

    node_ids_out.* = out.ptr;
    count_out.* = out.len;
    return .ok;
}

pub export fn lattice_get_all_nodes_txn(
    txn: ?*lattice_txn,
    node_ids_out: *?[*]lattice_node_id,
    count_out: *usize,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    node_ids_out.* = null;
    count_out.* = 0;

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const owned = txn_handle.db_handle.db.getAllNodeIdsInTxn(txn_ptr) catch |err| {
        return mapDatabaseError(err);
    };

    if (owned.len == 0) {
        txn_handle.db_handle.db.allocator.free(owned);
        return .ok;
    }

    const out = global_allocator.alloc(lattice_node_id, owned.len) catch {
        txn_handle.db_handle.db.allocator.free(owned);
        return .err_out_of_memory;
    };
    @memcpy(out, owned);
    txn_handle.db_handle.db.allocator.free(owned);

    node_ids_out.* = out.ptr;
    count_out.* = out.len;
    return .ok;
}

pub export fn lattice_node_property_index_create(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    db_handle.db.createNodePropertyIndex(label_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_node_property_index_drop(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    db_handle.db.dropNodePropertyIndex(label_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub const lattice_fts_index_options = extern struct {
    use_stemming: bool = true,
    split_identifiers: bool = true,
    trigrams: bool = false,
    remove_stop_words: bool = true,
    remove_accents: bool = true,
};

fn cFtsOptionsToZig(opts: *const lattice_fts_index_options) lattice.storage.database.FtsIndexOptions {
    return .{
        .use_stemming = opts.use_stemming,
        .split_identifiers = opts.split_identifiers,
        .trigrams = opts.trigrams,
        .remove_stop_words = opts.remove_stop_words,
        .remove_accents = opts.remove_accents,
        .store_positions = true,
    };
}

pub export fn lattice_node_fts_index_create(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
) lattice_error {
    return lattice_node_fts_index_create_with_options(db, label, property, null);
}

pub export fn lattice_node_fts_index_create_with_options(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
    options: ?*const lattice_fts_index_options,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    if (options) |opts| {
        db_handle.db.createNodeFtsIndexWithOptions(
            label_slice,
            property_slice,
            cFtsOptionsToZig(opts),
        ) catch |err| return mapDatabaseError(err);
    } else {
        db_handle.db.createNodeFtsIndex(label_slice, property_slice) catch |err| return mapDatabaseError(err);
    }
    return .ok;
}

pub export fn lattice_node_fts_index_drop(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    db_handle.db.dropNodeFtsIndex(label_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_node_fts_index_exists(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
    exists_out: *bool,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    exists_out.* = db_handle.db.hasNodeFtsIndex(label_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_node_vector_index_create(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
    dimensions: u16,
    metric: u8,
    m: u16,
    ef_construction: u16,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    const zig_metric: lattice.storage.page.FileHeader.VectorMetric = switch (@as(lattice_vector_metric, @enumFromInt(metric))) {
        .default, .cosine => .cosine,
        .euclidean => .euclidean,
        .dot_product => .dot_product,
        _ => return .err_invalid_arg,
    };

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    db_handle.db.createNodeVectorIndex(label_slice, property_slice, .{
        .dimensions = dimensions,
        .metric = zig_metric,
        .m = if (m == 0) 16 else m,
        .ef_construction = if (ef_construction == 0) 200 else ef_construction,
    }) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_node_vector_index_create_with_options(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
    options: ?*const lattice_node_vector_index_options,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    const opts = options orelse return .err_invalid_arg;

    const zig_metric: lattice.storage.page.FileHeader.VectorMetric = switch (@as(lattice_vector_metric, @enumFromInt(opts.metric))) {
        .default, .cosine => .cosine,
        .euclidean => .euclidean,
        .dot_product => .dot_product,
        _ => return .err_invalid_arg,
    };
    const zig_quant: lattice.storage.page.FileHeader.VectorQuantization = switch (@as(lattice_vector_quantization, @enumFromInt(opts.quantization))) {
        .default, .sq8 => .sq8,
        .sq4 => .sq4,
        .bq1 => .bq1,
        .f32 => .f32,
        _ => return .err_invalid_arg,
    };

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    db_handle.db.createNodeVectorIndex(label_slice, property_slice, .{
        .dimensions = opts.dimensions,
        .metric = zig_metric,
        .quantization = zig_quant,
        .m = if (opts.m == 0) 16 else opts.m,
        .ef_construction = if (opts.ef_construction == 0) 200 else opts.ef_construction,
    }) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_node_vector_index_drop(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    db_handle.db.dropNodeVectorIndex(label_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_node_vector_index_exists(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
    exists_out: *bool,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    exists_out.* = db_handle.db.hasNodeVectorIndex(label_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_edge_fts_index_create(
    db: ?*lattice_database,
    edge_type: [*c]const u8,
    property: [*c]const u8,
) lattice_error {
    return lattice_edge_fts_index_create_with_options(db, edge_type, property, null);
}

pub export fn lattice_edge_fts_index_create_with_options(
    db: ?*lattice_database,
    edge_type: [*c]const u8,
    property: [*c]const u8,
    options: ?*const lattice_fts_index_options,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    if (options) |opts| {
        db_handle.db.createEdgeFtsIndexWithOptions(
            type_slice,
            property_slice,
            cFtsOptionsToZig(opts),
        ) catch |err| return mapDatabaseError(err);
    } else {
        db_handle.db.createEdgeFtsIndex(type_slice, property_slice) catch |err| return mapDatabaseError(err);
    }
    return .ok;
}

pub export fn lattice_edge_fts_index_drop(
    db: ?*lattice_database,
    edge_type: [*c]const u8,
    property: [*c]const u8,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    db_handle.db.dropEdgeFtsIndex(type_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_edge_fts_index_exists(
    db: ?*lattice_database,
    edge_type: [*c]const u8,
    property: [*c]const u8,
    exists_out: *bool,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    exists_out.* = db_handle.db.hasEdgeFtsIndex(type_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_nodes_find_by_label_property(
    txn: ?*lattice_txn,
    label: [*c]const u8,
    property: [*c]const u8,
    value: ?*const lattice_value,
    limit: usize,
    node_ids_out: *?[*]lattice_node_id,
    count_out: *usize,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    const c_value = value orelse return .err_invalid_arg;
    if (limit == 0) return .err_invalid_arg;
    node_ids_out.* = null;
    count_out.* = 0;

    var zig_value = cValueToOwnedZigValue(c_value, global_allocator) catch |err| return mapValueConversionError(err);
    defer zig_value.deinit(global_allocator);
    var lock_mode: DbLockMode = undefined;
    const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active != .ok) return active;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const owned = txn_handle.db_handle.db.findNodesByLabelProperty(
        txn_ptr,
        label_slice,
        property_slice,
        zig_value,
        limit,
    ) catch |err| return mapDatabaseError(err);
    defer txn_handle.db_handle.db.allocator.free(owned);
    if (owned.len == 0) return .ok;

    const output = global_allocator.dupe(lattice_node_id, owned) catch return .err_out_of_memory;
    node_ids_out.* = output.ptr;
    count_out.* = output.len;
    return .ok;
}

/// Free an array returned by `lattice_get_nodes_by_label`.
pub export fn lattice_free_node_ids(node_ids: ?[*]lattice_node_id, count: usize) void {
    const ptr = node_ids orelse return;
    if (count == 0) return;
    global_allocator.free(ptr[0..count]);
}

/// Get labels for a node as comma-separated string
pub export fn lattice_node_get_labels(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    labels_out: *[*c]u8,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    const labels = txn_handle.db_handle.db.getNodeLabelsInTxn(txn_ptr, node_id) catch |err| {
        return mapDatabaseError(err);
    };
    defer {
        for (labels) |label| {
            txn_handle.db_handle.db.allocator.free(label);
        }
        txn_handle.db_handle.db.allocator.free(labels);
    }

    // Build comma-separated label string
    var total_len: usize = 0;
    for (labels, 0..) |label_str, i| {
        if (i > 0) total_len += 1; // comma
        total_len += label_str.len;
    }

    // Allocate result string (plus null terminator)
    const result = global_allocator.alloc(u8, total_len + 1) catch {
        return .err_out_of_memory;
    };

    // Fill the string
    var pos: usize = 0;
    for (labels, 0..) |label_str, i| {
        if (i > 0) {
            result[pos] = ',';
            pos += 1;
        }
        @memcpy(result[pos..][0..label_str.len], label_str);
        pos += label_str.len;
    }
    result[pos] = 0; // null terminator

    labels_out.* = result.ptr;
    return .ok;
}

/// Free a string allocated by lattice
pub export fn lattice_serialize(
    db: ?*lattice_database,
    bytes_out: ?*?[*]u8,
    len_out: ?*usize,
) lattice_error {
    const out_bytes = bytes_out orelse return .err_invalid_arg;
    const out_len = len_out orelse return .err_invalid_arg;
    out_bytes.* = null;
    out_len.* = 0;

    const handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(handle);

    handle.rwlock.lock();
    defer handle.rwlock.unlock();
    if (handle.header.state != .active) return .err_invalid_arg;

    const bytes = handle.db.serialize(global_allocator) catch |err| {
        return mapDatabaseError(err);
    };

    out_bytes.* = bytes.ptr;
    out_len.* = bytes.len;
    return .ok;
}

pub export fn lattice_deserialize(
    bytes: [*c]const u8,
    len: usize,
    options: ?*const lattice_open_options_v4,
    db_out: *?*lattice_database,
) lattice_error {
    db_out.* = null;
    if (bytes == null) return .err_invalid_arg;

    const zig_options = buildOpenOptionsV4(options) catch |err| return mapDatabaseError(err);

    const db = Database.deserialize(global_allocator, bytes[0..len], .{
        .config = zig_options.config,
        .lock = zig_options.lock,
    }) catch |err| return mapDatabaseError(err);

    return adoptDatabase(db, db_out);
}

pub export fn lattice_deserialize_borrowed(
    bytes: [*c]const u8,
    len: usize,
    options: ?*const lattice_open_options_v4,
    db_out: *?*lattice_database,
) lattice_error {
    db_out.* = null;
    if (bytes == null) return .err_invalid_arg;

    const zig_options = buildOpenOptionsV4(options) catch |err| return mapDatabaseError(err);

    const db = Database.deserialize(global_allocator, bytes[0..len], .{
        .config = zig_options.config,
        .lock = zig_options.lock,
        .borrow_bytes = true,
    }) catch |err| return mapDatabaseError(err);

    return adoptDatabase(db, db_out);
}

/// lattice_deserialize with v5 options: the durability settings and the
/// vector index options apply to the deserialized database as they would to
/// a file. `create` and `read_only` are ignored, as in the v4 functions.
pub export fn lattice_deserialize_v5(
    bytes: [*c]const u8,
    len: usize,
    options: ?*const lattice_open_options_v5,
    db_out: *?*lattice_database,
) lattice_error {
    return deserializeV5(bytes, len, options, db_out, false);
}

/// lattice_deserialize_borrowed with v5 options. The bytes must outlive the
/// database, as there.
pub export fn lattice_deserialize_borrowed_v5(
    bytes: [*c]const u8,
    len: usize,
    options: ?*const lattice_open_options_v5,
    db_out: *?*lattice_database,
) lattice_error {
    return deserializeV5(bytes, len, options, db_out, true);
}

fn deserializeV5(
    bytes: [*c]const u8,
    len: usize,
    options: ?*const lattice_open_options_v5,
    db_out: *?*lattice_database,
    borrow: bool,
) lattice_error {
    db_out.* = null;
    if (bytes == null) return .err_invalid_arg;

    const zig_options = buildOpenOptionsV5(options) catch |err| return mapDatabaseError(err);

    const db = Database.deserialize(global_allocator, bytes[0..len], .{
        .config = zig_options.config,
        .lock = zig_options.lock,
        .borrow_bytes = borrow,
    }) catch |err| return mapDatabaseError(err);

    return adoptDatabase(db, db_out);
}

pub export fn lattice_free_bytes(bytes: [*c]u8, len: usize) void {
    if (bytes == null) return;
    global_allocator.free(bytes[0..len]);
}

pub export fn lattice_free_string(str: [*c]u8) void {
    if (str == null) return;

    // We need to find the length to free the correct slice
    // Since we always null-terminate, find the length
    var len: usize = 0;
    while (str[len] != 0) : (len += 1) {}

    const slice = str[0 .. len + 1];
    global_allocator.free(slice);
}

/// Free heap-backed storage inside a lattice_value returned by an owning API.
/// Values returned by lattice_result_get are borrowed from the result handle and
/// must not be passed here.
pub export fn lattice_value_free(value: ?*lattice_value) void {
    const c_value = value orelse return;
    freeOwnedCValue(c_value);
    emptyCValue(c_value);
}

// ============================================================================
// Stream Operations
// ============================================================================

fn streamPublishGetSequenceImpl(
    txn: ?*lattice_txn,
    stream: [*c]const u8,
    stream_len: usize,
    kind: [*c]const u8,
    kind_len: usize,
    payload: ?*const lattice_value,
    sequence_out: ?*u64,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const stream_slice = cArgBytes(stream, stream_len) orelse return .err_invalid_arg;
    const kind_slice: ?[]const u8 = if (kind_len == 0)
        null
    else
        cArgBytes(kind, kind_len) orelse return .err_invalid_arg;
    const c_payload = payload orelse return .err_invalid_arg;

    var zig_payload = cValueToOwnedZigValue(c_payload, global_allocator) catch |err| {
        return mapValueConversionError(err);
    };
    defer zig_payload.deinit(global_allocator);

    const db_handle = txn_handle.db_handle;
    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active_txn_result = ensureActiveTxnLocked(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    if (rejectFakeStreamTxn(txn_handle)) |err| return err;

    const sequence = txn_handle.db_handle.db.publishStreamGetSequence(
        &txn_handle.txn,
        stream_slice,
        kind_slice,
        zig_payload,
    ) catch |err| return mapStreamMutationError(err);
    if (sequence_out) |out| out.* = sequence;

    return .ok;
}

pub export fn lattice_stream_publish(
    txn: ?*lattice_txn,
    stream: [*c]const u8,
    stream_len: usize,
    kind: [*c]const u8,
    kind_len: usize,
    payload: ?*const lattice_value,
) lattice_error {
    return streamPublishGetSequenceImpl(txn, stream, stream_len, kind, kind_len, payload, null);
}

pub export fn lattice_stream_publish_get_sequence(
    txn: ?*lattice_txn,
    stream: [*c]const u8,
    stream_len: usize,
    kind: [*c]const u8,
    kind_len: usize,
    payload: ?*const lattice_value,
    sequence_out: ?*u64,
) lattice_error {
    const out = sequence_out orelse return .err_invalid_arg;
    out.* = 0;
    return streamPublishGetSequenceImpl(txn, stream, stream_len, kind, kind_len, payload, out);
}

pub export fn lattice_stream_read(
    db: ?*lattice_database,
    stream: [*c]const u8,
    stream_len: usize,
    after_sequence: u64,
    limit: usize,
    timeout_ms: u32,
    batch_out: *?*lattice_stream_batch,
) lattice_error {
    batch_out.* = null;
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const stream_slice = cArgBytes(stream, stream_len) orelse return .err_invalid_arg;

    // Registered as a reader for the whole call, waiting included, so close
    // wakes this call and waits for it instead of freeing the database under it.
    db_handle.rwlock.lockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) {
        db_handle.rwlock.unlockShared();
        return active;
    }
    _ = db_handle.stream_readers.fetchAdd(1, .acq_rel);
    db_handle.rwlock.unlockShared();
    defer {
        db_handle.rwlock.lockShared();
        _ = db_handle.stream_readers.fetchSub(1, .acq_rel);
        db_handle.rwlock.unlockShared();
    }

    var batch: StreamBatch = undefined;
    const read_result = readStreamWaiting(db_handle, stream_slice, after_sequence, limit, timeout_ms, &batch);
    if (read_result != .ok) return read_result;
    return wrapStreamBatch(batch, batch_out);
}

/// Read a stream for `lattice_stream_read`, waiting up to `timeout_ms` for
/// records to arrive.
///
/// `Database.readStream` can wait by itself, but it reads without the database
/// lock and so races with commits. Here each attempt reads under a shared lock,
/// like every other read call, and the wait between attempts does not hold it,
/// so a writer can commit what the reader is waiting for. The commit epoch is
/// sampled before each attempt, so a commit that lands between an attempt and
/// the wait is not slept through. Close sets `closing`, which ends the wait;
/// the next attempt then finds the handle closed.
fn readStreamWaiting(
    db_handle: *DatabaseHandle,
    stream: []const u8,
    after_sequence: u64,
    limit: usize,
    timeout_ms: u32,
    batch_out: *StreamBatch,
) lattice_error {
    const db = db_handle.db;
    const deadline = compat.nanoTimestamp() + @as(i128, timeout_ms) * std.time.ns_per_ms;

    db.stream_mutex.lock();
    var epoch = db.stream_epoch;
    db.stream_mutex.unlock();

    while (true) {
        db_handle.rwlock.lockShared();
        if (db_handle.header.state != .active) {
            db_handle.rwlock.unlockShared();
            return .err_invalid_arg;
        }
        var batch = db.readStream(stream, after_sequence, limit, 0) catch |err| {
            db_handle.rwlock.unlockShared();
            return mapDatabaseError(err);
        };
        db_handle.rwlock.unlockShared();

        if (batch.records.len > 0 or compat.nanoTimestamp() >= deadline) {
            batch_out.* = batch;
            return .ok;
        }
        batch.deinit();

        db.stream_mutex.lock();
        while (db.stream_epoch == epoch and !db_handle.closing.load(.acquire)) {
            const now = compat.nanoTimestamp();
            if (now >= deadline) break;
            db.stream_cond.timedWait(&db.stream_mutex, @intCast(deadline - now)) catch {};
        }
        epoch = db.stream_epoch;
        db.stream_mutex.unlock();
    }
}

/// Hand a stream batch to the caller as a handle. Takes ownership of `batch`;
/// on any failure everything is released before returning.
fn wrapStreamBatch(batch: StreamBatch, batch_out: *?*lattice_stream_batch) lattice_error {
    var owned = batch;
    const c_values = global_allocator.alloc(lattice_value, owned.records.len) catch {
        owned.deinit();
        return .err_out_of_memory;
    };
    for (c_values) |*value| emptyCValue(value);

    for (owned.records, 0..) |record, i| {
        zigValueToOwnedCValue(record.payload, &c_values[i]) catch |err| {
            freeStreamCValues(c_values);
            owned.deinit();
            return mapValueConversionError(err);
        };
    }

    const handle = global_allocator.create(StreamBatchHandle) catch {
        freeStreamCValues(c_values);
        owned.deinit();
        return .err_out_of_memory;
    };
    handle.* = .{
        .header = HandleHeader.init(.stream_batch),
        .batch = owned,
        .c_values = c_values,
    };
    const register_result = registerHandle(StreamBatchHandle, handle);
    if (register_result != .ok) {
        freeStreamCValues(handle.c_values);
        handle.batch.deinit();
        global_allocator.destroy(handle);
        return register_result;
    }

    batch_out.* = toOpaque(lattice_stream_batch, handle);
    return .ok;
}

/// Free payloads converted for a stream batch. Entries never filled in are
/// empty values, which free nothing.
fn freeStreamCValues(values: []lattice_value) void {
    for (values) |*value| freeOwnedCValue(value);
    global_allocator.free(values);
}

pub export fn lattice_stream_batch_count(batch: ?*lattice_stream_batch) usize {
    const handle = toHandle(StreamBatchHandle, batch) orelse return 0;
    return handle.batch.records.len;
}

pub export fn lattice_stream_batch_get(
    batch: ?*lattice_stream_batch,
    index: usize,
    sequence_out: *u64,
    kind_out: *[*c]const u8,
    kind_len_out: *usize,
    payload_out: *?*const lattice_value,
) lattice_error {
    const handle = toHandle(StreamBatchHandle, batch) orelse return .err_invalid_arg;
    if (index >= handle.batch.records.len) return .err_invalid_arg;

    const record = handle.batch.records[index];
    sequence_out.* = record.sequence;
    kind_out.* = record.kind.ptr;
    kind_len_out.* = record.kind.len;
    payload_out.* = &handle.c_values[index];
    return .ok;
}

pub export fn lattice_stream_batch_free(batch: ?*lattice_stream_batch) void {
    const handle = takeHandle(StreamBatchHandle, batch) orelse return;
    freeStreamCValues(handle.c_values);
    handle.batch.deinit();
    global_allocator.destroy(handle);
}

pub export fn lattice_stream_get_offset(
    db: ?*lattice_database,
    stream: [*c]const u8,
    stream_len: usize,
    consumer: [*c]const u8,
    consumer_len: usize,
    exists_out: *bool,
    sequence_out: *u64,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const stream_slice = cArgBytes(stream, stream_len) orelse return .err_invalid_arg;
    const consumer_slice = cArgBytes(consumer, consumer_len) orelse return .err_invalid_arg;
    exists_out.* = false;
    sequence_out.* = 0;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const value = db_handle.db.getStreamOffset(stream_slice, consumer_slice) catch |err| {
        return mapDatabaseError(err);
    };
    if (value) |sequence| {
        exists_out.* = true;
        sequence_out.* = sequence;
    }
    return .ok;
}

pub export fn lattice_stream_get_last_sequence(
    db: ?*lattice_database,
    stream: [*c]const u8,
    stream_len: usize,
    sequence_out: *u64,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const stream_slice = cArgBytes(stream, stream_len) orelse return .err_invalid_arg;
    sequence_out.* = 0;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    sequence_out.* = db_handle.db.getStreamLastSequence(stream_slice) catch |err| {
        return mapDatabaseError(err);
    };
    return .ok;
}

/// Report the changefeed's retention policy, the oldest event it holds
/// (0 when it holds none) and the last sequence it handed out.
pub export fn lattice_changefeed_status(
    db: ?*lattice_database,
    retention_out: ?*u8,
    retention_value_out: ?*u64,
    oldest_sequence_out: ?*u64,
    last_sequence_out: ?*u64,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const status = db_handle.db.changefeedStatus() catch |err| return mapDatabaseError(err);
    if (retention_out) |out| out.* = status.retention.mode();
    if (retention_value_out) |out| out.* = status.retention.value();
    if (oldest_sequence_out) |out| out.* = status.oldest_sequence orelse 0;
    if (last_sequence_out) |out| out.* = status.last_sequence;
    return .ok;
}

/// Apply the changefeed's retention policy in full now and make the result
/// durable. Returns LATTICE_ERROR_LOCK_TIMEOUT while a write transaction is
/// open and LATTICE_ERROR_READ_ONLY on a read-only handle.
pub export fn lattice_changefeed_trim(
    db: ?*lattice_database,
    removed_out: ?*u64,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    if (removed_out) |out| out.* = 0;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const removed = db_handle.db.trimChangefeed() catch |err| return mapDatabaseError(err);
    if (removed_out) |out| out.* = removed;
    return .ok;
}

pub export fn lattice_stream_set_offset(
    txn: ?*lattice_txn,
    stream: [*c]const u8,
    stream_len: usize,
    consumer: [*c]const u8,
    consumer_len: usize,
    sequence: u64,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const stream_slice = cArgBytes(stream, stream_len) orelse return .err_invalid_arg;
    const consumer_slice = cArgBytes(consumer, consumer_len) orelse return .err_invalid_arg;

    const db_handle = txn_handle.db_handle;
    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active_txn_result = ensureActiveTxnLocked(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    if (rejectFakeStreamTxn(txn_handle)) |err| return err;

    txn_handle.db_handle.db.setStreamOffset(
        &txn_handle.txn,
        stream_slice,
        consumer_slice,
        sequence,
    ) catch |err| return mapStreamMutationError(err);
    return .ok;
}

pub export fn lattice_stream_trim(
    txn: ?*lattice_txn,
    stream: [*c]const u8,
    stream_len: usize,
    through_sequence: u64,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const stream_slice = cArgBytes(stream, stream_len) orelse return .err_invalid_arg;

    const db_handle = txn_handle.db_handle;
    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active_txn_result = ensureActiveTxnLocked(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    if (rejectFakeStreamTxn(txn_handle)) |err| return err;

    txn_handle.db_handle.db.trimStream(
        &txn_handle.txn,
        stream_slice,
        through_sequence,
    ) catch |err| return mapStreamMutationError(err);
    return .ok;
}

/// Set a vector on a node
pub export fn lattice_node_set_vector(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    key: [*c]const u8,
    vector: [*c]const f32,
    dimensions: u32,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const key_slice = cStrToSlice(key);

    // Convert C pointer to Zig slice
    const vector_slice = cEmbeddingVectorToSlice(vector, dimensions) orelse return .err_invalid_arg;

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    txn_handle.db_handle.db.setNodeVectorByKeyInTxn(txn_ptr, node_id, key_slice, vector_slice) catch |err| {
        return mapDatabaseError(err);
    };

    return .ok;
}

/// Get a node's vector as the transaction sees it. A node without one is
/// success with a null vector and 0 dimensions. The caller frees the vector
/// with lattice_free_vector().
pub export fn lattice_node_get_vector(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    key: [*c]const u8,
    vector_out: ?*?[*]f32,
    dimensions_out: ?*u32,
) lattice_error {
    const out = vector_out orelse return .err_invalid_arg;
    const dims_out = dimensions_out orelse return .err_invalid_arg;
    out.* = null;
    dims_out.* = 0;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const key_slice = cStrToSlice(key);

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const db = txn_handle.db_handle.db;

    const vector = (db.getNodeVectorByKeyInTxn(txn_ptr, node_id, key_slice) catch |err| return mapDatabaseError(err)) orelse return .ok;
    defer db.allocator.free(vector);
    const copy = global_allocator.dupe(f32, vector) catch return .err_out_of_memory;
    out.* = copy.ptr;
    dims_out.* = @intCast(copy.len);
    return .ok;
}

/// Free a vector returned by lattice_node_get_vector().
pub export fn lattice_free_vector(vector: ?[*]f32, dimensions: u32) void {
    const ptr = vector orelse return;
    if (dimensions == 0) return;
    global_allocator.free(ptr[0..dimensions]);
}

/// Remove a node's vector. Removing a vector the node does not have succeeds.
pub export fn lattice_node_remove_vector(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    key: [*c]const u8,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const key_slice = cStrToSlice(key);

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    txn_handle.db_handle.db.removeNodeVectorByKeyInTxn(txn_ptr, node_id, key_slice) catch |err| {
        return mapDatabaseError(err);
    };

    return .ok;
}

/// O(1) zero-float-copy existence check for a node's vector (global or scoped).
pub export fn lattice_node_has_vector(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    key: [*c]const u8,
    has_vector_out: ?*bool,
) lattice_error {
    const out = has_vector_out orelse return .err_invalid_arg;
    out.* = false;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const key_slice = cStrToSlice(key) orelse "";

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const has_vec = temporal_memory_mod.hasNodeVector(
        txn_handle.db_handle.db,
        txn_ptr,
        node_id,
        key_slice,
    ) catch |err| return mapDatabaseError(err);

    out.* = has_vec;
    return .ok;
}

// ============================================================================
// Batch Insert Operations
// ============================================================================

/// Node spec for batch insert: label + vector
pub const lattice_node_with_vector = extern struct {
    label: [*c]const u8,
    vector: [*c]const f32,
    dimensions: u32,
};

pub const lattice_property_entry = extern struct {
    key: [*c]const u8,
    value: lattice_value,
};

pub const lattice_node_spec = extern struct {
    labels: [*c]const [*c]const u8,
    label_count: u32,
    properties: [*c]const lattice_property_entry,
    property_count: u32,
};

pub const lattice_edge_spec = extern struct {
    source: lattice_node_id,
    target: lattice_node_id,
    edge_type: [*c]const u8,
    properties: [*c]const lattice_property_entry,
    property_count: u32,
};

/// Create multiple labeled, property-bearing nodes in one call.
pub export fn lattice_batch_insert_nodes(
    txn: ?*lattice_txn,
    nodes: [*c]const lattice_node_spec,
    count: u32,
    node_ids_out: [*c]lattice_node_id,
    count_out: ?*u32,
) lattice_error {
    if (count_out) |co| co.* = 0;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const out_created = count_out orelse return .err_invalid_arg;
    if (count == 0) return .ok;
    if (nodes == null or node_ids_out == null) return .err_invalid_arg;

    var arena = std.heap.ArenaAllocator.init(global_allocator);
    defer arena.deinit();
    const temp_alloc = arena.allocator();

    var owned_nested: std.ArrayListUnmanaged(PropertyValue) = .empty;
    defer {
        for (owned_nested.items) |*val| val.deinit(global_allocator);
        owned_nested.deinit(global_allocator);
    }

    const zig_specs = temp_alloc.alloc(Database.NodeSpec, count) catch return .err_out_of_memory;
    const c_specs = nodes[0..count];

    for (c_specs, 0..) |c_spec, i| {
        const label_slices: []const []const u8 = if (c_spec.label_count == 0)
            &.{}
        else blk: {
            if (c_spec.labels == null) return .err_invalid_arg;
            const out_labels = temp_alloc.alloc([]const u8, c_spec.label_count) catch return .err_out_of_memory;
            for (c_spec.labels[0..c_spec.label_count], 0..) |raw_lbl, li| {
                const lbl = cStrToSlice(raw_lbl) orelse return .err_invalid_arg;
                if (lbl.len == 0) return .err_invalid_arg;
                out_labels[li] = lbl;
            }
            break :blk out_labels;
        };

        const prop_specs: []const Database.PropertySpec = if (c_spec.property_count == 0)
            &.{}
        else blk: {
            if (c_spec.properties == null) return .err_invalid_arg;
            const out_props = temp_alloc.alloc(Database.PropertySpec, c_spec.property_count) catch return .err_out_of_memory;
            for (c_spec.properties[0..c_spec.property_count], 0..) |c_prop, pi| {
                const k_slice = cStrToSlice(c_prop.key) orelse return .err_invalid_arg;
                if (k_slice.len == 0) return .err_invalid_arg;
                const ro = cValueToReadOnlyZigValue(&c_prop.value, global_allocator) catch |err| return mapValueConversionError(err);
                if (ro.owns_heap) {
                    owned_nested.append(global_allocator, ro.value) catch {
                        var cleanup = ro.value;
                        cleanup.deinit(global_allocator);
                        return .err_out_of_memory;
                    };
                }
                out_props[pi] = .{ .key = k_slice, .value = ro.value };
            }
            break :blk out_props;
        };

        zig_specs[i] = .{
            .labels = label_slices,
            .properties = prop_specs,
        };
    }

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;
    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    const created = txn_handle.db_handle.db.batchCreateNodes(
        txn_ptr,
        zig_specs,
        node_ids_out[0..count],
    ) catch |err| return mapDatabaseError(err);

    out_created.* = @intCast(created);
    return .ok;
}

/// Create multiple typed, property-bearing relationships in one call.
pub export fn lattice_batch_insert_edges(
    txn: ?*lattice_txn,
    edges: [*c]const lattice_edge_spec,
    count: u32,
    edge_ids_out: [*c]lattice_edge_id,
    count_out: ?*u32,
) lattice_error {
    if (count_out) |co| co.* = 0;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const out_created = count_out orelse return .err_invalid_arg;
    if (count == 0) return .ok;
    if (edges == null or edge_ids_out == null) return .err_invalid_arg;

    var arena = std.heap.ArenaAllocator.init(global_allocator);
    defer arena.deinit();
    const temp_alloc = arena.allocator();

    var owned_nested: std.ArrayListUnmanaged(PropertyValue) = .empty;
    defer {
        for (owned_nested.items) |*val| val.deinit(global_allocator);
        owned_nested.deinit(global_allocator);
    }

    const zig_specs = temp_alloc.alloc(Database.EdgeSpec, count) catch return .err_out_of_memory;
    const c_specs = edges[0..count];

    for (c_specs, 0..) |c_spec, i| {
        const edge_type_slice = cStrToSlice(c_spec.edge_type) orelse return .err_invalid_arg;
        if (edge_type_slice.len == 0) return .err_invalid_arg;

        const prop_specs: []const Database.PropertySpec = if (c_spec.property_count == 0)
            &.{}
        else blk: {
            if (c_spec.properties == null) return .err_invalid_arg;
            const out_props = temp_alloc.alloc(Database.PropertySpec, c_spec.property_count) catch return .err_out_of_memory;
            for (c_spec.properties[0..c_spec.property_count], 0..) |c_prop, pi| {
                const k_slice = cStrToSlice(c_prop.key) orelse return .err_invalid_arg;
                if (k_slice.len == 0) return .err_invalid_arg;
                const ro = cValueToReadOnlyZigValue(&c_prop.value, global_allocator) catch |err| return mapValueConversionError(err);
                if (ro.owns_heap) {
                    owned_nested.append(global_allocator, ro.value) catch {
                        var cleanup = ro.value;
                        cleanup.deinit(global_allocator);
                        return .err_out_of_memory;
                    };
                }
                out_props[pi] = .{ .key = k_slice, .value = ro.value };
            }
            break :blk out_props;
        };

        zig_specs[i] = .{
            .source = c_spec.source,
            .target = c_spec.target,
            .edge_type = edge_type_slice,
            .properties = prop_specs,
        };
    }

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;
    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    const created = txn_handle.db_handle.db.batchCreateEdges(
        txn_ptr,
        zig_specs,
        edge_ids_out[0..count],
    ) catch |err| return mapDatabaseError(err);

    out_created.* = @intCast(created);
    return .ok;
}

/// O(1) idempotent node create-or-update backed by a declared (label, key_property) PropertyIndex.
pub export fn lattice_node_upsert_by_key(
    txn: ?*lattice_txn,
    label: [*c]const u8,
    key_property: [*c]const u8,
    key_value: ?*const lattice_value,
    properties: [*c]const lattice_property_entry,
    property_count: u32,
    node_id_out: ?*lattice_node_id,
    created_out: ?*bool,
) lattice_error {
    const out_id = node_id_out orelse return .err_invalid_arg;
    out_id.* = 0;
    if (created_out) |co| co.* = false;

    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const key_prop_slice = cStrToSlice(key_property) orelse return .err_invalid_arg;
    const kv_c = key_value orelse return .err_invalid_arg;
    if (label_slice.len == 0 or key_prop_slice.len == 0) return .err_invalid_arg;
    if (property_count > 0 and properties == null) return .err_invalid_arg;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var arena = std.heap.ArenaAllocator.init(global_allocator);
    defer arena.deinit();
    const temp_alloc = arena.allocator();

    var owned_nested: std.ArrayListUnmanaged(PropertyValue) = .empty;
    defer {
        for (owned_nested.items) |*val| val.deinit(global_allocator);
        owned_nested.deinit(global_allocator);
    }

    const key_ro = cValueToReadOnlyZigValue(kv_c, global_allocator) catch |err| return mapValueConversionError(err);
    if (key_ro.owns_heap) {
        owned_nested.append(global_allocator, key_ro.value) catch {
            var cleanup = key_ro.value;
            cleanup.deinit(global_allocator);
            return .err_out_of_memory;
        };
    }

    const zig_props: []temporal_memory_mod.KeyValue = if (property_count == 0)
        &.{}
    else blk: {
        const buf = temp_alloc.alloc(temporal_memory_mod.KeyValue, property_count) catch return .err_out_of_memory;
        for (properties[0..property_count], 0..) |c_prop, pi| {
            const k_slice = cStrToSlice(c_prop.key) orelse return .err_invalid_arg;
            if (k_slice.len == 0) return .err_invalid_arg;
            const ro = cValueToReadOnlyZigValue(&c_prop.value, global_allocator) catch |err| return mapValueConversionError(err);
            if (ro.owns_heap) {
                owned_nested.append(global_allocator, ro.value) catch {
                    var cleanup = ro.value;
                    cleanup.deinit(global_allocator);
                    return .err_out_of_memory;
                };
            }
            buf[pi] = .{ .key = k_slice, .value = ro.value };
        }
        break :blk buf;
    };

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    const res = temporal_memory_mod.upsertNodeByKey(
        txn_handle.db_handle.db,
        &txn_handle.txn,
        label_slice,
        key_prop_slice,
        key_ro.value,
        zig_props,
    ) catch |err| return mapDatabaseError(err);

    out_id.* = res.node_id;
    if (created_out) |co| co.* = res.created;
    return .ok;
}

/// SQL:2011-style functional temporal relationship assertion and supersession.
pub export fn lattice_edge_assert_temporal(
    txn: ?*lattice_txn,
    options: ?*const lattice_temporal_edge_options,
    edge_id_out: ?*lattice_edge_id,
    superseded_count_out: ?*u32,
) lattice_error {
    const out_edge = edge_id_out orelse return .err_invalid_arg;
    out_edge.* = 0;
    if (superseded_count_out) |so| so.* = 0;

    const opts_c = options orelse return .err_invalid_arg;
    if (opts_c.struct_size != 0 and opts_c.struct_size < @sizeOf(lattice_temporal_edge_options)) {
        return .err_invalid_arg;
    }

    const edge_type_slice = cStrToSlice(opts_c.edge_type) orelse return .err_invalid_arg;
    if (edge_type_slice.len == 0) return .err_invalid_arg;
    if (opts_c.property_count > 0 and opts_c.properties == null) return .err_invalid_arg;

    const vf_key: []const u8 = if (cStrToSlice(opts_c.valid_from_key)) |s|
        (if (s.len > 0) s else "valid_from")
    else
        "valid_from";
    const vt_key: []const u8 = if (cStrToSlice(opts_c.valid_to_key)) |s|
        (if (s.len > 0) s else "valid_to")
    else
        "valid_to";

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var arena = std.heap.ArenaAllocator.init(global_allocator);
    defer arena.deinit();
    const temp_alloc = arena.allocator();

    var owned_nested: std.ArrayListUnmanaged(PropertyValue) = .empty;
    defer {
        for (owned_nested.items) |*val| val.deinit(global_allocator);
        owned_nested.deinit(global_allocator);
    }

    const zig_props: []temporal_memory_mod.KeyValue = if (opts_c.property_count == 0)
        &.{}
    else blk: {
        const buf = temp_alloc.alloc(temporal_memory_mod.KeyValue, opts_c.property_count) catch return .err_out_of_memory;
        for (opts_c.properties[0..opts_c.property_count], 0..) |c_prop, pi| {
            const k_slice = cStrToSlice(c_prop.key) orelse return .err_invalid_arg;
            if (k_slice.len == 0) return .err_invalid_arg;
            const ro = cValueToReadOnlyZigValue(&c_prop.value, global_allocator) catch |err| return mapValueConversionError(err);
            if (ro.owns_heap) {
                owned_nested.append(global_allocator, ro.value) catch {
                    var cleanup = ro.value;
                    cleanup.deinit(global_allocator);
                    return .err_out_of_memory;
                };
            }
            buf[pi] = .{ .key = k_slice, .value = ro.value };
        }
        break :blk buf;
    };

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    const res = temporal_memory_mod.assertTemporalEdge(txn_handle.db_handle.db, &txn_handle.txn, .{
        .source_id = opts_c.source_id,
        .target_id = opts_c.target_id,
        .edge_type = edge_type_slice,
        .valid_from_ms = opts_c.valid_from_ms,
        .properties = zig_props,
        .supersede_active = !opts_c.disable_supersede_active,
        .coalesce_same_target = !opts_c.disable_coalesce_same_target,
        .valid_from_key = vf_key,
        .valid_to_key = vt_key,
    }) catch |err| return mapDatabaseError(err);

    out_edge.* = res.edge_id;
    if (superseded_count_out) |so| so.* = res.superseded_count;
    return .ok;
}

/// Transitive provenance cascade invalidation (.hard_delete or .tombstone).
pub export fn lattice_forget_closure(
    txn: ?*lattice_txn,
    root_ids: [*c]const lattice_node_id,
    root_count: usize,
    options: ?*const lattice_forget_closure_options,
    roots_processed_out: ?*u32,
    derived_affected_out: ?*u32,
) lattice_error {
    if (roots_processed_out) |ro| ro.* = 0;
    if (derived_affected_out) |do| do.* = 0;
    if (root_count > 0 and root_ids == null) return .err_invalid_arg;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var arena = std.heap.ArenaAllocator.init(global_allocator);
    defer arena.deinit();
    const temp_alloc = arena.allocator();

    var zig_opts = temporal_memory_mod.ForgetClosureOptions{};
    if (options) |opts_c| {
        if (opts_c.struct_size != 0 and opts_c.struct_size < @sizeOf(lattice_forget_closure_options)) {
            return .err_invalid_arg;
        }
        zig_opts.mode = switch (opts_c.mode) {
            .hard_delete => .hard_delete,
            .tombstone => .tombstone,
        };

        if (opts_c.child_edge_type_count > 0) {
            if (opts_c.child_edge_types == null) return .err_invalid_arg;
            const list = temp_alloc.alloc([]const u8, opts_c.child_edge_type_count) catch return .err_out_of_memory;
            for (opts_c.child_edge_types[0..opts_c.child_edge_type_count], 0..) |raw_et, idx| {
                list[idx] = cStrToSlice(raw_et) orelse return .err_invalid_arg;
            }
            zig_opts.child_edge_types = list;
        } else if (opts_c.use_custom_child_edge_types) {
            zig_opts.child_edge_types = &.{};
        }

        if (opts_c.provenance_edge_type_count > 0) {
            if (opts_c.provenance_edge_types == null) return .err_invalid_arg;
            const list = temp_alloc.alloc([]const u8, opts_c.provenance_edge_type_count) catch return .err_out_of_memory;
            for (opts_c.provenance_edge_types[0..opts_c.provenance_edge_type_count], 0..) |raw_et, idx| {
                list[idx] = cStrToSlice(raw_et) orelse return .err_invalid_arg;
            }
            zig_opts.provenance_edge_types = list;
        } else if (opts_c.use_custom_provenance_edge_types) {
            zig_opts.provenance_edge_types = &.{};
        }

        if (cStrToSlice(opts_c.preserve_property)) |pp| {
            if (pp.len > 0) zig_opts.preserve_property = pp;
        }

        if (opts_c.remove_label_count > 0) {
            if (opts_c.remove_labels == null) return .err_invalid_arg;
            const list = temp_alloc.alloc([]const u8, opts_c.remove_label_count) catch return .err_out_of_memory;
            for (opts_c.remove_labels[0..opts_c.remove_label_count], 0..) |raw_lbl, idx| {
                list[idx] = cStrToSlice(raw_lbl) orelse return .err_invalid_arg;
            }
            zig_opts.remove_labels = list;
        }

        if (opts_c.has_timestamp_ms) {
            zig_opts.timestamp_ms = opts_c.timestamp_ms;
        }
    }

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    const roots_slice: []const lattice_node_id = if (root_count == 0) &.{} else root_ids[0..root_count];
    const stats = temporal_memory_mod.forgetClosure(
        txn_handle.db_handle.db,
        &txn_handle.txn,
        roots_slice,
        zig_opts,
    ) catch |err| return mapDatabaseError(err);

    if (roots_processed_out) |ro| ro.* = stats.roots_processed;
    if (derived_affected_out) |do| do.* = stats.derived_affected;
    return .ok;
}

/// Create multiple nodes with vectors in a single call.
/// On success, node_ids_out[0..count_out] contains created node IDs.
/// On partial failure, count_out indicates how many succeeded.
pub export fn lattice_batch_insert(
    txn: ?*lattice_txn,
    nodes: [*c]const lattice_node_with_vector,
    count: u32,
    node_ids_out: [*c]lattice_node_id,
    count_out: *u32,
) lattice_error {
    count_out.* = 0;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    if (nodes == null or count == 0 or node_ids_out == null) return .err_invalid_arg;

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;
    // Refused before the first node is created, so nothing is left behind.
    const vec_cfg = txn_handle.db_handle.db.vectorConfig() orelse return .err_unsupported;

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    // Pre-validate every spec and batch-create all nodes in one arena-backed pass.
    var arena = std.heap.ArenaAllocator.init(global_allocator);
    defer arena.deinit();
    const temp_alloc = arena.allocator();

    const node_specs = temp_alloc.alloc(Database.NodeSpec, count) catch return .err_out_of_memory;
    const label_holders = temp_alloc.alloc([1][]const u8, count) catch return .err_out_of_memory;
    const vec_slices = temp_alloc.alloc([]const f32, count) catch return .err_out_of_memory;

    for (nodes[0..count], 0..) |spec, idx| {
        const label_slice = cStrToSlice(spec.label) orelse return .err_invalid_arg;
        const vector_slice = cEmbeddingVectorToSlice(spec.vector, spec.dimensions) orelse return .err_invalid_arg;
        if (vector_slice.len != vec_cfg.dimensions) return .err_invalid_arg;

        vec_slices[idx] = vector_slice;
        if (label_slice.len == 0) {
            node_specs[idx] = .{ .labels = &.{}, .properties = &.{} };
        } else {
            label_holders[idx] = .{label_slice};
            node_specs[idx] = .{ .labels = &label_holders[idx], .properties = &.{} };
        }
    }

    const created = txn_handle.db_handle.db.batchCreateNodes(
        txn_ptr,
        node_specs,
        node_ids_out[0..count],
    ) catch |err| return mapDatabaseError(err);

    var i: usize = 0;
    while (i < created) : (i += 1) {
        txn_handle.db_handle.db.setNodeVectorInTxn(txn_ptr, node_ids_out[i], vec_slices[i]) catch |err| {
            return mapDatabaseError(err);
        };
        count_out.* = @intCast(i + 1);
    }

    return .ok;
}

/// Search for similar vectors using HNSW index.
/// Returns a vector result handle containing node IDs and distances.
pub export fn lattice_vector_search(
    db: ?*lattice_database,
    vector: [*c]const f32,
    dimensions: u32,
    k: u32,
    ef_search: u16,
    result_out: *?*lattice_vector_result,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    if (k == 0) return .err_invalid_arg;

    // Convert C pointer to Zig slice
    const query_vector = cEmbeddingVectorToSlice(vector, dimensions) orelse return .err_invalid_arg;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    // Perform the search
    const ef = if (ef_search == 0) null else ef_search;
    const results = db_handle.db.vectorSearch(query_vector, k, ef) catch |err| {
        return mapDatabaseError(err);
    };

    // Create result handle
    const result_handle = global_allocator.create(VectorResultHandle) catch {
        global_allocator.free(results);
        return .err_out_of_memory;
    };
    result_handle.* = VectorResultHandle{
        .header = HandleHeader.init(.vector_result),
        .results = results,
        .count = results.len,
    };
    const register_result = registerHandle(VectorResultHandle, result_handle);
    if (register_result != .ok) {
        global_allocator.free(results);
        global_allocator.destroy(result_handle);
        return register_result;
    }

    result_out.* = toOpaque(lattice_vector_result, result_handle);
    return .ok;
}

pub export fn lattice_vector_search_txn(
    txn: ?*lattice_txn,
    vector: [*c]const f32,
    dimensions: u32,
    k: u32,
    ef_search: u16,
    result_out: *?*lattice_vector_result,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    if (k == 0) return .err_invalid_arg;

    const query_vector = cEmbeddingVectorToSlice(vector, dimensions) orelse return .err_invalid_arg;
    const ef = if (ef_search == 0) null else ef_search;

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const results = txn_handle.db_handle.db.vectorSearchInTxn(txn_ptr, query_vector, k, ef) catch |err| {
        return mapDatabaseError(err);
    };

    const result_handle = global_allocator.create(VectorResultHandle) catch {
        global_allocator.free(results);
        return .err_out_of_memory;
    };
    result_handle.* = VectorResultHandle{
        .header = HandleHeader.init(.vector_result),
        .results = results,
        .count = results.len,
    };
    const register_result = registerHandle(VectorResultHandle, result_handle);
    if (register_result != .ok) {
        global_allocator.free(results);
        global_allocator.destroy(result_handle);
        return register_result;
    }

    result_out.* = toOpaque(lattice_vector_result, result_handle);
    return .ok;
}

pub export fn lattice_vector_search_index(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
    vector: [*c]const f32,
    dimensions: u32,
    k: u32,
    ef_search: u16,
    result_out: *?*lattice_vector_result,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    if (k == 0) return .err_invalid_arg;
    const query_vector = cEmbeddingVectorToSlice(vector, dimensions) orelse return .err_invalid_arg;
    const ef = if (ef_search == 0) null else ef_search;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const results = db_handle.db.scopedVectorSearchInTxn(
        null,
        label_slice,
        property_slice,
        query_vector,
        k,
        ef,
    ) catch |err| return mapDatabaseError(err);

    const result_handle = global_allocator.create(VectorResultHandle) catch {
        global_allocator.free(results);
        return .err_out_of_memory;
    };
    result_handle.* = VectorResultHandle{
        .header = HandleHeader.init(.vector_result),
        .results = results,
        .count = results.len,
    };
    const register_result = registerHandle(VectorResultHandle, result_handle);
    if (register_result != .ok) {
        global_allocator.free(results);
        global_allocator.destroy(result_handle);
        return register_result;
    }
    result_out.* = toOpaque(lattice_vector_result, result_handle);
    return .ok;
}

pub export fn lattice_vector_search_index_txn(
    txn: ?*lattice_txn,
    label: [*c]const u8,
    property: [*c]const u8,
    vector: [*c]const f32,
    dimensions: u32,
    k: u32,
    ef_search: u16,
    result_out: *?*lattice_vector_result,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    if (k == 0) return .err_invalid_arg;
    const query_vector = cEmbeddingVectorToSlice(vector, dimensions) orelse return .err_invalid_arg;
    const ef = if (ef_search == 0) null else ef_search;

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const results = txn_handle.db_handle.db.scopedVectorSearchInTxn(
        txn_ptr,
        label_slice,
        property_slice,
        query_vector,
        k,
        ef,
    ) catch |err| return mapDatabaseError(err);

    const result_handle = global_allocator.create(VectorResultHandle) catch {
        global_allocator.free(results);
        return .err_out_of_memory;
    };
    result_handle.* = VectorResultHandle{
        .header = HandleHeader.init(.vector_result),
        .results = results,
        .count = results.len,
    };
    const register_result = registerHandle(VectorResultHandle, result_handle);
    if (register_result != .ok) {
        global_allocator.free(results);
        global_allocator.destroy(result_handle);
        return register_result;
    }
    result_out.* = toOpaque(lattice_vector_result, result_handle);
    return .ok;
}

pub export fn lattice_vector_search_filtered(
    db: ?*lattice_database,
    label: [*c]const u8,
    vector_property: [*c]const u8,
    vector: [*c]const f32,
    dimensions: u32,
    k: u32,
    ef_search: u16,
    filter_property: [*c]const u8,
    filter_value: ?*const lattice_value,
    result_out: ?*?*lattice_vector_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    if (k == 0) return .err_invalid_arg;
    const query_vector = cEmbeddingVectorToSlice(vector, dimensions) orelse return .err_invalid_arg;
    const filter_prop_slice = cStrToSlice(filter_property) orelse return .err_invalid_arg;
    if (filter_prop_slice.len == 0) return .err_invalid_arg;
    const fval_c = filter_value orelse return .err_invalid_arg;

    const ro = cValueToReadOnlyZigValue(fval_c, global_allocator) catch |err| return mapValueConversionError(err);
    defer if (ro.owns_heap) {
        var cleanup = ro.value;
        cleanup.deinit(global_allocator);
    };

    const label_slice = cStrToSlice(label);
    const vec_prop_slice = cStrToSlice(vector_property);
    const ef = if (ef_search == 0) null else ef_search;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const results = db_handle.db.vectorSearchFilteredInTxn(
        null,
        label_slice,
        vec_prop_slice,
        query_vector,
        k,
        ef,
        filter_prop_slice,
        ro.value,
    ) catch |err| return mapDatabaseError(err);

    const result_handle = global_allocator.create(VectorResultHandle) catch {
        global_allocator.free(results);
        return .err_out_of_memory;
    };
    result_handle.* = VectorResultHandle{
        .header = HandleHeader.init(.vector_result),
        .results = results,
        .count = results.len,
    };
    const register_result = registerHandle(VectorResultHandle, result_handle);
    if (register_result != .ok) {
        global_allocator.free(results);
        global_allocator.destroy(result_handle);
        return register_result;
    }
    out.* = toOpaque(lattice_vector_result, result_handle);
    return .ok;
}

pub export fn lattice_vector_search_filtered_txn(
    txn: ?*lattice_txn,
    label: [*c]const u8,
    vector_property: [*c]const u8,
    vector: [*c]const f32,
    dimensions: u32,
    k: u32,
    ef_search: u16,
    filter_property: [*c]const u8,
    filter_value: ?*const lattice_value,
    result_out: ?*?*lattice_vector_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    if (k == 0) return .err_invalid_arg;
    const query_vector = cEmbeddingVectorToSlice(vector, dimensions) orelse return .err_invalid_arg;
    const filter_prop_slice = cStrToSlice(filter_property) orelse return .err_invalid_arg;
    if (filter_prop_slice.len == 0) return .err_invalid_arg;
    const fval_c = filter_value orelse return .err_invalid_arg;

    const ro = cValueToReadOnlyZigValue(fval_c, global_allocator) catch |err| return mapValueConversionError(err);
    defer if (ro.owns_heap) {
        var cleanup = ro.value;
        cleanup.deinit(global_allocator);
    };

    const label_slice = cStrToSlice(label);
    const vec_prop_slice = cStrToSlice(vector_property);
    const ef = if (ef_search == 0) null else ef_search;

    var lock_mode: DbLockMode = undefined;
    const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active != .ok) return active;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const results = txn_handle.db_handle.db.vectorSearchFilteredInTxn(
        txn_ptr,
        label_slice,
        vec_prop_slice,
        query_vector,
        k,
        ef,
        filter_prop_slice,
        ro.value,
    ) catch |err| return mapDatabaseError(err);

    const result_handle = global_allocator.create(VectorResultHandle) catch {
        global_allocator.free(results);
        return .err_out_of_memory;
    };
    result_handle.* = VectorResultHandle{
        .header = HandleHeader.init(.vector_result),
        .results = results,
        .count = results.len,
    };
    const register_result = registerHandle(VectorResultHandle, result_handle);
    if (register_result != .ok) {
        global_allocator.free(results);
        global_allocator.destroy(result_handle);
        return register_result;
    }
    out.* = toOpaque(lattice_vector_result, result_handle);
    return .ok;
}

/// Get the number of results in a vector search result set.
pub export fn lattice_vector_result_count(
    result: ?*lattice_vector_result,
) u32 {
    const result_handle = toHandle(VectorResultHandle, result) orelse return 0;
    return @intCast(result_handle.count);
}

/// Get a result from a vector search result set.
/// Returns the node ID and distance at the given index.
pub export fn lattice_vector_result_get(
    result: ?*lattice_vector_result,
    index: u32,
    node_id_out: *lattice_node_id,
    distance_out: *f32,
) lattice_error {
    const result_handle = toHandle(VectorResultHandle, result) orelse return .err_invalid_arg;

    if (index >= result_handle.count) return .err_invalid_arg;

    node_id_out.* = result_handle.results[index].node_id;
    distance_out.* = result_handle.results[index].distance;
    return .ok;
}

/// Free a vector search result set.
pub export fn lattice_vector_result_free(
    result: ?*lattice_vector_result,
) void {
    const result_handle = takeHandle(VectorResultHandle, result) orelse return;

    // Free the results slice (allocated by Database.vectorSearch)
    global_allocator.free(result_handle.results);

    // Free the handle itself
    global_allocator.destroy(result_handle);
}

// ============================================================================
// Full-Text Search Operations
// ============================================================================

/// Index a text document for full-text search.
/// Search one declared index using BM25 scoring.
///
/// `lattice_fts_index` used to put text straight into a single index shared by
/// every node. It is gone: text is indexed by declaring an index over the
/// property that holds it, with `lattice_node_fts_index_create`, after which
/// writes maintain it.
pub export fn lattice_fts_search(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
    query_text: [*c]const u8,
    query_len: usize,
    limit: u32,
    result_out: *?*lattice_fts_result,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    if (query_text == null or query_len == 0 or limit == 0) return .err_invalid_arg;

    const query_slice = query_text[0..query_len];

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active_db_result = ensureActiveDbLocked(db_handle);
    if (active_db_result != .ok) return active_db_result;

    const results = db_handle.db.ftsSearchIndex(
        .node,
        label_slice,
        property_slice,
        query_slice,
        limit,
    ) catch |err| {
        return mapDatabaseError(err);
    };

    return wrapFtsResults(db_handle, results, result_out);
}

pub export fn lattice_fts_search_txn(
    txn: ?*lattice_txn,
    label: [*c]const u8,
    property: [*c]const u8,
    query_text: [*c]const u8,
    query_len: usize,
    limit: u32,
    result_out: *?*lattice_fts_result,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    if (query_text == null or query_len == 0 or limit == 0) return .err_invalid_arg;

    const query_slice = query_text[0..query_len];

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const results = txn_handle.db_handle.db.ftsSearchIndexInTxn(
        txn_ptr,
        .node,
        label_slice,
        property_slice,
        query_slice,
        limit,
    ) catch |err| {
        return mapDatabaseError(err);
    };

    return wrapFtsResults(txn_handle.db_handle, results, result_out);
}

pub export fn lattice_fts_search_fuzzy(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
    query_text: [*c]const u8,
    query_len: usize,
    limit: u32,
    max_distance: u32,
    min_term_length: u32,
    result_out: *?*lattice_fts_result,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    if (query_text == null or query_len == 0 or limit == 0) return .err_invalid_arg;

    const query_slice = query_text[0..query_len];
    const eff_max_dist: u32 = if (max_distance == 0) 2 else max_distance;
    const eff_min_len: u32 = if (min_term_length == 0) 4 else min_term_length;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active_db_result = ensureActiveDbLocked(db_handle);
    if (active_db_result != .ok) return active_db_result;

    const results = db_handle.db.ftsSearchIndexFuzzy(
        null,
        .node,
        label_slice,
        property_slice,
        query_slice,
        limit,
        eff_max_dist,
        eff_min_len,
    ) catch |err| {
        return mapDatabaseError(err);
    };

    return wrapFtsResults(db_handle, results, result_out);
}

pub export fn lattice_fts_search_fuzzy_txn(
    txn: ?*lattice_txn,
    label: [*c]const u8,
    property: [*c]const u8,
    query_text: [*c]const u8,
    query_len: usize,
    limit: u32,
    max_distance: u32,
    min_term_length: u32,
    result_out: *?*lattice_fts_result,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    if (query_text == null or query_len == 0 or limit == 0) return .err_invalid_arg;

    const query_slice = query_text[0..query_len];
    const eff_max_dist: u32 = if (max_distance == 0) 2 else max_distance;
    const eff_min_len: u32 = if (min_term_length == 0) 4 else min_term_length;

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const results = txn_handle.db_handle.db.ftsSearchIndexFuzzy(
        txn_ptr,
        .node,
        label_slice,
        property_slice,
        query_slice,
        limit,
        eff_max_dist,
        eff_min_len,
    ) catch |err| {
        return mapDatabaseError(err);
    };

    return wrapFtsResults(txn_handle.db_handle, results, result_out);
}

pub export fn lattice_fts_search_filtered(
    db: ?*lattice_database,
    label: [*c]const u8,
    property: [*c]const u8,
    query_text: [*c]const u8,
    limit: u32,
    filter_property: [*c]const u8,
    filter_value: ?*const lattice_value,
    result_out: ?*?*lattice_fts_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    const query_slice = cStrToSlice(query_text) orelse return .err_invalid_arg;
    const filter_prop_slice = cStrToSlice(filter_property) orelse return .err_invalid_arg;
    const fval_c = filter_value orelse return .err_invalid_arg;
    if (label_slice.len == 0 or property_slice.len == 0 or query_slice.len == 0 or filter_prop_slice.len == 0 or limit == 0) {
        return .err_invalid_arg;
    }

    const ro = cValueToReadOnlyZigValue(fval_c, global_allocator) catch |err| return mapValueConversionError(err);
    defer if (ro.owns_heap) {
        var cleanup = ro.value;
        cleanup.deinit(global_allocator);
    };

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const results = db_handle.db.ftsSearchFilteredInTxn(
        null,
        label_slice,
        property_slice,
        query_slice,
        limit,
        filter_prop_slice,
        ro.value,
    ) catch |err| return mapDatabaseError(err);

    return wrapFtsResults(db_handle, results, out);
}

pub export fn lattice_fts_search_filtered_txn(
    txn: ?*lattice_txn,
    label: [*c]const u8,
    property: [*c]const u8,
    query_text: [*c]const u8,
    limit: u32,
    filter_property: [*c]const u8,
    filter_value: ?*const lattice_value,
    result_out: ?*?*lattice_fts_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const label_slice = cStrToSlice(label) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    const query_slice = cStrToSlice(query_text) orelse return .err_invalid_arg;
    const filter_prop_slice = cStrToSlice(filter_property) orelse return .err_invalid_arg;
    const fval_c = filter_value orelse return .err_invalid_arg;
    if (label_slice.len == 0 or property_slice.len == 0 or query_slice.len == 0 or filter_prop_slice.len == 0 or limit == 0) {
        return .err_invalid_arg;
    }

    const ro = cValueToReadOnlyZigValue(fval_c, global_allocator) catch |err| return mapValueConversionError(err);
    defer if (ro.owns_heap) {
        var cleanup = ro.value;
        cleanup.deinit(global_allocator);
    };

    var lock_mode: DbLockMode = undefined;
    const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active != .ok) return active;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const results = txn_handle.db_handle.db.ftsSearchFilteredInTxn(
        txn_ptr,
        label_slice,
        property_slice,
        query_slice,
        limit,
        filter_prop_slice,
        ro.value,
    ) catch |err| return mapDatabaseError(err);

    return wrapFtsResults(txn_handle.db_handle, results, out);
}

/// Hand a result set to the caller as a counted child handle.
///
/// The four search entry points differed only in which search they called, and
/// each carried its own copy of this bookkeeping. One of them getting the
/// unwinding wrong on an allocation failure would have leaked a result set or
/// left the child count too high.
fn wrapFtsResults(
    db_handle: *DatabaseHandle,
    results: []FtsSearchResult,
    result_out: *?*lattice_fts_result,
) lattice_error {
    const result_handle = global_allocator.create(FtsResultHandle) catch {
        db_handle.db.freeFtsSearchResults(results);
        return .err_out_of_memory;
    };
    result_handle.* = FtsResultHandle{
        .header = HandleHeader.init(.fts_result),
        .results = results,
        .count = results.len,
        .db_handle = db_handle,
        .counted_child = true,
    };
    const register_result = registerHandle(FtsResultHandle, result_handle);
    if (register_result != .ok) {
        db_handle.db.freeFtsSearchResults(results);
        global_allocator.destroy(result_handle);
        return register_result;
    }
    _ = db_handle.active_children.fetchAdd(1, .acq_rel);

    result_out.* = toOpaque(lattice_fts_result, result_handle);
    return .ok;
}

pub export fn lattice_fts_result_count(
    result: ?*lattice_fts_result,
) u32 {
    const result_handle = toHandle(FtsResultHandle, result) orelse return 0;
    return @intCast(result_handle.count);
}

/// Get a result from an FTS search result set.
pub export fn lattice_fts_result_get(
    result: ?*lattice_fts_result,
    index: u32,
    node_id_out: *lattice_node_id,
    score_out: *f32,
) lattice_error {
    const result_handle = toHandle(FtsResultHandle, result) orelse return .err_invalid_arg;

    if (index >= result_handle.count) return .err_invalid_arg;

    node_id_out.* = result_handle.results[index].doc_id;
    score_out.* = result_handle.results[index].score;
    return .ok;
}

/// Free an FTS search result set.
pub export fn lattice_fts_result_free(
    result: ?*lattice_fts_result,
) void {
    const result_handle = takeHandle(FtsResultHandle, result) orelse return;
    const db_handle = result_handle.db_handle;
    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    releaseDbChildLocked(db_handle, &result_handle.counted_child);

    // Free the results through database (uses FTS index's allocator)
    result_handle.db_handle.db.freeFtsSearchResults(result_handle.results);

    // Free the handle itself
    global_allocator.destroy(result_handle);
}

// ============================================================================
// Edge Operations
// ============================================================================

/// Create an edge between two nodes
pub export fn lattice_edge_create(
    txn: ?*lattice_txn,
    source: lattice_node_id,
    target: lattice_node_id,
    edge_type: [*c]const u8,
    edge_out: *lattice_edge_id,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    // Pass transaction if it's a real one (id != 0)
    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const edge_id = txn_handle.db_handle.db.createEdgeAndGetId(txn_ptr, source, target, type_slice) catch |err| {
        // err_not_found when either end does not exist.
        return mapGraphWriteError(err);
    };

    edge_out.* = edge_id;
    return .ok;
}

/// Delete an edge between two nodes
pub export fn lattice_edge_delete(
    txn: ?*lattice_txn,
    source: lattice_node_id,
    target: lattice_node_id,
    edge_type: [*c]const u8,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    // Pass transaction if it's a real one (id != 0)
    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    txn_handle.db_handle.db.deleteEdge(txn_ptr, source, target, type_slice) catch |err| {
        return mapDatabaseError(err);
    };

    return .ok;
}

/// Set a property on an edge by stable edge ID
pub export fn lattice_edge_set_property(
    txn: ?*lattice_txn,
    edge_id: lattice_edge_id,
    key: [*c]const u8,
    value: ?*const lattice_value,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const key_slice = cStrToSlice(key) orelse return .err_invalid_arg;
    const c_val = value orelse return .err_invalid_arg;
    var zig_value = cValueToOwnedZigValue(c_val, global_allocator) catch |err| return mapValueConversionError(err);
    defer zig_value.deinit(global_allocator);

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    txn_handle.db_handle.db.setEdgePropertyById(txn_ptr, edge_id, key_slice, zig_value) catch |err| {
        return mapDatabaseError(err);
    };

    return .ok;
}

/// Get a property from an edge by stable edge ID
pub export fn lattice_edge_get_property(
    txn: ?*lattice_txn,
    edge_id: lattice_edge_id,
    key: [*c]const u8,
    value_out: *lattice_value,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const key_slice = cStrToSlice(key) orelse return .err_invalid_arg;

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    const maybe_value = txn_handle.db_handle.db.getEdgePropertyByIdInTxn(txn_ptr, edge_id, key_slice) catch |err| {
        return mapDatabaseError(err);
    };

    if (maybe_value) |zig_value| {
        zigValueToOwnedCValue(zig_value, value_out) catch |err| {
            var owned_value = zig_value;
            owned_value.deinit(txn_handle.db_handle.db.allocator);
            return mapValueConversionError(err);
        };
        var owned_value = zig_value;
        owned_value.deinit(txn_handle.db_handle.db.allocator);
        return .ok;
    }

    return .err_not_found;
}

/// Every property of an edge, as one map the caller frees with `lattice_value_free`.
pub export fn lattice_edge_get_properties(
    txn: ?*lattice_txn,
    edge_id: lattice_edge_id,
    value_out: *lattice_value,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const db = txn_handle.db_handle.db;

    // The engine lists no properties for a missing edge, so ask first.
    const edge = db.getEdgeRefInTxn(txn_ptr, edge_id) catch |err| return mapDatabaseError(err);
    if (edge == null) return .err_not_found;

    const props = db.getEdgePropertiesInTxn(txn_ptr, edge_id) catch |err| return mapDatabaseError(err);
    defer db.freePropertyEntries(props);
    return propertyEntriesToOwnedCMap(props, value_out);
}

/// Remove a property from an edge by stable edge ID
pub export fn lattice_edge_remove_property(
    txn: ?*lattice_txn,
    edge_id: lattice_edge_id,
    key: [*c]const u8,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const key_slice = cStrToSlice(key) orelse return .err_invalid_arg;

    const active_txn_result = lockActiveTxnDb(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    txn_handle.db_handle.db.removeEdgePropertyById(txn_ptr, edge_id, key_slice) catch |err| {
        return mapDatabaseError(err);
    };

    return .ok;
}

pub export fn lattice_edge_property_index_create(
    db: ?*lattice_database,
    edge_type: [*c]const u8,
    property: [*c]const u8,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    db_handle.db.createEdgePropertyIndex(type_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_edge_property_index_drop(
    db: ?*lattice_database,
    edge_type: [*c]const u8,
    property: [*c]const u8,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;
    db_handle.db.dropEdgePropertyIndex(type_slice, property_slice) catch |err| return mapDatabaseError(err);
    return .ok;
}

pub export fn lattice_edges_find_by_type_property(
    txn: ?*lattice_txn,
    edge_type: [*c]const u8,
    property: [*c]const u8,
    value: ?*const lattice_value,
    limit: usize,
    edge_ids_out: *?[*]lattice_edge_id,
    count_out: *usize,
) lattice_error {
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;
    const property_slice = cStrToSlice(property) orelse return .err_invalid_arg;
    const c_value = value orelse return .err_invalid_arg;
    if (limit == 0) return .err_invalid_arg;
    edge_ids_out.* = null;
    count_out.* = 0;

    var zig_value = cValueToOwnedZigValue(c_value, global_allocator) catch |err| return mapValueConversionError(err);
    defer zig_value.deinit(global_allocator);
    var lock_mode: DbLockMode = undefined;
    const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active != .ok) return active;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const owned = txn_handle.db_handle.db.findEdgesByTypeProperty(
        txn_ptr,
        type_slice,
        property_slice,
        zig_value,
        limit,
    ) catch |err| return mapDatabaseError(err);
    defer txn_handle.db_handle.db.allocator.free(owned);
    if (owned.len == 0) return .ok;

    const output = global_allocator.dupe(lattice_edge_id, owned) catch return .err_out_of_memory;
    edge_ids_out.* = output.ptr;
    count_out.* = output.len;
    return .ok;
}

pub export fn lattice_free_edge_ids(edge_ids: ?[*]lattice_edge_id, count: usize) void {
    const ptr = edge_ids orelse return;
    if (count == 0) return;
    global_allocator.free(ptr[0..count]);
}

fn terminatedEdgeTypes(arena: std.mem.Allocator, edges: []const Database.EdgeInfo) ![][:0]const u8 {
    const out = try arena.alloc([:0]const u8, edges.len);
    for (edges, 0..) |edge, i| {
        if (i > 0 and std.mem.eql(u8, out[i - 1], edge.edge_type)) {
            out[i] = out[i - 1];
        } else {
            out[i] = try arena.dupeZ(u8, edge.edge_type);
        }
    }
    return out;
}

fn finishEdgeResultHandleLocked(
    txn_handle: *TxnHandle,
    edges: []Database.EdgeInfo,
    result_out: *?*lattice_edge_result,
) lattice_error {
    var type_arena = std.heap.ArenaAllocator.init(global_allocator);
    const edge_types_z = terminatedEdgeTypes(type_arena.allocator(), edges) catch {
        type_arena.deinit();
        txn_handle.db_handle.db.freeEdgeInfos(edges);
        return .err_out_of_memory;
    };
    const result_handle = global_allocator.create(EdgeResultHandle) catch {
        type_arena.deinit();
        txn_handle.db_handle.db.freeEdgeInfos(edges);
        return .err_out_of_memory;
    };

    result_handle.* = EdgeResultHandle{
        .header = HandleHeader.init(.edge_result),
        .edges = edges,
        .edge_types_z = edge_types_z,
        .type_arena = type_arena,
        .count = edges.len,
        .db_handle = txn_handle.db_handle,
        .counted_child = true,
    };
    const register_result = registerHandle(EdgeResultHandle, result_handle);
    if (register_result != .ok) {
        result_handle.type_arena.deinit();
        txn_handle.db_handle.db.freeEdgeInfos(edges);
        global_allocator.destroy(result_handle);
        return register_result;
    }
    _ = txn_handle.db_handle.active_children.fetchAdd(1, .acq_rel);

    result_out.* = toOpaque(lattice_edge_result, result_handle);
    return .ok;
}

/// Get all outgoing edges from a node
pub export fn lattice_edge_get_outgoing(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    result_out: *?*lattice_edge_result,
) lattice_error {
    result_out.* = null;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    const edges = txn_handle.db_handle.db.getOutgoingEdgesInTxn(txn_ptr, node_id, 0) catch |err| {
        return mapDatabaseError(err);
    };

    return finishEdgeResultHandleLocked(txn_handle, edges, result_out);
}

/// Get all incoming edges to a node
pub export fn lattice_edge_get_incoming(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    result_out: *?*lattice_edge_result,
) lattice_error {
    result_out.* = null;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    const edges = txn_handle.db_handle.db.getIncomingEdgesInTxn(txn_ptr, node_id, 0) catch |err| {
        return mapDatabaseError(err);
    };

    return finishEdgeResultHandleLocked(txn_handle, edges, result_out);
}

/// Get outgoing edges from a node filtered by type
pub export fn lattice_edge_get_outgoing_by_type(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    edge_type: [*c]const u8,
    limit: usize,
    result_out: *?*lattice_edge_result,
) lattice_error {
    result_out.* = null;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const edges = txn_handle.db_handle.db.getOutgoingEdgesByTypeInTxn(txn_ptr, node_id, type_slice, limit) catch |err| {
        return mapDatabaseError(err);
    };

    return finishEdgeResultHandleLocked(txn_handle, edges, result_out);
}

/// Get incoming edges to a node filtered by type
pub export fn lattice_edge_get_incoming_by_type(
    txn: ?*lattice_txn,
    node_id: lattice_node_id,
    edge_type: [*c]const u8,
    limit: usize,
    result_out: *?*lattice_edge_result,
) lattice_error {
    result_out.* = null;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const type_slice = cStrToSlice(edge_type) orelse return .err_invalid_arg;

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const edges = txn_handle.db_handle.db.getIncomingEdgesByTypeInTxn(txn_ptr, node_id, type_slice, limit) catch |err| {
        return mapDatabaseError(err);
    };

    return finishEdgeResultHandleLocked(txn_handle, edges, result_out);
}

/// Scan visible native edges, optionally filtered by type
pub export fn lattice_edge_scan(
    txn: ?*lattice_txn,
    edge_type: [*c]const u8,
    limit: usize,
    result_out: *?*lattice_edge_result,
) lattice_error {
    result_out.* = null;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    const type_slice: ?[]const u8 = if (edge_type == null)
        null
    else
        cStrToSlice(edge_type) orelse return .err_invalid_arg;

    var lock_mode: DbLockMode = undefined;
    const active_txn_result = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active_txn_result != .ok) return active_txn_result;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const edges = txn_handle.db_handle.db.scanEdgesInTxn(txn_ptr, type_slice, limit) catch |err| {
        return mapDatabaseError(err);
    };

    return finishEdgeResultHandleLocked(txn_handle, edges, result_out);
}

/// Get the number of edges in an edge result set
pub export fn lattice_edge_result_count(result: ?*lattice_edge_result) u32 {
    const result_handle = toHandle(EdgeResultHandle, result) orelse return 0;
    return @intCast(result_handle.count);
}

/// Get the stable edge ID for an edge result by index
pub export fn lattice_edge_result_get_id(
    result: ?*lattice_edge_result,
    index: u32,
    edge_id_out: *lattice_edge_id,
) lattice_error {
    const result_handle = toHandle(EdgeResultHandle, result) orelse return .err_invalid_arg;

    if (index >= result_handle.count) return .err_invalid_arg;

    edge_id_out.* = result_handle.edges[index].id;
    return .ok;
}

/// Get an edge from an edge result set by index
pub export fn lattice_edge_result_get(
    result: ?*lattice_edge_result,
    index: u32,
    source_out: *lattice_node_id,
    target_out: *lattice_node_id,
    edge_type_out: *[*c]const u8,
    edge_type_len_out: *c_uint,
) lattice_error {
    const result_handle = toHandle(EdgeResultHandle, result) orelse return .err_invalid_arg;

    if (index >= result_handle.count) return .err_invalid_arg;

    const edge = result_handle.edges[index];
    source_out.* = edge.source;
    target_out.* = edge.target;
    const edge_type = result_handle.edge_types_z[index];
    edge_type_out.* = edge_type.ptr;
    edge_type_len_out.* = @intCast(edge_type.len);

    return .ok;
}

/// Free an edge result set
pub export fn lattice_edge_result_free(result: ?*lattice_edge_result) void {
    const result_handle = takeHandle(EdgeResultHandle, result) orelse return;
    const db_handle = result_handle.db_handle;
    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    releaseDbChildLocked(db_handle, &result_handle.counted_child);

    // Free the edge infos through database
    result_handle.db_handle.db.freeEdgeInfos(result_handle.edges);
    result_handle.type_arena.deinit();

    // Free the handle itself
    global_allocator.destroy(result_handle);
}

// ============================================================================
// Query Operations
// ============================================================================

/// Prepare a Cypher query
pub export fn lattice_query_prepare(
    db: ?*lattice_database,
    cypher: [*c]const u8,
    query_out: *?*lattice_query,
) lattice_error {
    query_out.* = null;

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    const cypher_slice = cStrToSlice(cypher) orelse return .err_invalid_arg;

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active_db_result = ensureActiveDbLocked(db_handle);
    if (active_db_result != .ok) return active_db_result;

    // Copy cypher string
    const cypher_copy = global_allocator.dupe(u8, cypher_slice) catch return .err_out_of_memory;

    // Create query handle
    const query_handle = global_allocator.create(QueryHandle) catch {
        global_allocator.free(cypher_copy);
        return .err_out_of_memory;
    };

    query_handle.* = QueryHandle.init(cypher_copy, true, db_handle);
    const register_result = registerHandle(QueryHandle, query_handle);
    if (register_result != .ok) {
        query_handle.deinit();
        global_allocator.free(cypher_copy);
        global_allocator.destroy(query_handle);
        return register_result;
    }
    _ = db_handle.active_children.fetchAdd(1, .acq_rel);

    // Parse now, once. A query that does not parse still prepares: its
    // error is reported by execute, with its location, as it always was.
    query_handle.prepared = db_handle.db.prepareCached(cypher_copy);
    query_handle.writes_data = if (query_handle.prepared) |p|
        p.writes()
    else
        db_handle.db.queryWrites(cypher_copy);

    query_out.* = toOpaque(lattice_query, query_handle);
    return .ok;
}

/// Bind a parameter to a query
pub export fn lattice_query_bind(
    query: ?*lattice_query,
    name: [*c]const u8,
    value: ?*const lattice_value,
) lattice_error {
    const query_handle = toHandle(QueryHandle, query) orelse return .err_invalid_arg;
    const name_slice = cStrToSlice(name) orelse return .err_invalid_arg;
    const c_value = value orelse return .err_invalid_arg;

    const owned_value = cValueToOwnedZigValue(c_value, global_allocator) catch |err| return mapValueConversionError(err);
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();
    return query_handle.storeOwnedParameter(name_slice, owned_value);
}

/// Bind a vector parameter to a prepared query
pub export fn lattice_query_bind_vector(
    query: ?*lattice_query,
    name: [*c]const u8,
    vector: [*c]const f32,
    dimensions: u32,
) lattice_error {
    const query_handle = toHandle(QueryHandle, query) orelse return .err_invalid_arg;
    const name_slice = cStrToSlice(name) orelse return .err_invalid_arg;

    const vector_slice = cEmbeddingVectorToSlice(vector, dimensions) orelse return .err_invalid_arg;

    const owned_value = (PropertyValue{ .vector_val = vector_slice }).clone(global_allocator) catch return .err_out_of_memory;
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();
    return query_handle.storeOwnedParameter(name_slice, owned_value);
}

/// Execute a prepared query
pub export fn lattice_query_execute(
    query: ?*lattice_query,
    txn: ?*lattice_txn,
    result_out: *?*lattice_result,
) lattice_error {
    result_out.* = null;

    const query_handle = toHandle(QueryHandle, query) orelse return .err_invalid_arg;
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    // An ended transaction has no database of its own; the active check below
    // reports it as aborted, as it did when finished handles were retained.
    if (txn_handle != &retired_txn_handle and query_handle.db_handle != txn_handle.db_handle) {
        return .err_invalid_arg;
    }

    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();

    const db_handle = query_handle.db_handle;
    const lock_mode: DbLockMode = if (txn_handle != &retired_txn_handle and
        txn_handle.txn.mode == .read_only and
        !query_handle.writes_data)
        .shared
    else
        .exclusive;
    lockDb(db_handle, lock_mode);
    defer unlockDb(db_handle, lock_mode);
    const active_db_result = ensureActiveDbLocked(db_handle);
    if (active_db_result != .ok) return active_db_result;
    const active_txn_result = ensureActiveTxnLocked(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    // Clear any diagnostics from previous executions.
    query_handle.clearLastError();

    // Execute the query (with or without parameters), retaining structured diagnostics.
    const params: ?*const std.StringHashMap(PropertyValue) = if (query_handle.parameters.count() > 0) &query_handle.parameters else null;
    var detailed = if (query_handle.prepared) |prepared|
        db_handle.db.executePreparedDetailedInTxn(txn_ptr, prepared, params) catch |err| {
            return mapQueryError(err);
        }
    else if (query_handle.parameters.count() > 0)
        query_handle.db_handle.db.queryWithParamsDetailedInTxn(txn_ptr, query_handle.cypher, &query_handle.parameters) catch |err| {
            return mapQueryError(err);
        }
    else
        query_handle.db_handle.db.queryDetailedInTxn(txn_ptr, query_handle.cypher) catch |err| {
            return mapQueryError(err);
        };

    if (detailed == .failure) {
        const mapped_err = mapQueryFailureToError(detailed.failure);
        const set_err = query_handle.setLastError(detailed.failure);
        detailed.failure.deinit();
        if (set_err != .ok) return set_err;
        return mapped_err;
    }

    const result = detailed.success;
    const column_names_z = duplicateColumnNamesZ(result.columns) catch {
        var mutable_result = result;
        mutable_result.deinit();
        return .err_out_of_memory;
    };

    // Create result handle
    const result_handle = global_allocator.create(ResultHandle) catch {
        for (column_names_z) |name| {
            global_allocator.free(name);
        }
        global_allocator.free(column_names_z);
        var mutable_result = result;
        mutable_result.deinit();
        return .err_out_of_memory;
    };

    result_handle.* = .{
        .header = HandleHeader.init(.result),
        .result = result,
        .column_names_z = column_names_z,
        .current_row = 0,
        .started = false,
        .borrowed_value_arena = std.heap.ArenaAllocator.init(global_allocator),
    };
    const register_result = registerHandle(ResultHandle, result_handle);
    if (register_result != .ok) {
        result_handle.borrowed_value_arena.deinit();
        for (column_names_z) |name| {
            global_allocator.free(name);
        }
        global_allocator.free(column_names_z);
        var mutable_result = result;
        mutable_result.deinit();
        global_allocator.destroy(result_handle);
        return register_result;
    }

    result_out.* = toOpaque(lattice_result, result_handle);
    return .ok;
}

/// Get the last query diagnostic stage for a prepared query handle.
pub export fn lattice_query_last_error_stage(query: ?*lattice_query) lattice_query_error_stage {
    const query_handle = toHandle(QueryHandle, query) orelse return .none;
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();
    return query_handle.last_error_stage;
}

/// Get the last query diagnostic message for a prepared query handle.
/// Returns null if no error details are available.
pub export fn lattice_query_last_error_message(query: ?*lattice_query) [*c]const u8 {
    const query_handle = toHandle(QueryHandle, query) orelse return null;
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();
    return if (query_handle.last_error_message) |msg| msg.ptr else null;
}

/// Get the last query diagnostic code for a prepared query handle.
/// Returns null if no stage-specific code is available.
pub export fn lattice_query_last_error_code(query: ?*lattice_query) [*c]const u8 {
    const query_handle = toHandle(QueryHandle, query) orelse return null;
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();
    return if (query_handle.last_error_code) |code| code.ptr else null;
}

/// Whether executing this query could change the database.
///
/// Bindings call this to choose between a read-only and a read-write
/// transaction. Returns false for a query that does not parse; execution will
/// report the parse error, and a read transaction is the weaker thing to have
/// opened in the meantime.
pub export fn lattice_query_writes(query: ?*lattice_query) bool {
    const query_handle = toHandle(QueryHandle, query) orelse return false;
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();

    query_handle.db_handle.rwlock.lockShared();
    defer query_handle.db_handle.rwlock.unlockShared();
    if (ensureActiveDbLocked(query_handle.db_handle) != .ok) return false;

    return query_handle.writes_data;
}

pub export fn lattice_query_last_error_has_location(query: ?*lattice_query) bool {
    const query_handle = toHandle(QueryHandle, query) orelse return false;
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();
    return query_handle.last_error_has_location;
}

/// Get last diagnostic line (1-based). Returns 0 when unavailable.
pub export fn lattice_query_last_error_line(query: ?*lattice_query) u32 {
    const query_handle = toHandle(QueryHandle, query) orelse return 0;
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();
    return query_handle.last_error_line;
}

/// Get last diagnostic column (1-based). Returns 0 when unavailable.
pub export fn lattice_query_last_error_column(query: ?*lattice_query) u32 {
    const query_handle = toHandle(QueryHandle, query) orelse return 0;
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();
    return query_handle.last_error_column;
}

/// Get last diagnostic token span length. Returns 0 when unavailable.
pub export fn lattice_query_last_error_length(query: ?*lattice_query) u32 {
    const query_handle = toHandle(QueryHandle, query) orelse return 0;
    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();
    return query_handle.last_error_length;
}

/// Free a prepared query
pub export fn lattice_query_free(query: ?*lattice_query) void {
    const query_handle = takeHandle(QueryHandle, query) orelse return;
    query_handle.mutex.lock();
    const db_handle = query_handle.db_handle;
    db_handle.rwlock.lockShared();
    releaseDbChildLocked(db_handle, &query_handle.counted_child);

    // The database cannot have closed: close refuses while a query is open.
    if (query_handle.prepared) |prepared| {
        db_handle.db.releasePrepared(prepared);
        query_handle.prepared = null;
    }
    db_handle.rwlock.unlockShared();

    // Clean up parameters
    query_handle.deinit();
    query_handle.mutex.unlock();

    if (query_handle.cypher_owned) {
        global_allocator.free(@constCast(query_handle.cypher));
    }
    global_allocator.destroy(query_handle);
}

// ============================================================================
// Result Operations
// ============================================================================

/// Get next row from result set
pub export fn lattice_result_next(result: ?*lattice_result) bool {
    const result_handle = toHandle(ResultHandle, result) orelse return false;

    if (!result_handle.started) {
        result_handle.started = true;
        return result_handle.result.rows.len > 0;
    }

    result_handle.current_row += 1;
    return result_handle.current_row < result_handle.result.rows.len;
}

/// Get column count
pub export fn lattice_result_column_count(result: ?*lattice_result) u32 {
    const result_handle = toHandle(ResultHandle, result) orelse return 0;
    return @intCast(result_handle.result.columns.len);
}

/// Get column name
pub export fn lattice_result_column_name(result: ?*lattice_result, index: u32) [*c]const u8 {
    const result_handle = toHandle(ResultHandle, result) orelse return null;

    if (index >= result_handle.column_names_z.len) return null;

    return result_handle.column_names_z[index].ptr;
}

/// Get column value at current row.
/// Heap-backed pointers in value_out are borrowed from the result handle and
/// remain valid until lattice_result_free().
pub export fn lattice_result_get(
    result: ?*lattice_result,
    index: u32,
    value_out: *lattice_value,
) lattice_error {
    const result_handle = toHandle(ResultHandle, result) orelse return .err_invalid_arg;

    if (!result_handle.started) return .err_invalid_arg;
    if (result_handle.current_row >= result_handle.result.rows.len) return .err_not_found;

    const row = result_handle.result.rows[result_handle.current_row];
    if (index >= row.values.len) return .err_invalid_arg;

    resultValueToBorrowedCValue(row.values[index], value_out, result_handle.borrowed_value_arena.allocator()) catch |err| {
        return mapValueConversionError(err);
    };
    return .ok;
}

/// Free a result set
pub export fn lattice_result_free(result: ?*lattice_result) void {
    const result_handle = takeHandle(ResultHandle, result) orelse return;

    result_handle.borrowed_value_arena.deinit();
    for (result_handle.column_names_z) |name| {
        global_allocator.free(name);
    }
    global_allocator.free(result_handle.column_names_z);
    result_handle.result.deinit();
    global_allocator.destroy(result_handle);
}

// ============================================================================
// Packed Batch Query Operations (LPR1 Wire Format)
// ============================================================================

const PackedEncodeError = error{
    OutOfMemory,
    ValueTooLarge,
};

fn packedResultValueLen(val: ResultValue) PackedEncodeError!usize {
    return switch (val) {
        .null_val => 1,
        .bool_val => 2,
        .int_val, .node_id, .edge_id => 1 + 8,
        .float_val => 1 + 8,
        .string_val => |s| blk: {
            _ = std.math.cast(u32, s.len) orelse return error.ValueTooLarge;
            break :blk 1 + 4 + s.len;
        },
        .bytes_val => |b| blk: {
            _ = std.math.cast(u32, b.len) orelse return error.ValueTooLarge;
            break :blk 1 + 4 + b.len;
        },
        .vector_val => |v| blk: {
            _ = std.math.cast(u32, v.len) orelse return error.ValueTooLarge;
            const payload = std.math.mul(usize, v.len, @sizeOf(f32)) catch return error.ValueTooLarge;
            break :blk 1 + 4 + payload;
        },
        .list_val => |list| blk: {
            _ = std.math.cast(u32, list.len) orelse return error.ValueTooLarge;
            var total: usize = 1 + 4;
            for (list) |item| {
                total = std.math.add(usize, total, try packedResultValueLen(item)) catch return error.ValueTooLarge;
            }
            break :blk total;
        },
        .map_val => |map| blk: {
            _ = std.math.cast(u32, map.len) orelse return error.ValueTooLarge;
            var total: usize = 1 + 4;
            for (map) |entry| {
                _ = std.math.cast(u32, entry.key.len) orelse return error.ValueTooLarge;
                total = std.math.add(usize, total, 4 + entry.key.len) catch return error.ValueTooLarge;
                total = std.math.add(usize, total, try packedResultValueLen(entry.value)) catch return error.ValueTooLarge;
            }
            break :blk total;
        },
        .span_val => 1 + 16,
    };
}

fn writePackedU32(buf: []u8, cursor: *usize, v: u32) void {
    std.mem.writeInt(u32, buf[cursor.*..][0..4], v, .little);
    cursor.* += 4;
}

fn writePackedI64(buf: []u8, cursor: *usize, v: i64) void {
    std.mem.writeInt(i64, buf[cursor.*..][0..8], v, .little);
    cursor.* += 8;
}

fn writePackedF64(buf: []u8, cursor: *usize, v: f64) void {
    std.mem.writeInt(u64, buf[cursor.*..][0..8], @bitCast(v), .little);
    cursor.* += 8;
}

fn writePackedValue(buf: []u8, cursor: *usize, val: ResultValue) void {
    switch (val) {
        .null_val => {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.null));
            cursor.* += 1;
        },
        .bool_val => |b| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.bool));
            buf[cursor.* + 1] = if (b) 1 else 0;
            cursor.* += 2;
        },
        .int_val => |i| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.int));
            cursor.* += 1;
            writePackedI64(buf, cursor, i);
        },
        .node_id => |id| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.int));
            cursor.* += 1;
            writePackedI64(buf, cursor, @intCast(id));
        },
        .edge_id => |id| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.int));
            cursor.* += 1;
            writePackedI64(buf, cursor, @intCast(id));
        },
        .float_val => |f| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.float));
            cursor.* += 1;
            writePackedF64(buf, cursor, f);
        },
        .string_val => |s| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.string));
            cursor.* += 1;
            writePackedU32(buf, cursor, @intCast(s.len));
            if (s.len > 0) {
                @memcpy(buf[cursor.*..][0..s.len], s);
                cursor.* += s.len;
            }
        },
        .bytes_val => |b| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.bytes));
            cursor.* += 1;
            writePackedU32(buf, cursor, @intCast(b.len));
            if (b.len > 0) {
                @memcpy(buf[cursor.*..][0..b.len], b);
                cursor.* += b.len;
            }
        },
        .vector_val => |v| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.vector));
            cursor.* += 1;
            writePackedU32(buf, cursor, @intCast(v.len));
            for (v) |elem| {
                std.mem.writeInt(u32, buf[cursor.*..][0..4], @bitCast(elem), .little);
                cursor.* += 4;
            }
        },
        .list_val => |list| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.list));
            cursor.* += 1;
            writePackedU32(buf, cursor, @intCast(list.len));
            for (list) |item| {
                writePackedValue(buf, cursor, item);
            }
        },
        .map_val => |map| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.map));
            cursor.* += 1;
            writePackedU32(buf, cursor, @intCast(map.len));
            for (map) |entry| {
                writePackedU32(buf, cursor, @intCast(entry.key.len));
                if (entry.key.len > 0) {
                    @memcpy(buf[cursor.*..][0..entry.key.len], entry.key);
                    cursor.* += entry.key.len;
                }
                writePackedValue(buf, cursor, entry.value);
            }
        },
        .span_val => |sp| {
            buf[cursor.*] = @intCast(@intFromEnum(lattice_value_type.span));
            cursor.* += 1;
            std.mem.writeInt(u64, buf[cursor.*..][0..8], sp.blob_id, .little);
            cursor.* += 8;
            std.mem.writeInt(u32, buf[cursor.*..][0..4], sp.offset, .little);
            cursor.* += 4;
            std.mem.writeInt(u32, buf[cursor.*..][0..4], sp.length, .little);
            cursor.* += 4;
        },
    }
}

fn encodePackedQueryResult(result: QueryResult) PackedEncodeError![]u8 {
    const col_count = std.math.cast(u32, result.columns.len) orelse return error.ValueTooLarge;
    const row_count = std.math.cast(u32, result.rows.len) orelse return error.ValueTooLarge;

    var total_len: usize = 16; // magic + version + col_count + row_count
    for (result.columns) |col| {
        _ = std.math.cast(u32, col.len) orelse return error.ValueTooLarge;
        total_len = std.math.add(usize, total_len, 4 + col.len) catch return error.ValueTooLarge;
    }
    for (result.rows) |row| {
        for (0..result.columns.len) |col_idx| {
            const cell: ResultValue = if (col_idx < row.values.len) row.values[col_idx] else .{ .null_val = {} };
            total_len = std.math.add(usize, total_len, try packedResultValueLen(cell)) catch return error.ValueTooLarge;
        }
    }

    const buf = global_allocator.alloc(u8, total_len) catch return error.OutOfMemory;
    var cursor: usize = 0;
    writePackedU32(buf, &cursor, LATTICE_PACKED_RESULT_MAGIC);
    writePackedU32(buf, &cursor, LATTICE_PACKED_RESULT_VERSION);
    writePackedU32(buf, &cursor, col_count);
    writePackedU32(buf, &cursor, row_count);

    for (result.columns) |col| {
        writePackedU32(buf, &cursor, @intCast(col.len));
        if (col.len > 0) {
            @memcpy(buf[cursor..][0..col.len], col);
            cursor += col.len;
        }
    }
    for (result.rows) |row| {
        for (0..result.columns.len) |col_idx| {
            const cell: ResultValue = if (col_idx < row.values.len) row.values[col_idx] else .{ .null_val = {} };
            writePackedValue(buf, &cursor, cell);
        }
    }
    std.debug.assert(cursor == total_len);
    return buf;
}

fn createRegisteredPackedSuccess(packed_bytes: []u8, out: *?*lattice_packed_result) lattice_error {
    const handle = global_allocator.create(PackedResultHandle) catch {
        global_allocator.free(packed_bytes);
        return .err_out_of_memory;
    };
    handle.* = .{
        .header = HandleHeader.init(.packed_result),
        .data = packed_bytes,
    };
    const reg = registerHandle(PackedResultHandle, handle);
    if (reg != .ok) {
        handle.deinit();
        global_allocator.destroy(handle);
        return reg;
    }
    out.* = toOpaque(lattice_packed_result, handle);
    return .ok;
}

fn createRegisteredPackedFailure(failure: QueryFailure, out: *?*lattice_packed_result) lattice_error {
    const handle = global_allocator.create(PackedResultHandle) catch return .err_out_of_memory;
    handle.* = .{
        .header = HandleHeader.init(.packed_result),
        .data = &.{},
        .error_stage = mapQueryFailureStage(failure.stage),
    };
    handle.error_message = global_allocator.dupeZ(u8, failure.message) catch {
        global_allocator.destroy(handle);
        return .err_out_of_memory;
    };
    if (failure.code) |code| {
        handle.error_code = global_allocator.dupeZ(u8, code) catch {
            handle.deinit();
            global_allocator.destroy(handle);
            return .err_out_of_memory;
        };
    }
    if (failure.location) |loc| {
        handle.error_has_location = true;
        handle.error_line = loc.line;
        handle.error_column = loc.column;
        handle.error_length = loc.length;
    }
    const reg = registerHandle(PackedResultHandle, handle);
    if (reg != .ok) {
        handle.deinit();
        global_allocator.destroy(handle);
        return reg;
    }
    out.* = toOpaque(lattice_packed_result, handle);
    return .ok;
}

/// Execute a prepared query into a single packed LPR1 byte buffer.
pub export fn lattice_query_execute_packed(
    query: ?*lattice_query,
    txn: ?*lattice_txn,
    result_out: ?*?*lattice_packed_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;

    const query_handle = toHandle(QueryHandle, query) orelse return .err_invalid_arg;
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);
    if (txn_handle != &retired_txn_handle and query_handle.db_handle != txn_handle.db_handle) {
        return .err_invalid_arg;
    }

    query_handle.mutex.lock();
    defer query_handle.mutex.unlock();

    const db_handle = query_handle.db_handle;
    const lock_mode: DbLockMode = if (txn_handle != &retired_txn_handle and
        txn_handle.txn.mode == .read_only and
        !query_handle.writes_data)
        .shared
    else
        .exclusive;
    lockDb(db_handle, lock_mode);
    defer unlockDb(db_handle, lock_mode);

    const active_db_result = ensureActiveDbLocked(db_handle);
    if (active_db_result != .ok) return active_db_result;
    const active_txn_result = ensureActiveTxnLocked(txn_handle);
    if (active_txn_result != .ok) return active_txn_result;

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    query_handle.clearLastError();

    const params: ?*const std.StringHashMap(PropertyValue) = if (query_handle.parameters.count() > 0) &query_handle.parameters else null;
    var detailed = if (query_handle.prepared) |prepared|
        db_handle.db.executePreparedDetailedInTxn(txn_ptr, prepared, params) catch |err| {
            return mapQueryError(err);
        }
    else if (query_handle.parameters.count() > 0)
        db_handle.db.queryWithParamsDetailedInTxn(txn_ptr, query_handle.cypher, &query_handle.parameters) catch |err| {
            return mapQueryError(err);
        }
    else
        db_handle.db.queryDetailedInTxn(txn_ptr, query_handle.cypher) catch |err| {
            return mapQueryError(err);
        };

    if (detailed == .failure) {
        const mapped_err = mapQueryFailureToError(detailed.failure);
        const set_err = query_handle.setLastError(detailed.failure);
        detailed.failure.deinit();
        if (set_err != .ok) return set_err;
        return mapped_err;
    }

    var result = detailed.success;
    const packed_bytes = encodePackedQueryResult(result) catch |err| {
        result.deinit();
        return switch (err) {
            error.OutOfMemory => .err_out_of_memory,
            error.ValueTooLarge => .err_full,
        };
    };
    result.deinit();

    return createRegisteredPackedSuccess(packed_bytes, out);
}

/// One-shot cached prepare + parameter bind + transaction execution + LPR1 result packing.
pub export fn lattice_database_query_packed(
    db: ?*lattice_database,
    cypher: [*c]const u8,
    cypher_len: usize,
    params: [*c]const lattice_query_param,
    param_count: usize,
    result_out: ?*?*lattice_packed_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    if (cypher == null and cypher_len > 0) return .err_invalid_arg;
    if (param_count > 0 and params == null) return .err_invalid_arg;
    const cypher_slice: []const u8 = if (cypher_len == 0) "" else cypher[0..cypher_len];

    var param_map = std.StringHashMap(PropertyValue).init(global_allocator);
    defer {
        var it = param_map.iterator();
        while (it.next()) |entry| {
            global_allocator.free(entry.key_ptr.*);
            var val = entry.value_ptr.*;
            val.deinit(global_allocator);
        }
        param_map.deinit();
    }

    if (param_count > 0) {
        for (params[0..param_count]) |*p| {
            const name_slice = cStrToSlice(p.name) orelse return .err_invalid_arg;
            const value_type = checkedEnum(lattice_value_type, &p.value.value_type) orelse return .err_invalid_arg;
            if (value_type == .vector) {
                if (p.value.data.vector_val.ptr == null or
                    !isValidEmbeddingDimensions(p.value.data.vector_val.dimensions))
                {
                    return .err_invalid_arg;
                }
            }
            const owned_val = cValueToOwnedZigValue(&p.value, global_allocator) catch |err| {
                return mapValueConversionError(err);
            };
            const gop = param_map.getOrPut(name_slice) catch {
                var cleanup = owned_val;
                cleanup.deinit(global_allocator);
                return .err_out_of_memory;
            };
            if (gop.found_existing) {
                var old = gop.value_ptr.*;
                old.deinit(global_allocator);
                gop.value_ptr.* = owned_val;
            } else {
                const name_copy = global_allocator.dupe(u8, name_slice) catch {
                    _ = param_map.remove(name_slice);
                    var cleanup = owned_val;
                    cleanup.deinit(global_allocator);
                    return .err_out_of_memory;
                };
                gop.key_ptr.* = name_copy;
                gop.value_ptr.* = owned_val;
            }
        }
    }

    const params_ptr: ?*const std.StringHashMap(PropertyValue) = if (param_map.count() > 0) &param_map else null;

    db_handle.rwlock.lockShared();
    var lock_mode: DbLockMode = .shared;
    defer unlockDb(db_handle, lock_mode);

    const active_shared = ensureActiveDbLocked(db_handle);
    if (active_shared != .ok) return active_shared;

    var prepared = db_handle.db.prepareCached(cypher_slice);
    const writes = if (prepared) |p| p.writes() else db_handle.db.queryWrites(cypher_slice);

    if (!writes) {
        defer if (prepared) |p| db_handle.db.releasePrepared(p);

        var detailed = if (prepared) |p|
            db_handle.db.executePreparedDetailedInTxn(null, p, params_ptr) catch |err| return mapQueryError(err)
        else if (params_ptr) |pm|
            db_handle.db.queryWithParamsDetailedInTxn(null, cypher_slice, pm) catch |err| return mapQueryError(err)
        else
            db_handle.db.queryDetailedInTxn(null, cypher_slice) catch |err| return mapQueryError(err);

        if (detailed == .failure) {
            const mapped_err = mapQueryFailureToError(detailed.failure);
            const diag_err = createRegisteredPackedFailure(detailed.failure, out);
            detailed.failure.deinit();
            if (diag_err != .ok) return diag_err;
            return mapped_err;
        }

        var result = detailed.success;
        const packed_bytes = encodePackedQueryResult(result) catch |err| {
            result.deinit();
            return switch (err) {
                error.OutOfMemory => .err_out_of_memory,
                error.ValueTooLarge => .err_full,
            };
        };
        result.deinit();
        return createRegisteredPackedSuccess(packed_bytes, out);
    }

    // Upgrade from shared lock to exclusive lock for mutating queries.
    if (prepared) |p| {
        db_handle.db.releasePrepared(p);
        prepared = null;
    }
    db_handle.rwlock.unlockShared();
    db_handle.rwlock.lock();
    lock_mode = .exclusive;

    const active_excl = ensureActiveDbLocked(db_handle);
    if (active_excl != .ok) return active_excl;

    prepared = db_handle.db.prepareCached(cypher_slice);
    defer if (prepared) |p| db_handle.db.releasePrepared(p);

    var write_txn = db_handle.db.beginTransaction(.read_write) catch |err| {
        return mapDatabaseError(err);
    };
    var txn_settled = false;
    defer if (!txn_settled) {
        db_handle.db.abortTransaction(&write_txn) catch {};
    };

    var detailed = if (prepared) |p|
        db_handle.db.executePreparedDetailedInTxn(&write_txn, p, params_ptr) catch |err| return mapQueryError(err)
    else if (params_ptr) |pm|
        db_handle.db.queryWithParamsDetailedInTxn(&write_txn, cypher_slice, pm) catch |err| return mapQueryError(err)
    else
        db_handle.db.queryDetailedInTxn(&write_txn, cypher_slice) catch |err| return mapQueryError(err);

    if (detailed == .failure) {
        const mapped_err = mapQueryFailureToError(detailed.failure);
        const diag_err = createRegisteredPackedFailure(detailed.failure, out);
        detailed.failure.deinit();
        if (diag_err != .ok) return diag_err;
        return mapped_err;
    }

    var result = detailed.success;
    const packed_bytes = encodePackedQueryResult(result) catch |err| {
        result.deinit();
        return switch (err) {
            error.OutOfMemory => .err_out_of_memory,
            error.ValueTooLarge => .err_full,
        };
    };
    result.deinit();

    db_handle.db.commitTransaction(&write_txn) catch |err| {
        global_allocator.free(packed_bytes);
        if (err == DatabaseError.TransactionConflict) {
            txn_settled = true;
            return .err_txn_aborted;
        }
        return mapDatabaseError(err);
    };
    txn_settled = true;

    return createRegisteredPackedSuccess(packed_bytes, out);
}

pub export fn lattice_packed_result_data(
    result: ?*lattice_packed_result,
    data_out: ?*[*c]const u8,
    len_out: ?*usize,
) lattice_error {
    const handle = toHandle(PackedResultHandle, result) orelse return .err_invalid_arg;
    const d_out = data_out orelse return .err_invalid_arg;
    const l_out = len_out orelse return .err_invalid_arg;
    d_out.* = if (handle.data.len == 0) null else handle.data.ptr;
    l_out.* = handle.data.len;
    return .ok;
}

pub export fn lattice_packed_result_error_stage(result: ?*lattice_packed_result) lattice_query_error_stage {
    const handle = toHandle(PackedResultHandle, result) orelse return .none;
    return handle.error_stage;
}

pub export fn lattice_packed_result_error_message(result: ?*lattice_packed_result) [*c]const u8 {
    const handle = toHandle(PackedResultHandle, result) orelse return null;
    return if (handle.error_message) |msg| msg.ptr else null;
}

pub export fn lattice_packed_result_error_code(result: ?*lattice_packed_result) [*c]const u8 {
    const handle = toHandle(PackedResultHandle, result) orelse return null;
    return if (handle.error_code) |code| code.ptr else null;
}

pub export fn lattice_packed_result_error_has_location(
    result: ?*lattice_packed_result,
    line_out: ?*u32,
    column_out: ?*u32,
    length_out: ?*u32,
) bool {
    const handle = toHandle(PackedResultHandle, result) orelse return false;
    if (!handle.error_has_location) return false;
    if (line_out) |p| p.* = handle.error_line;
    if (column_out) |p| p.* = handle.error_column;
    if (length_out) |p| p.* = handle.error_length;
    return true;
}

pub export fn lattice_packed_result_free(result: ?*lattice_packed_result) void {
    const handle = takeHandle(PackedResultHandle, result) orelse return;
    handle.deinit();
    global_allocator.destroy(handle);
}

// ============================================================================
// GraphRAG Context Retrieval & Personalized PageRank Operations
// ============================================================================

fn runPprLocked(
    db: *Database,
    txn: ?*Transaction,
    seed_ids: [*c]const lattice_node_id,
    seed_weights: [*c]const f64,
    seed_count: usize,
    damping: f64,
    epsilon: f64,
    max_hops: u16,
    max_results: u32,
    penalize_hubs: bool,
    result_out: *?*lattice_ppr_result,
) lattice_error {
    if (seed_count > 0 and seed_ids == null) return .err_invalid_arg;

    var seeds = global_allocator.alloc(context_mod.PprSeed, seed_count) catch return .err_out_of_memory;
    defer global_allocator.free(seeds);
    for (0..seed_count) |i| {
        const w: f64 = if (seed_weights != null) seed_weights[i] else 1.0;
        seeds[i] = .{ .node_id = seed_ids[i], .weight = w };
    }

    const eff_damping: f64 = if (damping == 0.0) 0.85 else damping;
    const eff_epsilon: f64 = if (epsilon == 0.0) 1e-4 else epsilon;
    const eff_max_results: u32 = if (max_results == 0) 50 else max_results;

    const nodes = context_mod.personalizedPageRankInTxn(global_allocator, db, txn, seeds, .{
        .damping = eff_damping,
        .epsilon = eff_epsilon,
        .max_hops = max_hops,
        .max_results = eff_max_results,
        .penalize_hubs = penalize_hubs,
    }) catch |err| return mapDatabaseError(err);

    const handle = global_allocator.create(PprResultHandle) catch {
        global_allocator.free(nodes);
        return .err_out_of_memory;
    };
    handle.* = .{
        .header = HandleHeader.init(.ppr_result),
        .nodes = nodes,
    };
    const reg = registerHandle(PprResultHandle, handle);
    if (reg != .ok) {
        handle.deinit();
        global_allocator.destroy(handle);
        return reg;
    }
    result_out.* = toOpaque(lattice_ppr_result, handle);
    return .ok;
}

pub export fn lattice_graph_ppr(
    db: ?*lattice_database,
    seed_ids: [*c]const lattice_node_id,
    seed_weights: [*c]const f64,
    seed_count: usize,
    damping: f64,
    epsilon: f64,
    max_hops: u16,
    max_results: u32,
    penalize_hubs: bool,
    result_out: ?*?*lattice_ppr_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    return runPprLocked(
        db_handle.db,
        null,
        seed_ids,
        seed_weights,
        seed_count,
        damping,
        epsilon,
        max_hops,
        max_results,
        penalize_hubs,
        out,
    );
}

pub export fn lattice_graph_ppr_txn(
    txn: ?*lattice_txn,
    seed_ids: [*c]const lattice_node_id,
    seed_weights: [*c]const f64,
    seed_count: usize,
    damping: f64,
    epsilon: f64,
    max_hops: u16,
    max_results: u32,
    penalize_hubs: bool,
    result_out: ?*?*lattice_ppr_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active != .ok) return active;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    return runPprLocked(
        txn_handle.db_handle.db,
        txn_ptr,
        seed_ids,
        seed_weights,
        seed_count,
        damping,
        epsilon,
        max_hops,
        max_results,
        penalize_hubs,
        out,
    );
}

pub export fn lattice_ppr_result_count(result: ?*lattice_ppr_result) u32 {
    const handle = toHandle(PprResultHandle, result) orelse return 0;
    return @intCast(handle.nodes.len);
}

pub export fn lattice_ppr_result_get(
    result: ?*lattice_ppr_result,
    index: u32,
    node_id_out: ?*lattice_node_id,
    score_out: ?*f64,
    hop_out: ?*u16,
    is_seed_out: ?*bool,
) lattice_error {
    const handle = toHandle(PprResultHandle, result) orelse return .err_invalid_arg;
    if (index >= handle.nodes.len) return .err_invalid_arg;
    const item = handle.nodes[index];
    if (node_id_out) |p| p.* = item.node_id;
    if (score_out) |p| p.* = item.score;
    if (hop_out) |p| p.* = item.hop;
    if (is_seed_out) |p| p.* = item.is_seed;
    return .ok;
}

pub export fn lattice_ppr_result_free(result: ?*lattice_ppr_result) void {
    const handle = takeHandle(PprResultHandle, result) orelse return;
    handle.deinit();
    global_allocator.destroy(handle);
}

fn runRetrieveContextLocked(
    db: *Database,
    txn: ?*Transaction,
    opts_c: *const lattice_context_options,
    result_out: *?*lattice_context_result,
) lattice_error {
    if (opts_c.query_text_len > 0 and opts_c.query_text == null) return .err_invalid_arg;
    if (opts_c.query_vector_dims > 0 and opts_c.query_vector == null) return .err_invalid_arg;
    if (opts_c.seed_count > 0 and opts_c.seed_node_ids == null) return .err_invalid_arg;

    const query_text: ?[]const u8 = if (opts_c.query_text != null and opts_c.query_text_len > 0)
        opts_c.query_text[0..opts_c.query_text_len]
    else if (opts_c.query_text != null)
        cStrToSlice(opts_c.query_text)
    else
        null;

    const fts_label = if (opts_c.fts_label != null) blk: {
        const s = cStrToSlice(opts_c.fts_label);
        break :blk if (s != null and s.?.len > 0) s else null;
    } else null;
    const fts_prop = if (opts_c.fts_property != null) blk: {
        const s = cStrToSlice(opts_c.fts_property);
        break :blk if (s != null and s.?.len > 0) s else null;
    } else null;

    const vec_label = if (opts_c.vector_label != null) blk: {
        const s = cStrToSlice(opts_c.vector_label);
        break :blk if (s != null and s.?.len > 0) s else null;
    } else null;
    const vec_prop = if (opts_c.vector_property != null) blk: {
        const s = cStrToSlice(opts_c.vector_property);
        break :blk if (s != null and s.?.len > 0) s else null;
    } else null;

    const query_vec: ?[]const f32 = if (opts_c.query_vector != null and opts_c.query_vector_dims > 0)
        opts_c.query_vector[0..opts_c.query_vector_dims]
    else
        null;

    const seeds_slice: []const lattice_node_id = if (opts_c.seed_node_ids != null and opts_c.seed_count > 0)
        opts_c.seed_node_ids[0..opts_c.seed_count]
    else
        &.{};

    var ctx_res = context_mod.retrieveContextInTxn(global_allocator, db, txn, .{
        .query_text = query_text,
        .fts_label = fts_label,
        .fts_property = fts_prop,
        .query_vector = query_vec,
        .vector_label = vec_label,
        .vector_property = vec_prop,
        .use_hash_embed = opts_c.use_hash_embed,
        .seed_node_ids = seeds_slice,
        .damping = if (opts_c.damping == 0.0) 0.85 else opts_c.damping,
        .epsilon = if (opts_c.epsilon == 0.0) 1e-4 else opts_c.epsilon,
        .max_hops = if (opts_c.max_hops == 0) 2 else opts_c.max_hops,
        .max_nodes = if (opts_c.max_nodes == 0) 25 else opts_c.max_nodes,
        .max_tokens = if (opts_c.max_tokens == 0) 2000 else opts_c.max_tokens,
        .penalize_hubs = opts_c.penalize_hubs,
        .active_only = opts_c.active_only,
        .as_of_ms = if (opts_c.has_as_of_ms) opts_c.as_of_ms else null,
    }) catch |err| return mapDatabaseError(err);
    errdefer ctx_res.deinit();

    const text_z = global_allocator.dupeZ(u8, ctx_res.rendered_text) catch return .err_out_of_memory;
    errdefer global_allocator.free(text_z);
    const json_z = global_allocator.dupeZ(u8, ctx_res.json) catch return .err_out_of_memory;
    errdefer global_allocator.free(json_z);

    var edge_types_z = global_allocator.alloc([:0]u8, ctx_res.edges.len) catch return .err_out_of_memory;
    var initialized: usize = 0;
    errdefer {
        for (edge_types_z[0..initialized]) |et| global_allocator.free(et);
        global_allocator.free(edge_types_z);
    }
    for (ctx_res.edges, 0..) |e, idx| {
        edge_types_z[idx] = global_allocator.dupeZ(u8, e.edge_type) catch return .err_out_of_memory;
        initialized += 1;
    }

    const handle = global_allocator.create(ContextResultHandle) catch return .err_out_of_memory;
    handle.* = .{
        .header = HandleHeader.init(.context_result),
        .result = ctx_res,
        .edge_types_z = edge_types_z,
        .text_z = text_z,
        .json_z = json_z,
    };
    const reg = registerHandle(ContextResultHandle, handle);
    if (reg != .ok) {
        global_allocator.destroy(handle);
        return reg;
    }
    result_out.* = toOpaque(lattice_context_result, handle);
    return .ok;
}

fn runRetrieveContextV2Locked(
    db: *Database,
    txn: ?*Transaction,
    opts_c: *const lattice_context_options_v2,
    result_out: *?*lattice_context_result,
) lattice_error {
    if (opts_c.struct_size != 0 and opts_c.struct_size < @sizeOf(lattice_context_options_v2)) {
        return .err_invalid_arg;
    }
    if (opts_c.query_text_len > 0 and opts_c.query_text == null) return .err_invalid_arg;
    if (opts_c.query_vector_dims > 0 and opts_c.query_vector == null) return .err_invalid_arg;
    if (opts_c.seed_count > 0 and opts_c.seed_node_ids == null) return .err_invalid_arg;

    const query_text: ?[]const u8 = if (opts_c.query_text != null and opts_c.query_text_len > 0)
        opts_c.query_text[0..opts_c.query_text_len]
    else if (opts_c.query_text != null)
        cStrToSlice(opts_c.query_text)
    else
        null;

    const optNonEmpty = struct {
        fn get(raw: [*c]const u8) ?[]const u8 {
            const s = cStrToSlice(raw) orelse return null;
            return if (s.len > 0) s else null;
        }
    }.get;

    const query_vec: ?[]const f32 = if (opts_c.query_vector != null and opts_c.query_vector_dims > 0)
        opts_c.query_vector[0..opts_c.query_vector_dims]
    else
        null;

    const seeds_slice: []const lattice_node_id = if (opts_c.seed_node_ids != null and opts_c.seed_count > 0)
        opts_c.seed_node_ids[0..opts_c.seed_count]
    else
        &.{};

    var ctx_res = context_mod.retrieveContextInTxn(global_allocator, db, txn, .{
        .query_text = query_text,
        .fts_label = optNonEmpty(opts_c.fts_label),
        .fts_property = optNonEmpty(opts_c.fts_property),
        .query_vector = query_vec,
        .vector_label = optNonEmpty(opts_c.vector_label),
        .vector_property = optNonEmpty(opts_c.vector_property),
        .use_hash_embed = opts_c.use_hash_embed,
        .seed_node_ids = seeds_slice,
        .damping = if (opts_c.damping == 0.0) 0.85 else opts_c.damping,
        .epsilon = if (opts_c.epsilon == 0.0) 1e-4 else opts_c.epsilon,
        .max_hops = if (opts_c.max_hops == 0) 2 else opts_c.max_hops,
        .max_nodes = if (opts_c.max_nodes == 0) 25 else opts_c.max_nodes,
        .max_tokens = if (opts_c.max_tokens == 0) 2000 else opts_c.max_tokens,
        .penalize_hubs = opts_c.penalize_hubs,
        .active_only = opts_c.active_only,
        .as_of_ms = if (opts_c.has_as_of_ms) opts_c.as_of_ms else null,
        .recency_half_life_ms = opts_c.recency_half_life_ms,
        .reference_time_ms = if (opts_c.has_reference_time_ms) opts_c.reference_time_ms else null,
        .recency_property = optNonEmpty(opts_c.recency_property),
        .importance_property = optNonEmpty(opts_c.importance_property),
        .importance_weight = opts_c.importance_weight,
    }) catch |err| return mapDatabaseError(err);
    errdefer ctx_res.deinit();

    const text_z = global_allocator.dupeZ(u8, ctx_res.rendered_text) catch return .err_out_of_memory;
    errdefer global_allocator.free(text_z);
    const json_z = global_allocator.dupeZ(u8, ctx_res.json) catch return .err_out_of_memory;
    errdefer global_allocator.free(json_z);

    var edge_types_z = global_allocator.alloc([:0]u8, ctx_res.edges.len) catch return .err_out_of_memory;
    var initialized: usize = 0;
    errdefer {
        for (edge_types_z[0..initialized]) |et| global_allocator.free(et);
        global_allocator.free(edge_types_z);
    }
    for (ctx_res.edges, 0..) |e, idx| {
        edge_types_z[idx] = global_allocator.dupeZ(u8, e.edge_type) catch return .err_out_of_memory;
        initialized += 1;
    }

    const handle = global_allocator.create(ContextResultHandle) catch return .err_out_of_memory;
    handle.* = .{
        .header = HandleHeader.init(.context_result),
        .result = ctx_res,
        .edge_types_z = edge_types_z,
        .text_z = text_z,
        .json_z = json_z,
    };
    const reg = registerHandle(ContextResultHandle, handle);
    if (reg != .ok) {
        global_allocator.destroy(handle);
        return reg;
    }
    result_out.* = toOpaque(lattice_context_result, handle);
    return .ok;
}

pub export fn lattice_retrieve_context_v2(
    db: ?*lattice_database,
    options: ?*const lattice_context_options_v2,
    result_out: ?*?*lattice_context_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const opts = options orelse return .err_invalid_arg;
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    return runRetrieveContextV2Locked(db_handle.db, null, opts, out);
}

pub export fn lattice_retrieve_context_txn_v2(
    txn: ?*lattice_txn,
    options: ?*const lattice_context_options_v2,
    result_out: ?*?*lattice_context_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const opts = options orelse return .err_invalid_arg;
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active != .ok) return active;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    return runRetrieveContextV2Locked(txn_handle.db_handle.db, txn_ptr, opts, out);
}

fn runRetrieveContextV3Locked(
    db: *Database,
    txn: ?*Transaction,
    opts_c: *const lattice_context_options_v3,
    result_out: *?*lattice_context_result,
) lattice_error {
    if (opts_c.struct_size >= @sizeOf(lattice_context_options_v4)) {
        return runRetrieveContextV4Locked(db, txn, @ptrCast(@alignCast(opts_c)), result_out);
    }
    if (opts_c.struct_size != 0 and opts_c.struct_size < @sizeOf(lattice_context_options_v3)) {
        return .err_invalid_arg;
    }
    if (opts_c.query_text_len > 0 and opts_c.query_text == null) return .err_invalid_arg;
    if (opts_c.query_vector_dims > 0 and opts_c.query_vector == null) return .err_invalid_arg;
    if (opts_c.seed_count > 0 and opts_c.seed_node_ids == null) return .err_invalid_arg;

    const query_text: ?[]const u8 = if (opts_c.query_text != null and opts_c.query_text_len > 0)
        opts_c.query_text[0..opts_c.query_text_len]
    else if (opts_c.query_text != null)
        cStrToSlice(opts_c.query_text)
    else
        null;

    const optNonEmpty = struct {
        fn get(raw: [*c]const u8) ?[]const u8 {
            const s = cStrToSlice(raw) orelse return null;
            return if (s.len > 0) s else null;
        }
    }.get;

    const query_vec: ?[]const f32 = if (opts_c.query_vector != null and opts_c.query_vector_dims > 0)
        opts_c.query_vector[0..opts_c.query_vector_dims]
    else
        null;

    const seeds_slice: []const lattice_node_id = if (opts_c.seed_node_ids != null and opts_c.seed_count > 0)
        opts_c.seed_node_ids[0..opts_c.seed_count]
    else
        &.{};

    var ctx_res = context_mod.retrieveContextInTxn(global_allocator, db, txn, .{
        .query_text = query_text,
        .fts_label = optNonEmpty(opts_c.fts_label),
        .fts_property = optNonEmpty(opts_c.fts_property),
        .query_vector = query_vec,
        .vector_label = optNonEmpty(opts_c.vector_label),
        .vector_property = optNonEmpty(opts_c.vector_property),
        .use_hash_embed = opts_c.use_hash_embed,
        .use_local_embed = opts_c.use_local_embed,
        .embed_model = optNonEmpty(opts_c.embed_model),
        .use_local_rerank = opts_c.use_local_rerank,
        .rerank_model = optNonEmpty(opts_c.rerank_model),
        .rerank_property = optNonEmpty(opts_c.rerank_property),
        .seed_node_ids = seeds_slice,
        .damping = if (opts_c.damping == 0.0) 0.85 else opts_c.damping,
        .epsilon = if (opts_c.epsilon == 0.0) 1e-4 else opts_c.epsilon,
        .max_hops = if (opts_c.max_hops == 0) 2 else opts_c.max_hops,
        .max_nodes = if (opts_c.max_nodes == 0) 25 else opts_c.max_nodes,
        .max_tokens = if (opts_c.max_tokens == 0) 2000 else opts_c.max_tokens,
        .penalize_hubs = opts_c.penalize_hubs,
        .active_only = opts_c.active_only,
        .as_of_ms = if (opts_c.has_as_of_ms) opts_c.as_of_ms else null,
        .recency_half_life_ms = opts_c.recency_half_life_ms,
        .reference_time_ms = if (opts_c.has_reference_time_ms) opts_c.reference_time_ms else null,
        .recency_property = optNonEmpty(opts_c.recency_property),
        .importance_property = optNonEmpty(opts_c.importance_property),
        .importance_weight = opts_c.importance_weight,
    }) catch |err| return mapDatabaseError(err);
    errdefer ctx_res.deinit();

    const text_z = global_allocator.dupeZ(u8, ctx_res.rendered_text) catch return .err_out_of_memory;
    errdefer global_allocator.free(text_z);
    const json_z = global_allocator.dupeZ(u8, ctx_res.json) catch return .err_out_of_memory;
    errdefer global_allocator.free(json_z);

    var edge_types_z = global_allocator.alloc([:0]u8, ctx_res.edges.len) catch return .err_out_of_memory;
    var initialized: usize = 0;
    errdefer {
        for (edge_types_z[0..initialized]) |et| global_allocator.free(et);
        global_allocator.free(edge_types_z);
    }
    for (ctx_res.edges, 0..) |e, idx| {
        edge_types_z[idx] = global_allocator.dupeZ(u8, e.edge_type) catch return .err_out_of_memory;
        initialized += 1;
    }

    const handle = global_allocator.create(ContextResultHandle) catch return .err_out_of_memory;
    handle.* = .{
        .header = HandleHeader.init(.context_result),
        .result = ctx_res,
        .edge_types_z = edge_types_z,
        .text_z = text_z,
        .json_z = json_z,
    };
    const reg = registerHandle(ContextResultHandle, handle);
    if (reg != .ok) {
        global_allocator.destroy(handle);
        return reg;
    }
    result_out.* = toOpaque(lattice_context_result, handle);
    return .ok;
}

pub export fn lattice_retrieve_context_v3(
    db: ?*lattice_database,
    options: ?*const lattice_context_options_v3,
    result_out: ?*?*lattice_context_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const opts = options orelse return .err_invalid_arg;
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    return runRetrieveContextV3Locked(db_handle.db, null, opts, out);
}

pub export fn lattice_retrieve_context_txn_v3(
    txn: ?*lattice_txn,
    options: ?*const lattice_context_options_v3,
    result_out: ?*?*lattice_context_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const opts = options orelse return .err_invalid_arg;
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active != .ok) return active;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    return runRetrieveContextV3Locked(txn_handle.db_handle.db, txn_ptr, opts, out);
}

fn runRetrieveContextV4Locked(
    db: *Database,
    txn: ?*Transaction,
    opts_c: *const lattice_context_options_v4,
    result_out: *?*lattice_context_result,
) lattice_error {
    if (opts_c.struct_size != 0) {
        if (opts_c.struct_size == @sizeOf(lattice_context_options_v2)) {
            return runRetrieveContextV2Locked(db, txn, @ptrCast(@alignCast(opts_c)), result_out);
        }
        if (opts_c.struct_size == @sizeOf(lattice_context_options_v3)) {
            return runRetrieveContextV3Locked(db, txn, @ptrCast(@alignCast(opts_c)), result_out);
        }
        if (opts_c.struct_size < @sizeOf(lattice_context_options_v4)) {
            return .err_invalid_arg;
        }
    }
    if (opts_c.query_text_len > 0 and opts_c.query_text == null) return .err_invalid_arg;
    if (opts_c.query_vector_dims > 0 and opts_c.query_vector == null) return .err_invalid_arg;
    if (opts_c.seed_count > 0 and opts_c.seed_node_ids == null) return .err_invalid_arg;

    const query_text: ?[]const u8 = if (opts_c.query_text != null and opts_c.query_text_len > 0)
        opts_c.query_text[0..opts_c.query_text_len]
    else if (opts_c.query_text != null)
        cStrToSlice(opts_c.query_text)
    else
        null;

    const optNonEmpty = struct {
        fn get(raw: [*c]const u8) ?[]const u8 {
            const s = cStrToSlice(raw) orelse return null;
            return if (s.len > 0) s else null;
        }
    }.get;

    const query_vec: ?[]const f32 = if (opts_c.query_vector != null and opts_c.query_vector_dims > 0)
        opts_c.query_vector[0..opts_c.query_vector_dims]
    else
        null;

    const seeds_slice: []const lattice_node_id = if (opts_c.seed_node_ids != null and opts_c.seed_count > 0)
        opts_c.seed_node_ids[0..opts_c.seed_count]
    else
        &.{};

    const filter_prop = optNonEmpty(opts_c.filter_property);
    var filter_ro: ?ReadOnlyZigValue = null;
    defer if (filter_ro) |ro| {
        if (ro.owns_heap) {
            var cleanup = ro.value;
            cleanup.deinit(global_allocator);
        }
    };
    if (filter_prop != null) {
        filter_ro = cValueToReadOnlyZigValue(&opts_c.filter_value, global_allocator) catch |err| {
            return mapValueConversionError(err);
        };
    }

    var ctx_res = context_mod.retrieveContextInTxn(global_allocator, db, txn, .{
        .query_text = query_text,
        .fts_label = optNonEmpty(opts_c.fts_label),
        .fts_property = optNonEmpty(opts_c.fts_property),
        .query_vector = query_vec,
        .vector_label = optNonEmpty(opts_c.vector_label),
        .vector_property = optNonEmpty(opts_c.vector_property),
        .use_hash_embed = opts_c.use_hash_embed,
        .use_local_embed = opts_c.use_local_embed,
        .embed_model = optNonEmpty(opts_c.embed_model),
        .use_local_rerank = opts_c.use_local_rerank,
        .rerank_model = optNonEmpty(opts_c.rerank_model),
        .rerank_property = optNonEmpty(opts_c.rerank_property),
        .seed_node_ids = seeds_slice,
        .damping = if (opts_c.damping == 0.0) 0.85 else opts_c.damping,
        .epsilon = if (opts_c.epsilon == 0.0) 1e-4 else opts_c.epsilon,
        .max_hops = if (opts_c.max_hops == 0) 2 else opts_c.max_hops,
        .max_nodes = if (opts_c.max_nodes == 0) 25 else opts_c.max_nodes,
        .max_tokens = if (opts_c.max_tokens == 0) 2000 else opts_c.max_tokens,
        .penalize_hubs = opts_c.penalize_hubs,
        .active_only = opts_c.active_only,
        .as_of_ms = if (opts_c.has_as_of_ms) opts_c.as_of_ms else null,
        .recency_half_life_ms = opts_c.recency_half_life_ms,
        .reference_time_ms = if (opts_c.has_reference_time_ms) opts_c.reference_time_ms else null,
        .recency_property = optNonEmpty(opts_c.recency_property),
        .importance_property = optNonEmpty(opts_c.importance_property),
        .importance_weight = opts_c.importance_weight,
        .window_start_ms = if (opts_c.has_window_start) opts_c.window_start_ms else null,
        .window_end_ms = if (opts_c.has_window_end) opts_c.window_end_ms else null,
        .window_strict = opts_c.window_strict,
        .filter_property = filter_prop,
        .filter_value = if (filter_ro) |ro| ro.value else null,
    }) catch |err| return mapDatabaseError(err);
    errdefer ctx_res.deinit();

    const text_z = global_allocator.dupeZ(u8, ctx_res.rendered_text) catch return .err_out_of_memory;
    errdefer global_allocator.free(text_z);
    const json_z = global_allocator.dupeZ(u8, ctx_res.json) catch return .err_out_of_memory;
    errdefer global_allocator.free(json_z);

    var edge_types_z = global_allocator.alloc([:0]u8, ctx_res.edges.len) catch return .err_out_of_memory;
    var initialized: usize = 0;
    errdefer {
        for (edge_types_z[0..initialized]) |et| global_allocator.free(et);
        global_allocator.free(edge_types_z);
    }
    for (ctx_res.edges, 0..) |e, idx| {
        edge_types_z[idx] = global_allocator.dupeZ(u8, e.edge_type) catch return .err_out_of_memory;
        initialized += 1;
    }

    const handle = global_allocator.create(ContextResultHandle) catch return .err_out_of_memory;
    handle.* = .{
        .header = HandleHeader.init(.context_result),
        .result = ctx_res,
        .edge_types_z = edge_types_z,
        .text_z = text_z,
        .json_z = json_z,
    };
    const reg = registerHandle(ContextResultHandle, handle);
    if (reg != .ok) {
        global_allocator.destroy(handle);
        return reg;
    }
    result_out.* = toOpaque(lattice_context_result, handle);
    return .ok;
}

pub export fn lattice_retrieve_context_v4(
    db: ?*lattice_database,
    options: ?*const lattice_context_options_v4,
    result_out: ?*?*lattice_context_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const opts = options orelse return .err_invalid_arg;
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    return runRetrieveContextV4Locked(db_handle.db, null, opts, out);
}

pub export fn lattice_retrieve_context_txn_v4(
    txn: ?*lattice_txn,
    options: ?*const lattice_context_options_v4,
    result_out: ?*?*lattice_context_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const opts = options orelse return .err_invalid_arg;
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active != .ok) return active;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    return runRetrieveContextV4Locked(txn_handle.db_handle.db, txn_ptr, opts, out);
}

pub export fn lattice_resolve_entity(
    txn: ?*lattice_txn,
    options: ?*const lattice_resolve_entity_options,
    result_out: ?*lattice_resolve_entity_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = .{};
    const opts = options orelse return .err_invalid_arg;
    if (opts.struct_size != 0 and opts.struct_size < @sizeOf(lattice_resolve_entity_options)) {
        return .err_invalid_arg;
    }

    const label = cStrToSlice(opts.label) orelse return .err_invalid_arg;
    if (label.len == 0) return .err_invalid_arg;
    if (opts.name == null) return .err_invalid_arg;
    const name: []const u8 = if (opts.name_len > 0)
        opts.name[0..opts.name_len]
    else
        (cStrToSlice(opts.name) orelse return .err_invalid_arg);
    if (name.len == 0) return .err_invalid_arg;

    const name_prop: []const u8 = if (cStrToSlice(opts.name_property)) |s|
        (if (s.len > 0) s else "name")
    else
        "name";

    const aliases_prop: ?[]const u8 = if (opts.aliases_property != null) blk: {
        const s = cStrToSlice(opts.aliases_property) orelse break :blk null;
        break :blk if (s.len > 0) s else null;
    } else "aliases";

    const vector_prop: ?[]const u8 = if (cStrToSlice(opts.vector_property)) |s|
        (if (s.len > 0) s else null)
    else
        null;

    if (opts.query_vector_dims > 0 and opts.query_vector == null) return .err_invalid_arg;
    const query_vec: ?[]const f32 = if (opts.query_vector != null and opts.query_vector_dims > 0)
        opts.query_vector[0..opts.query_vector_dims]
    else
        null;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const may_mutate = txn_handle.txn.mode == .read_write and (opts.create_if_missing or opts.record_alias);
    var lock_mode: DbLockMode = undefined;
    if (may_mutate) {
        const active = lockActiveTxnDb(txn_handle);
        if (active != .ok) return active;
        lock_mode = .exclusive;
    } else {
        if (opts.create_if_missing and txn_handle.txn.mode == .read_only) {
            return .err_read_only;
        }
        const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
        if (active != .ok) return active;
    }
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    const max_edits: u32 = if (opts.disable_fuzzy)
        0
    else if (opts.max_edit_distance == 0)
        2
    else
        opts.max_edit_distance;

    const res = entity_resolution_mod.resolveEntityInTxn(global_allocator, txn_handle.db_handle.db, txn_ptr, .{
        .label = label,
        .name = name,
        .name_property = name_prop,
        .aliases_property = aliases_prop,
        .vector_property = vector_prop,
        .query_vector = query_vec,
        .max_edit_distance = max_edits,
        .max_vector_distance = if (opts.max_vector_distance <= 0.0) 0.15 else opts.max_vector_distance,
        .use_hash_embed = opts.use_hash_embed,
        .create_if_missing = opts.create_if_missing,
        .record_alias = opts.record_alias and txn_handle.txn.mode == .read_write,
    }) catch |err| return mapDatabaseError(err);

    out.* = .{
        .found = res.found,
        .created = res.created,
        .node_id = res.node_id,
        .match_kind = switch (res.match_kind) {
            .none => .none,
            .exact => .exact,
            .alias => .alias,
            .fuzzy => .fuzzy,
            .semantic => .semantic,
            .created => .created,
        },
        .confidence = res.confidence,
    };
    return .ok;
}

pub export fn lattice_index_directory(
    db: ?*lattice_database,
    dir_path: [*c]const u8,
    options: ?*const lattice_index_options,
    stats_out: ?*lattice_index_stats,
) lattice_error {
    if (stats_out) |out| out.* = .{};
    const root_dir = cStrToSlice(dir_path) orelse return .err_invalid_arg;
    if (root_dir.len == 0) return .err_invalid_arg;

    var zig_opts: indexer_mod.IndexOptions = .{};
    if (options) |opts| {
        if (opts.struct_size != 0 and opts.struct_size < @sizeOf(lattice_index_options)) {
            return .err_invalid_arg;
        }
        if (opts.max_file_bytes > 0) zig_opts.max_file_bytes = opts.max_file_bytes;
        if (opts.chunk_max_chars > 0) zig_opts.chunk_max_chars = opts.chunk_max_chars;
        if (opts.hash_embed_dims > 0) zig_opts.hash_embed_dims = opts.hash_embed_dims;
        zig_opts.prune_deleted = !opts.disable_prune_deleted;
        zig_opts.respect_gitignore = !opts.disable_gitignore;
        zig_opts.use_hash_embed = opts.use_hash_embed;
        zig_opts.use_local_embed = opts.use_local_embed;
        if (cStrToSlice(opts.embed_model)) |m| {
            if (m.len > 0) zig_opts.embed_model = m;
        }
    }

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const stats = db_handle.db.indexDirectory(global_allocator, root_dir, zig_opts) catch |err| {
        return mapDatabaseError(err);
    };
    if (stats_out) |out| {
        out.* = .{
            .files_scanned = stats.files_scanned,
            .files_added = stats.files_added,
            .files_updated = stats.files_updated,
            .files_unchanged = stats.files_unchanged,
            .files_deleted = stats.files_deleted,
            .files_skipped = stats.files_skipped,
            .sections_created = stats.sections_created,
            .symbols_created = stats.symbols_created,
            .links_created = stats.links_created,
            .embeddings_computed = stats.embeddings_computed,
            .duration_ns = stats.duration_ns,
        };
    }
    return .ok;
}

pub const lattice_hierarchy_options = extern struct {
    struct_size: usize = @sizeOf(lattice_hierarchy_options),
    levels: u8 = 0,
    base_resolution: f64 = 0.0,
    resolution_scale: f64 = 0.0,
    label: [*c]const u8 = null,
    relationship_type: [*c]const u8 = null,
    summary_max_entities: u32 = 0,
    disable_incremental: bool = false,
};

pub const lattice_hierarchy_stats = extern struct {
    levels_built: u32 = 0,
    communities_created: u32 = 0,
    communities_updated: u32 = 0,
    communities_unchanged: u32 = 0,
    communities_removed: u32 = 0,
    modularity: f64 = 0.0,
};

pub export fn lattice_refresh_hierarchy(
    db: ?*lattice_database,
    options: ?*const lattice_hierarchy_options,
    stats_out: ?*lattice_hierarchy_stats,
) lattice_error {
    if (stats_out) |out| out.* = .{};

    var zig_opts: community_hierarchy_mod.HierarchyOptions = .{};
    if (options) |opts| {
        if (opts.struct_size != 0 and opts.struct_size < @sizeOf(lattice_hierarchy_options)) {
            return .err_invalid_arg;
        }
        if (opts.levels != 0) zig_opts.levels = opts.levels;
        if (opts.base_resolution != 0.0) zig_opts.base_resolution = opts.base_resolution;
        if (opts.resolution_scale != 0.0) zig_opts.resolution_scale = opts.resolution_scale;
        if (cStrToSlice(opts.label)) |lbl| {
            if (lbl.len > 0) zig_opts.label = lbl;
        }
        if (cStrToSlice(opts.relationship_type)) |rel| {
            if (rel.len > 0) zig_opts.relationship_type = rel;
        }
        if (opts.summary_max_entities > 0) zig_opts.summary_max_entities = opts.summary_max_entities;
        zig_opts.incremental = !opts.disable_incremental;
    }

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const stats = community_hierarchy_mod.refreshHierarchy(global_allocator, db_handle.db, zig_opts) catch |err| {
        return mapDatabaseError(err);
    };
    if (stats_out) |out| {
        out.* = .{
            .levels_built = stats.levels_built,
            .communities_created = stats.communities_created,
            .communities_updated = stats.communities_updated,
            .communities_unchanged = stats.communities_unchanged,
            .communities_removed = stats.communities_removed,
            .modularity = stats.modularity,
        };
    }
    return .ok;
}

pub export fn lattice_set_community_summary(
    db: ?*lattice_database,
    community_node_id: lattice_node_id,
    summary: [*c]const u8,
    summary_len: usize,
) lattice_error {
    if (summary_len > 0 and summary == null) return .err_invalid_arg;
    const summary_slice: []const u8 = if (summary_len > 0) summary[0..summary_len] else "";

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    community_hierarchy_mod.setCommunitySummary(db_handle.db, null, community_node_id, summary_slice) catch |err| {
        return mapDatabaseError(err);
    };
    return .ok;
}

pub export fn lattice_set_community_summary_txn(
    txn: ?*lattice_txn,
    community_node_id: lattice_node_id,
    summary: [*c]const u8,
    summary_len: usize,
) lattice_error {
    if (summary_len > 0 and summary == null) return .err_invalid_arg;
    const summary_slice: []const u8 = if (summary_len > 0) summary[0..summary_len] else "";

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const active = lockActiveTxnDb(txn_handle);
    if (active != .ok) return active;
    defer unlockTxnDb(txn_handle);

    if (txn_handle.txn.mode == .read_only) return .err_read_only;
    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;

    community_hierarchy_mod.setCommunitySummary(
        txn_handle.db_handle.db,
        txn_ptr,
        community_node_id,
        summary_slice,
    ) catch |err| {
        return mapDatabaseError(err);
    };
    return .ok;
}

pub const lattice_snapshot_delta_info = extern struct {
    is_encrypted: bool = false,
    is_bootstrap: bool = false,
    header_size: u32 = 0,
    block_size: u32 = 0,
    base_blocks: u32 = 0,
    target_blocks: u32 = 0,
    changed_blocks: u32 = 0,
    unchanged_blocks: u32 = 0,
    db_id: [16]u8 = [_]u8{0} ** 16,
    delta_bytes: u64 = 0,
    target_file_bytes: u64 = 0,
    expected_target_crc32c: u32 = 0,
    delta_crc32c: u32 = 0,
    savings_ratio: f64 = 0.0,
};

fn mapSnapshotError(err: snapshot_delta_mod.SnapshotError) lattice_error {
    return switch (err) {
        snapshot_delta_mod.SnapshotError.InvalidDatabase,
        snapshot_delta_mod.SnapshotError.InvalidManifest,
        snapshot_delta_mod.SnapshotError.InvalidDelta,
        snapshot_delta_mod.SnapshotError.CorruptDeltaPayload,
        => .err_corruption,
        snapshot_delta_mod.SnapshotError.ChecksumMismatch => .err_checksum,
        snapshot_delta_mod.SnapshotError.DatabaseIdentityMismatch,
        snapshot_delta_mod.SnapshotError.TruncatedBaseFile,
        snapshot_delta_mod.SnapshotError.BaseSizeMismatch,
        snapshot_delta_mod.SnapshotError.MissingBaseFile,
        => .err_invalid_arg,
        snapshot_delta_mod.SnapshotError.TransactionConflict => .err_lock_timeout,
        snapshot_delta_mod.SnapshotError.FileNotFound => .err_not_found,
        snapshot_delta_mod.SnapshotError.PermissionDenied => .err_read_only,
        snapshot_delta_mod.SnapshotError.IoError => .err_io,
        snapshot_delta_mod.SnapshotError.OutOfMemory => .err_out_of_memory,
    };
}

pub export fn lattice_database_snapshot_manifest(
    db: ?*lattice_database,
    manifest_out: ?*?[*]u8,
    manifest_len_out: ?*usize,
) lattice_error {
    const out_bytes = manifest_out orelse return .err_invalid_arg;
    const out_len = manifest_len_out orelse return .err_invalid_arg;
    out_bytes.* = null;
    out_len.* = 0;

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const manifest = snapshot_delta_mod.exportDatabaseManifest(global_allocator, db_handle.db) catch |err| {
        return mapSnapshotError(err);
    };
    out_bytes.* = manifest.ptr;
    out_len.* = manifest.len;
    return .ok;
}

pub export fn lattice_database_snapshot_diff(
    db: ?*lattice_database,
    base_manifest: [*c]const u8,
    base_manifest_len: usize,
    delta_out: ?*?[*]u8,
    delta_len_out: ?*usize,
) lattice_error {
    const out_bytes = delta_out orelse return .err_invalid_arg;
    const out_len = delta_len_out orelse return .err_invalid_arg;
    out_bytes.* = null;
    out_len.* = 0;
    if (base_manifest_len > 0 and base_manifest == null) return .err_invalid_arg;

    const base_opt: ?[]const u8 = if (base_manifest != null and base_manifest_len > 0)
        base_manifest[0..base_manifest_len]
    else
        null;

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const delta = snapshot_delta_mod.exportDatabaseDelta(global_allocator, db_handle.db, base_opt) catch |err| {
        return mapSnapshotError(err);
    };
    out_bytes.* = delta.ptr;
    out_len.* = delta.len;
    return .ok;
}

pub export fn lattice_snapshot_manifest_bytes(
    db_bytes: [*c]const u8,
    db_len: usize,
    manifest_out: ?*?[*]u8,
    manifest_len_out: ?*usize,
) lattice_error {
    const out_bytes = manifest_out orelse return .err_invalid_arg;
    const out_len = manifest_len_out orelse return .err_invalid_arg;
    out_bytes.* = null;
    out_len.* = 0;
    if (db_bytes == null or db_len == 0) return .err_invalid_arg;

    const manifest = snapshot_delta_mod.createManifestFromBytes(global_allocator, db_bytes[0..db_len]) catch |err| {
        return mapSnapshotError(err);
    };
    out_bytes.* = manifest.ptr;
    out_len.* = manifest.len;
    return .ok;
}

pub export fn lattice_snapshot_diff_bytes(
    base_manifest: [*c]const u8,
    base_manifest_len: usize,
    target_bytes: [*c]const u8,
    target_len: usize,
    delta_out: ?*?[*]u8,
    delta_len_out: ?*usize,
) lattice_error {
    const out_bytes = delta_out orelse return .err_invalid_arg;
    const out_len = delta_len_out orelse return .err_invalid_arg;
    out_bytes.* = null;
    out_len.* = 0;
    if (base_manifest_len > 0 and base_manifest == null) return .err_invalid_arg;
    if (target_bytes == null or target_len == 0) return .err_invalid_arg;

    const base_opt: ?[]const u8 = if (base_manifest != null and base_manifest_len > 0)
        base_manifest[0..base_manifest_len]
    else
        null;

    const delta = snapshot_delta_mod.computeDeltaFromBytes(global_allocator, base_opt, target_bytes[0..target_len]) catch |err| {
        return mapSnapshotError(err);
    };
    out_bytes.* = delta.ptr;
    out_len.* = delta.len;
    return .ok;
}

pub export fn lattice_snapshot_apply_bytes(
    base_bytes: [*c]const u8,
    base_len: usize,
    delta_bytes: [*c]const u8,
    delta_len: usize,
    target_out: ?*?[*]u8,
    target_len_out: ?*usize,
) lattice_error {
    const out_bytes = target_out orelse return .err_invalid_arg;
    const out_len = target_len_out orelse return .err_invalid_arg;
    out_bytes.* = null;
    out_len.* = 0;
    if (base_len > 0 and base_bytes == null) return .err_invalid_arg;
    if (delta_bytes == null or delta_len == 0) return .err_invalid_arg;

    const base_slice: []const u8 = if (base_bytes != null and base_len > 0)
        base_bytes[0..base_len]
    else
        &.{};

    const patched = snapshot_delta_mod.applyDeltaToBytes(global_allocator, base_slice, delta_bytes[0..delta_len]) catch |err| {
        return mapSnapshotError(err);
    };
    out_bytes.* = patched.ptr;
    out_len.* = patched.len;
    return .ok;
}

pub export fn lattice_snapshot_inspect_delta(
    delta_bytes: [*c]const u8,
    delta_len: usize,
    info_out: ?*lattice_snapshot_delta_info,
) lattice_error {
    const out = info_out orelse return .err_invalid_arg;
    out.* = .{};
    if (delta_bytes == null or delta_len == 0) return .err_invalid_arg;

    const info = snapshot_delta_mod.inspectDelta(delta_bytes[0..delta_len]) catch |err| {
        return mapSnapshotError(err);
    };
    out.* = .{
        .is_encrypted = info.is_encrypted,
        .is_bootstrap = info.is_bootstrap,
        .header_size = info.header_size,
        .block_size = info.block_size,
        .base_blocks = info.base_blocks,
        .target_blocks = info.target_blocks,
        .changed_blocks = info.changed_blocks,
        .unchanged_blocks = info.unchanged_blocks,
        .db_id = info.db_id,
        .delta_bytes = info.delta_bytes,
        .target_file_bytes = info.target_file_bytes,
        .expected_target_crc32c = info.expected_target_crc32c,
        .delta_crc32c = info.delta_crc32c,
        .savings_ratio = info.savings_ratio,
    };
    return .ok;
}

pub export fn lattice_retrieve_context(
    db: ?*lattice_database,
    options: ?*const lattice_context_options,
    result_out: ?*?*lattice_context_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const opts = options orelse return .err_invalid_arg;
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    return runRetrieveContextLocked(db_handle.db, null, opts, out);
}

pub export fn lattice_retrieve_context_txn(
    txn: ?*lattice_txn,
    options: ?*const lattice_context_options,
    result_out: ?*?*lattice_context_result,
) lattice_error {
    const out = result_out orelse return .err_invalid_arg;
    out.* = null;
    const opts = options orelse return .err_invalid_arg;
    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    var lock_mode: DbLockMode = undefined;
    const active = lockActiveTxnDbRead(txn_handle, &lock_mode);
    if (active != .ok) return active;
    defer unlockDb(txn_handle.db_handle, lock_mode);

    const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
    return runRetrieveContextLocked(txn_handle.db_handle.db, txn_ptr, opts, out);
}

pub export fn lattice_context_result_node_count(result: ?*lattice_context_result) u32 {
    const handle = toHandle(ContextResultHandle, result) orelse return 0;
    return @intCast(handle.result.nodes.len);
}

pub export fn lattice_context_result_get_node(
    result: ?*lattice_context_result,
    index: u32,
    node_id_out: ?*lattice_node_id,
    score_out: ?*f64,
    hop_out: ?*u16,
    is_seed_out: ?*bool,
) lattice_error {
    const handle = toHandle(ContextResultHandle, result) orelse return .err_invalid_arg;
    if (index >= handle.result.nodes.len) return .err_invalid_arg;
    const item = handle.result.nodes[index];
    if (node_id_out) |p| p.* = item.node_id;
    if (score_out) |p| p.* = item.score;
    if (hop_out) |p| p.* = item.hop;
    if (is_seed_out) |p| p.* = item.is_seed;
    return .ok;
}

pub export fn lattice_context_result_edge_count(result: ?*lattice_context_result) u32 {
    const handle = toHandle(ContextResultHandle, result) orelse return 0;
    return @intCast(handle.result.edges.len);
}

pub export fn lattice_context_result_get_edge(
    result: ?*lattice_context_result,
    index: u32,
    edge_id_out: ?*lattice_edge_id,
    source_out: ?*lattice_node_id,
    target_out: ?*lattice_node_id,
    edge_type_out: ?*[*c]const u8,
    edge_type_len_out: ?*u32,
) lattice_error {
    const handle = toHandle(ContextResultHandle, result) orelse return .err_invalid_arg;
    if (index >= handle.result.edges.len) return .err_invalid_arg;
    const item = handle.result.edges[index];
    const et_z = handle.edge_types_z[index];
    if (edge_id_out) |p| p.* = item.id;
    if (source_out) |p| p.* = item.source;
    if (target_out) |p| p.* = item.target;
    if (edge_type_out) |p| p.* = et_z.ptr;
    if (edge_type_len_out) |p| p.* = @intCast(et_z.len);
    return .ok;
}

pub export fn lattice_context_result_text(
    result: ?*lattice_context_result,
    text_out: ?*[*c]const u8,
    len_out: ?*usize,
) lattice_error {
    const handle = toHandle(ContextResultHandle, result) orelse return .err_invalid_arg;
    if (text_out) |p| p.* = handle.text_z.ptr;
    if (len_out) |p| p.* = handle.text_z.len;
    return .ok;
}

pub export fn lattice_context_result_json(
    result: ?*lattice_context_result,
    json_out: ?*[*c]const u8,
    len_out: ?*usize,
) lattice_error {
    const handle = toHandle(ContextResultHandle, result) orelse return .err_invalid_arg;
    if (json_out) |p| p.* = handle.json_z.ptr;
    if (len_out) |p| p.* = handle.json_z.len;
    return .ok;
}

pub export fn lattice_context_result_stats(
    result: ?*lattice_context_result,
    estimated_tokens_out: ?*u32,
    truncated_out: ?*bool,
) lattice_error {
    const handle = toHandle(ContextResultHandle, result) orelse return .err_invalid_arg;
    if (estimated_tokens_out) |p| p.* = handle.result.estimated_tokens;
    if (truncated_out) |p| p.* = handle.result.truncated;
    return .ok;
}

pub export fn lattice_context_result_free(result: ?*lattice_context_result) void {
    const handle = takeHandle(ContextResultHandle, result) orelse return;
    handle.deinit();
    global_allocator.destroy(handle);
}

// ============================================================================
// Utility Functions
// ============================================================================

// ============================================================================
// Query Cache Operations
// ============================================================================

/// Clear the query cache
pub export fn lattice_query_cache_clear(db: ?*lattice_database) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    db_handle.db.clearQueryCache();
    return .ok;
}

/// Get query cache statistics
pub export fn lattice_query_cache_stats(
    db: ?*lattice_database,
    entries_out: ?*u32,
    hits_out: ?*u64,
    misses_out: ?*u64,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const stats = db_handle.db.queryCacheStats();

    if (entries_out) |p| p.* = stats.entries;
    if (hits_out) |p| p.* = stats.hits;
    if (misses_out) |p| p.* = stats.misses;

    return .ok;
}

// ============================================================================
// Engine Observability, Prometheus Export & Slow-Query Flight Recorder
// ============================================================================

pub export fn lattice_database_metrics_json(
    db: ?*lattice_database,
    json_out: ?*[*c]u8,
    len_out: ?*usize,
) lattice_error {
    const out = json_out orelse return .err_invalid_arg;
    out.* = null;
    if (len_out) |l| l.* = 0;

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const raw_json = db_handle.db.formatMetricsJson(global_allocator) catch |err| {
        return mapDatabaseError(err);
    };
    defer global_allocator.free(raw_json);

    const owned_z = global_allocator.dupeZ(u8, raw_json) catch return .err_out_of_memory;
    out.* = owned_z.ptr;
    if (len_out) |l| l.* = owned_z.len;
    return .ok;
}

pub export fn lattice_database_metrics_prometheus(
    db: ?*lattice_database,
    text_out: ?*[*c]u8,
    len_out: ?*usize,
) lattice_error {
    const out = text_out orelse return .err_invalid_arg;
    out.* = null;
    if (len_out) |l| l.* = 0;

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const raw_prom = db_handle.db.formatMetricsPrometheus(global_allocator) catch |err| {
        return mapDatabaseError(err);
    };
    defer global_allocator.free(raw_prom);

    const owned_z = global_allocator.dupeZ(u8, raw_prom) catch return .err_out_of_memory;
    out.* = owned_z.ptr;
    if (len_out) |l| l.* = owned_z.len;
    return .ok;
}

pub export fn lattice_database_metrics_reset(db: ?*lattice_database) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    db_handle.db.resetMetrics();
    return .ok;
}

pub export fn lattice_database_set_slow_query_threshold_us(
    db: ?*lattice_database,
    threshold_us: u64,
) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    db_handle.db.setSlowQueryThresholdUs(threshold_us);
    return .ok;
}

pub export fn lattice_database_clear_slow_queries(db: ?*lattice_database) lattice_error {
    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);

    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    db_handle.db.clearSlowQueries();
    return .ok;
}

// ============================================================================
// Utility Functions
// ============================================================================

/// Get version string
pub export fn lattice_version() [*c]const u8 {
    return "0.25.0";
}

/// Get error message for error code
pub export fn lattice_error_message(code: lattice_error) [*c]const u8 {
    const known = checkedEnum(lattice_error, &code) orelse return "Unknown error";
    return switch (known) {
        .ok => "Success",
        .err => "Generic error",
        .err_io => "I/O error",
        .err_corruption => "Database corruption detected",
        .err_not_found => "Not found",
        .err_already_exists => "Already exists",
        .err_invalid_arg => "Invalid argument",
        .err_txn_aborted => "Transaction aborted",
        .err_lock_timeout => "Lock timeout",
        .err_read_only => "Database is read-only",
        .err_full => "Database or buffer pool full",
        .err_version_mismatch => "Database was written by a newer LatticeDB in a format this version cannot read",
        .err_checksum => "Checksum error",
        .err_out_of_memory => "Out of memory",
        .err_unsupported => "Unsupported operation or value type",
        .err_value_too_large => "Value too large for database page size",
        .err_database_locked => "Database is open in another process",
        .err_has_relationships => "Node still has relationships; delete them first or detach-delete the node",
        .err_config_mismatch => "Open options contradict the vector index configuration stored in the database",
        .err_needs_newer_writer => "Database needs a newer LatticeDB to write it; open it read-only",
    };
}

// ============================================================================
// Embedding Operations
// ============================================================================

/// Embedding API format for C API
pub const lattice_embedding_api_format = enum(c_int) {
    ollama = 0,
    openai = 1,
};

/// Embedding client configuration for C API
pub const lattice_embedding_config = extern struct {
    endpoint: [*c]const u8,
    model: [*c]const u8,
    api_format: lattice_embedding_api_format,
    api_key: [*c]const u8,
    timeout_ms: u32,
};

/// Generate a hash embedding (built-in, no external service).
/// Caller must free the returned vector with lattice_hash_embed_free().
pub export fn lattice_hash_embed(
    text: [*c]const u8,
    text_len: usize,
    dimensions: u16,
    vector_out: *?[*]f32,
    dims_out: *u32,
) lattice_error {
    vector_out.* = null;
    dims_out.* = 0;

    if (text == null or text_len == 0) return .err_invalid_arg;
    if (!isValidEmbeddingDimensions(dimensions)) return .err_invalid_arg;

    const text_slice = text[0..text_len];

    const vector = hash_embed_mod.hashEmbed(global_allocator, text_slice, .{
        .dimensions = dimensions,
    }) catch |err| {
        return switch (err) {
            hash_embed_mod.HashEmbedError.OutOfMemory => .err_out_of_memory,
            hash_embed_mod.HashEmbedError.EmptyInput => .err_invalid_arg,
            hash_embed_mod.HashEmbedError.InvalidDimensions => .err_invalid_arg,
        };
    };

    vector_out.* = vector.ptr;
    dims_out.* = @intCast(vector.len);
    return .ok;
}

/// Free a vector returned by lattice_hash_embed, lattice_local_embed, or lattice_embedding_client_embed.
pub export fn lattice_hash_embed_free(
    vector_ptr: ?[*]f32,
    dimensions: u32,
) void {
    if (vector_ptr) |ptr| {
        if (dimensions > 0) {
            global_allocator.free(ptr[0..dimensions]);
        }
    }
}

fn mapModelRegistryError(err: model_registry_mod.RegistryError) lattice_error {
    return switch (err) {
        error.OutOfMemory => .err_out_of_memory,
        error.ModelNotFound => .err_not_found,
        error.ChecksumMismatch => .err_checksum,
        error.UnsupportedTensorType,
        error.UnsupportedArchitecture,
        => .err_unsupported,
        error.DownloadFailed,
        error.CacheDirUnavailable,
        error.FileOpenFailed,
        error.ExecutionFailed,
        => .err_io,
        error.InvalidModelSpec,
        error.InvalidMagic,
        error.UnexpectedEof,
        error.UnsupportedVersion,
        error.InvalidValueType,
        error.MissingMetadata,
        error.MissingTensor,
        error.InvalidTensorShape,
        => .err_invalid_arg,
    };
}

/// Generate a neural embedding locally using LatticeDB's native GGUF BERT engine.
/// Caller must free `*vector_out` with `lattice_hash_embed_free(*vector_out, *dims_out)`.
pub export fn lattice_local_embed(
    text: [*c]const u8,
    text_len: usize,
    model: [*c]const u8,
    vector_out: ?*?[*]f32,
    dims_out: ?*u32,
) lattice_error {
    const v_out = vector_out orelse return .err_invalid_arg;
    const d_out = dims_out orelse return .err_invalid_arg;
    v_out.* = null;
    d_out.* = 0;

    if (text == null and text_len > 0) return .err_invalid_arg;
    const text_slice: []const u8 = if (text_len > 0)
        text[0..text_len]
    else if (text != null)
        (cStrToSlice(text) orelse "")
    else
        "";

    const model_opt: ?[]const u8 = cStrToSlice(model);
    const vec = model_registry_mod.embedTextGlobal(global_allocator, text_slice, model_opt) catch |err| {
        return mapModelRegistryError(err);
    };

    v_out.* = vec.ptr;
    d_out.* = @intCast(vec.len);
    return .ok;
}

/// Generate a batch of neural embeddings locally into a flat `[count * dims]` buffer.
/// Caller must free `*vectors_flat_out` with `lattice_hash_embed_free(*vectors_flat_out, count * dims)`.
pub export fn lattice_local_embed_batch(
    texts: ?[*]const [*c]const u8,
    text_lens: ?[*]const usize,
    count: usize,
    model: [*c]const u8,
    vectors_flat_out: ?*?[*]f32,
    dims_out: ?*u32,
) lattice_error {
    const v_out = vectors_flat_out orelse return .err_invalid_arg;
    const d_out = dims_out orelse return .err_invalid_arg;
    v_out.* = null;
    d_out.* = 0;

    const model_opt: ?[]const u8 = cStrToSlice(model);
    if (count == 0) {
        const acquired = model_registry_mod.acquireGlobalEngine(model_opt) catch |err| {
            return mapModelRegistryError(err);
        };
        d_out.* = acquired.engine.dimensions();
        return .ok;
    }

    const raw_texts = texts orelse return .err_invalid_arg;
    const slices = global_allocator.alloc([]const u8, count) catch return .err_out_of_memory;
    defer global_allocator.free(slices);

    for (0..count) |i| {
        const ptr = raw_texts[i];
        if (text_lens) |lens| {
            const l = lens[i];
            if (l > 0 and ptr == null) return .err_invalid_arg;
            slices[i] = if (l == 0) "" else ptr[0..l];
        } else {
            slices[i] = cStrToSlice(ptr) orelse "";
        }
    }

    const res = model_registry_mod.embedBatchGlobal(global_allocator, slices, model_opt) catch |err| {
        return mapModelRegistryError(err);
    };

    v_out.* = res.vectors.ptr;
    d_out.* = res.dimensions;
    return .ok;
}

/// Score `count` candidate documents against `query` in [0.0, 1.0] into caller-supplied
/// `scores_out[0..count]` using LatticeDB's native GGUF cross-encoder engine (with
/// automatic bi-encoder cosine fallback when `model` is a bi-encoder GGUF).
pub export fn lattice_local_rerank(
    query: [*c]const u8,
    query_len: usize,
    docs: ?[*]const [*c]const u8,
    doc_lens: ?[*]const usize,
    count: usize,
    model: [*c]const u8,
    scores_out: ?[*]f32,
) lattice_error {
    if (query == null and query_len > 0) return .err_invalid_arg;
    const query_slice: []const u8 = if (query_len > 0)
        query[0..query_len]
    else if (query != null)
        (cStrToSlice(query) orelse "")
    else
        "";

    const model_opt: ?[]const u8 = cStrToSlice(model);
    if (count == 0) {
        _ = model_registry_mod.acquireGlobalRerankEngine(model_opt) catch |err| {
            return mapModelRegistryError(err);
        };
        return .ok;
    }

    const raw_docs = docs orelse return .err_invalid_arg;
    const out_ptr = scores_out orelse return .err_invalid_arg;
    const slices = global_allocator.alloc([]const u8, count) catch return .err_out_of_memory;
    defer global_allocator.free(slices);

    for (0..count) |i| {
        const ptr = raw_docs[i];
        if (doc_lens) |lens| {
            const l = lens[i];
            if (l > 0 and ptr == null) return .err_invalid_arg;
            slices[i] = if (l == 0) "" else ptr[0..l];
        } else {
            slices[i] = cStrToSlice(ptr) orelse "";
        }
    }

    model_registry_mod.rerankBatchGlobal(
        global_allocator,
        query_slice,
        slices,
        out_ptr[0..count],
        model_opt,
    ) catch |err| {
        return mapModelRegistryError(err);
    };
    return .ok;
}

/// Inspect or pre-pull a local GGUF embedding model.
pub export fn lattice_local_embed_info(
    model: [*c]const u8,
    pull_if_missing: bool,
    dims_out: ?*u32,
    backend_out: ?*[*c]u8,
    path_out: ?*[*c]u8,
) lattice_error {
    if (dims_out) |d| d.* = 0;
    if (backend_out) |b| b.* = null;
    if (path_out) |p| p.* = null;

    const model_opt: ?[]const u8 = cStrToSlice(model);

    if (pull_if_missing) {
        const acquired = model_registry_mod.acquireGlobalEngine(model_opt) catch |err| {
            return mapModelRegistryError(err);
        };
        if (dims_out) |d| d.* = acquired.engine.dimensions();
        const b_copy: ?[:0]u8 = if (backend_out != null)
            (global_allocator.dupeZ(u8, acquired.engine.backendName()) catch return .err_out_of_memory)
        else
            null;
        errdefer if (b_copy) |s| global_allocator.free(s);

        const p_copy: ?[:0]u8 = if (path_out != null)
            (global_allocator.dupeZ(u8, acquired.resolved_path) catch return .err_out_of_memory)
        else
            null;

        if (backend_out) |b| b.* = b_copy.?.ptr;
        if (path_out) |p| p.* = p_copy.?.ptr;
        return .ok;
    }

    const resolved = model_registry_mod.resolveModelPath(global_allocator, model_opt, false) catch |err| {
        return mapModelRegistryError(err);
    };
    defer global_allocator.free(resolved);

    const acquired = model_registry_mod.acquireGlobalEngine(resolved) catch |err| {
        return mapModelRegistryError(err);
    };
    if (dims_out) |d| d.* = acquired.engine.dimensions();

    const default_backend = if (apple_accel_mod.metalAvailable())
        "apple_metal_amx"
    else if (apple_accel_mod.is_apple)
        "apple_accelerate_amx"
    else
        "simd_cpu";
    const b_name = acquired.engine.backendName();
    _ = default_backend;

    const b_copy: ?[:0]u8 = if (backend_out != null)
        (global_allocator.dupeZ(u8, b_name) catch return .err_out_of_memory)
    else
        null;
    errdefer if (b_copy) |s| global_allocator.free(s);

    const p_copy: ?[:0]u8 = if (path_out != null)
        (global_allocator.dupeZ(u8, acquired.resolved_path) catch return .err_out_of_memory)
    else
        null;

    if (backend_out) |b| b.* = b_copy.?.ptr;
    if (path_out) |p| p.* = p_copy.?.ptr;
    return .ok;
}

/// Create an HTTP embedding client.
pub export fn lattice_embedding_client_create(
    config: ?*const lattice_embedding_config,
    client_out: *?*lattice_embedding_client,
) lattice_error {
    client_out.* = null;

    const cfg = config orelse return .err_invalid_arg;

    const endpoint = cStrToSlice(cfg.endpoint) orelse return .err_invalid_arg;
    const model = cStrToSlice(cfg.model) orelse return .err_invalid_arg;

    const api_format_c = checkedEnum(lattice_embedding_api_format, &cfg.api_format) orelse return .err_invalid_arg;
    const api_format: embedding_mod.ApiFormat = switch (api_format_c) {
        .ollama => .ollama,
        .openai => .openai,
    };

    const api_key_borrowed: ?[]const u8 = cStrToSlice(cfg.api_key);

    const timeout = if (cfg.timeout_ms == 0) @as(u32, 30_000) else cfg.timeout_ms;

    var config_arena = std.heap.ArenaAllocator.init(global_allocator);
    const owned = config_arena.allocator();
    const endpoint_copy = owned.dupe(u8, endpoint) catch {
        config_arena.deinit();
        return .err_out_of_memory;
    };
    const model_copy = owned.dupe(u8, model) catch {
        config_arena.deinit();
        return .err_out_of_memory;
    };
    const api_key_copy: ?[]const u8 = if (api_key_borrowed) |key| owned.dupe(u8, key) catch {
        config_arena.deinit();
        return .err_out_of_memory;
    } else null;

    const handle = global_allocator.create(EmbeddingClientHandle) catch {
        config_arena.deinit();
        return .err_out_of_memory;
    };
    handle.* = .{
        .header = HandleHeader.init(.embedding_client),
        .client = embedding_mod.EmbeddingClient.init(global_allocator, .{
            .endpoint = endpoint_copy,
            .model = model_copy,
            .api_format = api_format,
            .api_key = api_key_copy,
            .timeout_ms = timeout,
        }),
        .config_arena = config_arena,
    };
    const register_result = registerHandle(EmbeddingClientHandle, handle);
    if (register_result != .ok) {
        handle.client.deinit();
        handle.config_arena.deinit();
        global_allocator.destroy(handle);
        return register_result;
    }

    client_out.* = toOpaque(lattice_embedding_client, handle);
    return .ok;
}

/// Generate an embedding via HTTP.
/// Caller must free the returned vector with lattice_hash_embed_free().
pub export fn lattice_embedding_client_embed(
    client: ?*lattice_embedding_client,
    text: [*c]const u8,
    text_len: usize,
    vector_out: *?[*]f32,
    dims_out: *u32,
) lattice_error {
    vector_out.* = null;
    dims_out.* = 0;

    const handle = toHandle(EmbeddingClientHandle, client) orelse return .err_invalid_arg;

    if (text == null or text_len == 0) return .err_invalid_arg;

    const text_slice = text[0..text_len];

    const vector = handle.client.embed(text_slice) catch |err| {
        return switch (err) {
            embedding_mod.EmbeddingError.ConnectionFailed,
            embedding_mod.EmbeddingError.RequestFailed,
            => .err_io,
            embedding_mod.EmbeddingError.ServerError,
            embedding_mod.EmbeddingError.ParseError,
            embedding_mod.EmbeddingError.InvalidResponse,
            => .err,
            embedding_mod.EmbeddingError.NotConfigured,
            embedding_mod.EmbeddingError.InvalidUri,
            => .err_invalid_arg,
            embedding_mod.EmbeddingError.OutOfMemory => .err_out_of_memory,
        };
    };

    vector_out.* = vector.ptr;
    dims_out.* = @intCast(vector.len);
    return .ok;
}

/// Free an HTTP embedding client.
pub export fn lattice_embedding_client_free(
    client: ?*lattice_embedding_client,
) void {
    const handle = takeHandle(EmbeddingClientHandle, client) orelse return;
    handle.client.deinit();
    handle.config_arena.deinit();
    global_allocator.destroy(handle);
}

/// Execute the embedded LatticeDB CLI directly from `liblattice`.
pub export fn lattice_cli_run(
    argc: c_int,
    argv: ?[*]const ?[*:0]const u8,
) c_int {
    if (argc < 0) return 1;
    const count: usize = @intCast(argc);
    if (count > 0 and argv == null) return 1;

    const slices = global_allocator.alloc([]const u8, count) catch return 1;
    defer global_allocator.free(slices);

    if (argv) |raw_argv| {
        for (0..count) |i| {
            const ptr = raw_argv[i] orelse return 1;
            slices[i] = std.mem.span(ptr);
        }
    }

    if (comptime builtin.os.tag == .wasi) {
        return 1;
    }
    const code = lattice.cli.runArgv(compat.io, global_allocator, slices) catch return 1;
    return @intCast(code);
}

// ============================================================================
// WebAssembly / Edge Linear-Memory & Hydrated JSON Bridge
// ============================================================================

pub export fn lattice_wasm_alloc(len: usize) ?[*]u8 {
    if (len == 0) return null;
    const slice = global_allocator.alloc(u8, len) catch return null;
    return slice.ptr;
}

pub export fn lattice_wasm_free(ptr: ?[*]u8, len: usize) void {
    const p = ptr orelse return;
    if (len == 0) return;
    global_allocator.free(p[0..len]);
}

pub export fn lattice_wasm_open_memory(enable_vector: bool, vector_dims: u16) ?*lattice_database {
    var opts = lattice_open_options{
        .create = true,
        .read_only = false,
        .cache_size_mb = 16,
        .page_size = 4096,
        .enable_vector = enable_vector,
        .vector_dimensions = if (vector_dims == 0) 64 else vector_dims,
    };
    var db_out: ?*lattice_database = null;
    if (lattice_open(":memory:", &opts, &db_out) != .ok) return null;
    return db_out;
}

pub export fn lattice_wasm_deserialize(
    bytes_ptr: ?[*]const u8,
    bytes_len: usize,
    enable_vector: bool,
    vector_dims: u16,
) ?*lattice_database {
    const ptr = bytes_ptr orelse return null;
    if (bytes_len == 0) return null;
    var opts = lattice_open_options_v4{
        .cache_size_mb = 16,
        .enable_vector = enable_vector,
        .vector_dimensions = if (vector_dims == 0) 64 else vector_dims,
    };
    var db_out: ?*lattice_database = null;
    if (lattice_deserialize(ptr, bytes_len, &opts, &db_out) != .ok) return null;
    return db_out;
}

pub export fn lattice_wasm_serialize(
    db: ?*lattice_database,
    out_ptr: ?*?[*]u8,
    out_len: ?*usize,
) lattice_error {
    return lattice_serialize(db, out_ptr, out_len);
}

pub export fn lattice_wasm_fork(db: ?*lattice_database) ?*lattice_database {
    var fork_out: ?*lattice_database = null;
    if (lattice_database_fork(db, &fork_out) != .ok) return null;
    return fork_out;
}

fn wasmAppendJsonEscaped(buf: *std.ArrayList(u8), alloc: Allocator, s: []const u8) !void {
    try buf.append(alloc, '"');
    for (s) |c| {
        switch (c) {
            '"' => try buf.appendSlice(alloc, "\\\""),
            '\\' => try buf.appendSlice(alloc, "\\\\"),
            '\x08' => try buf.appendSlice(alloc, "\\b"),
            '\x0c' => try buf.appendSlice(alloc, "\\f"),
            '\n' => try buf.appendSlice(alloc, "\\n"),
            '\r' => try buf.appendSlice(alloc, "\\r"),
            '\t' => try buf.appendSlice(alloc, "\\t"),
            else => {
                if (c < 0x20) {
                    var esc: [6]u8 = undefined;
                    const rendered = try std.fmt.bufPrint(&esc, "\\u00{x:0>2}", .{c});
                    try buf.appendSlice(alloc, rendered);
                } else {
                    try buf.append(alloc, c);
                }
            },
        }
    }
    try buf.append(alloc, '"');
}

fn wasmAppendPropertyValueJson(
    buf: *std.ArrayList(u8),
    alloc: Allocator,
    val: PropertyValue,
    include_vectors: bool,
) !void {
    var num_buf: [64]u8 = undefined;
    switch (val) {
        .null_val => try buf.appendSlice(alloc, "null"),
        .bool_val => |b| try buf.appendSlice(alloc, if (b) "true" else "false"),
        .int_val => |i| {
            const s = try std.fmt.bufPrint(&num_buf, "{d}", .{i});
            try buf.appendSlice(alloc, s);
        },
        .float_val => |f| {
            if (std.math.isFinite(f)) {
                const s = try std.fmt.bufPrint(&num_buf, "{d}", .{f});
                try buf.appendSlice(alloc, s);
            } else {
                try buf.appendSlice(alloc, "null");
            }
        },
        .string_val => |s| try wasmAppendJsonEscaped(buf, alloc, s),
        .bytes_val => |b| {
            const s = try std.fmt.bufPrint(&num_buf, "{{\"_type\":\"bytes\",\"length\":{d}}}", .{b.len});
            try buf.appendSlice(alloc, s);
        },
        .vector_val => |v| {
            if (include_vectors) {
                try buf.append(alloc, '[');
                for (v, 0..) |elem, idx| {
                    if (idx > 0) try buf.append(alloc, ',');
                    if (std.math.isFinite(elem)) {
                        const s = try std.fmt.bufPrint(&num_buf, "{d:.5}", .{elem});
                        try buf.appendSlice(alloc, s);
                    } else {
                        try buf.append(alloc, '0');
                    }
                }
                try buf.append(alloc, ']');
            } else {
                const s = try std.fmt.bufPrint(&num_buf, "{{\"_type\":\"vector\",\"dimensions\":{d}}}", .{v.len});
                try buf.appendSlice(alloc, s);
            }
        },
        .list_val => |items| {
            try buf.append(alloc, '[');
            for (items, 0..) |item, idx| {
                if (idx > 0) try buf.append(alloc, ',');
                try wasmAppendPropertyValueJson(buf, alloc, item, include_vectors);
            }
            try buf.append(alloc, ']');
        },
        .map_val => |entries| {
            try buf.append(alloc, '{');
            for (entries, 0..) |entry, idx| {
                if (idx > 0) try buf.append(alloc, ',');
                try wasmAppendJsonEscaped(buf, alloc, entry.key);
                try buf.append(alloc, ':');
                try wasmAppendPropertyValueJson(buf, alloc, entry.value, include_vectors);
            }
            try buf.append(alloc, '}');
        },
        .span_val => |sp| {
            var span_buf: [128]u8 = undefined;
            const s = try std.fmt.bufPrint(
                &span_buf,
                "{{\"_type\":\"span\",\"blob_id\":{d},\"offset\":{d},\"length\":{d}}}",
                .{ sp.blob_id, sp.offset, sp.length },
            );
            try buf.appendSlice(alloc, s);
        },
    }
}

fn wasmAppendHydratedNodeJson(
    buf: *std.ArrayList(u8),
    alloc: Allocator,
    db: *Database,
    node_id: types.NodeId,
) !void {
    var num_buf: [64]u8 = undefined;
    try buf.appendSlice(alloc, "{\"_type\":\"node\",\"id\":");
    try buf.appendSlice(alloc, try std.fmt.bufPrint(&num_buf, "{d}", .{node_id}));
    try buf.appendSlice(alloc, ",\"labels\":[");

    if (db.getNodeLabelsInTxn(null, node_id)) |labels| {
        defer {
            for (labels) |l| db.allocator.free(l);
            db.allocator.free(labels);
        }
        for (labels, 0..) |lbl, idx| {
            if (idx > 0) try buf.append(alloc, ',');
            try wasmAppendJsonEscaped(buf, alloc, lbl);
        }
    } else |_| {}

    try buf.appendSlice(alloc, "],\"properties\":{");
    if (db.getNodePropertiesInTxn(null, node_id)) |props| {
        defer db.freePropertyEntries(props);
        for (props, 0..) |p, idx| {
            if (idx > 0) try buf.append(alloc, ',');
            try wasmAppendJsonEscaped(buf, alloc, p.key);
            try buf.append(alloc, ':');
            try wasmAppendPropertyValueJson(buf, alloc, p.value, false);
        }
    } else |_| {}
    try buf.appendSlice(alloc, "}}");
}

fn wasmAppendHydratedEdgeJson(
    buf: *std.ArrayList(u8),
    alloc: Allocator,
    db: *Database,
    edge_id: types.EdgeId,
) !void {
    var num_buf: [96]u8 = undefined;
    if (db.getEdgeInTxn(null, edge_id)) |maybe_edge| {
        var edge_opt = maybe_edge;
        if (edge_opt) |*edge| {
            defer edge.deinit(db.allocator);
            const type_name = db.symbol_table.resolve(edge.edge_type) catch (db.allocator.dupe(u8, "UNKNOWN") catch return error.OutOfMemory);
            defer db.allocator.free(type_name);
            try buf.appendSlice(alloc, try std.fmt.bufPrint(
                &num_buf,
                "{{\"_type\":\"edge\",\"id\":{d},\"source\":{d},\"target\":{d},\"type\":",
                .{ edge_id, edge.source, edge.target },
            ));
            try wasmAppendJsonEscaped(buf, alloc, type_name);
            try buf.appendSlice(alloc, ",\"properties\":{");
            if (db.getEdgePropertiesInTxn(null, edge_id)) |props| {
                defer db.freePropertyEntries(props);
                for (props, 0..) |p, idx| {
                    if (idx > 0) try buf.append(alloc, ',');
                    try wasmAppendJsonEscaped(buf, alloc, p.key);
                    try buf.append(alloc, ':');
                    try wasmAppendPropertyValueJson(buf, alloc, p.value, false);
                }
            } else |_| {}
            try buf.appendSlice(alloc, "}}");
            return;
        }
    } else |_| {}
    try buf.appendSlice(alloc, try std.fmt.bufPrint(&num_buf, "{{\"_type\":\"edge\",\"id\":{d}}}", .{edge_id}));
}

fn wasmAppendResultValueJson(
    buf: *std.ArrayList(u8),
    alloc: Allocator,
    db: *Database,
    val: ResultValue,
) !void {
    var num_buf: [64]u8 = undefined;
    switch (val) {
        .null_val => try buf.appendSlice(alloc, "null"),
        .bool_val => |b| try buf.appendSlice(alloc, if (b) "true" else "false"),
        .int_val => |i| try buf.appendSlice(alloc, try std.fmt.bufPrint(&num_buf, "{d}", .{i})),
        .float_val => |f| {
            if (std.math.isFinite(f)) {
                try buf.appendSlice(alloc, try std.fmt.bufPrint(&num_buf, "{d}", .{f}));
            } else {
                try buf.appendSlice(alloc, "null");
            }
        },
        .string_val => |s| try wasmAppendJsonEscaped(buf, alloc, s),
        .node_id => |nid| try wasmAppendHydratedNodeJson(buf, alloc, db, nid),
        .edge_id => |eid| try wasmAppendHydratedEdgeJson(buf, alloc, db, eid),
        .bytes_val => |b| try buf.appendSlice(
            alloc,
            try std.fmt.bufPrint(&num_buf, "{{\"_type\":\"bytes\",\"length\":{d}}}", .{b.len}),
        ),
        .vector_val => |v| {
            try buf.append(alloc, '[');
            for (v, 0..) |elem, idx| {
                if (idx > 0) try buf.append(alloc, ',');
                if (std.math.isFinite(elem)) {
                    try buf.appendSlice(alloc, try std.fmt.bufPrint(&num_buf, "{d:.5}", .{elem}));
                } else {
                    try buf.append(alloc, '0');
                }
            }
            try buf.append(alloc, ']');
        },
        .list_val => |items| {
            try buf.append(alloc, '[');
            for (items, 0..) |item, idx| {
                if (idx > 0) try buf.append(alloc, ',');
                try wasmAppendResultValueJson(buf, alloc, db, item);
            }
            try buf.append(alloc, ']');
        },
        .map_val => |entries| {
            try buf.append(alloc, '{');
            for (entries, 0..) |entry, idx| {
                if (idx > 0) try buf.append(alloc, ',');
                try wasmAppendJsonEscaped(buf, alloc, entry.key);
                try buf.append(alloc, ':');
                try wasmAppendResultValueJson(buf, alloc, db, entry.value);
            }
            try buf.append(alloc, '}');
        },
        .span_val => |sp| {
            var span_buf: [128]u8 = undefined;
            const s = try std.fmt.bufPrint(
                &span_buf,
                "{{\"_type\":\"span\",\"blob_id\":{d},\"offset\":{d},\"length\":{d}}}",
                .{ sp.blob_id, sp.offset, sp.length },
            );
            try buf.appendSlice(alloc, s);
        },
    }
}

pub export fn lattice_wasm_query_json(
    db: ?*lattice_database,
    cypher_ptr: ?[*]const u8,
    cypher_len: usize,
    out_ptr: ?*?[*]u8,
    out_len: ?*usize,
) lattice_error {
    const p_out = out_ptr orelse return .err_invalid_arg;
    const l_out = out_len orelse return .err_invalid_arg;
    p_out.* = null;
    l_out.* = 0;

    const c_ptr = cypher_ptr orelse return .err_invalid_arg;
    const cypher = c_ptr[0..cypher_len];

    const handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(handle);

    handle.rwlock.lock();
    defer handle.rwlock.unlock();
    const active = ensureActiveDbLocked(handle);
    if (active != .ok) return active;

    const start_ns = compat.nanoTimestamp();
    var detailed = handle.db.queryDetailed(cypher) catch |err| {
        return mapAnyError(err);
    };
    defer detailed.deinit();
    const end_ns = compat.nanoTimestamp();
    const elapsed_us: u64 = if (end_ns > start_ns) @intCast(@divTrunc(end_ns - start_ns, 1000)) else 0;

    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(global_allocator);
    var num_buf: [96]u8 = undefined;

    switch (detailed) {
        .success => |res| {
            buf.appendSlice(global_allocator, "{\"ok\":true,\"columns\":[") catch return .err_out_of_memory;
            for (res.columns, 0..) |col, idx| {
                if (idx > 0) buf.append(global_allocator, ',') catch return .err_out_of_memory;
                wasmAppendJsonEscaped(&buf, global_allocator, col) catch return .err_out_of_memory;
            }
            buf.appendSlice(global_allocator, "],\"rows\":[") catch return .err_out_of_memory;
            for (res.rows, 0..) |row, r_idx| {
                if (r_idx > 0) buf.append(global_allocator, ',') catch return .err_out_of_memory;
                buf.append(global_allocator, '[') catch return .err_out_of_memory;
                for (row.values, 0..) |val, c_idx| {
                    if (c_idx > 0) buf.append(global_allocator, ',') catch return .err_out_of_memory;
                    wasmAppendResultValueJson(&buf, global_allocator, handle.db, val) catch return .err_out_of_memory;
                }
                buf.append(global_allocator, ']') catch return .err_out_of_memory;
            }
            const tail = std.fmt.bufPrint(&num_buf, "],\"row_count\":{d},\"elapsed_us\":{d}}}", .{
                res.rows.len,
                elapsed_us,
            }) catch return .err_out_of_memory;
            buf.appendSlice(global_allocator, tail) catch return .err_out_of_memory;
        },
        .failure => |fail| {
            buf.appendSlice(global_allocator, "{\"ok\":false,\"stage\":") catch return .err_out_of_memory;
            wasmAppendJsonEscaped(&buf, global_allocator, @tagName(fail.stage)) catch return .err_out_of_memory;
            buf.appendSlice(global_allocator, ",\"message\":") catch return .err_out_of_memory;
            wasmAppendJsonEscaped(&buf, global_allocator, fail.message) catch return .err_out_of_memory;
            if (fail.code) |code_str| {
                buf.appendSlice(global_allocator, ",\"code\":") catch return .err_out_of_memory;
                wasmAppendJsonEscaped(&buf, global_allocator, code_str) catch return .err_out_of_memory;
            }
            if (fail.location) |loc| {
                const loc_json = std.fmt.bufPrint(
                    &num_buf,
                    ",\"line\":{d},\"column\":{d},\"length\":{d}",
                    .{ loc.line, loc.column, loc.length },
                ) catch return .err_out_of_memory;
                buf.appendSlice(global_allocator, loc_json) catch return .err_out_of_memory;
            }
            buf.append(global_allocator, '}') catch return .err_out_of_memory;
        },
    }

    const owned = buf.toOwnedSlice(global_allocator) catch return .err_out_of_memory;
    p_out.* = owned.ptr;
    l_out.* = owned.len;
    return .ok;
}

pub export fn lattice_wasm_graph_json(
    db: ?*lattice_database,
    max_nodes: u32,
    out_ptr: ?*?[*]u8,
    out_len: ?*usize,
) lattice_error {
    const p_out = out_ptr orelse return .err_invalid_arg;
    const l_out = out_len orelse return .err_invalid_arg;
    p_out.* = null;
    l_out.* = 0;

    const handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(handle);

    handle.rwlock.lockShared();
    defer handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(handle);
    if (active != .ok) return active;

    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(global_allocator);
    var num_buf: [96]u8 = undefined;

    const total_nodes = handle.db.nodeCount();
    const total_edges = handle.db.edgeCount();
    const head = std.fmt.bufPrint(
        &num_buf,
        "{{\"node_count\":{d},\"edge_count\":{d},\"labels\":[",
        .{ total_nodes, total_edges },
    ) catch return .err_out_of_memory;
    buf.appendSlice(global_allocator, head) catch return .err_out_of_memory;

    const cap: usize = if (max_nodes == 0) 250 else @intCast(max_nodes);
    var node_set = std.AutoHashMap(types.NodeId, void).init(global_allocator);
    defer node_set.deinit();
    var node_order: std.ArrayList(types.NodeId) = .empty;
    defer node_order.deinit(global_allocator);

    if (handle.db.getAllLabels()) |labels| {
        defer handle.db.freeLabelInfos(labels);
        for (labels, 0..) |info, idx| {
            if (idx > 0) buf.append(global_allocator, ',') catch return .err_out_of_memory;
            buf.appendSlice(global_allocator, "{\"name\":") catch return .err_out_of_memory;
            wasmAppendJsonEscaped(&buf, global_allocator, info.name) catch return .err_out_of_memory;
            const c_str = std.fmt.bufPrint(&num_buf, ",\"count\":{d}}}", .{info.count}) catch return .err_out_of_memory;
            buf.appendSlice(global_allocator, c_str) catch return .err_out_of_memory;

            if (node_order.items.len < cap) {
                if (handle.db.getNodesByLabelInTxn(null, info.name)) |ids| {
                    defer handle.db.allocator.free(ids);
                    for (ids) |nid| {
                        if (node_order.items.len >= cap) break;
                        const gop = node_set.getOrPut(nid) catch return .err_out_of_memory;
                        if (!gop.found_existing) {
                            node_order.append(global_allocator, nid) catch return .err_out_of_memory;
                        }
                    }
                } else |_| {}
            }
        }
    } else |_| {}

    buf.appendSlice(global_allocator, "],\"edge_types\":[") catch return .err_out_of_memory;
    if (handle.db.getAllEdgeTypes()) |etypes| {
        defer handle.db.freeEdgeTypeInfos(etypes);
        for (etypes, 0..) |info, idx| {
            if (idx > 0) buf.append(global_allocator, ',') catch return .err_out_of_memory;
            buf.appendSlice(global_allocator, "{\"name\":") catch return .err_out_of_memory;
            wasmAppendJsonEscaped(&buf, global_allocator, info.name) catch return .err_out_of_memory;
            const c_str = std.fmt.bufPrint(&num_buf, ",\"count\":{d}}}", .{info.count}) catch return .err_out_of_memory;
            buf.appendSlice(global_allocator, c_str) catch return .err_out_of_memory;
        }
    } else |_| {}

    buf.appendSlice(global_allocator, "],\"nodes\":[") catch return .err_out_of_memory;
    for (node_order.items, 0..) |nid, idx| {
        if (idx > 0) buf.append(global_allocator, ',') catch return .err_out_of_memory;
        wasmAppendHydratedNodeJson(&buf, global_allocator, handle.db, nid) catch return .err_out_of_memory;
    }

    buf.appendSlice(global_allocator, "],\"edges\":[") catch return .err_out_of_memory;
    var seen_edges = std.AutoHashMap(types.EdgeId, void).init(global_allocator);
    defer seen_edges.deinit();
    var emitted_edges: usize = 0;

    for (node_order.items) |nid| {
        const out_edges = handle.db.getOutgoingEdgesInTxn(null, nid, 256) catch continue;
        defer handle.db.freeEdgeInfos(out_edges);
        for (out_edges) |e| {
            if (!node_set.contains(e.target)) continue;
            const gop = seen_edges.getOrPut(e.id) catch return .err_out_of_memory;
            if (gop.found_existing) continue;
            if (emitted_edges > 0) buf.append(global_allocator, ',') catch return .err_out_of_memory;
            wasmAppendHydratedEdgeJson(&buf, global_allocator, handle.db, e.id) catch return .err_out_of_memory;
            emitted_edges += 1;
        }
    }

    buf.appendSlice(global_allocator, "]}") catch return .err_out_of_memory;
    const owned = buf.toOwnedSlice(global_allocator) catch return .err_out_of_memory;
    p_out.* = owned.ptr;
    l_out.* = owned.len;
    return .ok;
}

pub export fn lattice_wasm_retrieve_context_json(
    db: ?*lattice_database,
    query_ptr: ?[*]const u8,
    query_len: usize,
    max_hops: u16,
    max_nodes: u32,
    max_tokens: u32,
    use_hash_embed: bool,
    active_only: bool,
    has_as_of: bool,
    as_of_ms: i64,
    out_ptr: ?*?[*]u8,
    out_len: ?*usize,
) lattice_error {
    const p_out = out_ptr orelse return .err_invalid_arg;
    const l_out = out_len orelse return .err_invalid_arg;
    p_out.* = null;
    l_out.* = 0;

    const handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(handle);

    handle.rwlock.lockShared();
    defer handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(handle);
    if (active != .ok) return active;

    const q_opt: ?[]const u8 = if (query_ptr) |qp|
        (if (query_len > 0) qp[0..query_len] else null)
    else
        null;

    var ctx = handle.db.retrieveContext(global_allocator, .{
        .query_text = q_opt,
        .max_hops = if (max_hops == 0) 2 else max_hops,
        .max_nodes = if (max_nodes == 0) 15 else max_nodes,
        .max_tokens = if (max_tokens == 0) 1500 else max_tokens,
        .use_hash_embed = use_hash_embed,
        .active_only = active_only,
        .as_of_ms = if (has_as_of) as_of_ms else null,
    }) catch |err| return mapDatabaseError(err);
    defer ctx.deinit();

    const copy = global_allocator.dupe(u8, ctx.json) catch return .err_out_of_memory;
    p_out.* = copy.ptr;
    l_out.* = copy.len;
    return .ok;
}

pub export fn lattice_wasm_diff_json(
    branch_db: ?*lattice_database,
    base_db: ?*lattice_database,
    out_ptr: ?*?[*]u8,
    out_len: ?*usize,
) lattice_error {
    const p_out = out_ptr orelse return .err_invalid_arg;
    const l_out = out_len orelse return .err_invalid_arg;
    p_out.* = null;
    l_out.* = 0;

    var raw_c: [*c]u8 = null;
    var raw_len: usize = 0;
    const rc = lattice_database_diff_json(branch_db, base_db, &raw_c, &raw_len);
    if (rc != .ok) return rc;
    defer if (raw_c != null) lattice_free_string(raw_c);

    if (raw_c == null or raw_len == 0) return .ok;
    const copy = global_allocator.dupe(u8, raw_c[0..raw_len]) catch return .err_out_of_memory;
    p_out.* = copy.ptr;
    l_out.* = copy.len;
    return .ok;
}

pub export fn lattice_wasm_merge_json(
    target_db: ?*lattice_database,
    branch_db: ?*lattice_database,
    out_ptr: ?*?[*]u8,
    out_len: ?*usize,
) lattice_error {
    const p_out = out_ptr orelse return .err_invalid_arg;
    const l_out = out_len orelse return .err_invalid_arg;
    p_out.* = null;
    l_out.* = 0;

    var stats = lattice_merge_stats{};
    const rc = lattice_database_merge_fork(target_db, branch_db, &stats);
    if (rc != .ok) return rc;

    const json = std.fmt.allocPrint(
        global_allocator,
        "{{\"nodes_added\":{d},\"nodes_modified\":{d},\"nodes_deleted\":{d},\"edges_added\":{d},\"edges_modified\":{d},\"edges_deleted\":{d}}}",
        .{
            stats.nodes_added,
            stats.nodes_modified,
            stats.nodes_deleted,
            stats.edges_added,
            stats.edges_modified,
            stats.edges_deleted,
        },
    ) catch return .err_out_of_memory;
    p_out.* = json.ptr;
    l_out.* = json.len;
    return .ok;
}

// ============================================================================
// Content-Addressed Blobs & Spans C API
// ============================================================================

pub export fn lattice_blob_put(
    txn: ?*lattice_txn,
    data: [*c]const u8,
    len: usize,
    is_text: bool,
    span_out: ?*lattice_span,
) lattice_error {
    const out = span_out orelse return .err_invalid_arg;
    out.* = .{};
    if (len > 0 and data == null) return .err_invalid_arg;

    const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
    defer releaseTxn(txn_handle);

    const active = lockActiveTxnDb(txn_handle);
    if (active != .ok) return active;
    defer unlockTxnDb(txn_handle);

    const slice: []const u8 = if (len == 0) &[_]u8{} else data[0..len];
    const sp = txn_handle.db_handle.db.putBlob(&txn_handle.txn, slice, is_text) catch |err| {
        return mapDatabaseError(err);
    };
    out.* = .{
        .blob_id = sp.blob_id,
        .offset = sp.offset,
        .length = sp.length,
    };
    return .ok;
}

pub export fn lattice_span_read(
    db: ?*lattice_database,
    txn: ?*lattice_txn,
    span: lattice_span,
    slice_offset: u32,
    max_len: u32,
    buf_out: [*c]u8,
    bytes_read_out: ?*usize,
    is_text_out: ?*bool,
) lattice_error {
    const n_out = bytes_read_out orelse return .err_invalid_arg;
    n_out.* = 0;
    if (is_text_out) |t_out| t_out.* = false;
    if (max_len > 0 and buf_out == null) return .err_invalid_arg;

    const out_slice: []u8 = if (max_len == 0) &[_]u8{} else buf_out[0..max_len];
    const zspan = types.Span{
        .blob_id = span.blob_id,
        .offset = span.offset,
        .length = span.length,
    };

    if (txn != null) {
        const txn_handle = acquireTxn(txn) orelse return .err_invalid_arg;
        defer releaseTxn(txn_handle);
        if (db != null) {
            const db_handle = acquireDb(db) orelse return .err_invalid_arg;
            defer releaseDb(db_handle);
            if (db_handle != txn_handle.db_handle) return .err_invalid_arg;
        }
        var lock_mode: DbLockMode = undefined;
        const active_res = lockActiveTxnDbRead(txn_handle, &lock_mode);
        if (active_res != .ok) return active_res;
        defer unlockDb(txn_handle.db_handle, lock_mode);

        const txn_ptr: ?*Transaction = if (txn_handle.txn.id != 0) &txn_handle.txn else null;
        const res = txn_handle.db_handle.db.readSpanRange(txn_ptr, zspan, slice_offset, out_slice) catch |err| {
            return mapDatabaseError(err);
        };
        n_out.* = res.bytes_read;
        if (is_text_out) |t_out| t_out.* = res.is_text;
        return .ok;
    }

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    db_handle.rwlock.lockShared();
    defer db_handle.rwlock.unlockShared();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const res = db_handle.db.readSpanRange(null, zspan, slice_offset, out_slice) catch |err| {
        return mapDatabaseError(err);
    };
    n_out.* = res.bytes_read;
    if (is_text_out) |t_out| t_out.* = res.is_text;
    return .ok;
}

pub export fn lattice_blobs_gc(
    db: ?*lattice_database,
    chunks_compacted_out: ?*u64,
    bytes_reclaimed_out: ?*u64,
) lattice_error {
    if (chunks_compacted_out) |c_out| c_out.* = 0;
    if (bytes_reclaimed_out) |b_out| b_out.* = 0;

    const db_handle = acquireDb(db) orelse return .err_invalid_arg;
    defer releaseDb(db_handle);
    db_handle.rwlock.lock();
    defer db_handle.rwlock.unlock();
    const active = ensureActiveDbLocked(db_handle);
    if (active != .ok) return active;

    const stats = db_handle.db.blobsGc() catch |err| {
        return mapDatabaseError(err);
    };
    if (chunks_compacted_out) |c_out| c_out.* = stats.chunks_compacted;
    if (bytes_reclaimed_out) |b_out| b_out.* = stats.bytes_reclaimed;
    return .ok;
}

// ============================================================================
// Tests
// ============================================================================

test "error code values match header" {
    try std.testing.expectEqual(@as(c_int, 0), @intFromEnum(lattice_error.ok));
    try std.testing.expectEqual(@as(c_int, -1), @intFromEnum(lattice_error.err));
    try std.testing.expectEqual(@as(c_int, -13), @intFromEnum(lattice_error.err_out_of_memory));
    try std.testing.expectEqual(@as(c_int, -14), @intFromEnum(lattice_error.err_unsupported));
    try std.testing.expectEqual(@as(c_int, -15), @intFromEnum(lattice_error.err_value_too_large));
}

test "value type tags match header" {
    try std.testing.expectEqual(@as(c_int, 0), @intFromEnum(lattice_value_type.null));
    try std.testing.expectEqual(@as(c_int, 1), @intFromEnum(lattice_value_type.bool));
    try std.testing.expectEqual(@as(c_int, 4), @intFromEnum(lattice_value_type.string));
    try std.testing.expectEqual(@as(c_int, 6), @intFromEnum(lattice_value_type.vector));
}

test "version returns expected string" {
    const version = lattice_version();
    try std.testing.expect(version != null);
    try std.testing.expectEqualStrings("0.25.0", std.mem.sliceTo(version, 0));
}

test "error message returns valid strings" {
    const msg = lattice_error_message(.ok);
    try std.testing.expect(msg != null);
    try std.testing.expectEqualStrings("Success", std.mem.sliceTo(msg, 0));

    const unsupported = lattice_error_message(.err_unsupported);
    try std.testing.expect(unsupported != null);
    try std.testing.expectEqualStrings("Unsupported operation or value type", std.mem.sliceTo(unsupported, 0));

    const too_large = lattice_error_message(.err_value_too_large);
    try std.testing.expect(too_large != null);
    try std.testing.expectEqualStrings("Value too large for database page size", std.mem.sliceTo(too_large, 0));
}

test "finished transaction handles are freed, not kept until close" {
    const path = "/tmp/lattice_capi_internal_txn_handles_freed.db";
    compat.fs.cwd().deleteFile(path) catch {};
    compat.fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        compat.fs.cwd().deleteFile(path) catch {};
        compat.fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var db: ?*lattice_database = null;
    const options = lattice_open_options{ .create = true, .cache_size_mb = 4, .vector_dimensions = 0 };
    try std.testing.expectEqual(lattice_error.ok, lattice_open(path, &options, &db));
    defer _ = lattice_close(db);

    const liveHandles = struct {
        fn count() usize {
            handle_registry_mutex.lock();
            defer handle_registry_mutex.unlock();
            return handle_registry.count();
        }
    }.count;

    const before = liveHandles();
    for (0..200) |i| {
        var txn: ?*lattice_txn = null;
        const mode: lattice_txn_mode = if (i % 2 == 0) .read_write else .read_only;
        try std.testing.expectEqual(lattice_error.ok, lattice_begin(db, mode, &txn));
        if (i % 4 == 0) {
            try std.testing.expectEqual(lattice_error.ok, lattice_rollback(txn));
        } else {
            try std.testing.expectEqual(lattice_error.ok, lattice_commit(txn));
        }
    }
    try std.testing.expectEqual(before, liveHandles());
}

test "null handle returns error" {
    try std.testing.expectEqual(lattice_error.err_invalid_arg, lattice_close(null));
}

test "c string conversion" {
    const result = cStrToSlice("hello");
    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings("hello", result.?);

    const null_result = cStrToSlice(null);
    try std.testing.expect(null_result == null);
}

test "vector value conversion" {
    // Test Zig to C conversion
    const zig_vector = [_]f32{ 1.0, 2.0, 3.0 };
    const zig_val = PropertyValue{ .vector_val = &zig_vector };

    var c_val: lattice_value = undefined;
    try zigValueToOwnedCValue(zig_val, &c_val);
    defer lattice_value_free(&c_val);

    try std.testing.expectEqual(lattice_value_type.vector, c_val.value_type);
    try std.testing.expectEqual(@as(u32, 3), c_val.data.vector_val.dimensions);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), c_val.data.vector_val.ptr[0], 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), c_val.data.vector_val.ptr[1], 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 3.0), c_val.data.vector_val.ptr[2], 0.001);

    // Test C to Zig conversion
    var back_to_zig = try cValueToOwnedZigValue(&c_val, std.testing.allocator);
    defer back_to_zig.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 3), back_to_zig.vector_val.len);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), back_to_zig.vector_val[0], 0.001);
}

test "nested value conversion round-trips" {
    const allocator = std.testing.allocator;

    var inner_list = [_]PropertyValue{
        .{ .string_val = "graph" },
        .{ .int_val = 7 },
    };
    var entries = [_]PropertyValue.MapEntry{
        .{ .key = "tags", .value = .{ .list_val = &inner_list } },
        .{ .key = "enabled", .value = .{ .bool_val = true } },
    };

    const zig_val = PropertyValue{ .map_val = &entries };
    var c_val: lattice_value = undefined;
    try zigValueToOwnedCValue(zig_val, &c_val);
    defer lattice_value_free(&c_val);

    try std.testing.expectEqual(lattice_value_type.map, c_val.value_type);
    try std.testing.expect(c_val.data.map_val != null);
    try std.testing.expectEqual(@as(usize, 2), c_val.data.map_val.?.len);

    var back_to_zig = try cValueToOwnedZigValue(&c_val, allocator);
    defer back_to_zig.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 2), back_to_zig.map_val.len);
    try std.testing.expectEqualStrings("tags", back_to_zig.map_val[0].key);
    try std.testing.expectEqual(@as(usize, 2), back_to_zig.map_val[0].value.list_val.len);
    try std.testing.expectEqualStrings("graph", back_to_zig.map_val[0].value.list_val[0].string_val);
    try std.testing.expectEqual(@as(i64, 7), back_to_zig.map_val[0].value.list_val[1].int_val);
}

test "invalid nested value conversion returns explicit error" {
    var c_val = std.mem.zeroes(lattice_value);
    c_val.value_type = .list;
    c_val.data.list_val = null;
    try std.testing.expectError(error.InvalidValue, cValueToOwnedZigValue(&c_val, std.testing.allocator));

    const dup_key = "city";
    var dup_entries = [_]lattice_map_entry{
        .{
            .key = dup_key.ptr,
            .key_len = dup_key.len,
            .value = .{
                .value_type = .string,
                .data = .{ .string_val = .{ .ptr = "Portland".ptr, .len = "Portland".len } },
            },
        },
        .{
            .key = dup_key.ptr,
            .key_len = dup_key.len,
            .value = .{
                .value_type = .int,
                .data = .{ .int_val = 97201 },
            },
        },
    };
    var map_value = std.mem.zeroes(lattice_value);
    map_value.value_type = .map;
    var map_container = lattice_map{
        .entries = dup_entries[0..].ptr,
        .len = dup_entries.len,
    };
    map_value.data.map_val = &map_container;

    try std.testing.expectError(error.DuplicateMapKey, cValueToOwnedZigValue(&map_value, std.testing.allocator));
}

test "vector parameter binding validation" {
    // Test that null vector returns error
    try std.testing.expectEqual(lattice_error.err_invalid_arg, lattice_query_bind_vector(null, "query", null, 128));

    // Test that zero dimensions returns error (when query handle is null)
    const dummy_vec = [_]f32{1.0};
    try std.testing.expectEqual(lattice_error.err_invalid_arg, lattice_query_bind_vector(null, "query", &dummy_vec, 0));
}

test "an error the database names gets its own code, whichever function reports it" {
    try std.testing.expectEqual(lattice_error.err_io, mapAnyError(error.IoError));
    try std.testing.expectEqual(lattice_error.err_not_found, mapAnyError(error.NotFound));
    try std.testing.expectEqual(lattice_error.err_read_only, mapAnyError(error.TransactionReadOnly));
    try std.testing.expectEqual(lattice_error.err_invalid_arg, mapAnyError(error.TransactionNotActive));
    try std.testing.expectEqual(lattice_error.err_value_too_large, mapAnyError(error.ValueTooLarge));
    try std.testing.expectEqual(lattice_error.err_has_relationships, mapAnyError(error.NodeHasRelationships));
    try std.testing.expectEqual(lattice_error.err_out_of_memory, mapAnyError(error.OutOfMemory));
    try std.testing.expectEqual(lattice_error.err, mapAnyError(error.SomethingNoCodeDescribes));
}

test "begin and rollback on a handle that failed report an I/O error" {
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, lattice_open(":memory:", null, &db));
    defer _ = lattice_close(db);

    var txn: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.ok, lattice_begin(db, .read_write, &txn));
    {
        const handle = acquireDb(db).?;
        defer releaseDb(handle);
        handle.db.failed = true;
    }
    // A rollback on a failed handle ends the transaction without logging
    // anything, and succeeds; a new transaction cannot begin.
    try std.testing.expectEqual(lattice_error.ok, lattice_rollback(txn));
    var second: ?*lattice_txn = null;
    try std.testing.expectEqual(lattice_error.err_io, lattice_begin(db, .read_write, &second));
    try std.testing.expect(second == null);
    {
        const handle = acquireDb(db).?;
        defer releaseDb(handle);
        handle.db.failed = false;
    }
}

test "cache_size_mb wins over LATTICE_BUFFER_POOL_MB; 0 leaves it to the variable, else 100 MB" {
    const env = compat.env;
    const mib: usize = 1024 * 1024;
    env.set("LATTICE_BUFFER_POOL_MB", "3");
    defer env.unset("LATTICE_BUFFER_POOL_MB");
    const set = buildOpenOptionsV5(&.{ .cache_size_mb = 8 }) catch unreachable;
    try std.testing.expectEqual(8 * mib, set.config.effectiveBufferPoolSize());
    const unset = buildOpenOptionsV5(&.{ .cache_size_mb = 0 }) catch unreachable;
    try std.testing.expectEqual(3 * mib, unset.config.effectiveBufferPoolSize());
    env.unset("LATTICE_BUFFER_POOL_MB");
    const unset_no_env = buildOpenOptionsV5(&.{ .cache_size_mb = 0 }) catch unreachable;
    try std.testing.expectEqual(100 * mib, unset_no_env.config.effectiveBufferPoolSize());
}

test "the default checkpoint interval follows cache_size_mb; a chosen one is used as given" {
    const env = compat.env;
    const path = "/tmp/lattice_capi_internal_ckpt_interval.db";
    const cleanup = struct {
        fn run() void {
            inline for (.{ "", "-wal", "-journal" }) |suffix| compat.fs.cwd().deleteFile(path ++ suffix) catch {};
        }
    }.run;
    cleanup();
    defer cleanup();
    env.unset(checkpoint_mod.AutoCheckpointConfig.environment_variable);

    const frames = struct {
        fn of(db: ?*lattice_database) !?u64 {
            const handle = acquireDb(db) orelse return error.NoHandle;
            defer releaseDb(handle);
            const policy = handle.db.autoCheckpoint() orelse return null;
            return policy.max_wal_frames;
        }
    }.of;

    const cases = [_]struct { cache_mb: u32, frames: u64 }{
        .{ .cache_mb = 4, .frames = 1000 },
        .{ .cache_mb = 100, .frames = 3200 },
    };
    for (cases) |case| {
        var db: ?*lattice_database = null;
        const options = lattice_open_options{ .create = true, .cache_size_mb = case.cache_mb, .vector_dimensions = 0 };
        try std.testing.expectEqual(lattice_error.ok, lattice_open(path, &options, &db));
        defer _ = lattice_close(db);
        try std.testing.expectEqual(@as(?u64, case.frames), try frames(db));

        // The setter's count is used as it is; 0 is off.
        try std.testing.expectEqual(lattice_error.ok, lattice_set_auto_checkpoint(db, 1000, 0));
        try std.testing.expectEqual(@as(?u64, 1000), try frames(db));
        try std.testing.expectEqual(lattice_error.ok, lattice_set_auto_checkpoint(db, 0, 0));
        try std.testing.expectEqual(@as(?u64, null), try frames(db));
    }

    // So is the variable's.
    env.set(checkpoint_mod.AutoCheckpointConfig.environment_variable, "1000");
    defer env.unset(checkpoint_mod.AutoCheckpointConfig.environment_variable);
    var db: ?*lattice_database = null;
    const options = lattice_open_options{ .cache_size_mb = 100, .vector_dimensions = 0 };
    try std.testing.expectEqual(lattice_error.ok, lattice_open(path, &options, &db));
    defer _ = lattice_close(db);
    try std.testing.expectEqual(@as(?u64, 1000), try frames(db));
}

test "c_api: refresh_hierarchy, set_community_summary, and incremental snapshot deltas roundtrip" {
    var db: ?*lattice_database = null;
    const open_opts = lattice_open_options{ .create = true };
    try std.testing.expectEqual(lattice_error.ok, lattice_open(":memory:", &open_opts, &db));
    defer _ = lattice_close(db);

    var n1: lattice_node_id = 0;
    var n2: lattice_node_id = 0;
    var n3: lattice_node_id = 0;
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, lattice_begin(db, .read_write, &txn));
        try std.testing.expectEqual(lattice_error.ok, lattice_node_create(txn, "Service", &n1));
        try std.testing.expectEqual(lattice_error.ok, lattice_node_create(txn, "Service", &n2));
        try std.testing.expectEqual(lattice_error.ok, lattice_node_create(txn, "Service", &n3));
        var eid: lattice_edge_id = 0;
        try std.testing.expectEqual(lattice_error.ok, lattice_edge_create(txn, n1, n2, "CALLS", &eid));
        try std.testing.expectEqual(lattice_error.ok, lattice_edge_create(txn, n2, n3, "CALLS", &eid));
        try std.testing.expectEqual(lattice_error.ok, lattice_edge_create(txn, n1, n3, "CALLS", &eid));
        try std.testing.expectEqual(lattice_error.ok, lattice_commit(txn));
    }

    var hstats = lattice_hierarchy_stats{};
    var hopts = lattice_hierarchy_options{
        .levels = 2,
        .base_resolution = 1.0,
        .resolution_scale = 0.35,
    };
    try std.testing.expectEqual(lattice_error.ok, lattice_refresh_hierarchy(db, &hopts, &hstats));
    try std.testing.expect(hstats.levels_built >= 1);
    try std.testing.expect(hstats.communities_created >= 1);

    var comm_ids: ?[*]lattice_node_id = null;
    var comm_count: usize = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        lattice_get_nodes_by_label(db, "Community", "Community".len, &comm_ids, &comm_count),
    );
    defer if (comm_ids) |ids| lattice_free_node_ids(ids, comm_count);
    try std.testing.expect(comm_count >= 1);

    const custom_summary = "Core service triangle handling internal RPC orchestration";
    try std.testing.expectEqual(
        lattice_error.ok,
        lattice_set_community_summary(db, comm_ids.?[0], custom_summary.ptr, custom_summary.len),
    );

    // Export v1 serialized bytes and LSM1 manifest
    var v1_bytes: ?[*]u8 = null;
    var v1_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, lattice_serialize(db, &v1_bytes, &v1_len));
    defer lattice_free_bytes(v1_bytes, v1_len);

    var manifest_ptr: ?[*]u8 = null;
    var manifest_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, lattice_database_snapshot_manifest(db, &manifest_ptr, &manifest_len));
    defer lattice_free_bytes(manifest_ptr, manifest_len);
    try std.testing.expect(manifest_len >= 48);

    // Mutate one node and compute incremental LSD1 delta
    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, lattice_begin(db, .read_write, &txn));
        var n4: lattice_node_id = 0;
        try std.testing.expectEqual(lattice_error.ok, lattice_node_create(txn, "Service", &n4));
        try std.testing.expectEqual(lattice_error.ok, lattice_commit(txn));
    }

    var delta_ptr: ?[*]u8 = null;
    var delta_len: usize = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        lattice_database_snapshot_diff(db, manifest_ptr, manifest_len, &delta_ptr, &delta_len),
    );
    defer lattice_free_bytes(delta_ptr, delta_len);

    var dinfo = lattice_snapshot_delta_info{};
    try std.testing.expectEqual(lattice_error.ok, lattice_snapshot_inspect_delta(delta_ptr, delta_len, &dinfo));
    try std.testing.expect(!dinfo.is_bootstrap);
    try std.testing.expect(dinfo.changed_blocks > 0);
    try std.testing.expect(dinfo.changed_blocks < dinfo.target_blocks);

    // Apply LSD1 delta onto v1 bytes and verify byte-exact equality with v2 serialize!
    var v2_expected: ?[*]u8 = null;
    var v2_expected_len: usize = 0;
    try std.testing.expectEqual(lattice_error.ok, lattice_serialize(db, &v2_expected, &v2_expected_len));
    defer lattice_free_bytes(v2_expected, v2_expected_len);

    var patched_ptr: ?[*]u8 = null;
    var patched_len: usize = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        lattice_snapshot_apply_bytes(v1_bytes, v1_len, delta_ptr, delta_len, &patched_ptr, &patched_len),
    );
    defer lattice_free_bytes(patched_ptr, patched_len);

    try std.testing.expectEqual(v2_expected_len, patched_len);
    try std.testing.expectEqualSlices(u8, v2_expected.?[0..v2_expected_len], patched_ptr.?[0..patched_len]);
}

test "c_api: encrypted vault fork + snapshot_manifest unwraps SharedCowFile" {
    const path = "/tmp/lattice_capi_enc_fork_snapshot.ltdb";
    inline for (.{ "", "-wal", "-journal" }) |suffix| {
        compat.fs.cwd().deleteFile(path ++ suffix) catch {};
    }
    defer inline for (.{ "", "-wal", "-journal" }) |suffix| {
        compat.fs.cwd().deleteFile(path ++ suffix) catch {};
    };

    var opts = lattice_open_options_v5{
        .struct_size = @sizeOf(lattice_open_options_v5),
        .create = true,
        .read_only = false,
        .cache_size_mb = 8,
        .page_size = 4096,
        .enable_vector = false,
        .vector_dimensions = 128,
        .enable_wal = true,
        .enable_adjacency_cache = false,
        .lock = true,
        .sync_mode = 0,
        .full_fsync = 0,
        .vector_metric = 0,
        .vector_m = 0,
        .vector_ef_construction = 0,
        .changefeed_retention = 0,
        .changefeed_retention_value = 0,
    };
    const key = "unit-test-lenc-cow-snapshot-key";
    var db: ?*lattice_database = null;
    try std.testing.expectEqual(
        lattice_error.ok,
        lattice_open_encrypted(path, key.ptr, key.len, &opts, &db),
    );
    defer _ = lattice_close(db);

    {
        var txn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, lattice_begin(db, .read_write, &txn));
        var n1: lattice_node_id = 0;
        try std.testing.expectEqual(lattice_error.ok, lattice_node_create(txn, "Secret", &n1));
        try std.testing.expectEqual(lattice_error.ok, lattice_commit(txn));
    }

    var fork_db: ?*lattice_database = null;
    try std.testing.expectEqual(lattice_error.ok, lattice_database_fork(db, &fork_db));
    {
        var ftxn: ?*lattice_txn = null;
        try std.testing.expectEqual(lattice_error.ok, lattice_begin(fork_db, .read_write, &ftxn));
        var fn1: lattice_node_id = 0;
        try std.testing.expectEqual(lattice_error.ok, lattice_node_create(ftxn, "Branched", &fn1));
        try std.testing.expectEqual(lattice_error.ok, lattice_commit(ftxn));
    }
    var mstats = lattice_merge_stats{};
    try std.testing.expectEqual(lattice_error.ok, lattice_database_merge_fork(db, fork_db, &mstats));
    try std.testing.expectEqual(@as(u64, 1), mstats.nodes_added);
    try std.testing.expectEqual(lattice_error.ok, lattice_close(fork_db));

    var manifest_ptr: ?[*]u8 = null;
    var manifest_len: usize = 0;
    try std.testing.expectEqual(
        lattice_error.ok,
        lattice_database_snapshot_manifest(db, &manifest_ptr, &manifest_len),
    );
    defer lattice_free_bytes(manifest_ptr, manifest_len);
    try std.testing.expect(manifest_len >= 48);
}
