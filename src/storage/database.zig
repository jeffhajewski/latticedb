//! Database: Central coordinator for all LatticeDB components.
//!
//! The Database struct owns and manages all subsystems including storage,
//! graph stores, indexes, and transaction management. It provides the
//! primary API for database operations.

const std = @import("std");
const builtin = @import("builtin");
const compat = @import("compat");
const Allocator = std.mem.Allocator;

const lattice = @import("lattice");

// Core types
const types = lattice.core.types;
const IdKeyOrder = lattice.core.id_key.IdKeyOrder;
const metrics_mod = lattice.core.metrics;
const PageId = types.PageId;
const NodeId = types.NodeId;
const EdgeId = types.EdgeId;
const PropertyValue = types.PropertyValue;
const NULL_PAGE = types.NULL_PAGE;

// Storage layer
const vfs_mod = lattice.storage.vfs;
const PosixVfs = vfs_mod.PosixVfs;
const memory_vfs_mod = lattice.storage.memory_vfs;
const overlay_vfs_mod = lattice.storage.overlay_vfs;
const encrypted_vfs_mod = lattice.storage.encrypted_vfs;
const Vfs = vfs_mod.Vfs;

const page_mod = lattice.storage.page;
const TreeIndex = page_mod.TreeIndex;

const page_manager = lattice.storage.page_manager;
const PageManager = page_manager.PageManager;
const PageManagerError = page_manager.PageManagerError;

const buffer_pool_mod = lattice.storage.buffer_pool;
const BufferPool = buffer_pool_mod.BufferPool;

const btree_mod = lattice.storage.btree;
const BTree = btree_mod.BTree;
const BTreeError = btree_mod.BTreeError;

const wal_mod = lattice.storage.wal;
const WalManager = wal_mod.WalManager;
const WalError = wal_mod.WalError;

const recovery_mod = lattice.storage.recovery;
const journal_mod = lattice.storage.journal;
const checkpoint_mod = lattice.storage.checkpoint;
const blobs_mod = lattice.storage.blobs;
const stream_store_mod = lattice.stream.store;
const stream_payload_mod = lattice.stream.payload;
const changefeed_mod = lattice.stream.changefeed;
pub const StreamBatch = stream_store_mod.Batch;
pub const StreamRecord = stream_store_mod.Record;

// Graph layer
const symbols_mod = lattice.graph.symbols;
const SymbolTable = symbols_mod.SymbolTable;

const node_mod = lattice.graph.node;
const NodeStore = node_mod.NodeStore;

const edge_mod = lattice.graph.edge;
const EdgeStore = edge_mod.EdgeStore;
pub const EdgeRef = edge_mod.EdgeRef;
pub const EdgeRefIterator = edge_mod.EdgeStore.EdgeRefIterator;
pub const CompactStats = page_manager.TruncateStats;
const context_mod = lattice.graph.context;
const search_mod = lattice.graph.search;
const analytics_mod = lattice.graph.analytics;
const diff_mod = lattice.graph.diff;
const entity_resolution_mod = lattice.graph.entity_resolution;
const indexer_mod = lattice.graph.indexer;

/// What a backup did.
pub const BackupStats = struct {
    /// Bytes written to the destination.
    bytes_copied: u64,
    /// Pages in the database at the moment it was captured.
    pages_copied: u32,
    /// Dirty pages flushed to make the source consistent first.
    pages_flushed: u32,
    /// Wall-clock time for the whole operation.
    duration_ns: u64,
};

const replicate_mod = @import("replicate.zig");
pub const id_key_upgrade = lattice.storage.id_key_upgrade;

const label_index_mod = lattice.graph.label_index;
const LabelIndex = label_index_mod.LabelIndex;

const property_index_mod = lattice.graph.property_index;
const PropertyIndex = property_index_mod.PropertyIndex;
const PropertyIndexError = property_index_mod.PropertyIndexError;
const PropertyIndexDefinition = property_index_mod.Definition;
const PropertyIndexEntityKind = property_index_mod.EntityKind;
const PropertyIndexEncoding = property_index_mod.Encoding;
const OverlayLookup = lattice.storage.overlay_lookup.OverlayLookup;

const adjacency_cache_mod = lattice.graph.adjacency_cache;
const AdjacencyCache = adjacency_cache_mod.AdjacencyCache;
pub const CachedEdge = adjacency_cache_mod.CachedEdge;

// FTS
const fts_mod = lattice.fts.index;
const FtsIndex = fts_mod.FtsIndex;
const FtsConfig = fts_mod.FtsConfig;
const FtsError = fts_mod.FtsError;
const fuzzy_mod = lattice.fts.fuzzy;

const scorer_mod = lattice.fts.scorer;
const fts_catalog_mod = lattice.fts.catalog;
const FtsCatalog = fts_catalog_mod.FtsCatalog;
const FtsCatalogError = fts_catalog_mod.FtsCatalogError;
const fts_legacy = lattice.fts.legacy;
const FtsDefinition = fts_catalog_mod.FtsDefinition;
const FtsEntityKind = fts_catalog_mod.FtsEntityKind;
pub const FtsIndexOptions = fts_catalog_mod.FtsIndexOptions;
pub const FtsSearchResult = scorer_mod.ScoredDoc;

// Vector storage and HNSW
const vector_storage_mod = lattice.vector.storage;
const VectorStorage = vector_storage_mod.VectorStorage;
const VectorStorageError = vector_storage_mod.VectorStorageError;
const VectorLocation = vector_storage_mod.VectorLocation;
const vector_distance = lattice.vector.distance;
const vector_catalog_mod = lattice.vector.catalog;
const VectorCatalog = vector_catalog_mod.VectorCatalog;
const VectorCatalogError = vector_catalog_mod.VectorCatalogError;
const VectorDefinition = vector_catalog_mod.VectorDefinition;
const VectorEntityKind = vector_catalog_mod.VectorEntityKind;

const hnsw_mod = lattice.vector.hnsw;
const HnswIndex = hnsw_mod.HnswIndex;
const HnswConfig = hnsw_mod.HnswConfig;
const HnswError = hnsw_mod.HnswError;
pub const VectorSearchResult = hnsw_mod.SearchResult;
pub const VectorMetric = page_mod.FileHeader.VectorMetric;
pub const VectorQuantization = page_mod.FileHeader.VectorQuantization;
pub const VectorConfig = page_mod.FileHeader.VectorConfig;
/// Which nodes a filtered vector search may return; see `vectorSearchWhere`.
pub const VectorFilter = hnsw_mod.Filter;

// Transactions
const txn_mod = lattice.transaction.manager;
const TxnManager = txn_mod.TxnManager;
const Transaction = txn_mod.Transaction;
const TxnMode = txn_mod.TxnMode;
const TxnError = txn_mod.TxnError;
const UndoEntry = txn_mod.UndoEntry;
const UndoOpType = txn_mod.UndoOpType;
const EntityType = txn_mod.EntityType;

const wal_payload = lattice.transaction.wal_payload;
const WalRecordType = wal_mod.WalRecordType;

// Query system
const parser_mod = lattice.query.parser;
const Parser = parser_mod.Parser;
const semantic_mod = lattice.query.semantic;
const SemanticAnalyzer = semantic_mod.SemanticAnalyzer;
const VariableInfo = semantic_mod.VariableInfo;
const planner_mod = lattice.query.planner;
const QueryPlanner = planner_mod.QueryPlanner;
const StorageContext = planner_mod.StorageContext;
const explain_mod = lattice.query.explain;
const executor_mod = lattice.query.executor;
const ExecutionContext = executor_mod.ExecutionContext;
const execute = executor_mod.execute;
const cache_mod = lattice.query.cache;
const QueryCache = cache_mod.QueryCache;

/// Database errors
pub const DatabaseError = error{
    FileNotFound,
    PermissionDenied,
    InvalidDatabase,
    IoError,
    OutOfMemory,
    BufferPoolFull,
    TreeInitFailed,
    AlreadyExists,
    ReadOnly,
    NotFound,
    InvalidArgument,
    TransactionNotActive,
    TransactionReadOnly,
    TransactionConflict,
    TransactionsNotEnabled,
    /// Serialized node/edge payload exceeds the B-tree value limit or could
    /// not be represented by the on-disk value layout.
    ValueTooLarge,
    /// The index the call needs does not exist: an explicit property or
    /// full-text index that was never declared, or the vector index of a
    /// database created without one.
    MissingIndex,
    /// Another process holds a conflicting lock on this database (for example,
    /// a second writer while a writer is already active).
    DatabaseLocked,
    /// `deleteNode` was asked to delete a node that still has relationships.
    /// `detachDeleteNode` deletes them with it.
    NodeHasRelationships,
    /// The open options contradict the vector index configuration the file
    /// records: a different dimension count, metric, or HNSW parameter.
    VectorConfigMismatch,
    /// The file was written by a newer release that allows only releases of
    /// its format or later to write it. It can still be opened read-only.
    NeedsNewerWriter,
    /// The changefeed no longer holds the events after the position a reader
    /// asked to read from: retention or a trim dropped them. The reader has
    /// missed changes; it can start again from the oldest event held.
    ChangesTrimmed,
    /// The changefeed's retention policy is `off`: there are no events to read.
    ChangefeedOff,
    /// The file, or its log, was written by a newer release in a format this
    /// one cannot read at all (its `min_reader_version`, or the log's version,
    /// is above what this build knows). Open it with that release.
    VersionTooNew,
};

pub const SpanOpError = blobs_mod.BlobError || DatabaseError;

fn mapBlobError(err: blobs_mod.BlobError) DatabaseError {
    return switch (err) {
        blobs_mod.BlobError.OutOfMemory => DatabaseError.OutOfMemory,
        blobs_mod.BlobError.BufferPoolFull => DatabaseError.BufferPoolFull,
        blobs_mod.BlobError.Corruption => DatabaseError.InvalidDatabase,
        blobs_mod.BlobError.NotFound => DatabaseError.NotFound,
        blobs_mod.BlobError.InvalidSpanRange,
        blobs_mod.BlobError.InvalidUtf8,
        blobs_mod.BlobError.Utf8BoundarySplit,
        blobs_mod.BlobError.NotTextBlob,
        => DatabaseError.InvalidArgument,
        blobs_mod.BlobError.ValueTooLarge => DatabaseError.ValueTooLarge,
        blobs_mod.BlobError.ActiveReadersPresent => DatabaseError.TransactionConflict,
        blobs_mod.BlobError.IoError => DatabaseError.IoError,
    };
}

/// Query execution errors
pub const QueryError = error{
    /// Query parsing failed
    ParseError,
    /// Semantic analysis failed
    SemanticError,
    /// Query planning failed
    PlanError,
    /// Query execution failed
    ExecutionError,
    /// Out of memory
    OutOfMemory,
};

/// Query pipeline stage where a failure occurred.
pub const QueryFailureStage = enum {
    parse,
    semantic,
    plan,
    execution,
};

/// Source location for query diagnostics.
pub const QueryFailureLocation = struct {
    line: u32,
    column: u32,
    length: u32,
};

/// Structured query failure details.
pub const QueryFailure = struct {
    allocator: Allocator,
    stage: QueryFailureStage,
    message: []const u8,
    code: ?[]const u8 = null,
    location: ?QueryFailureLocation = null,
    /// What failed, beyond the stage: a fault in the query or its data, or
    /// the database underneath it. An execution failure can be either, and
    /// the caller has to be able to tell them apart.
    cause: Cause = .query,

    pub const Cause = enum { query, storage, out_of_memory };

    pub fn deinit(self: *QueryFailure) void {
        self.allocator.free(self.message);
        if (self.code) |c| self.allocator.free(c);
    }

    pub fn toLegacyError(self: QueryFailure) QueryError {
        return switch (self.stage) {
            .parse => QueryError.ParseError,
            .semantic => QueryError.SemanticError,
            .plan => QueryError.PlanError,
            .execution => QueryError.ExecutionError,
        };
    }
};

/// Detailed query execution result.
pub const QueryDetailedResult = union(enum) {
    success: QueryResult,
    failure: QueryFailure,

    pub fn deinit(self: *QueryDetailedResult) void {
        switch (self.*) {
            .success => |*result| result.deinit(),
            .failure => |*failure| failure.deinit(),
        }
    }
};

/// A single value in a query result
pub const ResultValue = union(enum) {
    null_val: void,
    bool_val: bool,
    int_val: i64,
    float_val: f64,
    string_val: []const u8,
    node_id: NodeId,
    edge_id: EdgeId,
    bytes_val: []const u8,
    vector_val: []const f32,
    list_val: []const ResultValue,
    map_val: []const MapEntry,
    span_val: types.Span,

    pub const MapEntry = struct {
        key: []const u8,
        value: ResultValue,
    };

    /// Free all owned memory in this value (recursive for lists/maps)
    pub fn deinit(self: *const ResultValue, allocator: Allocator) void {
        switch (self.*) {
            .string_val => |s| allocator.free(s),
            .bytes_val => |b| allocator.free(b),
            .vector_val => |v| allocator.free(v),
            .list_val => |list| {
                for (list) |*item| {
                    item.deinit(allocator);
                }
                allocator.free(list);
            },
            .map_val => |map| {
                for (map) |*entry| {
                    allocator.free(entry.key);
                    entry.value.deinit(allocator);
                }
                allocator.free(map);
            },
            else => {},
        }
    }

    /// Format for display
    pub fn format(self: ResultValue, writer: anytype) !void {
        switch (self) {
            .null_val => try writer.writeAll("null"),
            .bool_val => |b| try writer.print("{}", .{b}),
            .int_val => |i| try writer.print("{}", .{i}),
            .float_val => |f| try writer.print("{d:.6}", .{f}),
            .string_val => |s| try writer.print("\"{s}\"", .{s}),
            .node_id => |id| try writer.print("Node({d})", .{id}),
            .edge_id => |id| try writer.print("Edge({d})", .{id}),
            .bytes_val => |b| try writer.print("<bytes:{d}>", .{b.len}),
            .vector_val => |v| try writer.print("<vector:{d}>", .{v.len}),
            .list_val => |list| {
                try writer.writeByte('[');
                for (list, 0..) |item, i| {
                    if (i > 0) try writer.writeAll(", ");
                    try item.format(writer);
                }
                try writer.writeByte(']');
            },
            .map_val => |map| {
                try writer.writeByte('{');
                for (map, 0..) |entry, i| {
                    if (i > 0) try writer.writeAll(", ");
                    try writer.print("{s}: ", .{entry.key});
                    try entry.value.format(writer);
                }
                try writer.writeByte('}');
            },
            .span_val => |sp| try writer.print("<span:{d}:{d}+{d}>", .{ sp.blob_id, sp.offset, sp.length }),
        }
    }
};

/// A row in a query result
pub const ResultRow = struct {
    values: []ResultValue,

    pub fn deinit(self: *ResultRow, allocator: Allocator) void {
        for (self.values) |*val| {
            val.deinit(allocator);
        }
        allocator.free(self.values);
    }
};

/// Result of a query execution
pub const QueryResult = struct {
    /// Column names from RETURN clause
    columns: [][]const u8,
    /// Result rows
    rows: []ResultRow,
    /// Allocator used for results
    allocator: Allocator,

    /// Free the query result
    pub fn deinit(self: *QueryResult) void {
        for (self.rows) |*row| {
            row.deinit(self.allocator);
        }
        self.allocator.free(self.rows);
        // Free each column name string
        for (self.columns) |col| {
            self.allocator.free(col);
        }
        self.allocator.free(self.columns);
    }

    /// Get number of rows
    pub fn rowCount(self: *const QueryResult) usize {
        return self.rows.len;
    }

    /// Get number of columns
    pub fn columnCount(self: *const QueryResult) usize {
        return self.columns.len;
    }
};

/// Database configuration
pub const DatabaseConfig = struct {
    /// Buffer pool size in bytes. 0, the default, means not set: the
    /// `LATTICE_BUFFER_POOL_MB` environment variable if it is set, else a size
    /// from the enabled features (16 MB, plus 12 MB each for full-text search
    /// and vectors). A size set here wins over the environment, as with
    /// `sync_mode` and `full_fsync`.
    buffer_pool_size: usize = 0,
    /// Enable write-ahead logging
    enable_wal: bool = true,
    /// Enable full-text search
    enable_fts: bool = true,
    /// FTS configuration
    fts_config: FtsConfig = .{},
    /// Create the vector index if the database does not have one.
    ///
    /// A database whose file records a vector index opens with it whatever
    /// this says, configured as the file records it. Setting this as well
    /// asserts the configuration below: `vector_dimensions` and every vector
    /// field that is not null must match the file, or the open fails with
    /// `VectorConfigMismatch` rather than reading the index wrongly.
    enable_vector: bool = false,
    /// Vector dimensions, 1..4096, for a new index. With `enable_vector`,
    /// 0 means "the file's": it opens a database that has an index, and
    /// fails with `InvalidArgument` where one would have to be created.
    vector_dimensions: u16 = 128,
    /// How the vector index measures distance, for a new index. Null means
    /// the file's, or cosine for a new index. Fixed once the index exists.
    vector_metric: ?VectorMetric = null,
    /// HNSW connections per node, 2..32, for a new index (layer 0 keeps
    /// twice as many). Null means the file's, or 16. Fixed once the index
    /// exists: it decides the layout of the index's pages.
    vector_m: ?u16 = null,
    /// HNSW candidate list size while building, 1..4096, for a new index.
    /// Null means the file's, or 200. Fixed once the index exists.
    vector_ef_construction: ?u16 = null,
    /// Hot-tier vector quantization for a new index (`sq8`, `sq4`, `bq1`, or `f32`).
    /// Null means the file's, or `sq8` (8-bit scalar quantization + cold `f32` rescore).
    /// `bq1` (1-bit Hadamard binary quantization) requires `vector_dimensions >= 1024`.
    vector_quantization: ?VectorQuantization = null,
    /// Keep an in-memory adjacency cache. Only `getOutgoingEdgesCached` reads
    /// it; the query engine and the C API do not, so for them it speeds up
    /// nothing and costs a hash lookup for each committed edge change.
    enable_adjacency_cache: bool = false,
    /// Enable query cache for parsed ASTs
    enable_query_cache: bool = true,
    /// Maximum number of cached query entries
    query_cache_size: u32 = 128,
    /// Policy for checkpointing automatically as the WAL grows.
    ///
    /// Without this the WAL only resets when the database is closed, so a
    /// long-running process accumulates frames without limit and pays for them
    /// again in recovery time. Set to null to opt out and manage checkpoints by
    /// hand. The default leaves `max_wal_frames` unset, which scales the
    /// interval to the buffer pool the database opens with (see
    /// `AutoCheckpointConfig.defaultMaxWalFrames`).
    auto_checkpoint: ?checkpoint_mod.AutoCheckpointConfig = .{},

    /// On macOS, make every sync ask the drive to flush its cache
    /// (F_FULLFSYNC). Plain fsync there returns once the drive has the data,
    /// so a commit survives a process or OS crash but not necessarily a power
    /// cut. Off by default because it costs several milliseconds per commit.
    /// No effect on other platforms, where fsync already asks for the flush.
    ///
    /// Null, the default, means off unless `LATTICE_FULL_FSYNC` is set to
    /// `1`/`true` or `0`/`false` in the environment. A value set here wins
    /// over the environment: the variable is a default for code that does
    /// not choose, not an override of code that does.
    full_fsync: ?bool = null,

    /// When a commit waits for the disk.
    ///
    /// `.full`, the default, syncs the log on every commit: a transaction
    /// that has returned survives a power cut. `.normal` hands the commit to
    /// the operating system and returns; it survives the process being
    /// killed, and reaches the disk at the next checkpoint or `sync()`, so a
    /// power cut or an OS crash can lose the most recent commits. They are
    /// lost from the end only, and the database stays consistent. Most of
    /// the time a small write transaction takes is this one fsync.
    ///
    /// Null, the default, means `.full` unless `LATTICE_SYNC_MODE` is set to
    /// `normal` or `full` in the environment. A value set here wins over the
    /// environment, as with `full_fsync`.
    sync_mode: ?SyncMode = null,

    /// How much of the changefeed (`__lattice_changes`) to keep.
    ///
    /// The file records its policy. Null, the default, keeps whatever the
    /// file records, which for a file that records none is to keep every
    /// event. A value set here replaces the file's policy when the database
    /// is opened for writing; a read-only open never changes it. A new
    /// database with no value here takes `LATTICE_CHANGEFEED_RETENTION` from
    /// the environment if it is set (`all`, `off`, `last:<n>`, `age:<d>`).
    ///
    /// Retention acts at checkpoints (without a log, at flushes) and on
    /// `trimChangefeed`, oldest events first. `off` writes no events at all.
    changefeed_retention: ?changefeed_mod.Retention = null,

    /// How a database this open creates writes ids as B-tree keys.
    ///
    /// `.big`, the default, is format 5: node, edge and document ids are
    /// stored in id order, so ids handed out in sequence append to the
    /// trees, which stay full, and scans return ascending ids. Such a file
    /// needs this release or a later one to open it. `.little` lays the
    /// file out as 0.17 and 0.18 do, slower to load and larger, but those
    /// releases can still open it (read-only, once this release has written
    /// it; see `FileHeader.min_writer_version`).
    ///
    /// Only a new database takes this. An existing file keeps the order it
    /// was created with, whatever this says: the order is part of the file.
    new_database_id_keys: IdKeyOrder = .big,

    /// Uncompressed chunk target size in bytes for content-addressed `BLOBS`
    /// (`4 KiB .. 256 KiB`, default `32 KiB`).
    blob_chunk_size: u32 = blobs_mod.DEFAULT_CHUNK_SIZE,

    pub const SyncMode = enum { full, normal };

    pub fn effectiveSyncMode(self: DatabaseConfig) SyncMode {
        if (self.sync_mode) |mode| return mode;
        if (std.c.getenv("LATTICE_SYNC_MODE")) |value| {
            const text = std.mem.span(value);
            if (std.ascii.eqlIgnoreCase(text, "normal")) return .normal;
            if (std.ascii.eqlIgnoreCase(text, "full")) return .full;
        }
        return .full;
    }

    pub fn effectiveFullFsync(self: DatabaseConfig) bool {
        if (self.full_fsync) |enabled| return enabled;
        if (std.c.getenv("LATTICE_FULL_FSYNC")) |value| {
            const text = std.mem.span(value);
            if (std.mem.eql(u8, text, "1") or std.ascii.eqlIgnoreCase(text, "true")) return true;
            if (std.mem.eql(u8, text, "0") or std.ascii.eqlIgnoreCase(text, "false")) return false;
        }
        return false;
    }

    /// Compute effective buffer pool size based on enabled features.
    /// Priority: explicit buffer_pool_size > LATTICE_BUFFER_POOL_MB > auto-sizing.
    /// The variable is a default for code that does not choose a size, not an
    /// override of code that does.
    /// Auto-sizing:
    /// - Base: 16MB for graph operations (covers ~50K edges comfortably)
    /// - FTS enabled: +12MB (dictionary B+Tree, posting lists)
    /// - Vector enabled: +12MB (HNSW connections, vector pages)
    pub fn effectiveBufferPoolSize(self: DatabaseConfig) usize {
        if (self.buffer_pool_size > 0) {
            return self.buffer_pool_size;
        }
        if (environmentBufferPoolSize()) |size| return size;

        const base_size: usize = 16 * 1024 * 1024; // 16MB
        const fts_size: usize = if (self.enable_fts) 12 * 1024 * 1024 else 0; // +12MB
        const vector_size: usize = if (self.enable_vector) 12 * 1024 * 1024 else 0; // +12MB

        return base_size + fts_size + vector_size;
    }

    /// The size `LATTICE_BUFFER_POOL_MB` asks for, or null when it is unset or
    /// not a positive whole number of megabytes.
    pub fn environmentBufferPoolSize() ?usize {
        const mb_z = std.c.getenv("LATTICE_BUFFER_POOL_MB") orelse return null;
        const mb = std.fmt.parseInt(usize, std.mem.span(mb_z), 10) catch return null;
        if (mb == 0) return null;
        return std.math.mul(usize, mb, 1024 * 1024) catch null;
    }
};

/// Options for opening a database
pub const OpenOptions = struct {
    /// Create the database if it doesn't exist
    create: bool = false,
    /// Open in read-only mode
    read_only: bool = false,
    /// Page size in bytes, only used when creating a new database file
    page_size: u32 = types.DEFAULT_PAGE_SIZE,
    /// Database configuration
    config: DatabaseConfig = .{},
    /// Take a lock on the file so processes cannot corrupt each other.
    ///
    /// On POSIX, a read-write handle locks the writer slot exclusively while
    /// read-only handles share the snapshot slot, enabling concurrent readers
    /// alongside a single active writer. Conflicting writers fail immediately
    /// with `DatabaseLocked` rather than hanging.
    ///
    /// Turn this off only where file locking does not work, such as certain
    /// network filesystems.
    lock: bool = true,
    /// Optional secret or passphrase for encrypted-at-rest database vaults
    /// (`EncryptedVfs`, XChaCha20-Poly1305 AEAD). When null or empty on native
    /// builds (`builtin.os.tag != .wasi`), falls back to the
    /// `LATTICE_ENCRYPTION_KEY` environment variable if set and non-empty.
    encryption_key: ?[]const u8 = null,
};

/// Resolve the effective encryption key from `OpenOptions` or `LATTICE_ENCRYPTION_KEY`.
pub fn effectiveEncryptionKey(options: OpenOptions) ?[]const u8 {
    if (options.encryption_key) |key| {
        if (key.len > 0) return key;
    }
    if (comptime builtin.os.tag != .wasi) {
        if (std.c.getenv("LATTICE_ENCRYPTION_KEY")) |val| {
            const span = std.mem.span(val);
            if (span.len > 0) return span;
        }
    }
    return null;
}

/// The vector configuration the open options ask for, for a new index.
fn requestedVectorConfig(config: DatabaseConfig) DatabaseError!VectorConfig {
    if (!types.isValidVectorDimensions(config.vector_dimensions)) return DatabaseError.InvalidArgument;
    const quantization = config.vector_quantization orelse .sq8;
    if (!quantization.isValidForDimensions(config.vector_dimensions)) return DatabaseError.InvalidArgument;
    const m = config.vector_m orelse 16;
    const ef_construction = config.vector_ef_construction orelse 200;
    return .{
        .dimensions = config.vector_dimensions,
        .metric = config.vector_metric orelse .cosine,
        .m = m,
        .m_max0 = 2 * m,
        .ef_construction = ef_construction,
        .quantization = quantization,
    };
}

/// Refuse vector options this release cannot honour, whatever the file holds.
fn validateVectorOptions(config: DatabaseConfig) DatabaseError!void {
    // Zero dimensions with vectors on means "whatever the file has", which
    // only a database that has an index can answer.
    if (config.enable_vector and config.vector_dimensions != 0 and
        !types.isValidVectorDimensions(config.vector_dimensions))
    {
        return DatabaseError.InvalidArgument;
    }
    if (config.vector_metric) |metric| switch (metric) {
        .cosine, .euclidean, .dot_product => {},
        _ => return DatabaseError.InvalidArgument,
    };
    if (config.vector_quantization) |quant| {
        switch (quant) {
            .sq8, .sq4, .bq1, .f32 => {},
            _ => return DatabaseError.InvalidArgument,
        }
        if (config.enable_vector and config.vector_dimensions != 0 and
            !quant.isValidForDimensions(config.vector_dimensions))
        {
            return DatabaseError.InvalidArgument;
        }
    }
    if (config.vector_m) |m| if (m < 2 or m > 32) return DatabaseError.InvalidArgument;
    if (config.vector_ef_construction) |ef| if (ef < 1 or ef > 4096) return DatabaseError.InvalidArgument;
}

/// Whether the open options contradict the configuration the file holds.
///
/// Everything the caller states must match: the dimensions when vectors are
/// asked for, and each of metric, m and ef_construction that is not left
/// null. Dimensions, metric and m decide how the stored pages are read and
/// what a distance means. ef_construction does neither, but a caller who
/// names one expects the index to be built with it, and silently building
/// with another would be the same surprise in a smaller form.
fn checkVectorOptions(config: DatabaseConfig, file: VectorConfig) DatabaseError!void {
    if (config.enable_vector and config.vector_dimensions != 0 and config.vector_dimensions != file.dimensions) {
        return DatabaseError.VectorConfigMismatch;
    }
    if (config.vector_metric) |metric| if (metric != file.metric) return DatabaseError.VectorConfigMismatch;
    if (config.vector_quantization) |quant| if (quant != file.quantization) return DatabaseError.VectorConfigMismatch;
    if (config.vector_m) |m| if (m != file.m) return DatabaseError.VectorConfigMismatch;
    if (config.vector_ef_construction) |ef| if (ef != file.ef_construction) return DatabaseError.VectorConfigMismatch;
}

/// The dimensions a file written before format 4 gave its vector index.
///
/// Such a file records no configuration, but everything else about it is
/// known: 0.16.0 could set only the dimensions, and it wrote them into the
/// header of every vector page. Null when the page cannot be read as one.
fn legacyVectorDimensions(allocator: Allocator, pm: *PageManager, first_page: PageId) ?u16 {
    if (first_page == NULL_PAGE or !pm.isValidPage(first_page)) return null;
    const page_alignment = comptime std.mem.Alignment.fromByteUnits(4096);
    const buf = allocator.alignedAlloc(u8, page_alignment, pm.getPageSize()) catch return null;
    defer allocator.free(buf);
    pm.readPage(first_page, buf) catch return null;
    if (buf[0] != @intFromEnum(page_mod.PageType.vector_data)) return null;
    const dimensions = vector_storage_mod.VectorPageHeader.read(buf).dimensions;
    if (!types.isValidVectorDimensions(dimensions)) return null;
    return dimensions;
}

/// The vector index a database opens with, or null for none.
///
/// The file decides when it has an index: its recorded configuration, or for
/// a file from before format 4, the one inferred from its vector pages. Only
/// when it has none do the options decide, by asking for one.
fn resolveVectorConfig(allocator: Allocator, pm: *PageManager, config: DatabaseConfig) DatabaseError!?VectorConfig {
    try validateVectorOptions(config);
    const header = pm.getHeader();
    if (header.storedVectorConfig()) |stored| {
        try checkVectorOptions(config, stored);
        return stored;
    }
    const file_has_vectors = header.vector_segment_page != NULL_PAGE or
        header.getTreeRoot(.hnsw_node) != NULL_PAGE;
    if (file_has_vectors) {
        if (legacyVectorDimensions(allocator, pm, header.vector_segment_page)) |dimensions| {
            const legacy = VectorConfig.legacy(dimensions);
            try checkVectorOptions(config, legacy);
            return legacy;
        }
    }
    if (!config.enable_vector) return null;
    return try requestedVectorConfig(config);
}

fn hnswConfigFor(config: VectorConfig) HnswConfig {
    return .{
        .dimensions = config.dimensions,
        .m = config.m,
        .m_max0 = config.m_max0,
        .ef_construction = config.ef_construction,
        .metric = switch (config.metric) {
            .euclidean => .euclidean,
            .dot_product => .inner_product,
            else => .cosine,
        },
    };
}

fn mapWalInitError(err: WalError) DatabaseError {
    return switch (err) {
        WalError.IoError => DatabaseError.IoError,
        WalError.VersionTooNew => DatabaseError.VersionTooNew,
        WalError.InvalidMagic,
        WalError.UuidMismatch,
        WalError.VersionMismatch,
        WalError.ChecksumMismatch,
        WalError.CorruptedFrame,
        => DatabaseError.InvalidDatabase,
        WalError.RecordTooLarge,
        WalError.EndOfLog,
        => DatabaseError.IoError,
    };
}

fn mapTxnError(err: TxnError) DatabaseError {
    return switch (err) {
        TxnError.NotActive => DatabaseError.TransactionNotActive,
        TxnError.ReadOnly => DatabaseError.TransactionReadOnly,
        TxnError.NotFound => DatabaseError.NotFound,
        TxnError.TooManyTransactions => DatabaseError.OutOfMemory,
        TxnError.SavepointNotFound => DatabaseError.InvalidArgument,
        TxnError.RecordTooLarge => DatabaseError.ValueTooLarge,
        TxnError.WalError => DatabaseError.IoError,
        TxnError.Conflict => DatabaseError.TransactionConflict,
        TxnError.OutOfMemory => DatabaseError.OutOfMemory,
    };
}

fn mapPropertyIndexError(err: PropertyIndexError) DatabaseError {
    return switch (err) {
        PropertyIndexError.NotFound => DatabaseError.MissingIndex,
        PropertyIndexError.AlreadyExists => DatabaseError.AlreadyExists,
        PropertyIndexError.OutOfMemory => DatabaseError.OutOfMemory,
        PropertyIndexError.InvalidData => DatabaseError.InvalidDatabase,
        PropertyIndexError.IoError => DatabaseError.IoError,
    };
}

fn mapFtsCatalogError(err: FtsCatalogError) DatabaseError {
    return switch (err) {
        FtsCatalogError.NotFound => DatabaseError.MissingIndex,
        FtsCatalogError.AlreadyExists => DatabaseError.AlreadyExists,
        FtsCatalogError.OutOfMemory => DatabaseError.OutOfMemory,
        FtsCatalogError.InvalidData => DatabaseError.InvalidDatabase,
        FtsCatalogError.IoError => DatabaseError.IoError,
    };
}

fn mapFtsError(err: FtsError) DatabaseError {
    return switch (err) {
        FtsError.NotFound => DatabaseError.NotFound,
        FtsError.OutOfMemory => DatabaseError.OutOfMemory,
        FtsError.InvalidQuery => DatabaseError.InvalidArgument,
        FtsError.PhraseNeedsPositions => DatabaseError.InvalidArgument,
        else => DatabaseError.IoError,
    };
}

fn shouldResetWalForNewDatabase(err: WalError) bool {
    return switch (err) {
        WalError.InvalidMagic,
        WalError.UuidMismatch,
        WalError.VersionMismatch,
        WalError.VersionTooNew,
        WalError.ChecksumMismatch,
        WalError.CorruptedFrame,
        => true,
        else => false,
    };
}

const TxnNodeState = struct {
    exists: bool,
    created_in_txn: bool = false,
    arena_owned: bool = false,
    properties_cap: u16 = 0,
    labels: []symbols_mod.SymbolId,
    properties: []node_mod.Property,

    fn clone(self: TxnNodeState, allocator: Allocator) Allocator.Error!TxnNodeState {
        const labels = try cloneSymbolIds(allocator, self.labels);
        errdefer allocator.free(labels);
        return .{
            .exists = self.exists,
            .created_in_txn = self.created_in_txn,
            .labels = labels,
            .properties = try cloneProperties(allocator, self.properties),
        };
    }

    fn toNode(self: TxnNodeState, allocator: Allocator, node_id: NodeId) Allocator.Error!node_mod.Node {
        const labels = try cloneSymbolIds(allocator, self.labels);
        errdefer allocator.free(labels);
        return .{
            .id = node_id,
            .labels = labels,
            .properties = try cloneProperties(allocator, self.properties),
        };
    }

    fn deinit(self: *TxnNodeState, allocator: Allocator) void {
        if (!self.arena_owned) {
            allocator.free(self.labels);
            freeProperties(allocator, self.properties);
        }
        self.* = undefined;
    }
};

const TxnEdgeState = struct {
    exists: bool,
    created_in_txn: bool = false,
    arena_owned: bool = false,
    properties_cap: u16 = 0,
    source: NodeId,
    target: NodeId,
    edge_type: symbols_mod.SymbolId,
    properties: []node_mod.Property,

    fn clone(self: TxnEdgeState, allocator: Allocator) Allocator.Error!TxnEdgeState {
        return .{
            .exists = self.exists,
            .created_in_txn = self.created_in_txn,
            .source = self.source,
            .target = self.target,
            .edge_type = self.edge_type,
            .properties = try cloneProperties(allocator, self.properties),
        };
    }

    fn toEdge(self: TxnEdgeState, allocator: Allocator, edge_id: EdgeId) Allocator.Error!edge_mod.Edge {
        return .{
            .id = edge_id,
            .source = self.source,
            .target = self.target,
            .edge_type = self.edge_type,
            .properties = try cloneProperties(allocator, self.properties),
        };
    }

    fn deinit(self: *TxnEdgeState, allocator: Allocator) void {
        if (!self.arena_owned) {
            freeProperties(allocator, self.properties);
        }
        self.* = undefined;
    }
};

const TxnVectorState = union(enum) {
    absent: void,
    value: []f32,

    fn clone(self: TxnVectorState, allocator: Allocator) Allocator.Error!TxnVectorState {
        return switch (self) {
            .absent => .{ .absent = {} },
            .value => |vector| .{ .value = try allocator.dupe(f32, vector) },
        };
    }

    fn deinit(self: *TxnVectorState, allocator: Allocator) void {
        switch (self.*) {
            .absent => {},
            .value => |vector| allocator.free(vector),
        }
        self.* = undefined;
    }
};

const TxnStreamAppend = struct {
    stream: []u8,
    kind: []u8,
    payload: PropertyValue,
    sequence: ?u64 = null,

    fn deinit(self: *TxnStreamAppend, allocator: Allocator) void {
        allocator.free(self.stream);
        allocator.free(self.kind);
        self.payload.deinit(allocator);
        self.* = undefined;
    }
};

const TxnStreamOffset = struct {
    stream: []u8,
    consumer: []u8,
    sequence: u64,

    fn deinit(self: *TxnStreamOffset, allocator: Allocator) void {
        allocator.free(self.stream);
        allocator.free(self.consumer);
        self.* = undefined;
    }
};

const TxnStreamTrim = struct {
    stream: []u8,
    through_sequence: u64,

    fn deinit(self: *TxnStreamTrim, allocator: Allocator) void {
        allocator.free(self.stream);
        self.* = undefined;
    }
};

const RecentSymbol = struct {
    buf: [32]u8 = undefined,
    len: u8 = 0,
    id: symbols_mod.SymbolId = 0,
};

const TxnStagedBlob = struct {
    blob_id: u64,
    is_text: bool,
    hash: [32]u8,
    data: []u8,
};

const TxnOverlay = struct {
    node_states: std.AutoHashMapUnmanaged(NodeId, TxnNodeState) = .{},
    edge_states: std.AutoHashMapUnmanaged(EdgeId, TxnEdgeState) = .{},
    /// The edges in `edge_states` that exist, under each of their two
    /// endpoints, so reading one node's relationships looks at that node's
    /// pending edges instead of every pending edge of the transaction.
    /// Endpoints never change, so an edge is added once, when it first
    /// exists here, and never removed; a later state that deletes it fails
    /// the `exists` check where it is read.
    edges_by_node: std.AutoHashMapUnmanaged(NodeId, std.ArrayListUnmanaged(EdgeId)) = .{},
    vector_states: std.AutoHashMapUnmanaged(NodeId, TxnVectorState) = .{},
    stream_appends: std.ArrayListUnmanaged(TxnStreamAppend) = .empty,
    stream_offsets: std.ArrayListUnmanaged(TxnStreamOffset) = .empty,
    stream_trims: std.ArrayListUnmanaged(TxnStreamTrim) = .empty,
    /// Highest sequence staged so far for each stream this transaction
    /// appends to, so the next append costs one lookup instead of a scan of
    /// every earlier append. Keys borrow the `stream` slice of the first
    /// append to that stream, which lives as long as the overlay.
    stream_last_sequences: std.StringHashMapUnmanaged(u64) = .empty,
    /// The changefeed events of this transaction, staged at commit.
    changefeed: changefeed_mod.Batch = .{},
    /// The ids of `node_states` and `edge_states` in ascending order, sorted
    /// once at commit when the stored states are read, and used again to
    /// stage the changefeed and to apply.
    sorted_node_ids: ?[]NodeId = null,
    sorted_edge_ids: ?[]EdgeId = null,
    arena_state: std.heap.ArenaAllocator.State = .{},
    has_non_arena_nodes: bool = false,
    has_non_arena_edges: bool = false,
    ascending_nodes_only: bool = true,
    last_staged_node_id: NodeId = 0,
    staged_node_order: std.ArrayListUnmanaged(NodeId) = .empty,
    ascending_edges_only: bool = true,
    last_staged_edge_id: EdgeId = 0,
    staged_edge_order: std.ArrayListUnmanaged(EdgeId) = .empty,
    recent_symbols: [8]RecentSymbol = [_]RecentSymbol{.{}} ** 8,
    recent_symbol_cursor: u8 = 0,
    has_staged_writes: bool = false,
    /// Staged nodes by indexed value, for index lookups in the transaction.
    node_lookup: OverlayLookup = .{},
    /// Staged edges by indexed value.
    edge_lookup: OverlayLookup = .{},
    /// What the store holds for each node and edge in `node_states` and
    /// `edge_states`, read once when the transaction commits, for the
    /// readers' snapshots, the changefeed, the log and the apply alike. A
    /// record the store does not hold has no entry.
    stored_nodes: std.AutoHashMapUnmanaged(NodeId, TxnNodeState) = .{},
    stored_edges: std.AutoHashMapUnmanaged(EdgeId, TxnEdgeState) = .{},
    staged_blobs: std.ArrayListUnmanaged(TxnStagedBlob) = .empty,
    staged_blob_by_hash: std.AutoHashMapUnmanaged(blobs_mod.HashLookupKey, usize) = .{},
    staged_blob_by_id: std.AutoHashMapUnmanaged(u64, usize) = .{},
    packed_blobs: ?blobs_mod.PackedBatch = null,
    blob_ref_deltas: std.AutoHashMapUnmanaged(u64, i64) = .{},

    fn hasChanges(self: *const TxnOverlay) bool {
        return self.has_staged_writes;
    }

    fn markDirty(self: *TxnOverlay) void {
        self.has_staged_writes = true;
    }

    fn noteNewStagedNodeId(self: *TxnOverlay, allocator: Allocator, node_id: NodeId) void {
        if (!self.ascending_nodes_only) return;
        if (self.staged_node_order.items.len > 0 and node_id <= self.last_staged_node_id) {
            self.ascending_nodes_only = false;
            return;
        }
        self.staged_node_order.append(allocator, node_id) catch {
            self.ascending_nodes_only = false;
            return;
        };
        self.last_staged_node_id = node_id;
    }

    fn noteNewStagedEdgeId(self: *TxnOverlay, allocator: Allocator, edge_id: EdgeId) void {
        if (!self.ascending_edges_only) return;
        if (self.staged_edge_order.items.len > 0 and edge_id <= self.last_staged_edge_id) {
            self.ascending_edges_only = false;
            return;
        }
        self.staged_edge_order.append(allocator, edge_id) catch {
            self.ascending_edges_only = false;
            return;
        };
        self.last_staged_edge_id = edge_id;
    }

    fn clearSortedIds(self: *TxnOverlay, allocator: Allocator) void {
        if (self.sorted_node_ids) |ids| allocator.free(ids);
        if (self.sorted_edge_ids) |ids| allocator.free(ids);
        self.sorted_node_ids = null;
        self.sorted_edge_ids = null;
    }

    /// The sorted node ids, if they were sorted for the overlay as it is.
    fn sortedNodeIds(self: *const TxnOverlay) ?[]const NodeId {
        if (self.sorted_node_ids) |ids| {
            if (ids.len == self.node_states.count()) return ids;
        }
        if (self.ascending_nodes_only and self.staged_node_order.items.len == self.node_states.count()) {
            return self.staged_node_order.items;
        }
        return null;
    }

    /// The sorted edge ids, if they were sorted for the overlay as it is.
    fn sortedEdgeIds(self: *const TxnOverlay) ?[]const EdgeId {
        if (self.sorted_edge_ids) |ids| {
            if (ids.len == self.edge_states.count()) return ids;
        }
        if (self.ascending_edges_only and self.staged_edge_order.items.len == self.edge_states.count()) {
            return self.staged_edge_order.items;
        }
        return null;
    }

    fn deinit(self: *TxnOverlay, allocator: Allocator) void {
        if (self.has_non_arena_nodes) {
            var node_iter = self.node_states.iterator();
            while (node_iter.next()) |entry| {
                entry.value_ptr.deinit(allocator);
            }
        }
        self.node_states.deinit(allocator);

        if (self.has_non_arena_edges) {
            var edge_iter = self.edge_states.iterator();
            while (edge_iter.next()) |entry| {
                entry.value_ptr.deinit(allocator);
            }
        }
        self.edge_states.deinit(allocator);

        self.staged_node_order.deinit(allocator);
        self.staged_edge_order.deinit(allocator);
        var arena = self.arena_state.promote(allocator);
        arena.deinit();

        var by_node_iter = self.edges_by_node.valueIterator();
        while (by_node_iter.next()) |list| list.deinit(allocator);
        self.edges_by_node.deinit(allocator);

        var vector_iter = self.vector_states.iterator();
        while (vector_iter.next()) |entry| {
            entry.value_ptr.deinit(allocator);
        }
        self.vector_states.deinit(allocator);

        self.stream_last_sequences.deinit(allocator);
        self.changefeed.deinit(allocator);
        self.clearSortedIds(allocator);
        for (self.stream_appends.items) |*append| {
            append.deinit(allocator);
        }
        self.stream_appends.deinit(allocator);

        for (self.stream_offsets.items) |*offset| {
            offset.deinit(allocator);
        }
        self.stream_offsets.deinit(allocator);

        for (self.stream_trims.items) |*trim| {
            trim.deinit(allocator);
        }
        self.stream_trims.deinit(allocator);

        self.node_lookup.deinit(allocator);
        self.edge_lookup.deinit(allocator);
        self.clearStored(allocator);
        self.stored_nodes.deinit(allocator);
        self.stored_edges.deinit(allocator);

        for (self.staged_blobs.items) |sb| {
            allocator.free(sb.data);
        }
        self.staged_blobs.deinit(allocator);
        self.staged_blob_by_hash.deinit(allocator);
        self.staged_blob_by_id.deinit(allocator);
        self.clearPreparedBlobs(allocator);
        self.blob_ref_deltas.deinit(allocator);

        self.* = .{};
    }

    fn clearPreparedBlobs(self: *TxnOverlay, allocator: Allocator) void {
        if (self.packed_blobs) |*pb| {
            pb.deinit(allocator);
            self.packed_blobs = null;
        }
        self.blob_ref_deltas.clearRetainingCapacity();
    }

    fn clearStored(self: *TxnOverlay, allocator: Allocator) void {
        var node_iter = self.stored_nodes.valueIterator();
        while (node_iter.next()) |state| state.deinit(allocator);
        self.stored_nodes.clearRetainingCapacity();
        var edge_iter = self.stored_edges.valueIterator();
        while (edge_iter.next()) |state| state.deinit(allocator);
        self.stored_edges.clearRetainingCapacity();
    }
};

fn cloneSymbolIds(allocator: Allocator, labels: []const symbols_mod.SymbolId) Allocator.Error![]symbols_mod.SymbolId {
    return allocator.dupe(symbols_mod.SymbolId, labels);
}

fn cloneProperties(allocator: Allocator, properties: []const node_mod.Property) Allocator.Error![]node_mod.Property {
    const cloned = try allocator.alloc(node_mod.Property, properties.len);
    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |*prop| {
            var value = prop.value;
            value.deinit(allocator);
        }
        allocator.free(cloned);
    }

    for (properties, 0..) |prop, i| {
        cloned[i] = .{
            .key_id = prop.key_id,
            .value = try prop.value.clone(allocator),
        };
        initialized += 1;
    }
    return cloned;
}

fn freeProperties(allocator: Allocator, properties: []node_mod.Property) void {
    for (properties) |*prop| {
        var value = prop.value;
        value.deinit(allocator);
    }
    allocator.free(properties);
}

/// Set property `key_id` to a copy of `value` in an owned property list, or
/// remove it when `value` is null, changing nothing else: the other values
/// stay where they are rather than being copied. Returns whether the list
/// changed. On failure the list is as it was.
fn editProperties(
    allocator: Allocator,
    properties: *[]node_mod.Property,
    key_id: symbols_mod.SymbolId,
    value: ?PropertyValue,
) Allocator.Error!bool {
    const index: ?usize = for (properties.*, 0..) |prop, i| {
        if (prop.key_id == key_id) break i;
    } else null;

    const new_value = value orelse {
        const i = index orelse return false;
        const kept = try allocator.alloc(node_mod.Property, properties.len - 1);
        @memcpy(kept[0..i], properties.*[0..i]);
        @memcpy(kept[i..], properties.*[i + 1 ..]);
        var removed = properties.*[i].value;
        removed.deinit(allocator);
        allocator.free(properties.*);
        properties.* = kept;
        return true;
    };

    var copy = try new_value.clone(allocator);
    if (index) |i| {
        var old = properties.*[i].value;
        properties.*[i].value = copy;
        old.deinit(allocator);
        return true;
    }
    const grown = allocator.realloc(properties.*, properties.len + 1) catch |err| {
        copy.deinit(allocator);
        return err;
    };
    grown[grown.len - 1] = .{ .key_id = key_id, .value = copy };
    properties.* = grown;
    return true;
}

fn emptySymbolIds(allocator: Allocator) Allocator.Error![]symbols_mod.SymbolId {
    return allocator.alloc(symbols_mod.SymbolId, 0);
}

fn emptyProperties(allocator: Allocator) Allocator.Error![]node_mod.Property {
    return allocator.alloc(node_mod.Property, 0);
}

/// The keys of an id-keyed map in ascending order, or null when there are
/// fewer than two or the copy cannot be allocated (the caller then walks
/// the map in its own order).
fn sortedKeysAlloc(comptime K: type, allocator: Allocator, map: anytype) ?[]K {
    if (map.count() < 2) return null;
    const keys = allocator.alloc(K, map.count()) catch return null;
    var iter = map.keyIterator();
    var i: usize = 0;
    while (iter.next()) |key| : (i += 1) keys[i] = key.*;
    std.mem.sortUnstable(K, keys, {}, std.sort.asc(K));
    return keys;
}

/// The keys of an id-keyed map in ascending order, always (unlike
/// sortedKeysAlloc, which may fall back to the map's own order).
fn sortedIdsAlloc(comptime K: type, allocator: Allocator, map: anytype) Allocator.Error![]K {
    const keys = try allocator.alloc(K, map.count());
    var iter = map.keyIterator();
    var i: usize = 0;
    while (iter.next()) |key| : (i += 1) keys[i] = key.*;
    std.mem.sortUnstable(K, keys, {}, std.sort.asc(K));
    return keys;
}

fn containsSymbolId(values: []const symbols_mod.SymbolId, needle: symbols_mod.SymbolId) bool {
    for (values) |value| {
        if (value == needle) return true;
    }
    return false;
}

fn findPropertyById(
    properties: []const node_mod.Property,
    key_id: symbols_mod.SymbolId,
) ?node_mod.Property {
    for (properties) |prop| {
        if (prop.key_id == key_id) return prop;
    }
    return null;
}

/// The text a full-text definition would index on an entity, if there is any.
///
/// The property has to be present and hold a string. A missing property, a
/// number, or a list is not text and is left out rather than rendered into some
/// string form of itself: a search for `42` matching an integer property would be
/// a different feature with different rules, and quietly doing half of it here
/// would make the results hard to explain.
fn ftsTextOf(definition: FtsDefinition, properties: []const node_mod.Property) ?[]const u8 {
    const property = findPropertyById(properties, definition.property_id) orelse return null;
    return switch (property.value) {
        .string_val => |text| text,
        else => null,
    };
}

/// Frames an in-memory database keeps beyond the size of the database itself.
///
/// This is a floor rather than a tuning knob: a pool with nowhere to put the next
/// page fails the query outright instead of slowing it down, so it has to cover
/// the largest set of pages pinned at once.
///
/// Sixty-four is a measured number with a wide margin, not a guess. Four frames
/// were enough to complete a deep variable-length traversal, a filtered scan, a
/// full-text search, and a bulk write over a fifteen-hundred node graph with
/// edges and a text index. The engine simply does not hold many pages pinned
/// simultaneously.
///
/// The margin covers what that measurement did not: it was single threaded, and
/// concurrent readers each pin pages of their own. Sixteen times the observed
/// requirement is cheap insurance at 256 KB.
///
/// Note also where this number applies. An in-memory database gets the smaller
/// of the configured budget and this many frames, so in practice it is the size
/// of that pool rather than a floor under it. Dirty pages are held in overflow
/// frames beyond it until the next flush.
const MIN_MEMORY_POOL_FRAMES: usize = 64;

/// The path that asks for a database with no files behind it.
///
/// A path rather than an option because every binding already passes a path
/// string straight through, so `Database(":memory:")` works everywhere without a
/// single binding change. An option would mean another versioned C struct and
/// four bindings updated for the same capability.
pub const MEMORY_PATH = ":memory:";

pub fn isMemoryPath(path: []const u8) bool {
    return std.mem.eql(u8, path, MEMORY_PATH);
}

/// Where a database keeps its bytes.
///
/// Held by value so the database owns its storage outright. Both arms present
/// the same `Vfs` interface, and everything above this point is written against
/// that interface rather than either arm.
pub const Backend = union(enum) {
    posix: PosixVfs,
    memory: memory_vfs_mod.MemoryVfs,
    /// A filesystem the caller owns and keeps alive for the life of the
    /// database. Treated like a disk: the database keeps a flush journal on
    /// it. For tests that need to see every write, such as the power-loss
    /// simulation.
    external: vfs_mod.Vfs,
    /// A read-only open that had work to recover: the files underneath are
    /// read, and recovery's writes stay in memory. See `openReadOnly`.
    overlay: *ReplayFs,

    pub fn vfs(self: *Backend) vfs_mod.Vfs {
        return switch (self.*) {
            .posix => |*p| p.vfs(),
            .memory => |*m| m.vfs(),
            .external => |v| v,
            .overlay => |r| r.overlay.vfs(),
        };
    }

    pub fn deinit(self: *Backend) void {
        switch (self.*) {
            // A posix VFS holds no state of its own; the files it opened were
            // closed by whoever opened them.
            .posix => {},
            .memory => |*m| m.deinit(),
            .external => {},
            .overlay => |r| {
                r.overlay.deinit();
                if (r.encrypted) |enc| enc.destroy();
                r.allocator.destroy(r);
            },
        }
    }
};

/// What a read-only open with recovery to do runs on.
pub const ReplayFs = struct {
    allocator: Allocator,
    posix: PosixVfs,
    encrypted: ?*encrypted_vfs_mod.EncryptedVfs = null,
    overlay: overlay_vfs_mod.OverlayVfs,
};

/// What a read-only open may hold in memory to recover a database: this much,
/// plus four times the size of the log and the journal it has to apply.
pub const READ_ONLY_RECOVERY_BASE_BUDGET: usize = 64 * 1024 * 1024;

/// Replaces `READ_ONLY_RECOVERY_BASE_BUDGET` when set, for tests.
pub var read_only_recovery_budget_for_testing: ?usize = null;

/// Central database coordinator
pub const Database = struct {
    allocator: Allocator,

    // Storage layer (owned, must deinit in reverse order)
    //
    // Owned by value rather than supplied by the caller: the `Vfs` interface is a
    // fat pointer, so a caller-supplied backend would have to outlive the
    // database, which is a lifetime rule nobody should have to think about.
    vfs: Backend,
    /// Heap-owned AEAD encryption wrapper over `vfs` when encrypted-at-rest is active.
    encrypted_vfs: ?*encrypted_vfs_mod.EncryptedVfs = null,
    page_manager: PageManager,
    buffer_pool: BufferPool,
    /// Where the buffer pool records a flush before writing it in place.
    /// Null for a read-only handle and for a database with no file.
    journal: ?journal_mod.Journal,
    wal: ?WalManager,

    // B+Trees (8 trees for different stores)
    node_tree: BTree,
    edge_tree: BTree,
    edge_id_tree: BTree,
    label_tree: BTree,
    symbol_forward_tree: BTree,
    symbol_reverse_tree: BTree,
    fts_dict_tree: BTree,
    fts_lengths_tree: BTree,
    fts_reverse_tree: ?BTree,
    hnsw_node_tree: ?BTree,
    stream_meta_tree: ?BTree,
    stream_events_tree: ?BTree,
    stream_offsets_tree: ?BTree,
    property_index_catalog_tree: ?BTree,
    node_property_index_tree: ?BTree,
    edge_property_index_tree: ?BTree,

    // Graph stores
    symbol_table: SymbolTable,
    node_store: NodeStore,
    edge_store: EdgeStore,
    label_index: LabelIndex,
    property_index: ?PropertyIndex,
    blob_store: blobs_mod.BlobStore,

    // Indexes
    fts_index: ?FtsIndex,
    /// Whether any full-text index has been declared.
    ///
    /// Every write has to ask what the declared indexes want, and the answer is
    /// almost always "there are none". Keeping it here turns that question into a
    /// boolean rather than a catalog scan on the write path.
    fts_declared: bool = false,
    vector_storage: ?VectorStorage,
    hnsw_index: ?HnswIndex,
    scoped_vector_indexes: std.ArrayListUnmanaged(*ScopedVectorIndex) = .empty,

    // Transactions
    txn_manager: ?TxnManager,
    txn_overlays: std.AutoHashMap(u64, TxnOverlay),
    /// When the last automatic checkpoint ran, for the minimum-interval check.
    last_auto_checkpoint_ns: i128,
    /// The policy commits checkpoint by: `config.auto_checkpoint` as opened,
    /// then whatever `setAutoCheckpoint` last set, always with
    /// `max_wal_frames` filled in. Whether the log is folded in at open and
    /// close stays with `config.auto_checkpoint`.
    auto_checkpoint: ?checkpoint_mod.AutoCheckpointConfig,
    active_writer_txn_id: ?u64,
    /// Set when a commit that is already in the log could not be applied, or
    /// when the log could not be synced. What this handle holds in memory no
    /// longer matches the log, so it refuses new transactions and stops
    /// writing checkpoints; reopening replays the log and puts things right.
    failed: bool = false,
    /// Tracks `buffer_pool.dirty_mutations` produced exclusively by WAL-logged
    /// transactions or WAL recovery so `sync()` and `close()` know when all
    /// dirty pages in memory are already durable in `-wal`.
    logged_dirty_mutations: u64 = 0,
    /// Test hook: fail the next commit after its commit record is durable,
    /// in place of applying it.
    fail_next_apply_for_testing: bool = false,
    /// Fail a commit's apply once it has inserted this many of the traversal
    /// keys `applyNewEdgeKeysSorted` sorts, after writing those keys to the
    /// file as a full buffer pool would. For tests of recovery from a
    /// transaction applied in part.
    fail_apply_after_edge_keys_for_testing: ?usize = null,
    /// Test hook: fail the next commit once its changefeed is staged, before
    /// anything is logged, leaving the transaction open.
    fail_after_changefeed_staging_for_testing: bool = false,
    /// Test hook: where `upgradeIdKeysTo` is made to fail.
    upgrade_fault_for_testing: ?id_key_upgrade.Fault = null,
    stream_mutex: @import("compat").Mutex,
    stream_cond: @import("compat").Condition,
    stream_epoch: u64,
    /// The changefeed retention policy in force.
    changefeed_retention: changefeed_mod.Retention,
    /// Events committed since retention last trimmed, which bounds how much
    /// a checkpoint's trimming pass takes on.
    changefeed_appended_since_trim: u64,
    /// Where property values are encoded for the changefeed.
    changefeed_scratch: std.ArrayListUnmanaged(u8),

    // Caches
    adjacency_cache: ?AdjacencyCache,
    query_cache: ?*QueryCache,

    // Observability
    metrics: metrics_mod.DatabaseMetrics = .{},

    // Configuration
    config: DatabaseConfig,
    /// How this file writes ids as keys in the node tree, the edge id index,
    /// the full-text document trees and the vector index's node tree. Read
    /// from the header when the file is opened and fixed from then on.
    id_key_order: IdKeyOrder,
    path: []const u8,
    read_only: bool,
    /// Set when the file at `path` was created by `deserialize` and exists only
    /// to back this handle, so closing removes it.
    owns_backing_file: bool,
    /// When created via `Database.fork()`, records the parent's `next_node_id`
    /// and `next_edge_id` at the fork horizon so `diffFrom` / `mergeFork`
    /// distinguish post-fork creations from pre-fork entities even when both
    /// parent and fork continue allocating sequential IDs independently.
    fork_horizon_node_id: ?NodeId = null,
    fork_horizon_edge_id: ?EdgeId = null,
    fork_horizon_blob_id: ?u64 = null,
    instance_id: u64 = 0,
    fork_parent_instance_id: u64 = 0,
    fork_touched_complete: bool = true,
    fork_touched_nodes: std.AutoHashMapUnmanaged(NodeId, void) = .empty,
    fork_touched_edges: std.AutoHashMapUnmanaged(EdgeId, void) = .empty,

    var next_instance_id = compat.Atomic(u64).init(1);

    const Self = @This();

    pub inline fn noteForkTouchedNode(self: *Self, node_id: NodeId) void {
        if (self.fork_parent_instance_id == 0 or !self.fork_touched_complete) return;
        self.fork_touched_nodes.put(self.allocator, node_id, {}) catch {
            self.fork_touched_complete = false;
        };
    }

    pub inline fn noteForkTouchedEdge(self: *Self, edge_id: EdgeId) void {
        if (self.fork_parent_instance_id == 0 or !self.fork_touched_complete) return;
        self.fork_touched_edges.put(self.allocator, edge_id, {}) catch {
            self.fork_touched_complete = false;
        };
    }

    /// Open or create a database.
    ///
    /// Pass `:memory:` as the path for a database with no files behind it.
    pub fn open(allocator: Allocator, path: []const u8, options: OpenOptions) DatabaseError!*Self {
        if (options.read_only and !isMemoryPath(path)) return openReadOnly(allocator, path, options, null);
        return openWithBackend(allocator, path, options, null);
    }

    /// Open a database on a filesystem the caller supplies, which has to
    /// outlive the database. It is used like a disk, journal included.
    pub fn openWithVfs(allocator: Allocator, path: []const u8, options: OpenOptions, vfs: vfs_mod.Vfs) DatabaseError!*Self {
        if (options.read_only) return openReadOnly(allocator, path, options, vfs);
        return openWithBackend(allocator, path, options, Backend{ .external = vfs });
    }

    /// Open a database for reading, recovering it in memory if it needs it.
    ///
    /// A crash can leave committed transactions in the log that the file does
    /// not have yet, and a flush half done that the journal has to finish. A
    /// read-only open used to read the file as it was and so served a state
    /// from before those commits, or refused when the journal held a flush.
    /// Now, when the log holds frames or the journal holds anything, the
    /// database is opened on an overlay: the files are read and never
    /// written, and recovery runs as it would in a writable open, with every
    /// write it makes kept in memory. What that memory may hold is bounded
    /// (`READ_ONLY_RECOVERY_BASE_BUDGET`); a recovery that needs more fails
    /// the open with `BufferPoolFull`, and a writable open recovers it.
    ///
    /// The shared lock a reader takes keeps a writer out while the files are
    /// read, as before. Without locking, a log that a live writer is still
    /// appending to is recovered as far as it was written.
    fn openReadOnly(allocator: Allocator, path: []const u8, options: OpenOptions, external: ?vfs_mod.Vfs) DatabaseError!*Self {
        var posix = PosixVfs.init(allocator);
        const raw_base = external orelse posix.vfs();
        const enc_key = effectiveEncryptionKey(options);

        var probe_enc: ?encrypted_vfs_mod.EncryptedVfs = if (enc_key) |key|
            (encrypted_vfs_mod.EncryptedVfs.init(allocator, raw_base, key) catch |err| switch (err) {
                error.OutOfMemory => return DatabaseError.OutOfMemory,
                error.InvalidKey => return DatabaseError.InvalidArgument,
            })
        else
            null;
        defer if (probe_enc) |*pe| pe.deinit();

        const base = if (probe_enc) |*pe| pe.vfs() else raw_base;

        // Acquire the shared snapshot lock (Byte 1 on POSIX) BEFORE checking
        // `-journal` and `-wal` sizes so an active writer cannot checkpoint,
        // flush `.ltdb`, or truncate `-wal` between `recoveryWorkSize` and open.
        var guard_file: ?vfs_mod.File = null;
        var guard_locked = false;
        defer if (guard_file) |gf| {
            if (guard_locked) gf.unlock();
            gf.close();
        };
        if (options.lock and base.exists(path)) {
            if (base.open(path, .{ .read = true })) |gf| {
                guard_file = gf;
                const acquired = gf.tryLock(.shared) catch return DatabaseError.IoError;
                if (!acquired) return DatabaseError.DatabaseLocked;
                guard_locked = true;
            } else |_| {}
        }

        const work = recoveryWorkSize(allocator, base, path, options.config.enable_wal) catch |err| return err;
        if (probe_enc) |*pe| {
            if (pe.hadAuthFailure()) return DatabaseError.InvalidDatabase;
        }
        const pending = work orelse {
            const backend: ?Backend = if (external) |v| Backend{ .external = v } else null;
            return openWithBackend(allocator, path, options, backend);
        };

        const replay = allocator.create(ReplayFs) catch return DatabaseError.OutOfMemory;
        replay.* = .{ .allocator = allocator, .posix = PosixVfs.init(allocator), .encrypted = null, .overlay = undefined };
        var auth_failed = false;
        const overlay_raw_base = external orelse replay.posix.vfs();
        if (enc_key) |key| {
            const enc_ptr = encrypted_vfs_mod.EncryptedVfs.create(allocator, overlay_raw_base, key) catch |err| {
                allocator.destroy(replay);
                return switch (err) {
                    error.OutOfMemory => DatabaseError.OutOfMemory,
                    error.InvalidKey => DatabaseError.InvalidArgument,
                };
            };
            enc_ptr.auth_failed_out = &auth_failed;
            replay.encrypted = enc_ptr;
        }
        const overlay_base = if (replay.encrypted) |enc_ptr| enc_ptr.vfs() else overlay_raw_base;
        const budget = read_only_recovery_budget_for_testing orelse READ_ONLY_RECOVERY_BASE_BUDGET +| (pending *| 4);
        const budget_usize: usize = @intCast(@min(@as(u64, budget), @as(u64, std.math.maxInt(usize))));
        replay.overlay = overlay_vfs_mod.OverlayVfs.init(allocator, overlay_base, budget_usize);
        var exceeded = false;
        replay.overlay.exceeded_out = &exceeded;

        var writable = options;
        writable.read_only = false;
        writable.create = false;
        // A reader never changes the file's changefeed policy, not even in
        // the memory the overlay keeps.
        writable.config.changefeed_retention = null;
        const db = openWithBackend(allocator, path, writable, Backend{ .overlay = replay }) catch |err| {
            if (auth_failed and err == DatabaseError.IoError) return DatabaseError.InvalidDatabase;
            if (exceeded) return DatabaseError.BufferPoolFull;
            return err;
        };
        if (replay.encrypted) |enc_ptr| enc_ptr.auth_failed_out = null;
        replay.overlay.exceeded_out = null;
        db.read_only = true;
        return db;
    }

    /// How many bytes of log and journal a read-only open has to apply, or
    /// null when there is nothing to recover and the file can be read as it
    /// is. A file too short to be a database is left to the ordinary open
    /// to refuse.
    fn recoveryWorkSize(allocator: Allocator, base: vfs_mod.Vfs, path: []const u8, wal_enabled: bool) DatabaseError!?u64 {
        if (fileSize(base, path) < types.DEFAULT_PAGE_SIZE) return null;
        var work: u64 = 0;
        var needed = false;

        const journal_path = std.fmt.allocPrint(allocator, "{s}-journal", .{path}) catch return DatabaseError.OutOfMemory;
        defer allocator.free(journal_path);
        const journal_size = fileSize(base, journal_path);
        if (journal_size > 0) {
            needed = true;
            work += journal_size;
        }

        if (wal_enabled) {
            const wal_path = std.fmt.allocPrint(allocator, "{s}-wal", .{path}) catch return DatabaseError.OutOfMemory;
            defer allocator.free(wal_path);
            const wal_size = fileSize(base, wal_path);
            if (wal_size > wal_mod.WAL_HEADER_SIZE) {
                needed = true;
                work += wal_size;
            }
        }
        return if (needed) work else null;
    }

    fn fileSize(base: vfs_mod.Vfs, path: []const u8) u64 {
        return base.fileSizeOrZero(path);
    }

    fn storageVfs(self: *Self) vfs_mod.Vfs {
        if (self.encrypted_vfs) |enc| return enc.vfs();
        return self.vfs.vfs();
    }

    pub fn encryptionKey(self: *const Self) ?[]const u8 {
        if (self.encrypted_vfs) |enc| return enc.keySlice();
        return switch (self.vfs) {
            .overlay => |r| if (r.encrypted) |enc| enc.keySlice() else null,
            else => null,
        };
    }

    /// Open a database, optionally against a backend that already holds it.
    ///
    /// `deserialize` uses this to hand over a memory backend it has already
    /// filled with bytes, so the engine opens a complete database rather than
    /// creating an empty one and being written into afterwards.
    fn openWithBackend(
        allocator: Allocator,
        path: []const u8,
        options: OpenOptions,
        prepared: ?Backend,
    ) DatabaseError!*Self {
        var auth_failed = false;
        const db = openWithBackendInner(allocator, path, options, prepared, &auth_failed) catch |err| {
            if (auth_failed and err == DatabaseError.IoError) return DatabaseError.InvalidDatabase;
            return err;
        };
        if (db.encrypted_vfs) |enc| enc.auth_failed_out = null;
        return db;
    }

    fn openWithBackendInner(
        allocator: Allocator,
        path: []const u8,
        options: OpenOptions,
        prepared: ?Backend,
        auth_failed_out: *bool,
    ) DatabaseError!*Self {
        if (!page_manager.isValidPageSize(options.page_size)) {
            return DatabaseError.InvalidArgument;
        }
        try validateVectorOptions(options.config);

        var self = allocator.create(Self) catch return DatabaseError.OutOfMemory;
        errdefer allocator.destroy(self);

        self.allocator = allocator;
        self.config = options.config;
        self.read_only = options.read_only;
        // Read by the flush paths, which recovery reaches before the rest of
        // this handle is set up.
        self.failed = false;
        self.logged_dirty_mutations = 0;
        // Only `deserialize` sets this, once its file has actually been opened.
        self.owns_backing_file = false;
        self.fork_horizon_node_id = null;
        self.fork_horizon_edge_id = null;
        self.fork_horizon_blob_id = null;
        self.instance_id = next_instance_id.fetchAdd(1, .monotonic);
        self.fork_parent_instance_id = 0;
        self.fork_touched_complete = true;
        self.fork_touched_nodes = .empty;
        self.fork_touched_edges = .empty;
        self.changefeed_retention = .keep_all;
        self.changefeed_appended_since_trim = 0;
        self.changefeed_scratch = .empty;
        errdefer self.changefeed_scratch.deinit(allocator);
        self.metrics = metrics_mod.DatabaseMetrics.initNow();

        // Copy path for later use
        self.path = allocator.dupe(u8, path) catch return DatabaseError.OutOfMemory;
        errdefer allocator.free(self.path);

        // 1. Storage backend
        self.vfs = prepared orelse if (isMemoryPath(path))
            Backend{ .memory = memory_vfs_mod.MemoryVfs.init(allocator) }
        else
            Backend{ .posix = PosixVfs.init(allocator) };
        errdefer self.vfs.deinit();
        switch (self.vfs) {
            .posix => |*posix| posix.full_fsync = options.config.effectiveFullFsync(),
            .memory, .external, .overlay => {},
        }

        self.encrypted_vfs = null;
        switch (self.vfs) {
            .posix, .external => {
                if (effectiveEncryptionKey(options)) |key| {
                    const enc_ptr = encrypted_vfs_mod.EncryptedVfs.create(allocator, self.vfs.vfs(), key) catch |err| {
                        return switch (err) {
                            error.OutOfMemory => DatabaseError.OutOfMemory,
                            error.InvalidKey => DatabaseError.InvalidArgument,
                        };
                    };
                    enc_ptr.auth_failed_out = auth_failed_out;
                    self.encrypted_vfs = enc_ptr;
                }
            },
            .memory, .overlay => {},
        }
        errdefer if (self.encrypted_vfs) |enc| enc.destroy();

        // 2. Open/create PageManager
        //
        // An in-memory database is always brought into being by opening it: there
        // is no previous one lying around to find, so asking for create would be
        // a formality that every caller has to remember. `lattice exec :memory:`
        // should just work, and so should a binding that opens without create.
        // Where deserialize has already seeded the backend the file is there, and
        // create finds it rather than replacing it.
        const effective_create = options.create or isMemoryPath(path);

        // Options a new database cannot be created with are refused before
        // the file is: a refused open must not leave an empty database
        // behind for the next open to find. The range checks above already
        // ran; what is left depends on whether there is a file.
        if (effective_create and self.vfs != .memory and fileSize(self.storageVfs(), path) == 0) {
            if (auth_failed_out.*) return DatabaseError.InvalidDatabase;
            // Nothing to read, and a read-only handle may not write one.
            if (options.read_only) return DatabaseError.FileNotFound;
            // "The file's dimensions", with no file to ask.
            if (options.config.enable_vector and options.config.vector_dimensions == 0) return DatabaseError.InvalidArgument;
        }

        self.page_manager = PageManager.init(allocator, self.storageVfs(), path, .{
            .create = effective_create,
            .read_only = options.read_only,
            .page_size = options.page_size,
            .lock = options.lock,
            .keep_checkpoint_lock_on_create = true,
            .new_file_id_keys = options.config.new_database_id_keys,
        }) catch |err| {
            return switch (err) {
                PageManagerError.FileNotFound => DatabaseError.FileNotFound,
                PageManagerError.DatabaseLocked => DatabaseError.DatabaseLocked,
                PageManagerError.PermissionDenied => DatabaseError.PermissionDenied,
                PageManagerError.InvalidPageSize => DatabaseError.InvalidArgument,
                PageManagerError.OutOfMemory => DatabaseError.OutOfMemory,
                PageManagerError.InvalidMagic, PageManagerError.InvalidHeader => DatabaseError.InvalidDatabase,
                PageManagerError.WriterVersionTooNew => DatabaseError.NeedsNewerWriter,
                PageManagerError.VersionTooNew => DatabaseError.VersionTooNew,
                else => DatabaseError.IoError,
            };
        };
        errdefer self.page_manager.deinit();
        defer self.page_manager.releaseCheckpointLock();
        self.id_key_order = self.page_manager.getHeader().idKeyOrder();

        // 2b. The vector index, configured as the file records it. A file
        // with a vector index opens with it whatever the options say, and
        // options that contradict it are refused here, before any of its
        // pages could be read the wrong way.
        const vector_config = try resolveVectorConfig(allocator, &self.page_manager, options.config);
        self.config.enable_vector = vector_config != null;
        if (vector_config) |vc| self.config.vector_dimensions = vc.dimensions;

        // 3. Initialize BufferPool (auto-scales based on enabled features)
        // An in-memory database gets a small fixed pool, and the reason is that
        // pool size stops mattering once the storage underneath is memory.
        //
        // The pool exists to keep pages off a disk. A miss against a memory
        // backend costs a copy from one part of RAM to another, so a small cache
        // is not the compromise it would be for a file. Measured on a fourteen
        // megabyte in-memory database, twelve full scans took 9.2 seconds against
        // a 256 KB pool and 9.9 against a 32 MB one — the larger cache bought
        // nothing at a hundred and twenty times the memory.
        //
        // So the size is a floor rather than a fraction of anything. Sizing it
        // from the database would also be a lie: at this point a freshly created
        // database is one page, and a formula reading that number would give the
        // same answer as this constant while looking as though it did something.
        //
        // The floor is what matters. When the clock sweep finds nothing
        // evictable the pool returns BufferPoolFull, which surfaces as a failed
        // query rather than a slow one, so there must be room for the largest set
        // of pages pinned at once.
        const configured_pool_size = self.config.effectiveBufferPoolSize();
        const memory_pool_size = MIN_MEMORY_POOL_FRAMES * @as(usize, self.page_manager.getPageSize());
        const effective_pool_size = switch (self.vfs) {
            .posix, .external, .overlay => configured_pool_size,
            .memory => if (comptime builtin.cpu.arch.isWasm())
                configured_pool_size
            else
                @min(configured_pool_size, memory_pool_size),
        };
        self.buffer_pool = BufferPool.init(allocator, &self.page_manager, effective_pool_size) catch {
            return DatabaseError.BufferPoolFull;
        };
        // An open that is refused leaves the file as it found it.
        errdefer {
            self.buffer_pool.abandonDirty();
            self.buffer_pool.deinit();
        }

        // 3b. The journal that makes each flush of the pool all-or-nothing.
        // Anything a crash left in it was applied when the page manager
        // opened the file.
        self.journal = null;
        if (!options.read_only and self.vfs != .memory) {
            const journal_path = std.fmt.allocPrint(allocator, "{s}-journal", .{path}) catch {
                return DatabaseError.OutOfMemory;
            };
            defer allocator.free(journal_path);
            self.journal = journal_mod.Journal.open(allocator, self.storageVfs(), journal_path) catch {
                return DatabaseError.IoError;
            };
            self.journal.?.syncDirectoryOnFirstWrite(journal_path) catch {
                self.journal.?.deinit();
                self.journal = null;
                return DatabaseError.OutOfMemory;
            };
            self.buffer_pool.journal = &self.journal.?;
            self.page_manager.journal = &self.journal.?;
        }
        errdefer {
            self.page_manager.journal = null;
            if (self.journal) |*journal| journal.deinit();
        }

        const opened_new_database = !self.page_manager.getHeader().hasInitializedTrees();

        // 4. Initialize WAL (optional)
        self.wal = null;
        if (options.config.enable_wal and !options.read_only) {
            const wal_path = std.fmt.allocPrint(allocator, "{s}-wal", .{path}) catch {
                return DatabaseError.OutOfMemory;
            };
            defer allocator.free(wal_path);

            self.wal = WalManager.initWithFrameSize(
                allocator,
                self.storageVfs(),
                wal_path,
                self.page_manager.getHeader().file_uuid,
                self.page_manager.getPageSize(),
            ) catch |err| blk: {
                if (opened_new_database and options.create and shouldResetWalForNewDatabase(err)) {
                    // Through the VFS, so a database with no files behind it does
                    // not try to remove a real one called ":memory:-wal".
                    self.storageVfs().delete(wal_path) catch return mapWalInitError(err);
                    break :blk WalManager.initWithFrameSize(
                        allocator,
                        self.storageVfs(),
                        wal_path,
                        self.page_manager.getHeader().file_uuid,
                        self.page_manager.getPageSize(),
                    ) catch |retry_err| return mapWalInitError(retry_err);
                }
                return mapWalInitError(err);
            };
        }
        // An open can still be refused from here on, by recovery among
        // others, and must not leave the log's file handle behind.
        errdefer if (self.wal) |*wal| wal.deinit();

        // Initialize these early since saveTreeRoots() checks them
        self.vector_storage = null;
        self.hnsw_index = null;
        self.scoped_vector_indexes = .empty;
        errdefer self.deinitScopedVectorIndexes();
        errdefer if (self.vector_storage) |*vs| vs.deinit();
        errdefer if (self.hnsw_index) |*hnsw| hnsw.deinit();
        self.hnsw_node_tree = null;
        self.stream_meta_tree = null;
        self.stream_events_tree = null;
        self.stream_offsets_tree = null;
        self.property_index_catalog_tree = null;
        self.node_property_index_tree = null;
        self.edge_property_index_tree = null;
        self.stream_mutex = .{};
        self.stream_cond = .{};

        // 5. Initialize or load B+Trees
        const header = self.page_manager.getHeader();
        const is_new = !header.hasInitializedTrees();

        // Setting up the trees saves their roots, and saving the roots
        // stores the node id counter and blobs root page. Until the stores are
        // set up below, keep what the header already holds.
        self.node_store = .{ .allocator = allocator, .tree = &self.node_tree, .id_keys = self.id_key_order, .next_id = header.next_node_id };
        self.blob_store = blobs_mod.BlobStore.init(
            allocator,
            &self.buffer_pool,
            header.storedBlobsRootPage(),
            effective_pool_size,
            options.config.blob_chunk_size,
        ) catch |err| return mapBlobError(err);
        errdefer self.blob_store.deinit();

        if (is_new) {
            try self.initNewTrees();
        } else {
            try self.loadExistingTrees();
        }

        if (!options.read_only) {
            try self.ensureStreamTreesForWrite();
            try self.ensurePropertyIndexTreesForWrite();
        }

        // 6. Initialize Symbol Table
        // An existing database whose symbol tree cannot be read must not be
        // opened for writing with the symbol id counter restarted: new names
        // would take ids that existing labels and property names already have.
        self.symbol_table = if (is_new or options.read_only)
            SymbolTable.init(allocator, &self.symbol_forward_tree, &self.symbol_reverse_tree)
        else
            SymbolTable.initChecked(allocator, &self.symbol_forward_tree, &self.symbol_reverse_tree) catch return DatabaseError.IoError;
        errdefer self.symbol_table.deinit();

        // 7. Initialize Graph Stores
        // The node id counter comes from the header, so opening does not
        // walk every node to find the highest id, and a deleted node's id is
        // never handed out again. A file without one (written by 0.16.0, or
        // rewritten by it since) gets it by one scan, and the next flush
        // stores it. A read-only handle creates no nodes and needs no counter.
        // An existing database whose node tree cannot be scanned must not be
        // opened for writing with its id counter reset to 1.
        const stored_next_node_id = header.storedNextNodeId();
        self.node_store = if (stored_next_node_id) |next_id|
            NodeStore.initAt(allocator, &self.node_tree, self.id_key_order, next_id)
        else if (is_new or options.read_only)
            NodeStore.initAt(allocator, &self.node_tree, self.id_key_order, 1)
        else
            NodeStore.initChecked(allocator, &self.node_tree, self.id_key_order) catch return DatabaseError.IoError;
        // The same goes for the edge id counter.
        self.edge_store = if (is_new or options.read_only)
            EdgeStore.init(allocator, &self.edge_tree, &self.edge_id_tree, self.id_key_order)
        else
            EdgeStore.initChecked(allocator, &self.edge_tree, &self.edge_id_tree, self.id_key_order) catch return DatabaseError.IoError;
        self.label_index = LabelIndex.init(allocator, &self.label_tree);
        self.initializePropertyIndex();

        // 8. Initialize FTS (optional)
        self.fts_index = null;
        if (options.config.enable_fts) {
            self.fts_index = FtsIndex.init(
                allocator,
                &self.buffer_pool,
                &self.fts_dict_tree,
                &self.fts_lengths_tree,
                if (self.fts_reverse_tree) |*t| t else null,
                options.config.fts_config,
                self.id_key_order,
            );
        }

        self.fts_declared = self.ftsDeclarationsExist();

        // 8b. Initialize Vector Storage (optional)
        // (vector_storage and hnsw_index already initialized to null above)
        const is_existing_vectors = vector_config != null and header.vector_segment_page != NULL_PAGE;
        var vector_config_recorded = false;
        if (vector_config) |vc| {
            // Check if vector storage already exists (from a previous session)
            const sq8_metric: lattice.vector.distance.Sq8Metric = switch (vc.metric) {
                .cosine => .cosine,
                .euclidean => .euclidean,
                .dot_product => .inner_product,
                _ => .cosine,
            };
            if (header.vector_segment_page != NULL_PAGE) {
                // Open existing vector storage (and its persisted hot quantized tier if present)
                self.vector_storage = VectorStorage.openTwoTierQuantized(
                    allocator,
                    &self.buffer_pool,
                    header.vector_segment_page,
                    header.storedVectorSq8Page(),
                    header.isSq8SyncTagValid(),
                    vc.dimensions,
                    sq8_metric,
                    vc.quantization,
                    !options.read_only,
                ) catch |err| return mapVectorStorageError(err);
            } else {
                // Create new two-tier (hot quantized + exact f32) vector storage
                self.vector_storage = VectorStorage.initTwoTierQuantized(
                    allocator,
                    &self.buffer_pool,
                    vc.dimensions,
                    sq8_metric,
                    vc.quantization,
                ) catch |err| return mapVectorStorageError(err);
            }

            // The file records the configuration from the moment the index
            // exists, including a 0.16.0 file's, which had none.
            if (!options.read_only) {
                vector_config_recorded = self.page_manager.recordVectorConfig(vc) catch return DatabaseError.IoError;
            }

            // 8c. Initialize HNSW index if vector storage is available
            if (self.vector_storage) |*vs| {
                self.hnsw_index = HnswIndex.init(
                    allocator,
                    &self.buffer_pool,
                    vs,
                    hnswConfigFor(vc),
                );

                // 8d. Load HNSW index from B+Tree, or rebuild from vectors
                if (is_existing_vectors) {
                    if (self.hnsw_index) |*hnsw| {
                        var loaded = false;
                        if (self.hnsw_node_tree) |*tree| {
                            if (hnsw.loadFromTree(tree, self.id_key_order)) |ok| {
                                loaded = ok;
                            } else |_| {
                                hnsw.resetForRebuild();
                            }
                        }
                        if (!loaded) {
                            try self.rebuildHnswIndex(vs, hnsw);
                        } else if (vs.hasSq8()) {
                            // Verify every loaded HNSW node has its SQ8 hot record.
                            var sq8_complete = true;
                            var n_it = hnsw.nodes.keyIterator();
                            while (n_it.next()) |vid| {
                                if (vs.getSq8Location(vid.*) == null) {
                                    sq8_complete = false;
                                    break;
                                }
                            }
                            if (!sq8_complete) {
                                if (!options.read_only) {
                                    vs.rebuildSq8FromF32(sq8_metric) catch |err| return mapVectorStorageError(err);
                                } else {
                                    vs.sq8.?.deinit();
                                    vs.sq8 = null;
                                }
                            }
                        }
                    }
                }
            }
        }

        // Recovery needs real empty tree pages, not the zeroed allocation
        // placeholders. Persist the initial structure before accepting writes;
        // subsequent transactions remain durable through the WAL.
        if (is_new and !options.read_only) {
            try self.sync();
            self.page_manager.sync() catch return DatabaseError.IoError;
            // The files are durable; make their names durable too.
            self.storageVfs().syncParentDir(path);
        }

        const added_vector_index = vector_config_recorded and !is_new and !options.read_only;

        try self.loadScopedVectorIndexes(options.read_only);

        // Recover only after the vector index is available for logical redo.
        var recovered_max_txn_id: u64 = 0;
        if (self.wal) |*wal| {
            const only_wal_dirty_before = (self.buffer_pool.dirty_mutations == self.logged_dirty_mutations);
            var rm = recovery_mod.RecoveryManager.initWithLogicalContext(allocator, .{
                .node_store = &self.node_store,
                .edge_store = &self.edge_store,
                .symbol_table = &self.symbol_table,
                .label_index = &self.label_index,
                .stream_trees = self.streamTrees(),
                .hnsw_index = if (self.hnsw_index) |*hnsw| hnsw else null,
                .file_has_vectors = header.vector_segment_page != NULL_PAGE or
                    header.getTreeRoot(.hnsw_node) != NULL_PAGE,
                .between_operations = .{ .context = self, .call = relieveBufferPressureHook },
                .page_manager = &self.page_manager,
                .blob_store = &self.blob_store,
            });
            const stats = rm.recover(wal, &self.page_manager) catch |err| switch (err) {
                // The log is damaged, or holds a committed record that cannot
                // be applied. Opening without it would lose a commit.
                error.MidLogCorruption, error.InvalidRecord, error.CorruptedWal => return DatabaseError.InvalidDatabase,
                error.OutOfMemory => return DatabaseError.OutOfMemory,
                // Includes a log of vector changes opened without vectors,
                // which callers tell users how to fix.
                else => return DatabaseError.IoError,
            };
            recovered_max_txn_id = stats.max_txn_id;
            if (self.blob_store.tree != null) {
                self.blob_store.drainRemovalQueue(null) catch |err| return mapBlobError(err);
            }
            // Persist recovered state if any redo operations were applied
            if (stats.redo_operations > 0) {
                try self.rebuildPropertyIndexes();
                try self.rebuildFtsIndexes();
                try self.rebuildScopedVectorIndexes();
                if (only_wal_dirty_before) {
                    self.logged_dirty_mutations = self.buffer_pool.dirty_mutations;
                }
                if (!added_vector_index) {
                    // Only flush immediately if no concurrent reader currently
                    // holds a snapshot lock on `.ltdb`; otherwise the replayed
                    // records remain safely durable in `-wal`.
                    if (self.acquireMainFileWriteLock(0)) |locked_here| {
                        defer if (locked_here) self.page_manager.releaseCheckpointLock();
                        try self.flushPages();
                        self.page_manager.sync() catch return DatabaseError.IoError;
                    } else |_| {}
                }
            } else if (only_wal_dirty_before) {
                self.logged_dirty_mutations = self.buffer_pool.dirty_mutations;
            }
        }

        // An index this open added to an existing file goes into the file
        // now, before anything is logged against it. Advancing checkpoint_seq
        // and resetting the WAL starts a fresh replication generation so any
        // follower captures a snapshot header with vectors enabled.
        if (added_vector_index) {
            const locked_here = try self.acquireMainFileWriteLock(50);
            defer if (locked_here) self.page_manager.releaseCheckpointLock();
            self.page_manager.advanceCheckpointSeq() catch return DatabaseError.IoError;
            try self.sync();
            self.page_manager.sync() catch return DatabaseError.IoError;
            if (self.wal) |*wal| {
                wal.truncateToEmpty() catch return DatabaseError.IoError;
            }
        }

        try self.openChangefeedRetention(options, is_new);

        // 9. Initialize Transaction Manager
        //
        // Every handle that can write has one, log or no log. Without a log
        // its transactions write no records, and everything else about them
        // is the same: a query or a transaction is applied whole or not at
        // all, readers keep their snapshot, one writer at a time. Turning the
        // log off gives up durability between flushes and nothing else.
        self.txn_manager = null;
        if (!options.read_only) {
            self.txn_manager = TxnManager.init(allocator, if (self.wal) |*wal| wal else null);
            // The log can outlive this session, so ids must not start over.
            self.txn_manager.?.next_txn_id = recovered_max_txn_id + 1;
            self.txn_manager.?.sync_on_commit = options.config.effectiveSyncMode() == .full;
        }
        self.txn_overlays = std.AutoHashMap(u64, TxnOverlay).init(allocator);
        self.last_auto_checkpoint_ns = @import("compat").nanoTimestamp();
        // After the buffer pool and the log exist: a default interval is
        // scaled to the pool's real size and the log's frame size.
        self.setAutoCheckpoint(options.config.auto_checkpoint);
        self.active_writer_txn_id = null;
        self.failed = false;
        self.logged_dirty_mutations = 0;
        self.fail_next_apply_for_testing = false;
        self.fail_apply_after_edge_keys_for_testing = null;
        self.fail_after_changefeed_staging_for_testing = false;
        self.upgrade_fault_for_testing = null;
        self.stream_epoch = 0;

        // 10. Initialize Adjacency Cache (optional)
        self.adjacency_cache = if (options.config.enable_adjacency_cache)
            AdjacencyCache.init(allocator)
        else
            null;

        // 11. Initialize Query Cache (optional)
        self.query_cache = if (options.config.enable_query_cache)
            QueryCache.init(allocator, options.config.query_cache_size) catch null
        else
            null;

        // Whatever the log held is in the trees now. Fold it into the file and
        // empty the log, so the next open does not replay it all again and a
        // torn frame at its tail does not sit in front of new ones. Best
        // effort: if it fails the log simply stays.
        self.checkpointLeftoverLog(0);

        return self;
    }

    fn allDirtyPagesInWal(self: *const Self) bool {
        return self.wal != null and self.buffer_pool.dirty_mutations == self.logged_dirty_mutations;
    }

    /// Acquire the exclusive Byte 1 main-file flush lock if not already held
    /// by this handle. Returns true when this call newly acquired it.
    fn acquireMainFileWriteLock(self: *Self, max_wait_ms: u32) DatabaseError!bool {
        if (self.read_only or !self.page_manager.holdsLock()) return false;
        if (self.page_manager.checkpoint_locked) return false;
        const acquired = self.page_manager.tryAcquireCheckpointLock(max_wait_ms) catch return DatabaseError.IoError;
        if (!acquired) return DatabaseError.DatabaseLocked;
        return true;
    }

    fn persistHnswIndex(self: *Self) DatabaseError!void {
        if (self.hnsw_index) |*hnsw| {
            if (hnsw.dirty) {
                if (self.hnsw_node_tree == null) {
                    self.hnsw_node_tree = BTree.init(self.allocator, &self.buffer_pool) catch return DatabaseError.IoError;
                }
                if (self.hnsw_node_tree) |*tree| {
                    hnsw.saveToTree(tree, self.id_key_order) catch return DatabaseError.IoError;
                }
            }
        }
        try self.persistScopedVectorIndexes();
    }

    /// Sync all pending writes to disk.
    /// Call this before close() if you need durability guarantees.
    /// Returns an error if flushing fails - data may not be persisted.
    pub fn sync(self: *Self) DatabaseError!void {
        if (self.read_only) return;
        // A failed handle's trees are missing a committed transaction, or
        // hold part of one. The log has all of it; the file must not get
        // the trees.
        if (self.failed) return DatabaseError.IoError;

        const wal_covers_dirty = self.allDirtyPagesInWal();
        if (self.wal) |*wal| {
            wal.sync() catch return DatabaseError.IoError;
        }

        const locked_here = self.acquireMainFileWriteLock(50) catch |err| switch (err) {
            DatabaseError.DatabaseLocked => {
                // Every committed change is already durable in the synced WAL;
                // defer touching `.ltdb` while an external reader holds a snapshot.
                if (wal_covers_dirty) return;
                return DatabaseError.DatabaseLocked;
            },
            else => return err,
        };
        defer if (locked_here) self.page_manager.releaseCheckpointLock();

        try self.applyChangefeedRetentionWithoutLog();
        try self.flushPages();
    }

    /// Bring the database file up to date with memory, as one atomic step.
    ///
    /// The log is synced first: the pages may carry transactions whose
    /// commit records have only been handed to the operating system, and a
    /// page must never reach the file ahead of the log that explains it.
    fn flushPages(self: *Self) DatabaseError!void {
        try self.persistHnswIndex();

        // The roots go into the header in memory, and the header goes to the
        // file with the pages.
        self.saveTreeRoots() catch {
            return DatabaseError.IoError;
        };

        if (self.wal) |*wal| {
            wal.sync() catch {
                return DatabaseError.IoError;
            };
        }

        self.buffer_pool.close() catch {
            return DatabaseError.IoError;
        };
        self.logged_dirty_mutations = self.buffer_pool.dirty_mutations;
    }

    fn relieveBufferPressureHook(context: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(context));
        self.relieveBufferPressure();
    }

    /// Flush early when much of the buffer pool is dirty.
    ///
    /// Dirty pages are never evicted, so between flushes the pool grows to
    /// hold them. This keeps that growth in check during a large commit, a
    /// long recovery or a run of direct writes. It only acts when no page is
    /// pinned, which is how it knows no B+Tree operation is half done, so it
    /// is safe to call from anywhere and does nothing when it cannot act.
    fn hasDirtyBufferPressure(self: *const Self) bool {
        const threshold_two_x: usize = switch (self.vfs) {
            // An in-memory database starts with a 64-frame (256 KB) pool so tiny
            // handles stay cheap, not so commits flush and re-serialize HNSW
            // trees every 32 dirty pages; wait until at least 8 MB is dirty.
            .memory => @max(self.buffer_pool.frame_count, 4096),
            .posix, .external, .overlay => self.buffer_pool.frame_count,
        };
        return self.buffer_pool.dirtyCount() * 2 >= threshold_two_x;
    }

    pub fn relieveBufferPressure(self: *Self) void {
        if (self.read_only or self.failed) return;
        if (!self.hasDirtyBufferPressure()) return;
        if (self.buffer_pool.hasPinnedFrames()) return;
        const locked_here = self.acquireMainFileWriteLock(0) catch return;
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        self.flushForBufferPressure();
        self.logged_dirty_mutations = self.buffer_pool.dirty_mutations;
    }

    /// The flush `relieveBufferPressure` does once it has decided to.
    fn flushForBufferPressure(self: *Self) void {
        self.applyChangefeedRetentionWithoutLog() catch return;

        // The vector index's node map lives in memory, and the pages it
        // describes are among those about to be written. An image with the
        // pages and without the map is not a whole image.
        self.persistHnswIndex() catch return;
        self.saveTreeRoots() catch return;
        if (self.wal) |*wal| wal.sync() catch return;
        _ = self.buffer_pool.flushAll() catch {};
    }

    /// Change how commits checkpoint from now on: after `max_wal_frames`
    /// frames, at most once per `min_interval_ns`; null stops them, leaving
    /// checkpoints to `checkpoint`.
    ///
    /// Only commits follow it. Whether the log is folded into the file when
    /// the database is opened and closed is decided by
    /// `config.auto_checkpoint` as it was opened, so a handle opened with a
    /// policy that switches it off here still leaves a single-file database
    /// behind when it closes.
    ///
    /// The trade-off: a larger `max_wal_frames` means fewer checkpoints, each
    /// longer (a checkpoint writes every page dirtied since the last one), a
    /// longer log on disk and more to replay after a crash. A smaller one
    /// means shorter pauses, more often. Left null, `max_wal_frames` is
    /// scaled to this handle's buffer pool, as `defaultMaxWalFrames` says.
    pub fn setAutoCheckpoint(self: *Self, policy: ?checkpoint_mod.AutoCheckpointConfig) void {
        const p = policy orelse {
            self.auto_checkpoint = null;
            return;
        };
        self.auto_checkpoint = p.resolved(self.bufferPoolBytes(), self.walFrameSize());
    }

    /// The policy commits checkpoint by, as `setAutoCheckpoint` describes,
    /// with `max_wal_frames` always set: a default one says what it was
    /// scaled to.
    pub fn autoCheckpoint(self: *const Self) ?checkpoint_mod.AutoCheckpointConfig {
        return self.auto_checkpoint;
    }

    /// The size of the buffer pool this handle opened with: the frames it
    /// keeps, not the overflow it grows into while pages are pinned or dirty.
    /// An in-memory database's pool is smaller than the configured one.
    fn bufferPoolBytes(self: *const Self) u64 {
        return @as(u64, self.buffer_pool.frame_count) * self.page_manager.getPageSize();
    }

    /// The size of one log frame. A handle without a log (opened read-only,
    /// or with the log off) never checkpoints on commit; its policy is still
    /// reported, sized as a log would be, which takes the page size.
    fn walFrameSize(self: *const Self) u32 {
        if (self.wal) |*wal| return wal.frame_size;
        return self.page_manager.getPageSize();
    }

    pub fn checkpointWal(self: *Self, mode: checkpoint_mod.CheckpointMode) DatabaseError!void {
        _ = self.checkpoint(mode) catch |err| return err;
    }

    /// Flush dirty pages to the database file and report what happened.
    ///
    /// `.truncate` additionally resets the WAL, which is what bounds its size.
    /// Callers that only want the pages durable, such as a backup taking a
    /// consistent snapshot of a running database, want `.full` instead: it
    /// leaves frame numbering alone so anything reading the WAL keeps its place.
    ///
    /// Returns null stats for a read-only handle or one opened without a WAL,
    /// where there is nothing to do.
    pub fn checkpoint(self: *Self, mode: checkpoint_mod.CheckpointMode) DatabaseError!?checkpoint_mod.CheckpointStats {
        if (self.read_only) return null;
        const wal = if (self.wal) |*w| w else return null;
        const max_wait_ms: u32 = if (mode == .passive) 0 else 50;
        return try self.runCheckpointWithWait(wal, mode, max_wait_ms);
    }

    /// Fold a log that holds work into the file and empty it, at open and at
    /// close. A log that ends at its own last checkpoint is left as it is.
    ///
    /// Skipped when automatic checkpoints are switched off: that setting
    /// means the caller decides when the log is truncated.
    fn checkpointLeftoverLog(self: *Self, max_wait_ms: u32) void {
        if (self.read_only) return;
        if (self.failed) return;
        if (self.config.auto_checkpoint == null) return;
        const wal = if (self.wal) |*w| w else return;
        if (wal.header.frame_count == 0) return;
        // A log that ends at its own last checkpoint has nothing to fold in.
        // Resetting it anyway would advance the reset counter for no change
        // to the data, and replication reads that counter: taking a snapshot
        // leaves exactly such a log behind, so every pass would find the
        // counter moved by the pass before it and take another snapshot.
        if (wal.getCurrentLsn() <= wal.getCheckpointLsn()) return;
        _ = self.runCheckpointWithWait(wal, .truncate, max_wait_ms) catch {};
    }

    /// The one place a checkpoint is run from, so that every checkpoint leaves
    /// a file that can be opened without the log.
    ///
    /// Two pieces of state are not in the buffer pool and would otherwise be
    /// left behind: the HNSW node map, which lives in memory until it is
    /// written into its tree, and the tree root page numbers in the file
    /// header. A `.truncate` checkpoint that skipped them emptied the log
    /// while the header still named the roots from the last `sync`, and a
    /// process that died after that reopened onto the old roots with nothing
    /// to replay. Both are put in place here, and the checkpoint's flush
    /// writes them with the pages they describe.
    fn runCheckpointWithWait(
        self: *Self,
        wal: *WalManager,
        mode: checkpoint_mod.CheckpointMode,
        max_wait_ms: u32,
    ) DatabaseError!checkpoint_mod.CheckpointStats {
        // The trees of a failed handle are missing a committed transaction
        // that only the log still holds.
        if (self.failed) return DatabaseError.IoError;

        // A transaction with records already in the log would lose its
        // beginning to a checkpoint, and recovery would then drop its commit.
        if (self.txn_manager) |*tm| {
            if (tm.hasLoggedActiveTxn()) return DatabaseError.TransactionConflict;
        }

        const start_ns = @import("compat").nanoTimestamp();
        const effective_wait_ms: u32 = if (mode == .passive) 0 else max_wait_ms;
        if (mode != .passive) {
            wal.sync() catch return DatabaseError.IoError;
        }

        // Acquire the Byte 1 main-file flush lock BEFORE writing CHECKPOINT_BEGIN,
        // mutating changefeed retention, or advancing checkpoint_seq. When a
        // concurrent reader holds Byte 1 shared, defer cleanly leaving all
        // committed frames safely in `-wal`.
        const locked_here = self.acquireMainFileWriteLock(effective_wait_ms) catch |err| switch (err) {
            DatabaseError.DatabaseLocked => {
                const elapsed_ns: u64 = @intCast(@max(0, @import("compat").nanoTimestamp() - start_ns));
                return .{
                    .pages_flushed = 0,
                    .duration_ns = elapsed_ns,
                    .checkpoint_lsn = wal.getCheckpointLsn(),
                    .wal_truncated = false,
                };
            },
            else => return err,
        };
        defer if (locked_here) self.page_manager.releaseCheckpointLock();

        // Retention drops old changefeed events here, a bounded number per
        // checkpoint, and this checkpoint's flush makes that durable.
        _ = try self.applyChangefeedRetention(changefeed_trim_slack + self.changefeed_appended_since_trim);

        // Opportunistically compact up to 4 severely fragmented (<25% live)
        // packed blob chunks during WAL-truncating checkpoints when no snapshot
        // reader is active.
        if (mode == .truncate and self.blob_store.tree != null) {
            const horizon: TxnManager.ReaderHorizon = if (self.txn_manager) |*tm|
                tm.readerHorizon(0)
            else
                .{ .count = 0, .oldest_start_ts = null };
            if (horizon.count == 0) {
                _ = self.blob_store.compactFragmentedChunks(0, 25, 4) catch {};
            }
        }

        // Into tree pages and the header first, so the flush carries them.
        try self.persistHnswIndex();
        self.saveTreeRoots() catch return DatabaseError.IoError;

        var checkpointer = checkpoint_mod.Checkpointer.init(
            self.allocator,
            &self.buffer_pool,
            &self.page_manager,
            wal,
        );
        const stats = checkpointer.checkpoint(mode) catch {
            return DatabaseError.IoError;
        };
        if (self.buffer_pool.dirtyCount() == 0 and !self.page_manager.hasPendingChanges()) {
            self.logged_dirty_mutations = self.buffer_pool.dirty_mutations;
        }
        _ = self.metrics.checkpoints_total.fetchAdd(1, .monotonic);
        _ = self.metrics.checkpoint_pages_flushed_total.fetchAdd(stats.pages_flushed, .monotonic);
        if (stats.wal_truncated) {
            _ = self.metrics.checkpoint_wal_truncations_total.fetchAdd(1, .monotonic);
        }
        self.metrics.checkpoint_latency.recordNs(stats.duration_ns);
        return stats;
    }

    /// Checkpoint if the WAL has grown enough and it is safe to do so.
    ///
    /// Called after a commit. Deliberately best-effort: a commit that has already
    /// succeeded must not be reported as failed because housekeeping could not
    /// run. A skipped checkpoint costs disk space, and the next commit tries
    /// again.
    ///
    /// Truncation discards the whole WAL, so it is only safe once every dirty
    /// page is durable in the main file and no other transaction is relying on
    /// frames still being there. The checkpoint itself handles both: it
    /// refuses to run while an open transaction has records in the log.
    /// Open transactions that have logged nothing, readers above all, do not
    /// hold it back, so a long-lived reader no longer lets the log grow
    /// without limit.
    fn maybeAutoCheckpoint(self: *Self) void {
        const policy = self.auto_checkpoint orelse return;
        if (self.read_only) return;

        const wal = if (self.wal) |*w| w else return;
        const threshold = policy.max_wal_frames orelse
            checkpoint_mod.AutoCheckpointConfig.defaultMaxWalFrames(self.bufferPoolBytes(), wal.frame_size);
        if (wal.header.frame_count < threshold) return;

        const now = @import("compat").nanoTimestamp();
        const elapsed = now - self.last_auto_checkpoint_ns;
        if (elapsed < @as(i128, @intCast(policy.min_interval_ns))) return;

        // Record the attempt either way. A checkpoint that fails repeatedly
        // should not be retried on every single commit.
        self.last_auto_checkpoint_ns = now;

        _ = self.runCheckpointWithWait(wal, policy.mode, 0) catch {};
    }

    /// Fold everything pending into the database file, so that the bytes on disk
    /// are a complete database on their own.
    ///
    /// With a log, committed pages are folded in by a checkpoint, which is `.full`
    /// rather than `.truncate` so frame numbering is left alone for anything
    /// following the log. Without one there is nothing to checkpoint: committed
    /// pages sit dirty in the buffer pool until the next flush, so they are
    /// flushed here, or the copy is missing all of them. Derived state that
    /// lives in memory until asked, notably the vector index, has to be
    /// persisted first or the copy comes out missing an index it claims to have.
    ///
    /// Returns the number of pages flushed.
    fn quiesceForCopy(self: *Self) DatabaseError!u32 {
        if (self.read_only) return 0;
        const hnsw_dirty = (if (self.hnsw_index) |h| h.dirty else false);
        var scoped_dirty = false;
        for (self.scoped_vector_indexes.items) |inst| {
            if (inst.hnsw_index.dirty) {
                scoped_dirty = true;
                break;
            }
        }
        const wal_has_uncheckpointed = if (self.wal) |*w|
            w.header.frame_count > 0 and w.getCurrentLsn() > w.getCheckpointLsn()
        else
            false;
        const needs_flush = hnsw_dirty or scoped_dirty or self.buffer_pool.dirtyCount() > 0 or
            self.page_manager.hasPendingChanges() or wal_has_uncheckpointed;
        if (!needs_flush) return 0;

        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();

        try self.persistHnswIndex();
        self.saveTreeRoots() catch return DatabaseError.IoError;
        if (try self.checkpoint(.full)) |stats| {
            return stats.pages_flushed;
        }
        const flushed = self.buffer_pool.flushAll() catch return DatabaseError.IoError;
        self.logged_dirty_mutations = self.buffer_pool.dirty_mutations;
        return flushed;
    }

    pub const PreparedBackup = struct {
        pages_flushed: u32,
        page_count: u32,
        total_bytes: u64,
        start_ns: i128,
    };

    /// Quiesce committed state and capture a stable page/byte horizon for an
    /// online file copy. Active read-only transactions do not conflict; an
    /// active write transaction returns `DatabaseError.TransactionConflict`.
    pub fn prepareBackupForCopy(self: *Self, dest_path: []const u8) DatabaseError!PreparedBackup {
        if (dest_path.len == 0) return DatabaseError.InvalidArgument;
        if (self.path.len > 0 and !std.mem.eql(u8, self.path, ":memory:") and std.mem.eql(u8, dest_path, self.path)) {
            return DatabaseError.InvalidArgument;
        }
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;

        const start_ns = @import("compat").nanoTimestamp();
        const pages_flushed = try self.quiesceForCopy();
        const total_bytes = self.page_manager.file.size() catch return DatabaseError.IoError;

        return .{
            .pages_flushed = pages_flushed,
            .page_count = self.page_manager.pageCount(),
            .total_bytes = total_bytes,
            .start_ns = start_ns,
        };
    }

    /// Stream a prepared database file snapshot to `<dest_path>.partial`, sync
    /// it, atomically rename into `dest_path`, and sync the parent directory.
    /// Safe to execute concurrently with shared readers while writers are held
    /// back, because `self.page_manager.file` has zero dirty frames and uses
    /// positional `pread`.
    pub fn copyPreparedBackupToPath(
        self: *Self,
        dest_path: []const u8,
        prepared: PreparedBackup,
    ) DatabaseError!BackupStats {
        const temp_path = std.fmt.allocPrint(self.allocator, "{s}.partial", .{dest_path}) catch {
            return DatabaseError.OutOfMemory;
        };
        defer self.allocator.free(temp_path);

        // The destination is a path on a real disk by definition. For a
        // file-backed database that is the same filesystem the source lives on,
        // but for an in-memory one it is not, and writing the backup into
        // memory and then renaming a file that was never created is not a
        // useful thing to do.
        var dest_backend = PosixVfs.init(self.allocator);
        var dest_enc: ?encrypted_vfs_mod.EncryptedVfs = if (self.encryptionKey()) |key|
            (encrypted_vfs_mod.EncryptedVfs.init(self.allocator, dest_backend.vfs(), key) catch |err| switch (err) {
                error.OutOfMemory => return DatabaseError.OutOfMemory,
                error.InvalidKey => return DatabaseError.InvalidArgument,
            })
        else
            null;
        defer if (dest_enc) |*enc| enc.deinit();
        const dest_vfs = if (dest_enc) |*enc| enc.vfs() else dest_backend.vfs();

        // Read through the handle the database already holds rather than
        // opening a second one. The lock a live database takes is mandatory on
        // Windows, so a second handle could not read the file at all.
        const source = self.page_manager.file;

        var dest = dest_vfs.open(temp_path, .{
            .read = true,
            .write = true,
            .create = true,
            .truncate = true,
        }) catch return DatabaseError.IoError;

        var copied: u64 = 0;
        {
            errdefer {
                dest.close();
                dest_vfs.delete(temp_path) catch {};
            }

            const buffer = self.allocator.alloc(u8, 1024 * 1024) catch return DatabaseError.OutOfMemory;
            defer self.allocator.free(buffer);

            while (copied < prepared.total_bytes) {
                const want = @min(buffer.len, prepared.total_bytes - copied);
                const read = source.read(copied, buffer[0..want]) catch return DatabaseError.IoError;
                if (read == 0) break;
                dest.write(copied, buffer[0..read]) catch return DatabaseError.IoError;
                copied += read;
            }

            dest.sync() catch return DatabaseError.IoError;
        }
        dest.close();

        // Only now does a file appear at the path the caller asked for.
        @import("compat").fs.cwd().rename(temp_path, dest_path) catch {
            dest_vfs.delete(temp_path) catch {};
            return DatabaseError.IoError;
        };
        if (std.fmt.allocPrint(self.allocator, "{s}-wal", .{dest_path})) |stale_wal| {
            defer self.allocator.free(stale_wal);
            dest_vfs.delete(stale_wal) catch {};
        } else |_| {}
        if (std.fmt.allocPrint(self.allocator, "{s}-journal", .{dest_path})) |stale_jrn| {
            defer self.allocator.free(stale_jrn);
            dest_vfs.delete(stale_jrn) catch {};
        } else |_| {}
        dest_vfs.syncParentDir(dest_path);

        const end_ns = @import("compat").nanoTimestamp();
        _ = self.metrics.backups_total.fetchAdd(1, .monotonic);
        return BackupStats{
            .bytes_copied = copied,
            .pages_copied = prepared.page_count,
            .pages_flushed = prepared.pages_flushed,
            .duration_ns = @intCast(@max(0, end_ns - prepared.start_ns)),
        };
    }

    /// Copy this database to `dest_path` without closing it.
    ///
    /// The copy is a complete database on its own: every committed page is
    /// flushed into the main file first, so the write-ahead log is redundant by
    /// the time the bytes are read and the destination needs no log beside it.
    ///
    /// Active read-only transactions do not conflict; an open write transaction
    /// returns `DatabaseError.TransactionConflict`.
    ///
    /// The destination is written beside the target and renamed into place, so an
    /// interrupted backup never leaves a partial file that looks usable.
    pub fn backup(self: *Self, dest_path: []const u8) DatabaseError!BackupStats {
        const prepared = try self.prepareBackupForCopy(dest_path);
        return self.copyPreparedBackupToPath(dest_path, prepared);
    }

    /// Create an instant zero-page-copy writable Copy-on-Write fork of this database.
    ///
    /// Works across `:memory:`, deserialized, read-only, and disk-backed databases
    /// (as well as forks of forks). Unmodified 4 KB pages are shared with the parent
    /// in memory or faulted lazily from the parent's file; mutations on either side
    /// copy only the touched 4 KB pages and never affect the other handle or disk.
    ///
    /// Active read-only transactions on `self` do not conflict; an open write
    /// transaction returns `DatabaseError.TransactionConflict`.
    pub fn fork(self: *Self, allocator: Allocator) DatabaseError!*Self {
        if (self.failed) return DatabaseError.IoError;
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;

        _ = try self.quiesceForCopy();

        var child_backend: memory_vfs_mod.MemoryVfs = switch (self.vfs) {
            .memory => |*m| memory_vfs_mod.MemoryVfs.cloneCowFromMemory(
                allocator,
                m,
                self.path,
                MEMORY_PATH,
            ) catch return DatabaseError.OutOfMemory,
            .posix, .external, .overlay => blk: {
                const cow = memory_vfs_mod.SharedCowFile.wrapParentFile(
                    self.allocator,
                    &self.page_manager.file,
                ) catch return DatabaseError.OutOfMemory;
                const total_len = self.page_manager.file.size() catch return DatabaseError.IoError;
                break :blk memory_vfs_mod.MemoryVfs.initCowFromSharedFile(
                    allocator,
                    cow,
                    total_len,
                    MEMORY_PATH,
                ) catch return DatabaseError.OutOfMemory;
            },
        };
        var handed_over = false;
        errdefer if (!handed_over) child_backend.deinit();

        var fork_config = self.config;
        fork_config.enable_wal = self.wal != null;
        fork_config.changefeed_retention = null;
        fork_config.vector_metric = null;
        fork_config.vector_quantization = null;
        fork_config.vector_m = null;
        fork_config.vector_ef_construction = null;

        handed_over = true;
        const forked = try Self.openWithBackend(
            allocator,
            MEMORY_PATH,
            .{
                .create = false,
                .read_only = false,
                .page_size = self.page_manager.page_size,
                .lock = false,
                .config = fork_config,
            },
            Backend{ .memory = child_backend },
        );
        forked.fork_horizon_node_id = self.node_store.next_id;
        forked.fork_horizon_edge_id = self.edge_store.next_edge_id;
        forked.fork_horizon_blob_id = self.blob_store.next_blob_id;
        forked.fork_parent_instance_id = self.instance_id;
        _ = self.metrics.forks_total.fetchAdd(1, .monotonic);
        return forked;
    }

    /// Compute the structured graph delta of `self` (a fork or candidate database)
    /// relative to `base_db`.
    pub fn diffFrom(self: *Self, allocator: Allocator, base_db: *Self) DatabaseError!diff_mod.GraphDiff {
        return diff_mod.diffFrom(allocator, self, base_db);
    }

    /// Format the graph delta of `self` relative to `base_db` as canonical JSON.
    pub fn diffJsonFrom(self: *Self, allocator: Allocator, base_db: *Self) DatabaseError![]u8 {
        var diff = try diff_mod.diffFrom(allocator, self, base_db);
        defer diff.deinit();
        return diff_mod.formatDiffJson(allocator, &diff);
    }

    /// Atomically merge committed mutations from `fork_db` into `self` inside
    /// a single `read_write` transaction, remapping newly created fork node IDs
    /// cleanly if `self` also allocated nodes after `fork()`.
    pub fn mergeFork(self: *Self, allocator: Allocator, fork_db: *Self) DatabaseError!diff_mod.MergeStats {
        return diff_mod.mergeFork(allocator, self, fork_db);
    }

    /// Hand back the whole database as a block of bytes.
    ///
    /// The bytes are a complete database file. Write them anywhere and they
    /// open, or pass them to `deserialize`. Pending writes are folded in first,
    /// so nothing is left behind in a log the caller does not have.
    ///
    /// This is the piece that makes a database easy to keep in object storage:
    /// one database is one file, so serialising it is reading that file. The
    /// caller does its own uploading, with whatever client, credentials, and
    /// retry policy it already has.
    ///
    /// Refuses while a transaction is open, for the same reason `backup` does:
    /// a copy taken while writes land underneath it is torn in ways no later
    /// check would catch.
    ///
    /// The caller owns the returned slice.
    pub fn serialize(self: *Self, allocator: Allocator) DatabaseError![]u8 {
        if (self.txn_overlays.count() != 0) return DatabaseError.TransactionConflict;

        _ = try self.quiesceForCopy();

        // The database's own handle, for the reason `backup` gives.
        const source = self.page_manager.file;

        const total = source.size() catch return DatabaseError.IoError;
        const bytes = allocator.alloc(u8, @intCast(total)) catch {
            return DatabaseError.OutOfMemory;
        };
        errdefer allocator.free(bytes);

        var copied: u64 = 0;
        while (copied < total) {
            const read = source.read(copied, bytes[@intCast(copied)..]) catch {
                return DatabaseError.IoError;
            };
            if (read == 0) break;
            copied += read;
        }
        if (copied != total) return DatabaseError.IoError;

        return bytes;
    }

    /// How `deserialize` should hold the database it opens.
    pub const DeserializeOptions = struct {
        config: DatabaseConfig = .{},
        /// Keep the database in memory rather than writing it to a file.
        ///
        /// This is the point of the whole exercise for anyone pulling small
        /// databases out of object storage: nothing touches the local disk.
        in_memory: bool = true,
        /// Directory to hold the file the bytes are written to, when
        /// `in_memory` is false. Null picks the platform temporary directory:
        /// `$TMPDIR` or `/tmp` on POSIX, `%TEMP%` on Windows.
        temp_dir: ?[]const u8 = null,
        /// Take a lock on the materialised file. Ignored in memory, where there
        /// is no second process to exclude. See `OpenOptions.lock`.
        lock: bool = true,
        /// Point at the caller's bytes instead of copying them.
        ///
        /// Saves holding the database twice while it loads, and each page
        /// becomes a copy of its own the first time it is written, so reading
        /// and lightly editing a database keeps one copy of nearly all of it.
        ///
        /// **The bytes have to outlive the database.** That is why this is off
        /// by default, and why it is unavailable to callers who cannot promise
        /// it: Go may not let C retain a pointer into its heap at all, and
        /// pinning a Java array for the life of a database would hold up the
        /// collector for just as long.
        ///
        /// Only meaningful with `in_memory`.
        borrow_bytes: bool = false,
    };

    /// Where to materialise a deserialised database when the caller did not
    /// name a directory.
    ///
    /// Windows has no `/tmp`, and even on POSIX a caller may have been given
    /// somewhere else to write through `$TMPDIR`.
    fn defaultTempDir() []const u8 {
        const names: []const [:0]const u8 = if (builtin.os.tag == .windows)
            &.{ "TEMP", "TMP" }
        else
            &.{"TMPDIR"};

        for (names) |name| {
            const value = std.c.getenv(name.ptr) orelse continue;
            const dir = std.mem.span(value);
            if (dir.len != 0) return dir;
        }

        return if (builtin.os.tag == .windows) "." else "/tmp";
    }

    /// Open a database from bytes produced by `serialize`.
    ///
    /// The bytes are written to a file of its own choosing, which the returned
    /// database owns and removes when it closes. Callers do not have to know
    /// where it went, and nothing is left behind afterwards.
    ///
    /// Changes made to the returned database do not travel back to the byte
    /// slice. Call `serialize` again to get the new bytes.
    pub fn deserialize(
        allocator: Allocator,
        bytes: []const u8,
        options: DeserializeOptions,
    ) DatabaseError!*Self {
        // Checked before anything is written, because an empty or unrecognisable
        // slice would otherwise be written out, opened, and quietly turned into
        // a brand new empty database: `open` treats a zero-length file as a
        // request to create one. Somebody restoring from a truncated download
        // would get an empty database reported as a success.
        if (bytes.len < types.DEFAULT_PAGE_SIZE) return DatabaseError.InvalidDatabase;
        const magic = std.mem.readInt(u32, bytes[0..4], .little);
        if (magic != types.MAGIC_NUMBER) return DatabaseError.InvalidDatabase;

        if (options.in_memory) return deserializeInMemory(allocator, bytes, options);

        // A name nothing else will pick, so two of these can run at once and a
        // leftover from a crash cannot be mistaken for a live one.
        var suffix: [16]u8 = undefined;
        @import("compat").randomBytes(&suffix);

        const path = std.fmt.allocPrint(
            allocator,
            "{s}/lattice-deserialized-{x}.lattice",
            .{ options.temp_dir orelse defaultTempDir(), suffix },
        ) catch return DatabaseError.OutOfMemory;
        defer allocator.free(path);

        const wal_path = std.fmt.allocPrint(allocator, "{s}-wal", .{path}) catch {
            return DatabaseError.OutOfMemory;
        };
        defer allocator.free(wal_path);

        if (effectiveEncryptionKey(.{})) |env_key| {
            var posix_vfs = PosixVfs.init(allocator);
            var enc_vfs = encrypted_vfs_mod.EncryptedVfs.init(allocator, posix_vfs.vfs(), env_key) catch |err| {
                return switch (err) {
                    error.OutOfMemory => DatabaseError.OutOfMemory,
                    error.InvalidKey => DatabaseError.InvalidArgument,
                };
            };
            defer enc_vfs.deinit();

            const file = enc_vfs.vfs().open(path, .{
                .read = true,
                .write = true,
                .create = true,
                .truncate = true,
            }) catch return DatabaseError.IoError;
            errdefer @import("compat").fs.cwd().deleteFile(path) catch {};
            defer file.close();

            file.write(0, bytes) catch return DatabaseError.IoError;
            file.sync() catch return DatabaseError.IoError;
        } else {
            const file = @import("compat").fs.cwd().createFile(path, .{ .truncate = true }) catch {
                return DatabaseError.IoError;
            };
            defer file.close();

            errdefer @import("compat").fs.cwd().deleteFile(path) catch {};
            file.pwriteAll(bytes, 0) catch return DatabaseError.IoError;
            file.sync() catch return DatabaseError.IoError;
        }

        // Bytes that are not a database fail here, and the file they were
        // written to goes with them rather than accumulating in the temp
        // directory.
        errdefer {
            @import("compat").fs.cwd().deleteFile(path) catch {};
            @import("compat").fs.cwd().deleteFile(wal_path) catch {};
        }

        const db = try Self.open(allocator, path, .{
            .create = false,
            .config = options.config,
            .lock = options.lock,
        });
        db.owns_backing_file = true;
        return db;
    }

    /// Open bytes as a database held entirely in memory.
    ///
    /// The backend is seeded before the database is opened, so the engine finds a
    /// complete file waiting for it and takes its ordinary path from there.
    fn deserializeInMemory(
        allocator: Allocator,
        bytes: []const u8,
        options: DeserializeOptions,
    ) DatabaseError!*Self {
        var backend = memory_vfs_mod.MemoryVfs.init(allocator);
        // Only until the backend is handed over; from that point the database
        // owns it and releases it on close or on a failed open.
        var handed_over = false;
        errdefer if (!handed_over) backend.deinit();

        if (options.borrow_bytes) {
            backend.borrowWholeFile(MEMORY_PATH, bytes) catch return DatabaseError.OutOfMemory;
        } else {
            backend.writeWholeFile(MEMORY_PATH, bytes) catch return DatabaseError.OutOfMemory;
        }

        handed_over = true;
        const db = try Self.openWithBackend(
            allocator,
            MEMORY_PATH,
            .{ .create = false, .config = options.config, .lock = false },
            Backend{ .memory = backend },
        );
        return db;
    }

    /// Ship whatever has changed since the last pass into `dest_dir`.
    ///
    /// The first call, and any call after the log has been truncated, writes a
    /// full snapshot and begins a new generation. Every other call copies the
    /// write-ahead log frames that have appeared since. Shipping nothing is a
    /// normal outcome rather than an error, so this is safe to call on a timer.
    ///
    /// This lives on the database rather than in a separate process because a
    /// snapshot has to be taken with no writes in flight, and there is no
    /// cross-process locking to arrange that from outside.
    pub fn replicateTo(
        self: *Self,
        dest_dir: []const u8,
    ) replicate_mod.ReplicateError!replicate_mod.ReplicateStats {
        return replicate_mod.replicate(self, dest_dir);
    }

    /// Write a copy of this database with big-endian id keys (format 5) to
    /// `dest_path`, and check it, leaving this database as it is.
    ///
    /// For a file created before format 5, whose node, edge and document ids
    /// are little-endian keys. The copy holds the same data with the keys
    /// in id order, which is what a file created by this release has. It
    /// needs a format-5 reader: 0.18 and earlier cannot open it.
    ///
    /// The copy is taken with `backup`, so pending work is folded into this
    /// database's file first, as a backup does. The copy is then converted
    /// (see `id_key_upgrade.zig`), opened the ordinary way, and compared with
    /// this database entry by entry through the stores: nodes, edges, the
    /// next ids, full-text lengths and reverse entries, and the vector index.
    /// Every page of the copy must read back, no page may belong to two
    /// structures, and every page the conversion had no reason to change
    /// (vector data, postings, the trees it does not convert) must be byte
    /// for byte the same as in this database's file. If anything fails, the
    /// copy is deleted and the error returned, with what went wrong in
    /// `diagnostic` when one is given.
    ///
    /// Memory: the conversion holds every key of the tree it is converting
    /// at once, 13 bytes per entry, so the largest tree decides (about
    /// 1.3 GB for 100 million edges). Disk: a second copy of the database,
    /// plus the new trees. Running out of either fails like any other step.
    ///
    /// Putting the copy in this database's place is the caller's job:
    /// `closeKeepingLock`, then `id_key_upgrade.replaceWithUpgraded`, which
    /// is what `lattice compact --upgrade-id-keys` does.
    ///
    /// Refused for a database in memory, a read-only handle, a handle that
    /// has failed, and while a transaction is open; nothing must write to
    /// the database while it runs. `dest_path`, and its `-wal`, `-journal`
    /// and `.partial` neighbours, must not exist. A database whose id keys
    /// are already big-endian is left alone, and the stats say so.
    pub fn upgradeIdKeysTo(
        self: *Self,
        dest_path: []const u8,
        diagnostic: ?*id_key_upgrade.Diagnostic,
    ) id_key_upgrade.UpgradeError!id_key_upgrade.UpgradeStats {
        return id_key_upgrade.upgrade(self, dest_path, diagnostic);
    }

    /// Flush all durable state and remove contiguous freelist pages from EOF.
    ///
    /// Compaction is an exclusive maintenance operation. It never relocates a
    /// live page, so stable IDs and persisted page references remain unchanged.
    pub fn compact(self: *Self) DatabaseError!CompactStats {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (self.txn_overlays.count() != 0) return DatabaseError.TransactionConflict;

        try self.reclaimUnreachableFts();
        if (self.vector_storage) |*vs| {
            if (vector_storage_mod.quantKindForMode(vs.quantization)) |qkind| {
                if (!vs.hasSq8() and vector_storage_mod.Sq8Tier.supportsInlineKind(qkind, vs.dimensions)) {
                    const sq8_metric: vector_distance.Sq8Metric = if (self.hnsw_index) |*hnsw| switch (hnsw.config.metric) {
                        .cosine => .cosine,
                        .euclidean => .euclidean,
                        .inner_product => .inner_product,
                    } else .cosine;
                    vs.rebuildHotFromF32(sq8_metric, vs.quantization) catch |err| return mapVectorStorageError(err);
                }
            }
        }
        for (self.scoped_vector_indexes.items) |inst| {
            if (vector_storage_mod.quantKindForMode(inst.definition.quantization)) |qkind| {
                if (!inst.vector_storage.hasSq8() and vector_storage_mod.Sq8Tier.supportsInlineKind(qkind, inst.vector_storage.dimensions)) {
                    const sq8_metric: vector_distance.Sq8Metric = switch (inst.hnsw_index.config.metric) {
                        .cosine => .cosine,
                        .euclidean => .euclidean,
                        .inner_product => .inner_product,
                    };
                    inst.vector_storage.rebuildHotFromF32(sq8_metric, inst.definition.quantization) catch |err| return mapVectorStorageError(err);
                }
            }
        }
        try self.persistHnswIndex();
        self.saveTreeRoots() catch return DatabaseError.IoError;
        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        try self.checkpointWal(.truncate);

        return self.buffer_pool.truncateFreeTail() catch |err| switch (err) {
            error.BufferPoolFull => DatabaseError.BufferPoolFull,
            else => DatabaseError.IoError,
        };
    }

    /// Close the database and release all resources.
    /// For guaranteed durability, call sync() first and handle errors.
    pub fn close(self: *Self) void {
        _ = self.closeImpl(false);
    }

    /// Close the database but keep its file open and exclusively locked, and
    /// return that file. Everything else `close` does happens as usual: the
    /// log is checkpointed, every page is flushed, the stores go away. The
    /// caller owns the file and must `unlock` and `close` it.
    ///
    /// Until it does, no other handle can open the database, so the file can
    /// be replaced (`id_key_upgrade.replaceWithUpgraded`) with no moment in
    /// which another process could open and write to it.
    ///
    /// Refused, with the database left open, for a read-only, in-memory,
    /// failed or unlocked handle, or one on a VFS other than the operating
    /// system's (whose files could not outlive it).
    pub fn closeKeepingLock(self: *Self) DatabaseError!vfs_mod.File {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (self.failed) return DatabaseError.IoError;
        if (self.vfs != .posix or self.encrypted_vfs != null or isMemoryPath(self.path) or self.owns_backing_file) return DatabaseError.IoError;
        if (!self.page_manager.holdsLock()) return DatabaseError.IoError;
        _ = try self.acquireMainFileWriteLock(50);
        return self.closeImpl(true).?;
    }

    fn closeImpl(self: *Self, keep_lock: bool) ?vfs_mod.File {
        const wal_covers_dirty = self.allDirtyPagesInWal();
        // Private in-memory handles (`:memory:`, `deserialize`, `fork()`) destroy
        // their `MemoryVfs` below (`self.vfs.deinit()`), so checkpointing/flushing
        // dirty pages into `MemoryVfs` on close does pure throwaway work.
        const can_flush_main_file = if (self.read_only or self.failed or self.vfs == .memory)
            false
        else blk: {
            const wait_ms: u32 = if (wal_covers_dirty) 50 else 250;
            break :blk self.page_manager.tryAcquireCheckpointLock(wait_ms) catch false;
        };

        // Leave a file that opens without replaying anything whenever no
        // external snapshot reader holds Byte 1. If a long-lived reader still
        // holds Byte 1, leave `.ltdb` and `-wal` intact underneath it: every
        // committed transaction is already durable in `-wal`, which `wal.deinit`
        // syncs below before closing.
        if (can_flush_main_file) {
            self.checkpointLeftoverLog(0);
            self.applyChangefeedRetentionWithoutLog() catch {};
        }

        // Reverse initialization order

        // 11. Query cache
        if (self.query_cache) |cache| {
            cache.deinit();
        }

        // 10. Adjacency cache
        if (self.adjacency_cache) |*cache| {
            cache.deinit();
        }

        // 9b. Transaction overlays
        var overlay_iter = self.txn_overlays.iterator();
        while (overlay_iter.next()) |entry| {
            entry.value_ptr.deinit(self.allocator);
        }
        self.txn_overlays.deinit();
        self.changefeed_scratch.deinit(self.allocator);
        self.fork_touched_nodes.deinit(self.allocator);
        self.fork_touched_edges.deinit(self.allocator);

        // 9. Transaction manager
        if (self.txn_manager) |*tm| {
            tm.deinit();
        }

        // 8c. HNSW index
        if (!self.read_only and !self.failed and can_flush_main_file) {
            self.persistHnswIndex() catch {};
        }
        self.deinitScopedVectorIndexes();
        if (self.hnsw_index) |*hnsw| {
            hnsw.deinit();
        }
        if (self.vector_storage) |*vs| vs.deinit();

        // 8. FTS index (no explicit deinit needed - components don't own resources)

        // 7. Graph stores & blob store
        self.blob_store.deinit();
        // 6. Symbol table
        self.symbol_table.deinit();

        // 5. B+Trees - save root pages before closing (best effort)
        if (!self.read_only and !self.failed and can_flush_main_file) {
            self.saveTreeRoots() catch {};
        }

        // 4. WAL
        if (self.wal) |*wal| {
            wal.deinit();
        }

        // 3. Buffer pool. Its last flush carries the roots saved above. A
        //    failed handle (or one deferring to an active cross-process reader
        //    snapshot) writes nothing to `.ltdb`: `-wal` holds every committed
        //    transaction in full.
        if (self.failed or (!self.read_only and !can_flush_main_file)) {
            self.buffer_pool.abandonDirty();
        }
        const final_flush_ok = if (!self.read_only and !self.failed and can_flush_main_file)
            if (self.buffer_pool.flushAll()) |_| true else |_| false
        else
            true;
        if (!final_flush_ok) self.buffer_pool.abandonDirty();
        self.buffer_pool.deinit();

        // 3b. Journal. An empty one is removed, so a cleanly closed database
        //     is its file and nothing else. One that still holds a flush is
        //     the record of a failure just now, and the next open needs it.
        if (self.journal) |*journal| {
            const empty = (journal.file.size() catch 1) == 0;
            journal.deinit();
            if (empty and can_flush_main_file) {
                if (std.fmt.allocPrint(self.allocator, "{s}-journal", .{self.path})) |journal_path| {
                    defer self.allocator.free(journal_path);
                    self.storageVfs().delete(journal_path) catch {};
                } else |_| {}
            }
        }

        // 2. Page manager. A PosixVfs file is its own allocation and stays
        //    valid after the backend below goes.
        var kept: ?vfs_mod.File = null;
        if (keep_lock) {
            if (memory_vfs_mod.SharedCowFile.isWrapped(self.page_manager.file)) |cow| {
                self.page_manager.file = cow.unwrapKeepingUnderlying();
            }
            kept = self.page_manager.deinitKeepingFile();
        } else {
            self.page_manager.deinit();
        }

        // 1b. Encrypted VFS wrapper (allocated on heap; all EncryptedFiles are now closed)
        if (self.encrypted_vfs) |enc| {
            enc.destroy();
            self.encrypted_vfs = null;
        }

        // 1. Storage backend. A memory backend holds every byte of the database,
        //    so this is where an in-memory database actually goes away.
        self.vfs.deinit();

        // A file that exists only to back this handle goes when the handle does.
        // Done after everything above, so the log has been checkpointed and both
        // files are closed before either is removed.
        if (self.owns_backing_file) {
            const wal_path = std.fmt.allocPrint(self.allocator, "{s}-wal", .{self.path}) catch null;
            if (wal_path) |wp| {
                defer self.allocator.free(wp);
                @import("compat").fs.cwd().deleteFile(wp) catch {};
            }
            @import("compat").fs.cwd().deleteFile(self.path) catch {};
        }

        // Free path
        self.allocator.free(self.path);

        // Free self
        self.allocator.destroy(self);
        return kept;
    }

    // ========================================================================
    // Transaction Management
    // ========================================================================

    /// Begin a new transaction
    /// Returns a Transaction handle that must be passed to mutating operations
    pub fn beginTransaction(self: *Self, mode: TxnMode) DatabaseError!Transaction {
        if (self.failed) return DatabaseError.IoError;
        if (self.read_only and mode == .read_write) return DatabaseError.PermissionDenied;
        if (self.txn_manager) |*tm| {
            if (mode == .read_write and self.active_writer_txn_id != null) {
                _ = self.metrics.txns_conflicted_total.fetchAdd(1, .monotonic);
                return DatabaseError.TransactionConflict;
            }

            var txn = tm.begin(mode, .snapshot) catch |err| {
                return switch (err) {
                    TxnError.TooManyTransactions => DatabaseError.OutOfMemory,
                    else => DatabaseError.IoError,
                };
            };
            self.txn_overlays.put(txn.id, .{}) catch {
                tm.abort(&txn) catch {};
                return DatabaseError.OutOfMemory;
            };
            if (mode == .read_write) {
                self.active_writer_txn_id = txn.id;
                _ = self.metrics.txns_begun_write_total.fetchAdd(1, .monotonic);
                _ = self.metrics.active_writers.fetchAdd(1, .monotonic);
            } else {
                _ = self.metrics.txns_begun_read_total.fetchAdd(1, .monotonic);
                _ = self.metrics.active_readers.fetchAdd(1, .monotonic);
            }
            return txn;
        }
        return DatabaseError.TransactionsNotEnabled;
    }

    /// Commit a transaction, making all changes durable.
    ///
    /// The order is: write the transaction's records, write and sync its
    /// commit record, then apply the changes to the trees. The sync is the
    /// commit point. Applying first, as this used to, meant a failure
    /// partway through left half a transaction visible in this process and
    /// in the next checkpoint while the log said it had never committed.
    ///
    /// Past the commit point there is no way back: the transaction is
    /// durable and recovery will redo it. If applying it here fails, or the
    /// sync itself fails and the outcome is unknown, the handle marks itself
    /// failed and returns an error. The caller reopens, and recovery
    /// produces the state the log describes.
    pub fn commitTransaction(self: *Self, txn: *Transaction) DatabaseError!void {
        if (self.txn_manager) |*tm| {
            if (self.failed) return DatabaseError.IoError;
            const commit_start_ns = @import("compat").nanoTimestamp();

            var should_broadcast_streams = false;
            var has_changes = false;
            if (self.txn_overlays.getPtr(txn.id)) |overlay| {
                if (overlay.hasChanges()) {
                    has_changes = true;
                    try self.readStoredStatesForCommit(overlay);
                    try self.prepareBlobsForCommit(overlay);
                    try self.captureTxnSnapshotsForCommit(txn.id, overlay);
                    try self.stageGraphChangefeed(overlay);
                    try self.assignStreamSequences(overlay);
                    // 0.16.0 opens a file holding compact changefeed events
                    // and misreads its changefeed (see FileHeader.ReaderReason),
                    // so the file refuses it before the first event is logged
                    // or written. A no-op once raised.
                    if (overlay.changefeed.count() > 0) {
                        self.page_manager.raiseMinReaderVersionNow(page_mod.FileHeader.ReaderReason.changefeed_events) catch
                            return DatabaseError.IoError;
                    }
                    if (overlay.packed_blobs != null or overlay.blob_ref_deltas.count() > 0) {
                        self.page_manager.raiseMinReaderVersionNow(page_mod.FileHeader.ReaderReason.blobs) catch
                            return DatabaseError.IoError;
                    }
                    should_broadcast_streams = overlay.stream_appends.items.len > 0 or
                        overlay.changefeed.count() > 0 or
                        overlay.stream_offsets.items.len > 0 or
                        overlay.stream_trims.items.len > 0;
                    if (self.wal != null) try self.logTxnOverlayForCommit(txn, overlay);
                }
            }

            tm.commit(txn) catch |err| {
                switch (err) {
                    TxnError.NotActive => return DatabaseError.TransactionNotActive,
                    TxnError.NotFound => return DatabaseError.NotFound,
                    else => {
                        // The commit record may or may not have reached the
                        // disk. Nothing more may be appended after it.
                        if (has_changes) self.failed = true;
                        return DatabaseError.IoError;
                    },
                }
            };

            if (has_changes) {
                const only_wal_dirty_before = self.allDirtyPagesInWal();
                const overlay = self.txn_overlays.getPtr(txn.id).?;
                const applied = if (self.fail_next_apply_for_testing) blk: {
                    self.fail_next_apply_for_testing = false;
                    break :blk DatabaseError.IoError;
                } else self.applyTxnOverlay(txn.id, txn.commit_ts, overlay);
                applied catch {
                    self.failed = true;
                    self.releaseTxnState(txn.id);
                    return DatabaseError.IoError;
                };
                if (only_wal_dirty_before) {
                    self.logged_dirty_mutations = self.buffer_pool.dirty_mutations;
                }
            }

            self.releaseTxnState(txn.id);
            _ = self.metrics.txns_committed_total.fetchAdd(1, .monotonic);
            self.metrics.commit_latency.recordNs(@intCast(@max(0, @import("compat").nanoTimestamp() - commit_start_ns)));
            self.relieveBufferPressure();
            if (should_broadcast_streams) {
                self.stream_mutex.lock();
                self.stream_epoch +%= 1;
                self.stream_cond.broadcast();
                self.stream_mutex.unlock();
            }
            self.maybeAutoCheckpoint();
            return;
        }
        return DatabaseError.TransactionsNotEnabled;
    }

    /// Drop a finished transaction's overlay and its claim on the writer slot.
    fn releaseTxnState(self: *Self, txn_id: u64) void {
        const was_writer = (self.active_writer_txn_id == txn_id);
        if (self.txn_overlays.fetchRemove(txn_id)) |entry| {
            var overlay = entry.value;
            overlay.deinit(self.allocator);
            if (was_writer) {
                _ = self.metrics.active_writers.fetchSub(1, .monotonic);
            } else {
                _ = self.metrics.active_readers.fetchSub(1, .monotonic);
            }
        }
        if (was_writer) {
            self.active_writer_txn_id = null;
        }
    }

    /// Abort a transaction, rolling back all changes
    pub fn abortTransaction(self: *Self, txn: *Transaction) DatabaseError!void {
        if (self.txn_manager) |*tm| {
            var used_overlay = false;
            if (self.txn_overlays.getPtr(txn.id)) |overlay| {
                if (overlay.hasChanges()) {
                    used_overlay = true;
                }
            }

            if (!used_overlay) {
                // Execute undo operations in reverse order before aborting
                if (tm.getUndoLog(txn)) |undo_log| {
                    var i = undo_log.len;
                    while (i > 0) {
                        i -= 1;
                        self.executeUndo(undo_log[i]) catch {
                            // Log error but continue with remaining undos
                        };
                    }
                }
            }

            // On a failed handle the log must stay as it is: an abort
            // record written after a commit record whose sync failed would
            // decide an outcome nobody knows.
            const ended = if (self.failed) tm.discard(txn) else tm.abort(txn);
            ended catch |err| {
                return switch (err) {
                    TxnError.NotActive => DatabaseError.TransactionNotActive,
                    TxnError.NotFound => DatabaseError.NotFound,
                    else => DatabaseError.IoError,
                };
            };
            self.releaseTxnState(txn.id);
            _ = self.metrics.txns_aborted_total.fetchAdd(1, .monotonic);
            return;
        }
        return DatabaseError.TransactionsNotEnabled;
    }

    /// Read what the store holds for every node and edge the transaction
    /// changes, once, into `stored_nodes` and `stored_edges`. Everything
    /// the commit does with a record compares it with this: the readers'
    /// snapshots, the changefeed, the log and the apply. The store cannot
    /// change between here and the apply, since only the one writer
    /// changes it, and applying one record does not change another's.
    ///
    /// The ids are sorted here and kept on the overlay, and the records read
    /// in that order; the changefeed and the apply walk the same ids. A
    /// commit that fails before its commit point leaves the transaction
    /// open to further changes, so each attempt sorts and reads afresh.
    fn readStoredStatesForCommit(self: *Self, overlay: *TxnOverlay) DatabaseError!void {
        overlay.clearStored(self.allocator);
        overlay.clearSortedIds(self.allocator);

        const node_ids: []const NodeId = if (overlay.ascending_nodes_only and overlay.staged_node_order.items.len == overlay.node_states.count())
            overlay.staged_node_order.items
        else blk: {
            const ids = sortedIdsAlloc(NodeId, self.allocator, &overlay.node_states) catch
                return DatabaseError.OutOfMemory;
            overlay.sorted_node_ids = ids;
            break :blk ids;
        };
        const edge_ids: []const EdgeId = if (overlay.ascending_edges_only and overlay.staged_edge_order.items.len == overlay.edge_states.count())
            overlay.staged_edge_order.items
        else blk: {
            const ids = sortedIdsAlloc(EdgeId, self.allocator, &overlay.edge_states) catch
                return DatabaseError.OutOfMemory;
            overlay.sorted_edge_ids = ids;
            break :blk ids;
        };

        for (node_ids) |node_id| {
            if (overlay.node_states.get(node_id)) |state| {
                if (state.created_in_txn) continue;
            }
            try self.keepStoredNodeState(overlay, node_id);
        }
        for (edge_ids) |edge_id| {
            if (overlay.edge_states.get(edge_id)) |state| {
                if (state.created_in_txn) continue;
            }
            try self.keepStoredEdgeState(overlay, edge_id);
        }
    }

    fn keepStoredNodeState(self: *Self, overlay: *TxnOverlay, node_id: NodeId) DatabaseError!void {
        var state = (try self.readBaseNodeState(node_id)) orelse return;
        overlay.stored_nodes.put(self.allocator, node_id, state) catch {
            state.deinit(self.allocator);
            return DatabaseError.OutOfMemory;
        };
    }

    fn keepStoredEdgeState(self: *Self, overlay: *TxnOverlay, edge_id: EdgeId) DatabaseError!void {
        var state = (try self.readBaseEdgeState(edge_id)) orelse return;
        overlay.stored_edges.put(self.allocator, edge_id, state) catch {
            state.deinit(self.allocator);
            return DatabaseError.OutOfMemory;
        };
    }

    fn captureTxnSnapshotsForCommit(
        self: *Self,
        writer_txn_id: u64,
        overlay: *const TxnOverlay,
    ) DatabaseError!void {
        var reader_iter = self.txn_overlays.iterator();
        while (reader_iter.next()) |reader_entry| {
            if (reader_entry.key_ptr.* == writer_txn_id) continue;
            var reader_overlay = reader_entry.value_ptr;

            var node_iter = overlay.node_states.iterator();
            while (node_iter.next()) |node_entry| {
                const node_id = node_entry.key_ptr.*;
                if (reader_overlay.node_states.contains(node_id)) continue;

                if (overlay.stored_nodes.get(node_id)) |stored| {
                    const state = stored.clone(self.allocator) catch return DatabaseError.OutOfMemory;
                    try self.storeNodeOverlayState(reader_overlay, node_id, state);
                } else {
                    try self.storeNodeOverlayState(reader_overlay, node_id, .{
                        .exists = false,
                        .labels = emptySymbolIds(self.allocator) catch return DatabaseError.OutOfMemory,
                        .properties = emptyProperties(self.allocator) catch return DatabaseError.OutOfMemory,
                    });
                }
            }

            var edge_iter = overlay.edge_states.iterator();
            while (edge_iter.next()) |edge_entry| {
                const edge_id = edge_entry.key_ptr.*;
                if (reader_overlay.edge_states.contains(edge_id)) continue;

                if (overlay.stored_edges.get(edge_id)) |stored| {
                    const state = stored.clone(self.allocator) catch return DatabaseError.OutOfMemory;
                    try self.storeEdgeOverlayState(reader_overlay, edge_id, state);
                } else {
                    try self.storeEdgeOverlayState(reader_overlay, edge_id, .{
                        .exists = false,
                        .source = 0,
                        .target = 0,
                        .edge_type = 0,
                        .properties = emptyProperties(self.allocator) catch return DatabaseError.OutOfMemory,
                    });
                }
            }

            var vector_iter = overlay.vector_states.iterator();
            while (vector_iter.next()) |vector_entry| {
                const node_id = vector_entry.key_ptr.*;
                if (reader_overlay.vector_states.contains(node_id)) continue;
                const state = try self.readBaseVectorState(node_id);
                try self.storeVectorOverlayState(reader_overlay, node_id, state);
            }
        }
    }

    const WalCommitScratch = struct {
        payload: std.ArrayListUnmanaged(u8) = .empty,
        old_val: std.ArrayListUnmanaged(u8) = .empty,
        new_val: std.ArrayListUnmanaged(u8) = .empty,
        label_names: std.ArrayListUnmanaged([]const u8) = .empty,
        owned_names: std.ArrayListUnmanaged([]const u8) = .empty,

        fn clearOwnedNames(self: *WalCommitScratch, allocator: Allocator) void {
            for (self.owned_names.items) |name| allocator.free(name);
            self.owned_names.clearRetainingCapacity();
        }

        fn deinit(self: *WalCommitScratch, allocator: Allocator) void {
            self.clearOwnedNames(allocator);
            self.owned_names.deinit(allocator);
            self.label_names.deinit(allocator);
            self.new_val.deinit(allocator);
            self.old_val.deinit(allocator);
            self.payload.deinit(allocator);
        }

        fn resolveSymbol(
            self: *WalCommitScratch,
            db: *Self,
            id: symbols_mod.SymbolId,
        ) DatabaseError![]const u8 {
            if (db.symbol_table.resolveBorrowed(id) catch return DatabaseError.IoError) |borrowed| {
                return borrowed;
            }
            const owned = db.symbol_table.resolve(id) catch return DatabaseError.IoError;
            self.owned_names.append(db.allocator, owned) catch {
                db.allocator.free(owned);
                return DatabaseError.OutOfMemory;
            };
            return owned;
        }

        fn payloadBuf(
            self: *WalCommitScratch,
            allocator: Allocator,
            size: usize,
        ) DatabaseError![]u8 {
            self.payload.clearRetainingCapacity();
            self.payload.resize(allocator, size) catch return DatabaseError.OutOfMemory;
            return self.payload.items;
        }

        fn serializePropertyValue(
            allocator: Allocator,
            buf: *std.ArrayListUnmanaged(u8),
            value: ?PropertyValue,
        ) DatabaseError!?[]const u8 {
            const v = value orelse return null;
            const size = wal_payload.propertyValueSize(v);
            buf.clearRetainingCapacity();
            buf.resize(allocator, size) catch return DatabaseError.OutOfMemory;
            const written = wal_payload.serializePropertyValueToBuf(buf.items, v) catch return DatabaseError.IoError;
            if (written != size) return DatabaseError.IoError;
            return buf.items;
        }
    };

    const WalBatchChunkPacker = struct {
        payload_type: wal_payload.PayloadType,
        entries: std.ArrayListUnmanaged(u8) = .empty,
        item_buf: std.ArrayListUnmanaged(u8) = .empty,
        val_buf: std.ArrayListUnmanaged(u8) = .empty,
        sym_ids: std.ArrayListUnmanaged(u16) = .empty,
        sym_bytes: std.ArrayListUnmanaged(u8) = .empty,
        out_buf: std.ArrayListUnmanaged(u8) = .empty,
        item_count: usize = 0,

        fn deinit(self: *WalBatchChunkPacker, allocator: Allocator) void {
            self.entries.deinit(allocator);
            self.item_buf.deinit(allocator);
            self.val_buf.deinit(allocator);
            self.sym_ids.deinit(allocator);
            self.sym_bytes.deinit(allocator);
            self.out_buf.deinit(allocator);
        }

        fn resetChunk(self: *WalBatchChunkPacker) void {
            self.entries.clearRetainingCapacity();
            self.sym_ids.clearRetainingCapacity();
            self.sym_bytes.clearRetainingCapacity();
            self.item_count = 0;
        }

        fn ensureSym(
            self: *WalBatchChunkPacker,
            db: *Self,
            scratch: *WalCommitScratch,
            id: symbols_mod.SymbolId,
        ) DatabaseError!void {
            if (std.mem.indexOfScalar(u16, self.sym_ids.items, id) != null) return;
            const name = try scratch.resolveSymbol(db, id);
            self.sym_ids.append(db.allocator, id) catch return DatabaseError.OutOfMemory;
            var hdr: [4]u8 = undefined;
            std.mem.writeInt(u16, hdr[0..2], id, .little);
            std.mem.writeInt(u16, hdr[2..4], @intCast(name.len), .little);
            self.sym_bytes.appendSlice(db.allocator, &hdr) catch return DatabaseError.OutOfMemory;
            self.sym_bytes.appendSlice(db.allocator, name) catch return DatabaseError.OutOfMemory;
        }

        fn flush(
            self: *WalBatchChunkPacker,
            allocator: Allocator,
            logger: *TxnManager.BatchLogger,
        ) DatabaseError!void {
            if (self.item_count == 0) return;
            self.out_buf.clearRetainingCapacity();
            self.out_buf.ensureTotalCapacity(
                allocator,
                32 + self.sym_bytes.items.len + self.entries.items.len,
            ) catch return DatabaseError.OutOfMemory;
            self.out_buf.appendAssumeCapacity(@intFromEnum(self.payload_type));
            self.out_buf.appendAssumeCapacity(wal_payload.BATCH_INSERT_LOG_VERSION);
            wal_payload.writeUleb128(&self.out_buf, allocator, self.item_count) catch return DatabaseError.OutOfMemory;
            wal_payload.writeUleb128(&self.out_buf, allocator, self.sym_ids.items.len) catch return DatabaseError.OutOfMemory;
            self.out_buf.appendSlice(allocator, self.sym_bytes.items) catch return DatabaseError.OutOfMemory;
            self.out_buf.appendSlice(allocator, self.entries.items) catch return DatabaseError.OutOfMemory;

            _ = logger.logOperation(.insert, self.out_buf.items) catch |err| return mapTxnError(err);
            self.resetChunk();
        }

        fn appendNode(
            self: *WalBatchChunkPacker,
            db: *Self,
            logger: *TxnManager.BatchLogger,
            scratch: *WalCommitScratch,
            node_id: NodeId,
            state: TxnNodeState,
        ) DatabaseError!bool {
            self.item_buf.clearRetainingCapacity();
            wal_payload.writeUleb128(&self.item_buf, db.allocator, node_id) catch return DatabaseError.OutOfMemory;
            wal_payload.writeUleb128(&self.item_buf, db.allocator, state.labels.len) catch return DatabaseError.OutOfMemory;
            for (state.labels) |lid| {
                var lb: [2]u8 = undefined;
                std.mem.writeInt(u16, &lb, lid, .little);
                self.item_buf.appendSlice(db.allocator, &lb) catch return DatabaseError.OutOfMemory;
            }
            wal_payload.writeUleb128(&self.item_buf, db.allocator, state.properties.len) catch return DatabaseError.OutOfMemory;
            for (state.properties) |prop| {
                var kb: [2]u8 = undefined;
                std.mem.writeInt(u16, &kb, prop.key_id, .little);
                self.item_buf.appendSlice(db.allocator, &kb) catch return DatabaseError.OutOfMemory;
                const val_bytes = (try WalCommitScratch.serializePropertyValue(db.allocator, &self.val_buf, prop.value)) orelse &[_]u8{};
                wal_payload.writeUleb128(&self.item_buf, db.allocator, val_bytes.len) catch return DatabaseError.OutOfMemory;
                self.item_buf.appendSlice(db.allocator, val_bytes) catch return DatabaseError.OutOfMemory;
            }

            if (self.item_buf.items.len > 3200) return false;

            if (self.item_count > 0 and
                32 + self.sym_bytes.items.len + self.entries.items.len + self.item_buf.items.len + 64 > wal_payload.BATCH_LOG_CHUNK_TARGET)
            {
                try self.flush(db.allocator, logger);
            }

            for (state.labels) |lid| try self.ensureSym(db, scratch, lid);
            for (state.properties) |prop| try self.ensureSym(db, scratch, prop.key_id);
            self.entries.appendSlice(db.allocator, self.item_buf.items) catch return DatabaseError.OutOfMemory;
            self.item_count += 1;
            return true;
        }

        fn appendEdge(
            self: *WalBatchChunkPacker,
            db: *Self,
            logger: *TxnManager.BatchLogger,
            scratch: *WalCommitScratch,
            edge_id: EdgeId,
            state: TxnEdgeState,
        ) DatabaseError!bool {
            self.item_buf.clearRetainingCapacity();
            wal_payload.writeUleb128(&self.item_buf, db.allocator, edge_id) catch return DatabaseError.OutOfMemory;
            wal_payload.writeUleb128(&self.item_buf, db.allocator, state.source) catch return DatabaseError.OutOfMemory;
            wal_payload.writeUleb128(&self.item_buf, db.allocator, state.target) catch return DatabaseError.OutOfMemory;
            var tb: [2]u8 = undefined;
            std.mem.writeInt(u16, &tb, state.edge_type, .little);
            self.item_buf.appendSlice(db.allocator, &tb) catch return DatabaseError.OutOfMemory;
            wal_payload.writeUleb128(&self.item_buf, db.allocator, state.properties.len) catch return DatabaseError.OutOfMemory;
            for (state.properties) |prop| {
                var kb: [2]u8 = undefined;
                std.mem.writeInt(u16, &kb, prop.key_id, .little);
                self.item_buf.appendSlice(db.allocator, &kb) catch return DatabaseError.OutOfMemory;
                const val_bytes = (try WalCommitScratch.serializePropertyValue(db.allocator, &self.val_buf, prop.value)) orelse &[_]u8{};
                wal_payload.writeUleb128(&self.item_buf, db.allocator, val_bytes.len) catch return DatabaseError.OutOfMemory;
                self.item_buf.appendSlice(db.allocator, val_bytes) catch return DatabaseError.OutOfMemory;
            }

            if (self.item_buf.items.len > 3200) return false;

            if (self.item_count > 0 and
                32 + self.sym_bytes.items.len + self.entries.items.len + self.item_buf.items.len + 64 > wal_payload.BATCH_LOG_CHUNK_TARGET)
            {
                try self.flush(db.allocator, logger);
            }

            try self.ensureSym(db, scratch, state.edge_type);
            for (state.properties) |prop| try self.ensureSym(db, scratch, prop.key_id);
            self.entries.appendSlice(db.allocator, self.item_buf.items) catch return DatabaseError.OutOfMemory;
            self.item_count += 1;
            return true;
        }
    };

    fn prepareBlobsForCommit(self: *Self, overlay: *TxnOverlay) DatabaseError!void {
        overlay.clearPreparedBlobs(self.allocator);

        var node_it = overlay.node_states.iterator();
        while (node_it.next()) |entry| {
            const nid = entry.key_ptr.*;
            const state = entry.value_ptr.*;
            if (!state.created_in_txn) {
                if (overlay.stored_nodes.get(nid)) |old_s| {
                    for (old_s.properties) |p| {
                        blobs_mod.collectValueSpanDeltas(self.allocator, &overlay.blob_ref_deltas, p.value, -1) catch
                            return DatabaseError.OutOfMemory;
                    }
                }
            }
            if (state.exists) {
                for (state.properties) |p| {
                    blobs_mod.collectValueSpanDeltas(self.allocator, &overlay.blob_ref_deltas, p.value, 1) catch
                        return DatabaseError.OutOfMemory;
                }
            }
        }

        var edge_it = overlay.edge_states.iterator();
        while (edge_it.next()) |entry| {
            const eid = entry.key_ptr.*;
            const state = entry.value_ptr.*;
            if (!state.created_in_txn) {
                if (overlay.stored_edges.get(eid)) |old_s| {
                    for (old_s.properties) |p| {
                        blobs_mod.collectValueSpanDeltas(self.allocator, &overlay.blob_ref_deltas, p.value, -1) catch
                            return DatabaseError.OutOfMemory;
                    }
                }
            }
            if (state.exists) {
                for (state.properties) |p| {
                    blobs_mod.collectValueSpanDeltas(self.allocator, &overlay.blob_ref_deltas, p.value, 1) catch
                        return DatabaseError.OutOfMemory;
                }
            }
        }

        if (overlay.staged_blobs.items.len == 0) return;

        var surviving: std.ArrayListUnmanaged(blobs_mod.StagedBlobInput) = .empty;
        defer surviving.deinit(self.allocator);
        surviving.ensureTotalCapacity(self.allocator, overlay.staged_blobs.items.len) catch return DatabaseError.OutOfMemory;

        for (overlay.staged_blobs.items) |sb| {
            const delta = overlay.blob_ref_deltas.get(sb.blob_id) orelse 0;
            if (delta > 0) {
                surviving.appendAssumeCapacity(.{
                    .blob_id = sb.blob_id,
                    .is_text = sb.is_text,
                    .hash = sb.hash,
                    .data = sb.data,
                });
            }
        }

        if (surviving.items.len == 0) return;

        overlay.packed_blobs = self.blob_store.packStagedBlobs(self.allocator, surviving.items) catch |err| {
            return mapBlobError(err);
        };
    }

    fn logPackedBlobsForCommit(
        self: *Self,
        logger: *TxnManager.BatchLogger,
        batch: *const blobs_mod.PackedBatch,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        if (batch.blobs.len == 0 and batch.chunks.len == 0) return;

        var chunk_slices: std.ArrayListUnmanaged(wal_payload.WalChunkSlice) = .empty;
        defer chunk_slices.deinit(self.allocator);
        var blob_slices: std.ArrayListUnmanaged(wal_payload.WalBlobSlice) = .empty;
        defer blob_slices.deinit(self.allocator);

        var c_idx: usize = 0;
        var b_idx: usize = 0;
        while (c_idx < batch.chunks.len or b_idx < batch.blobs.len) {
            chunk_slices.clearRetainingCapacity();
            blob_slices.clearRetainingCapacity();
            var slice_bytes: usize = 26;

            while (c_idx < batch.chunks.len) {
                const c = batch.chunks[c_idx];
                const add_bytes = 12 + c.encoded_record.len;
                if (chunk_slices.items.len > 0 and slice_bytes + add_bytes > wal_payload.BLOB_PUT_SLICE_TARGET_BYTES) {
                    break;
                }
                chunk_slices.append(self.allocator, .{
                    .chunk_id = c.chunk_id,
                    .encoded_record = c.encoded_record,
                }) catch return DatabaseError.OutOfMemory;
                slice_bytes += add_bytes;
                c_idx += 1;
            }

            if (c_idx == batch.chunks.len) {
                while (b_idx < batch.blobs.len) {
                    const b = batch.blobs[b_idx];
                    if ((chunk_slices.items.len > 0 or blob_slices.items.len > 0) and
                        slice_bytes + 72 > wal_payload.BLOB_PUT_SLICE_TARGET_BYTES)
                    {
                        break;
                    }
                    blob_slices.append(self.allocator, .{
                        .blob_id = b.blob_id,
                        .serialized_meta = b.meta.serialize(),
                    }) catch return DatabaseError.OutOfMemory;
                    slice_bytes += 72;
                    b_idx += 1;
                }
            }

            const needed = wal_payload.blobPutPayloadSize(chunk_slices.items, blob_slices.items.len);
            const buf = try scratch.payloadBuf(self.allocator, needed);
            const payload = wal_payload.serializeBlobPut(
                buf,
                batch.next_blob_id,
                batch.next_chunk_id,
                chunk_slices.items,
                blob_slices.items,
            ) catch return DatabaseError.IoError;
            _ = logger.logOperation(.insert, payload) catch |err| return mapTxnError(err);
        }
    }

    fn logTxnOverlayForCommit(
        self: *Self,
        txn: *Transaction,
        overlay: *const TxnOverlay,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);
        var scratch: WalCommitScratch = .{};
        defer scratch.deinit(self.allocator);

        var bounded_trims: std.ArrayListUnmanaged(TxnStreamTrim) = .empty;
        defer bounded_trims.deinit(self.allocator);
        if (overlay.stream_trims.items.len > 0) {
            bounded_trims.ensureTotalCapacity(self.allocator, overlay.stream_trims.items.len) catch return DatabaseError.OutOfMemory;
            for (overlay.stream_trims.items) |trim_op| {
                bounded_trims.appendAssumeCapacity(try self.boundChangefeedTrim(overlay, trim_op));
            }
        }

        var logger = tm.beginBatchLog(txn) catch |err| return mapTxnError(err);
        defer logger.finish();

        if (overlay.packed_blobs) |*pb| {
            try self.logPackedBlobsForCommit(&logger, pb, &scratch);
        }

        const pack_nodes = overlay.node_states.count() >= 2;
        var node_packer = WalBatchChunkPacker{ .payload_type = .node_batch_insert };
        defer node_packer.deinit(self.allocator);

        if (overlay.sortedNodeIds()) |node_ids| {
            for (node_ids) |node_id| {
                const state = overlay.node_states.get(node_id).?;
                const stored = if (state.created_in_txn) null else overlay.stored_nodes.get(node_id);
                if (pack_nodes and state.exists and stored == null) {
                    if (try node_packer.appendNode(self, &logger, &scratch, node_id, state)) {
                        scratch.clearOwnedNames(self.allocator);
                        continue;
                    }
                }
                try node_packer.flush(self.allocator, &logger);
                try self.logCommittedNodeStateBatch(&logger, node_id, state, stored, &scratch);
                scratch.clearOwnedNames(self.allocator);
            }
        } else {
            var node_iter = overlay.node_states.iterator();
            while (node_iter.next()) |entry| {
                const node_id = entry.key_ptr.*;
                const state = entry.value_ptr.*;
                const stored = if (state.created_in_txn) null else overlay.stored_nodes.get(node_id);
                if (pack_nodes and state.exists and stored == null) {
                    if (try node_packer.appendNode(self, &logger, &scratch, node_id, state)) {
                        scratch.clearOwnedNames(self.allocator);
                        continue;
                    }
                }
                try node_packer.flush(self.allocator, &logger);
                try self.logCommittedNodeStateBatch(&logger, node_id, state, stored, &scratch);
                scratch.clearOwnedNames(self.allocator);
            }
        }
        try node_packer.flush(self.allocator, &logger);

        const pack_edges = overlay.edge_states.count() >= 2;
        var edge_packer = WalBatchChunkPacker{ .payload_type = .edge_batch_insert };
        defer edge_packer.deinit(self.allocator);

        if (overlay.sortedEdgeIds()) |edge_ids| {
            for (edge_ids) |edge_id| {
                const state = overlay.edge_states.get(edge_id).?;
                const stored = if (state.created_in_txn) null else overlay.stored_edges.get(edge_id);
                if (pack_edges and state.exists and stored == null) {
                    if (try edge_packer.appendEdge(self, &logger, &scratch, edge_id, state)) {
                        scratch.clearOwnedNames(self.allocator);
                        continue;
                    }
                }
                try edge_packer.flush(self.allocator, &logger);
                try self.logCommittedEdgeStateBatch(&logger, edge_id, state, stored, &scratch);
                scratch.clearOwnedNames(self.allocator);
            }
        } else {
            var edge_iter = overlay.edge_states.iterator();
            while (edge_iter.next()) |entry| {
                const edge_id = entry.key_ptr.*;
                const state = entry.value_ptr.*;
                const stored = if (state.created_in_txn) null else overlay.stored_edges.get(edge_id);
                if (pack_edges and state.exists and stored == null) {
                    if (try edge_packer.appendEdge(self, &logger, &scratch, edge_id, state)) {
                        scratch.clearOwnedNames(self.allocator);
                        continue;
                    }
                }
                try edge_packer.flush(self.allocator, &logger);
                try self.logCommittedEdgeStateBatch(&logger, edge_id, state, stored, &scratch);
                scratch.clearOwnedNames(self.allocator);
            }
        }
        try edge_packer.flush(self.allocator, &logger);

        var vector_iter = overlay.vector_states.iterator();
        while (vector_iter.next()) |entry| {
            const vector: ?[]const f32 = switch (entry.value_ptr.*) {
                .absent => if (self.baseHasVector(entry.key_ptr.*)) null else continue,
                .value => |value| value,
            };
            const payload_buf = try scratch.payloadBuf(
                self.allocator,
                wal_payload.vectorMutationSize(vector),
            );
            const payload = wal_payload.serializeVectorMutation(
                payload_buf,
                entry.key_ptr.*,
                vector,
            ) catch return DatabaseError.IoError;
            _ = logger.logOperation(.update, payload) catch |err| return mapTxnError(err);
        }

        for (overlay.stream_appends.items) |append| {
            const sequence = append.sequence orelse return DatabaseError.IoError;
            const payload = stream_store_mod.serializeAppendWalAlloc(
                self.allocator,
                append.stream,
                sequence,
                append.kind,
                append.payload,
            ) catch |err| return self.mapStreamError(err);
            defer self.allocator.free(payload);
            _ = logger.logOperation(.insert, payload) catch |err| return mapTxnError(err);
        }
        try self.logChangefeedBatch(&logger, &overlay.changefeed);
        for (overlay.stream_offsets.items) |offset| {
            const payload = stream_store_mod.serializeOffsetWalAlloc(
                self.allocator,
                offset.stream,
                offset.consumer,
                offset.sequence,
            ) catch |err| return self.mapStreamError(err);
            defer self.allocator.free(payload);
            _ = logger.logOperation(.update, payload) catch |err| return mapTxnError(err);
        }
        for (bounded_trims.items) |trim_op| {
            const payload = stream_store_mod.serializeTrimWalAlloc(
                self.allocator,
                trim_op.stream,
                trim_op.through_sequence,
            ) catch |err| return self.mapStreamError(err);
            defer self.allocator.free(payload);
            _ = logger.logOperation(.delete, payload) catch |err| return mapTxnError(err);
        }
    }

    /// A trim of the changefeed, as it goes into the log: through the last
    /// event there is once this transaction's own are counted, however far
    /// past it the caller asked. `trimBelow` stops there when the trim is
    /// applied; logging the same sequence makes replay raise the floor to
    /// the same place, whatever later events the file holds by then.
    fn boundChangefeedTrim(self: *Self, overlay: *const TxnOverlay, trim_op: TxnStreamTrim) DatabaseError!TxnStreamTrim {
        if (!std.mem.eql(u8, trim_op.stream, stream_store_mod.changes_stream)) return trim_op;
        const trees = self.streamTrees() orelse return trim_op;
        var last = changefeed_mod.lastSequence(trees) catch |err| return mapChangefeedError(err);
        if (overlay.changefeed.count() > 0) {
            last = @max(last, overlay.changefeed.first_sequence + overlay.changefeed.count() - 1);
        }
        return .{ .stream = trim_op.stream, .through_sequence = @min(trim_op.through_sequence, last) };
    }

    fn logCommittedNodeStateBatch(
        self: *Self,
        logger: *TxnManager.BatchLogger,
        node_id: NodeId,
        state: TxnNodeState,
        current: ?TxnNodeState,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        if (!state.exists) {
            if (current) |existing| {
                const payload_buf = try scratch.payloadBuf(self.allocator, wal_payload.nodeDeleteSize(existing.labels.len, 0));
                const payload = wal_payload.serializeNodeDelete(payload_buf, node_id, existing.labels, &[_]u8{}) catch return DatabaseError.IoError;
                _ = logger.logOperation(.delete, payload) catch |err| return mapTxnError(err);
            }
            return;
        }

        if (current) |existing| {
            for (existing.labels) |label_id| {
                if (!containsSymbolId(state.labels, label_id)) {
                    const label = try scratch.resolveSymbol(self, label_id);
                    const payload_buf = try scratch.payloadBuf(self.allocator, 1 + 8 + 2 + label.len);
                    const payload = wal_payload.serializeLabelRemove(payload_buf, node_id, label) catch return DatabaseError.IoError;
                    _ = logger.logOperation(.update, payload) catch |err| return mapTxnError(err);
                }
            }
            for (state.labels) |label_id| {
                if (!containsSymbolId(existing.labels, label_id)) {
                    const label = try scratch.resolveSymbol(self, label_id);
                    const payload_buf = try scratch.payloadBuf(self.allocator, 1 + 8 + 2 + label.len);
                    const payload = wal_payload.serializeLabelAdd(payload_buf, node_id, label) catch return DatabaseError.IoError;
                    _ = logger.logOperation(.update, payload) catch |err| return mapTxnError(err);
                }
            }

            for (existing.properties) |prop| {
                if (findPropertyById(state.properties, prop.key_id) == null) {
                    try self.logWalNodePropertyMutationBatch(logger, node_id, prop.key_id, null, null, scratch);
                }
            }
            for (state.properties) |prop| {
                const old_prop = findPropertyById(existing.properties, prop.key_id);
                if (old_prop) |old| {
                    if (propertyValueEqual(old.value, prop.value)) continue;
                }
                try self.logWalNodePropertyMutationBatch(logger, node_id, prop.key_id, null, prop.value, scratch);
            }
            return;
        }

        scratch.label_names.clearRetainingCapacity();
        for (state.labels) |label_id| {
            const label_name = try scratch.resolveSymbol(self, label_id);
            scratch.label_names.append(self.allocator, label_name) catch return DatabaseError.OutOfMemory;
        }
        const payload_buf = try scratch.payloadBuf(self.allocator, wal_payload.nodeInsertSize(scratch.label_names.items));
        const payload = wal_payload.serializeNodeInsert(payload_buf, node_id, scratch.label_names.items) catch return DatabaseError.IoError;
        _ = logger.logOperation(.insert, payload) catch |err| return mapTxnError(err);

        for (state.properties) |prop| {
            try self.logWalNodePropertyMutationBatch(logger, node_id, prop.key_id, null, prop.value, scratch);
        }
    }

    fn logWalNodePropertyMutationBatch(
        self: *Self,
        logger: *TxnManager.BatchLogger,
        node_id: NodeId,
        key_id: symbols_mod.SymbolId,
        old_value: ?PropertyValue,
        new_value: ?PropertyValue,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const key = try scratch.resolveSymbol(self, key_id);
        const old_value_bytes = try WalCommitScratch.serializePropertyValue(self.allocator, &scratch.old_val, old_value);
        const new_value_bytes = try WalCommitScratch.serializePropertyValue(self.allocator, &scratch.new_val, new_value);
        const old_len = if (old_value_bytes) |bytes| bytes.len else 0;
        const new_slice = new_value_bytes orelse &[_]u8{};
        const payload_buf = try scratch.payloadBuf(self.allocator, wal_payload.propertyUpdateSize(key.len, old_len, new_slice.len));
        const payload = wal_payload.serializePropertyUpdate(payload_buf, node_id, key, old_value_bytes, new_slice) catch return DatabaseError.IoError;
        _ = logger.logOperation(.update, payload) catch |err| return mapTxnError(err);
    }

    fn logCommittedEdgeStateBatch(
        self: *Self,
        logger: *TxnManager.BatchLogger,
        edge_id: EdgeId,
        state: TxnEdgeState,
        current: ?TxnEdgeState,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        if (!state.exists) {
            if (current) |existing| {
                try self.logWalEdgeSnapshotBatch(logger, edge_id, existing, .delete, scratch);
            } else if (state.source != 0 or state.target != 0 or state.edge_type != 0) {
                try self.logWalEdgeInsertBatch(logger, edge_id, state.source, state.target, state.edge_type, scratch);
                try self.logWalEdgeSnapshotBatch(logger, edge_id, state, .delete, scratch);
            }
            return;
        }

        if (current == null) {
            try self.logWalEdgeInsertBatch(logger, edge_id, state.source, state.target, state.edge_type, scratch);
            for (state.properties) |prop| {
                try self.logWalEdgePropertyMutationBatch(logger, edge_id, prop.key_id, null, prop.value, scratch);
            }
            return;
        }

        const existing = current.?;
        for (existing.properties) |prop| {
            if (findPropertyById(state.properties, prop.key_id) == null) {
                try self.logWalEdgePropertyMutationBatch(logger, edge_id, prop.key_id, null, null, scratch);
            }
        }
        for (state.properties) |prop| {
            const old_prop = findPropertyById(existing.properties, prop.key_id);
            if (old_prop) |old| {
                if (propertyValueEqual(old.value, prop.value)) continue;
            }
            try self.logWalEdgePropertyMutationBatch(logger, edge_id, prop.key_id, null, prop.value, scratch);
        }
    }

    fn logWalEdgeInsertBatch(
        self: *Self,
        logger: *TxnManager.BatchLogger,
        edge_id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type_id: symbols_mod.SymbolId,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const edge_type = try scratch.resolveSymbol(self, edge_type_id);
        const payload_buf = try scratch.payloadBuf(self.allocator, wal_payload.edgeInsertSize(edge_type));
        const payload = wal_payload.serializeEdgeInsert(payload_buf, edge_id, source, target, edge_type) catch return DatabaseError.IoError;
        _ = logger.logOperation(.insert, payload) catch |err| return mapTxnError(err);
    }

    fn logWalEdgeSnapshotBatch(
        self: *Self,
        logger: *TxnManager.BatchLogger,
        edge_id: EdgeId,
        state: TxnEdgeState,
        record_type: WalRecordType,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        var prop_bytes: []u8 = &[_]u8{};
        var owns_prop_bytes = false;
        if (record_type != .delete and state.properties.len > 0) {
            prop_bytes = wal_payload.serializeProperties(self.allocator, @ptrCast(state.properties)) catch return DatabaseError.OutOfMemory;
            owns_prop_bytes = true;
        }
        defer if (owns_prop_bytes) self.allocator.free(prop_bytes);

        const payload_buf = try scratch.payloadBuf(self.allocator, wal_payload.edgeDeleteSize(prop_bytes.len));
        const payload = wal_payload.serializeEdgeDelete(payload_buf, edge_id, state.source, state.target, state.edge_type, prop_bytes) catch return DatabaseError.IoError;
        _ = logger.logOperation(record_type, payload) catch |err| return mapTxnError(err);
    }

    fn logWalEdgePropertyMutationBatch(
        self: *Self,
        logger: *TxnManager.BatchLogger,
        edge_id: EdgeId,
        key_id: symbols_mod.SymbolId,
        old_value: ?PropertyValue,
        new_value: ?PropertyValue,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const key = try scratch.resolveSymbol(self, key_id);
        const old_value_bytes = try WalCommitScratch.serializePropertyValue(self.allocator, &scratch.old_val, old_value);
        const new_value_bytes = try WalCommitScratch.serializePropertyValue(self.allocator, &scratch.new_val, new_value);
        const old_len = if (old_value_bytes) |bytes| bytes.len else 0;
        const new_slice = new_value_bytes orelse &[_]u8{};
        const payload_buf = try scratch.payloadBuf(self.allocator, wal_payload.edgePropertyUpdateSize(key.len, old_len, new_slice.len));
        const payload = wal_payload.serializeEdgePropertyUpdate(payload_buf, edge_id, key, old_value_bytes, new_slice) catch return DatabaseError.IoError;
        _ = logger.logOperation(.update, payload) catch |err| return mapTxnError(err);
    }

    fn logCommittedNodeState(
        self: *Self,
        txn: *Transaction,
        node_id: NodeId,
        state: TxnNodeState,
        current: ?TxnNodeState,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        if (!state.exists) {
            if (current) |existing| {
                try self.logWalNodeDelete(txn, node_id, existing, scratch);
            }
            return;
        }

        if (current) |existing| {
            for (existing.labels) |label_id| {
                if (!containsSymbolId(state.labels, label_id)) {
                    try self.logWalLabelMutation(txn, .label_remove, node_id, label_id, scratch);
                }
            }
            for (state.labels) |label_id| {
                if (!containsSymbolId(existing.labels, label_id)) {
                    try self.logWalLabelMutation(txn, .label_add, node_id, label_id, scratch);
                }
            }

            for (existing.properties) |prop| {
                if (findPropertyById(state.properties, prop.key_id) == null) {
                    try self.logWalNodePropertyMutation(txn, node_id, prop.key_id, null, null, scratch);
                }
            }
            for (state.properties) |prop| {
                const old_prop = findPropertyById(existing.properties, prop.key_id);
                if (old_prop) |old| {
                    if (propertyValueEqual(old.value, prop.value)) continue;
                }
                try self.logWalNodePropertyMutation(
                    txn,
                    node_id,
                    prop.key_id,
                    null,
                    prop.value,
                    scratch,
                );
            }
            return;
        }

        try self.logWalNodeInsert(txn, node_id, state.labels, scratch);
        for (state.properties) |prop| {
            try self.logWalNodePropertyMutation(txn, node_id, prop.key_id, null, prop.value, scratch);
        }
    }

    fn logCommittedEdgeState(
        self: *Self,
        txn: *Transaction,
        edge_id: EdgeId,
        state: TxnEdgeState,
        current: ?TxnEdgeState,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        if (!state.exists) {
            if (current) |existing| {
                try self.logWalEdgeSnapshot(txn, edge_id, existing, .delete, scratch);
            } else if (state.source != 0 or state.target != 0 or state.edge_type != 0) {
                try self.logWalEdgeInsert(txn, edge_id, state.source, state.target, state.edge_type, scratch);
                try self.logWalEdgeSnapshot(txn, edge_id, state, .delete, scratch);
            }
            return;
        }

        if (current == null) {
            try self.logWalEdgeInsert(txn, edge_id, state.source, state.target, state.edge_type, scratch);
            for (state.properties) |prop| {
                try self.logWalEdgePropertyMutation(txn, edge_id, prop.key_id, null, prop.value, scratch);
            }
            return;
        }

        const existing = current.?;
        for (existing.properties) |prop| {
            if (findPropertyById(state.properties, prop.key_id) == null) {
                try self.logWalEdgePropertyMutation(txn, edge_id, prop.key_id, null, null, scratch);
            }
        }
        for (state.properties) |prop| {
            const old_prop = findPropertyById(existing.properties, prop.key_id);
            if (old_prop) |old| {
                if (propertyValueEqual(old.value, prop.value)) continue;
            }
            try self.logWalEdgePropertyMutation(
                txn,
                edge_id,
                prop.key_id,
                null,
                prop.value,
                scratch,
            );
        }
    }

    fn logWalNodeInsert(
        self: *Self,
        txn: *Transaction,
        node_id: NodeId,
        label_ids: []const symbols_mod.SymbolId,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);

        scratch.label_names.clearRetainingCapacity();
        for (label_ids) |label_id| {
            const label_name = try scratch.resolveSymbol(self, label_id);
            scratch.label_names.append(self.allocator, label_name) catch {
                return DatabaseError.OutOfMemory;
            };
        }

        const payload_buf = try scratch.payloadBuf(
            self.allocator,
            wal_payload.nodeInsertSize(scratch.label_names.items),
        );

        const payload = wal_payload.serializeNodeInsert(
            payload_buf,
            node_id,
            scratch.label_names.items,
        ) catch return DatabaseError.IoError;

        _ = tm.logOperation(txn, .insert, payload) catch |err| return mapTxnError(err);
    }

    fn logWalNodeDelete(
        self: *Self,
        txn: *Transaction,
        node_id: NodeId,
        state: TxnNodeState,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);

        const payload_buf = try scratch.payloadBuf(
            self.allocator,
            wal_payload.nodeDeleteSize(state.labels.len, 0),
        );

        const payload = wal_payload.serializeNodeDelete(
            payload_buf,
            node_id,
            state.labels,
            &[_]u8{},
        ) catch return DatabaseError.IoError;

        _ = tm.logOperation(txn, .delete, payload) catch |err| return mapTxnError(err);
    }

    fn logWalNodePropertyMutation(
        self: *Self,
        txn: *Transaction,
        node_id: NodeId,
        key_id: symbols_mod.SymbolId,
        old_value: ?PropertyValue,
        new_value: ?PropertyValue,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);

        const key = try scratch.resolveSymbol(self, key_id);
        const old_value_bytes = try WalCommitScratch.serializePropertyValue(self.allocator, &scratch.old_val, old_value);
        const new_value_bytes = try WalCommitScratch.serializePropertyValue(self.allocator, &scratch.new_val, new_value);

        const old_len = if (old_value_bytes) |bytes| bytes.len else 0;
        const new_slice = new_value_bytes orelse &[_]u8{};
        const payload_buf = try scratch.payloadBuf(
            self.allocator,
            wal_payload.propertyUpdateSize(key.len, old_len, new_slice.len),
        );

        const payload = wal_payload.serializePropertyUpdate(
            payload_buf,
            node_id,
            key,
            old_value_bytes,
            new_slice,
        ) catch return DatabaseError.IoError;

        _ = tm.logOperation(txn, .update, payload) catch |err| return mapTxnError(err);
    }

    fn logWalLabelMutation(
        self: *Self,
        txn: *Transaction,
        payload_type: wal_payload.PayloadType,
        node_id: NodeId,
        label_id: symbols_mod.SymbolId,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);

        const label = try scratch.resolveSymbol(self, label_id);
        const payload_buf = try scratch.payloadBuf(self.allocator, 1 + 8 + 2 + label.len);

        const payload = switch (payload_type) {
            .label_add => wal_payload.serializeLabelAdd(payload_buf, node_id, label),
            .label_remove => wal_payload.serializeLabelRemove(payload_buf, node_id, label),
            else => unreachable,
        } catch return DatabaseError.IoError;

        _ = tm.logOperation(txn, .update, payload) catch |err| return mapTxnError(err);
    }

    fn logWalEdgeInsert(
        self: *Self,
        txn: *Transaction,
        edge_id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type_id: symbols_mod.SymbolId,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);

        const edge_type = try scratch.resolveSymbol(self, edge_type_id);
        const payload_buf = try scratch.payloadBuf(
            self.allocator,
            wal_payload.edgeInsertSize(edge_type),
        );

        const payload = wal_payload.serializeEdgeInsert(
            payload_buf,
            edge_id,
            source,
            target,
            edge_type,
        ) catch return DatabaseError.IoError;

        _ = tm.logOperation(txn, .insert, payload) catch |err| return mapTxnError(err);
    }

    fn logWalEdgeSnapshot(
        self: *Self,
        txn: *Transaction,
        edge_id: EdgeId,
        state: TxnEdgeState,
        record_type: WalRecordType,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);

        var prop_bytes: []u8 = &[_]u8{};
        var owns_prop_bytes = false;
        if (record_type != .delete and state.properties.len > 0) {
            prop_bytes = wal_payload.serializeProperties(self.allocator, @ptrCast(state.properties)) catch return DatabaseError.OutOfMemory;
            owns_prop_bytes = true;
        }
        defer if (owns_prop_bytes) self.allocator.free(prop_bytes);

        const payload_buf = try scratch.payloadBuf(
            self.allocator,
            wal_payload.edgeDeleteSize(prop_bytes.len),
        );

        const payload = wal_payload.serializeEdgeDelete(
            payload_buf,
            edge_id,
            state.source,
            state.target,
            state.edge_type,
            prop_bytes,
        ) catch return DatabaseError.IoError;

        _ = tm.logOperation(txn, record_type, payload) catch |err| return mapTxnError(err);
    }

    fn logWalEdgePropertyMutation(
        self: *Self,
        txn: *Transaction,
        edge_id: EdgeId,
        key_id: symbols_mod.SymbolId,
        old_value: ?PropertyValue,
        new_value: ?PropertyValue,
        scratch: *WalCommitScratch,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);

        const key = try scratch.resolveSymbol(self, key_id);
        const old_value_bytes = try WalCommitScratch.serializePropertyValue(self.allocator, &scratch.old_val, old_value);
        const new_value_bytes = try WalCommitScratch.serializePropertyValue(self.allocator, &scratch.new_val, new_value);

        const old_len = if (old_value_bytes) |bytes| bytes.len else 0;
        const new_slice = new_value_bytes orelse &[_]u8{};
        const payload_buf = try scratch.payloadBuf(
            self.allocator,
            wal_payload.edgePropertyUpdateSize(key.len, old_len, new_slice.len),
        );

        const payload = wal_payload.serializeEdgePropertyUpdate(
            payload_buf,
            edge_id,
            key,
            old_value_bytes,
            new_slice,
        ) catch return DatabaseError.IoError;

        _ = tm.logOperation(txn, .update, payload) catch |err| return mapTxnError(err);
    }

    fn logWalStreamAppend(
        self: *Self,
        txn: *Transaction,
        append: TxnStreamAppend,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);
        const sequence = append.sequence orelse return DatabaseError.IoError;
        const payload = stream_store_mod.serializeAppendWalAlloc(
            self.allocator,
            append.stream,
            sequence,
            append.kind,
            append.payload,
        ) catch |err| return self.mapStreamError(err);
        defer self.allocator.free(payload);
        _ = tm.logOperation(txn, .insert, payload) catch |err| return mapTxnError(err);
    }

    fn logWalStreamOffset(
        self: *Self,
        txn: *Transaction,
        offset: TxnStreamOffset,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);
        const payload = stream_store_mod.serializeOffsetWalAlloc(
            self.allocator,
            offset.stream,
            offset.consumer,
            offset.sequence,
        ) catch |err| return self.mapStreamError(err);
        defer self.allocator.free(payload);
        _ = tm.logOperation(txn, .update, payload) catch |err| return mapTxnError(err);
    }

    fn logWalStreamTrim(
        self: *Self,
        txn: *Transaction,
        trim_op: TxnStreamTrim,
    ) DatabaseError!void {
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);
        const payload = stream_store_mod.serializeTrimWalAlloc(
            self.allocator,
            trim_op.stream,
            trim_op.through_sequence,
        ) catch |err| return self.mapStreamError(err);
        defer self.allocator.free(payload);
        _ = tm.logOperation(txn, .delete, payload) catch |err| return mapTxnError(err);
    }

    fn applyTxnOverlay(
        self: *Self,
        writer_txn_id: u64,
        commit_ts: u64,
        overlay: *TxnOverlay,
    ) DatabaseError!void {
        if (overlay.packed_blobs) |*pb| {
            self.blob_store.applyPackedBatch(pb) catch |err| return mapBlobError(err);
        }
        // In id order where the ids can be sorted, so that the label index
        // and, in a format-5 file, the node tree and the edge id index
        // receive a transaction's keys in key order and fill their pages
        // densely, instead of in hash-map order, which splits them down the
        // middle. (A file created before format 5 has little-endian id keys,
        // where id order is not key order; its label index still benefits.)
        // Order does not change the outcome: each state is applied on its own.
        // Reading the stored states has sorted them already.
        if (overlay.sortedNodeIds()) |ids| {
            try self.applyCommittedNodesSorted(ids, overlay);
        } else if (sortedKeysAlloc(NodeId, self.allocator, &overlay.node_states)) |ids| {
            defer self.allocator.free(ids);
            try self.applyCommittedNodesSorted(ids, overlay);
        } else {
            var node_iter = overlay.node_states.iterator();
            while (node_iter.next()) |entry| {
                const state = entry.value_ptr.*;
                const stored = if (state.created_in_txn) null else overlay.stored_nodes.get(entry.key_ptr.*);
                try self.applyNodeState(entry.key_ptr.*, state, stored);
            }
        }

        // The traversal keys of the edges a large transaction creates go in
        // first, in key order; the loop below then writes those edges'
        // records and applies every other edge as it always has.
        const keys_first = try self.applyNewEdgeKeysSorted(overlay);
        if (overlay.sortedEdgeIds()) |ids| {
            try self.applyCommittedEdgesSorted(ids, overlay, keys_first);
        } else if (sortedKeysAlloc(EdgeId, self.allocator, &overlay.edge_states)) |ids| {
            defer self.allocator.free(ids);
            try self.applyCommittedEdgesSorted(ids, overlay, keys_first);
        } else {
            var edge_iter = overlay.edge_states.iterator();
            while (edge_iter.next()) |entry| {
                const state = entry.value_ptr.*;
                const stored = if (state.created_in_txn) null else overlay.stored_edges.get(entry.key_ptr.*);
                try self.applyEdgeState(entry.key_ptr.*, state, stored, keys_first);
            }
        }
        if (overlay.edge_states.count() > 0) {
            self.edge_store.syncNextEdgeId() catch return DatabaseError.IoError;
        }

        if (self.fork_parent_instance_id != 0 and self.fork_touched_complete) {
            var fn_it = overlay.node_states.keyIterator();
            while (fn_it.next()) |nid| self.noteForkTouchedNode(nid.*);
            var fe_it = overlay.edge_states.keyIterator();
            while (fe_it.next()) |eid| self.noteForkTouchedEdge(eid.*);
            var fv_it = overlay.vector_states.keyIterator();
            while (fv_it.next()) |nid| self.noteForkTouchedNode(nid.*);
        }

        if (overlay.vector_states.count() >= 64 and self.hnsw_index != null) {
            if (sortedKeysAlloc(NodeId, self.allocator, &overlay.vector_states)) |vec_ids| {
                defer self.allocator.free(vec_ids);
                var batch_items: std.ArrayListUnmanaged(hnsw_mod.HnswIndex.BatchItem) = .empty;
                defer batch_items.deinit(self.allocator);
                batch_items.ensureTotalCapacity(self.allocator, vec_ids.len) catch return DatabaseError.OutOfMemory;

                for (vec_ids) |nid| {
                    switch (overlay.vector_states.get(nid).?) {
                        .absent => {
                            self.hnsw_index.?.remove(nid) catch |err| return mapHnswError(err);
                        },
                        .value => |vector| {
                            if (!(try self.nodeExists(nid))) return DatabaseError.NotFound;
                            batch_items.appendAssumeCapacity(.{ .vector_id = nid, .vector = vector });
                        },
                    }
                }
                if (batch_items.items.len > 0) {
                    self.hnsw_index.?.insertBatch(batch_items.items) catch |err| return mapHnswError(err);
                }
            } else {
                var vector_iter = overlay.vector_states.iterator();
                while (vector_iter.next()) |entry| {
                    switch (entry.value_ptr.*) {
                        .absent => {
                            self.hnsw_index.?.remove(entry.key_ptr.*) catch |err| return mapHnswError(err);
                        },
                        .value => |vector| try self.setNodeVector(entry.key_ptr.*, vector),
                    }
                }
            }
        } else {
            var vector_iter = overlay.vector_states.iterator();
            while (vector_iter.next()) |entry| {
                switch (entry.value_ptr.*) {
                    .absent => {
                        if (self.hnsw_index) |*hnsw| {
                            hnsw.remove(entry.key_ptr.*) catch |err| return mapHnswError(err);
                        }
                    },
                    .value => |vector| try self.setNodeVector(entry.key_ptr.*, vector),
                }
            }
        }

        if (overlay.stream_appends.items.len > 0 or
            overlay.changefeed.count() > 0 or
            overlay.stream_offsets.items.len > 0 or
            overlay.stream_trims.items.len > 0)
        {
            const trees = try self.streamTreesForWrite();
            changefeed_mod.applyBatch(trees, &overlay.changefeed) catch |err| return mapChangefeedError(err);
            self.changefeed_appended_since_trim +|= overlay.changefeed.count();
            for (overlay.stream_appends.items) |append| {
                const sequence = append.sequence orelse return DatabaseError.IoError;
                stream_store_mod.appendWithSequence(
                    trees,
                    self.allocator,
                    append.stream,
                    sequence,
                    append.kind,
                    append.payload,
                ) catch |err| return self.mapStreamError(err);
            }
            for (overlay.stream_offsets.items) |offset| {
                stream_store_mod.setOffset(
                    trees,
                    self.allocator,
                    offset.stream,
                    offset.consumer,
                    offset.sequence,
                ) catch |err| return self.mapStreamError(err);
            }
            for (overlay.stream_trims.items) |trim_op| {
                if (std.mem.eql(u8, trim_op.stream, stream_store_mod.changes_stream)) {
                    _ = changefeed_mod.trimBelow(
                        trees,
                        self.allocator,
                        trim_op.through_sequence +| 1,
                        std.math.maxInt(u64),
                    ) catch |err| return mapChangefeedError(err);
                    continue;
                }
                stream_store_mod.trim(
                    trees,
                    self.allocator,
                    trim_op.stream,
                    trim_op.through_sequence,
                ) catch |err| return self.mapStreamError(err);
            }
        }

        if (overlay.blob_ref_deltas.count() > 0 or self.blob_store.tree != null) {
            const horizon: TxnManager.ReaderHorizon = if (self.txn_manager) |*tm|
                tm.readerHorizon(writer_txn_id)
            else
                .{ .count = 0, .oldest_start_ts = null };
            self.blob_store.applyRefDeltas(
                &overlay.blob_ref_deltas,
                horizon.count,
                commit_ts,
                horizon.oldest_start_ts,
            ) catch |err| return mapBlobError(err);
        }
    }

    /// Flush early while a committed transaction is being applied, when the
    /// log allows it.
    ///
    /// With a log, pages holding part of a transaction may reach the file:
    /// its commit record is already durable, and recovery redoes the rest.
    /// Without one, the file must only ever get whole transactions, since
    /// nothing could finish a half-applied one after a crash. So the pages
    /// stay in memory, and the buffer pool grows past its size if it must,
    /// until the transaction is applied; the flush that the end of the
    /// commit offers then writes it whole.
    fn needsApplyPressureRelief(self: *const Self) bool {
        return self.wal != null and !self.read_only and !self.failed and
            self.hasDirtyBufferPressure();
    }

    fn applyCommittedNodesSorted(self: *Self, ids: []const NodeId, overlay: *const TxnOverlay) DatabaseError!void {
        if (ids.len == 0) return;

        const has_prop_idx = if (self.property_index) |*index|
            index.anyDeclared(.node) catch |err| return mapPropertyIndexError(err)
        else
            false;
        const has_secondary = has_prop_idx or self.fts_declared or self.scoped_vector_indexes.items.len > 0;

        const LabelNodePair = struct {
            label_id: symbols_mod.SymbolId,
            node_id: NodeId,
        };
        var multi_label_pairs: std.ArrayListUnmanaged(LabelNodePair) = .empty;
        defer multi_label_pairs.deinit(self.allocator);
        var single_label_id: ?symbols_mod.SymbolId = null;
        var has_multiple_distinct_labels = false;
        var total_new_label_entries: usize = 0;

        // Pass 1: NodeStore records (and direct handling of updates/deletes on pre-existing nodes).
        {
            var node_cursor = BTree.BatchInsertCursor.init(self.node_store.tree);
            defer node_cursor.release();

            for (ids) |node_id| {
                if (self.needsApplyPressureRelief()) {
                    node_cursor.release();
                    self.relieveBufferPressure();
                }
                const state = overlay.node_states.get(node_id).?;
                const current = if (state.created_in_txn) null else overlay.stored_nodes.get(node_id);
                if (state.exists and current == null) {
                    self.node_store.createWithIdUsingCursor(&node_cursor, node_id, state.labels, state.properties) catch |err| {
                        return mapNodeStoreError(err);
                    };
                    total_new_label_entries += state.labels.len;
                    for (state.labels) |lid| {
                        if (single_label_id) |first_lid| {
                            if (first_lid != lid) has_multiple_distinct_labels = true;
                        } else {
                            single_label_id = lid;
                        }
                    }
                } else {
                    node_cursor.release();
                    try self.applyNodeState(node_id, state, current);
                }
            }
        }

        // Pass 2: LabelIndex records in `(label_id, node_id)` key order through a single cursor.
        if (total_new_label_entries > 0) {
            var label_cursor = BTree.BatchInsertCursor.init(self.label_index.tree);
            defer label_cursor.release();

            var sorted_multi = false;
            if (has_multiple_distinct_labels and total_new_label_entries >= 16) {
                if (multi_label_pairs.ensureTotalCapacity(self.allocator, total_new_label_entries)) {
                    for (ids) |node_id| {
                        const state = overlay.node_states.get(node_id).?;
                        const current = if (state.created_in_txn) null else overlay.stored_nodes.get(node_id);
                        if (!state.exists or current != null) continue;
                        for (state.labels) |lid| {
                            multi_label_pairs.appendAssumeCapacity(.{ .label_id = lid, .node_id = node_id });
                        }
                    }
                    std.mem.sortUnstable(LabelNodePair, multi_label_pairs.items, {}, struct {
                        fn lessThan(_: void, a: LabelNodePair, b: LabelNodePair) bool {
                            if (a.label_id != b.label_id) return a.label_id < b.label_id;
                            return a.node_id < b.node_id;
                        }
                    }.lessThan);
                    for (multi_label_pairs.items) |pair| {
                        if (self.needsApplyPressureRelief()) {
                            label_cursor.release();
                            self.relieveBufferPressure();
                        }
                        label_index_mod.LabelIndex.addUsingCursor(&label_cursor, pair.label_id, pair.node_id) catch return DatabaseError.IoError;
                    }
                    sorted_multi = true;
                } else |_| {}
            }

            if (!sorted_multi) {
                for (ids) |node_id| {
                    const state = overlay.node_states.get(node_id).?;
                    const current = if (state.created_in_txn) null else overlay.stored_nodes.get(node_id);
                    if (!state.exists or current != null) continue;
                    if (self.needsApplyPressureRelief()) {
                        label_cursor.release();
                        self.relieveBufferPressure();
                    }
                    for (state.labels) |lid| {
                        label_index_mod.LabelIndex.addUsingCursor(&label_cursor, lid, node_id) catch return DatabaseError.IoError;
                    }
                }
            }
        }

        // Pass 3: Secondary node property & FTS indexes (skipped entirely in O(1) when none are declared).
        if (has_prop_idx or self.fts_declared) {
            for (ids) |node_id| {
                const state = overlay.node_states.get(node_id).?;
                const current = if (state.created_in_txn) null else overlay.stored_nodes.get(node_id);
                if (!state.exists or current != null) continue;
                self.relieveApplyPressure();
                if (has_prop_idx) {
                    self.property_index.?.indexNode(node_id, state.labels, state.properties) catch |err| return mapPropertyIndexError(err);
                }
                if (self.fts_declared) {
                    try self.ftsReplaceNode(node_id, &.{}, &.{}, state.labels, state.properties);
                }
            }
        }

        // Pass 4: Batch-insert newly created nodes into any matching scoped vector indexes.
        if (has_secondary and self.scoped_vector_indexes.items.len > 0) {
            var batch_items: std.ArrayListUnmanaged(hnsw_mod.HnswIndex.BatchItem) = .empty;
            defer batch_items.deinit(self.allocator);

            for (self.scoped_vector_indexes.items) |inst| {
                const def = inst.definition;
                batch_items.clearRetainingCapacity();
                for (ids) |node_id| {
                    const state = overlay.node_states.get(node_id).?;
                    const current = if (state.created_in_txn) null else overlay.stored_nodes.get(node_id);
                    if (!state.exists or current != null) continue;
                    if (!containsSymbolId(state.labels, def.scope_id)) continue;
                    const vec = extractStoredScopedVector(def.property_id, state.properties) orelse continue;
                    if (vec.len != def.dimensions) continue;
                    batch_items.append(self.allocator, .{ .vector_id = node_id, .vector = vec }) catch return DatabaseError.OutOfMemory;
                }
                if (batch_items.items.len > 0) {
                    inst.hnsw_index.insertBatch(batch_items.items) catch |err| return mapHnswError(err);
                }
            }
        }
    }

    fn applyCommittedEdgesSorted(
        self: *Self,
        ids: []const EdgeId,
        overlay: *const TxnOverlay,
        keys_first: bool,
    ) DatabaseError!void {
        if (ids.len == 0) return;
        const has_prop_idx = if (self.property_index) |*index|
            index.anyDeclared(.edge) catch |err| return mapPropertyIndexError(err)
        else
            false;

        var rec_cursor = BTree.BatchInsertCursor.init(self.edge_store.edge_id_index);
        defer rec_cursor.release();

        for (ids) |edge_id| {
            if (self.needsApplyPressureRelief()) {
                rec_cursor.release();
                self.relieveBufferPressure();
            }
            const state = overlay.edge_states.get(edge_id).?;
            const current = if (state.created_in_txn) null else overlay.stored_edges.get(edge_id);
            if (keys_first and state.exists and current == null) {
                if (!self.edge_store.canFitEdge(edge_id, state.source, state.target, state.edge_type, state.properties)) {
                    return DatabaseError.ValueTooLarge;
                }
                self.edge_store.createRecordWithIdUsingCursor(
                    &rec_cursor,
                    edge_id,
                    state.source,
                    state.target,
                    state.edge_type,
                    state.properties,
                ) catch |err| return mapEdgeStoreError(err);
                self.forgetCachedAdjacency(state.source);
                if (has_prop_idx or self.fts_declared) {
                    rec_cursor.release();
                    if (has_prop_idx) {
                        self.property_index.?.replaceEdge(edge_id, null, &.{}, state.edge_type, state.properties) catch |err| return mapPropertyIndexError(err);
                    }
                    if (self.fts_declared) {
                        try self.ftsReplaceEdge(edge_id, 0, &.{}, state.edge_type, state.properties, false, true);
                    }
                }
            } else {
                rec_cursor.release();
                try self.applyEdgeState(edge_id, state, current, keys_first);
            }
        }
    }

    fn relieveApplyPressure(self: *Self) void {
        if (self.wal != null) self.relieveBufferPressure();
    }

    fn replaceNodePropertyIndex(
        self: *Self,
        node_id: NodeId,
        old_labels: []const symbols_mod.SymbolId,
        old_properties: []const node_mod.Property,
        new_labels: []const symbols_mod.SymbolId,
        new_properties: []const node_mod.Property,
    ) DatabaseError!void {
        if (self.property_index) |*index| {
            index.replaceNode(node_id, old_labels, old_properties, new_labels, new_properties) catch |err| return mapPropertyIndexError(err);
        }
        try self.ftsReplaceNode(node_id, old_labels, old_properties, new_labels, new_properties);
        try self.scopedVectorReplaceNode(node_id, old_labels, old_properties, new_labels, new_properties);
    }

    fn replaceEdgePropertyIndex(
        self: *Self,
        edge_id: EdgeId,
        old_type: symbols_mod.SymbolId,
        old_properties: []const node_mod.Property,
        new_type: symbols_mod.SymbolId,
        new_properties: []const node_mod.Property,
    ) DatabaseError!void {
        if (self.property_index) |*index| {
            index.replaceEdge(edge_id, old_type, old_properties, new_type, new_properties) catch |err| return mapPropertyIndexError(err);
        }
        try self.ftsReplaceEdge(edge_id, old_type, old_properties, new_type, new_properties, true, true);
    }

    /// Apply one node's committed state; `current` is what the store held
    /// before, as `readStoredStatesForCommit` read it.
    fn applyNodeState(self: *Self, node_id: NodeId, state: TxnNodeState, current: ?TxnNodeState) DatabaseError!void {
        self.relieveApplyPressure();

        if (!state.exists) {
            if (current) |existing| {
                for (existing.labels) |label_id| {
                    self.label_index.remove(label_id, node_id) catch {};
                }
                self.node_store.delete(node_id) catch |err| switch (err) {
                    node_mod.NodeError.NotFound => {},
                    else => return DatabaseError.IoError,
                };
                if (self.property_index) |*index| {
                    index.removeNode(node_id, existing.labels, existing.properties) catch |err| return mapPropertyIndexError(err);
                }
                try self.ftsReplaceNode(node_id, existing.labels, existing.properties, &.{}, &.{});
                try self.scopedVectorReplaceNode(node_id, existing.labels, existing.properties, &.{}, &.{});
            }
            return;
        }

        if (current) |existing| {
            self.node_store.update(node_id, state.labels, state.properties) catch |err| {
                return mapNodeStoreError(err);
            };

            for (existing.labels) |label_id| {
                if (!containsSymbolId(state.labels, label_id)) {
                    self.label_index.remove(label_id, node_id) catch {};
                }
            }
            for (state.labels) |label_id| {
                if (!containsSymbolId(existing.labels, label_id)) {
                    self.label_index.add(label_id, node_id) catch return DatabaseError.IoError;
                }
            }
            if (self.property_index) |*index| {
                index.replaceNode(node_id, existing.labels, existing.properties, state.labels, state.properties) catch |err| return mapPropertyIndexError(err);
            }
            try self.ftsReplaceNode(node_id, existing.labels, existing.properties, state.labels, state.properties);
            try self.scopedVectorReplaceNode(node_id, existing.labels, existing.properties, state.labels, state.properties);
            return;
        }

        self.node_store.createWithId(node_id, state.labels, state.properties) catch |err| {
            return mapNodeStoreError(err);
        };
        for (state.labels) |label_id| {
            self.label_index.add(label_id, node_id) catch return DatabaseError.IoError;
        }
        if (self.property_index) |*index| {
            index.indexNode(node_id, state.labels, state.properties) catch |err| return mapPropertyIndexError(err);
        }
        try self.ftsReplaceNode(node_id, &.{}, &.{}, state.labels, state.properties);
        try self.scopedVectorReplaceNode(node_id, &.{}, &.{}, state.labels, state.properties);
    }

    /// How many edges a transaction must create before their traversal keys
    /// are inserted in key order ahead of everything else (see
    /// `applyNewEdgeKeysSorted`). Below it the sort buys nothing: so few keys
    /// land on different pages whatever order they arrive in.
    pub const sorted_edge_apply_min: usize = 64;

    /// Insert the traversal keys of every edge the transaction creates, in
    /// key order, when there are enough of them. Returns whether it did;
    /// `applyEdgeState` must then write only the record of a new edge.
    ///
    /// An edge has two traversal keys, one filed under its source and one
    /// under its target, and they land wherever those nodes are in the tree.
    /// Applied edge by edge, a transaction's keys reach the tree in an order
    /// unrelated to where they go, and once the tree is larger than the
    /// buffer pool nearly every key dirties a page of its own: the pool
    /// fills with pages changed once, flushes them, and reads them back for
    /// the next key bound there. In key order, all the keys a page will get
    /// from this transaction arrive together, so each page is changed and
    /// written once, however often the pool is flushed along the way.
    ///
    /// Between this and the records, the tree holds traversal keys of edges
    /// that have no record. That state can reach the file, through a flush
    /// here or a crash, and recovery completes it: the transaction's commit
    /// record is durable before any of this runs, and replaying an edge puts
    /// in whichever of its entries are missing (`EdgeStore.ensureWithId`).
    /// Nothing in this process reads the tree until the commit returns.
    fn applyNewEdgeKeysSorted(self: *Self, overlay: *TxnOverlay) DatabaseError!bool {
        var created: usize = 0;
        var count_iter = overlay.edge_states.iterator();
        while (count_iter.next()) |entry| {
            if (entry.value_ptr.exists and !overlay.stored_edges.contains(entry.key_ptr.*)) created += 1;
        }
        if (created < sorted_edge_apply_min) return false;

        const Key = [edge_mod.EdgeKey.SIZE]u8;
        // Without the memory for the keys, the edges are applied one by one.
        const keys = self.allocator.alloc(Key, created * 2) catch return false;
        defer self.allocator.free(keys);

        var filled: usize = 0;
        var iter = overlay.edge_states.iterator();
        while (iter.next()) |entry| {
            const state = entry.value_ptr.*;
            if (!state.exists or overlay.stored_edges.contains(entry.key_ptr.*)) continue;
            const pair = EdgeStore.traversalKeys(entry.key_ptr.*, state.source, state.target, state.edge_type);
            keys[filled] = pair[0];
            keys[filled + 1] = pair[1];
            filled += 2;
        }
        std.debug.assert(filled == keys.len);

        std.mem.sortUnstable(Key, keys, {}, struct {
            fn lessThan(_: void, a: Key, b: Key) bool {
                return std.mem.order(u8, &a, &b) == .lt;
            }
        }.lessThan);

        var key_cursor = BTree.BatchInsertCursor.init(self.edge_store.tree);
        defer key_cursor.release();
        for (keys, 0..) |*key, done| {
            if (self.fail_apply_after_edge_keys_for_testing) |limit| {
                if (done == limit) {
                    self.fail_apply_after_edge_keys_for_testing = null;
                    key_cursor.release();
                    // What a full buffer pool does at this point on its own:
                    // write the keys inserted so far to the file.
                    if (self.wal != null) self.flushForBufferPressure();
                    return DatabaseError.IoError;
                }
            }
            if (self.needsApplyPressureRelief()) {
                key_cursor.release();
                self.relieveBufferPressure();
            }
            edge_mod.EdgeStore.insertTraversalKeyUsingCursor(&key_cursor, key) catch |err| return mapEdgeStoreError(err);
        }
        return true;
    }

    /// Apply one edge of a committed transaction. `keys_first` says the
    /// traversal keys of the edges this transaction creates are in the tree
    /// already (`applyNewEdgeKeysSorted`).
    fn applyEdgeState(self: *Self, edge_id: EdgeId, state: TxnEdgeState, current: ?TxnEdgeState, keys_first: bool) DatabaseError!void {
        self.relieveApplyPressure();

        if (!state.exists) {
            if (current != null) {
                self.edge_store.deleteById(edge_id) catch |err| switch (err) {
                    edge_mod.EdgeError.NotFound => {},
                    else => return DatabaseError.IoError,
                };
                self.forgetCachedAdjacency(current.?.source);
                if (self.property_index) |*index| {
                    const existing = current.?;
                    index.removeEdge(edge_id, existing.edge_type, existing.properties) catch |err| return mapPropertyIndexError(err);
                }
                const existing = current.?;
                try self.ftsReplaceEdge(edge_id, existing.edge_type, existing.properties, 0, &.{}, true, false);
            }
            return;
        }

        if (!self.edge_store.canFitEdge(edge_id, state.source, state.target, state.edge_type, state.properties)) {
            return DatabaseError.ValueTooLarge;
        }

        // An edge that keeps its endpoints and type changed only properties,
        // and those live in its record alone: rewrite that, not the
        // traversal keys.
        const same_edge = if (current) |existing|
            existing.source == state.source and existing.target == state.target and existing.edge_type == state.edge_type
        else
            false;
        if (same_edge) {
            self.edge_store.replaceProperties(edge_id, state.source, state.target, state.edge_type, state.properties) catch |err| {
                return mapEdgeStoreError(err);
            };
        } else {
            if (current) |existing| {
                self.edge_store.deleteById(edge_id) catch |err| switch (err) {
                    edge_mod.EdgeError.NotFound => {},
                    else => return DatabaseError.IoError,
                };
                self.forgetCachedAdjacency(existing.source);
            }

            if (keys_first and current == null) {
                self.edge_store.createRecordWithId(edge_id, state.source, state.target, state.edge_type, state.properties) catch |err| {
                    return mapEdgeStoreError(err);
                };
            } else {
                self.edge_store.createWithId(edge_id, state.source, state.target, state.edge_type, state.properties) catch |err| {
                    return mapEdgeStoreError(err);
                };
            }
            self.forgetCachedAdjacency(state.source);
        }
        if (self.property_index) |*index| {
            const old_type: ?symbols_mod.SymbolId = if (current) |existing| existing.edge_type else null;
            const old_properties: []const node_mod.Property = if (current) |existing| existing.properties else &.{};
            index.replaceEdge(edge_id, old_type, old_properties, state.edge_type, state.properties) catch |err| return mapPropertyIndexError(err);
        }
        if (current) |existing| {
            try self.ftsReplaceEdge(edge_id, existing.edge_type, existing.properties, state.edge_type, state.properties, true, true);
        } else {
            try self.ftsReplaceEdge(edge_id, 0, &.{}, state.edge_type, state.properties, false, true);
        }
    }

    /// The adjacency cache holds committed edges, so it changes when a
    /// commit applies an edge, not when a transaction stages one.
    fn forgetCachedAdjacency(self: *Self, source: NodeId) void {
        if (self.adjacency_cache) |*cache| cache.invalidate(source);
    }

    /// Execute a single undo operation
    fn executeUndo(self: *Self, entry: UndoEntry) !void {
        // An undo entry does not always say which node an edge left from.
        if (entry.entity_type == .edge) {
            if (self.adjacency_cache) |*cache| cache.clear();
        }
        switch (entry.entity_type) {
            .node => switch (entry.op_type) {
                // Undo of insert is delete
                .insert => {
                    // First remove from label index
                    if (self.node_store.get(entry.entity_id)) |existing| {
                        var node = existing;
                        defer node.deinit(self.allocator);
                        for (node.labels) |label_id| {
                            self.label_index.remove(label_id, entry.entity_id) catch {};
                        }
                    } else |_| {}
                    self.node_store.delete(entry.entity_id) catch {};
                },
                // Undo of delete is re-insert using prev_data
                .delete => {
                    if (entry.prev_data) |data| {
                        const payload = wal_payload.deserializeNodeDelete(data) catch return;

                        // Extract label IDs
                        var label_ids = self.allocator.alloc(u16, payload.label_count) catch return;
                        defer self.allocator.free(label_ids);
                        for (0..payload.label_count) |idx| {
                            label_ids[idx] = payload.getLabelId(idx);
                        }

                        // Deserialize properties if present
                        var properties: []node_mod.Property = &[_]node_mod.Property{};
                        var owns_properties = false;
                        if (payload.properties.len > 0) {
                            const wal_props = wal_payload.deserializeProperties(self.allocator, payload.properties) catch &[_]wal_payload.Property{};
                            if (wal_props.len > 0) {
                                // Convert wal_payload.Property to node_mod.Property (same layout)
                                properties = @ptrCast(@constCast(wal_props));
                                owns_properties = true;
                            }
                        }
                        defer if (owns_properties) {
                            for (properties) |*prop| {
                                var val = prop.value;
                                val.deinit(self.allocator);
                            }
                            self.allocator.free(properties);
                        };

                        // Re-create node with ORIGINAL ID using createWithId
                        self.node_store.createWithId(entry.entity_id, label_ids, properties) catch {};

                        // Restore label index entries
                        for (label_ids) |label_id| {
                            self.label_index.add(label_id, entry.entity_id) catch {};
                        }
                    }
                },
                .update => {
                    // Property update undo - restore from prev_data
                    if (entry.prev_data) |data| {
                        const update_payload = wal_payload.deserializePropertyUpdate(data) catch return;

                        // Intern the key to get key_id for comparison
                        const key_id = self.symbol_table.intern(update_payload.key) catch return;

                        // Get current node
                        var node = self.node_store.get(entry.entity_id) catch return;
                        defer node.deinit(self.allocator);

                        // Build new properties array
                        var new_props: std.ArrayListUnmanaged(node_mod.Property) = .empty;
                        defer new_props.deinit(self.allocator);

                        // Copy existing properties, replacing or removing the updated one
                        for (node.properties) |prop| {
                            if (prop.key_id == key_id) {
                                // If there was an old value, restore it
                                if (update_payload.old_value) |old_bytes| {
                                    const old_val = wal_payload.deserializePropertyValueFromBytes(self.allocator, old_bytes) catch continue;
                                    new_props.append(self.allocator, .{ .key_id = prop.key_id, .value = old_val }) catch continue;
                                }
                                // If old_value is null, property didn't exist before - skip it
                            } else {
                                new_props.append(self.allocator, prop) catch continue;
                            }
                        }

                        // Update the node with restored properties
                        self.node_store.update(entry.entity_id, node.labels, new_props.items) catch {};
                    }
                },
            },
            .edge => switch (entry.op_type) {
                // Undo of insert is delete by stable edge_id.
                .insert => {
                    self.edge_store.deleteById(entry.entity_id) catch {};
                },
                // Undo of delete is re-insert with original edge_id and properties.
                .delete => {
                    const data = entry.prev_data orelse return;
                    const payload = wal_payload.deserializeEdgeDelete(data) catch return;

                    var properties: []node_mod.Property = &[_]node_mod.Property{};
                    var owns_properties = false;
                    if (payload.properties.len > 0) {
                        const wal_props = wal_payload.deserializeProperties(self.allocator, payload.properties) catch &[_]wal_payload.Property{};
                        if (wal_props.len > 0) {
                            properties = @ptrCast(@constCast(wal_props));
                            owns_properties = true;
                        }
                    }
                    defer if (owns_properties) {
                        for (properties) |*prop| {
                            var val = prop.value;
                            val.deinit(self.allocator);
                        }
                        self.allocator.free(properties);
                    };

                    self.edge_store.createWithId(
                        payload.edge_id,
                        payload.source,
                        payload.target,
                        payload.type_id,
                        properties,
                    ) catch {};
                },
                .update => {
                    const data = entry.prev_data orelse return;
                    const payload = wal_payload.deserializeEdgeDelete(data) catch return;

                    var properties: []node_mod.Property = &[_]node_mod.Property{};
                    var owns_properties = false;
                    if (payload.properties.len > 0) {
                        const wal_props = wal_payload.deserializeProperties(self.allocator, payload.properties) catch &[_]wal_payload.Property{};
                        if (wal_props.len > 0) {
                            properties = @ptrCast(@constCast(wal_props));
                            owns_properties = true;
                        }
                    }
                    defer if (owns_properties) {
                        for (properties) |*prop| {
                            var val = prop.value;
                            val.deinit(self.allocator);
                        }
                        self.allocator.free(properties);
                    };

                    // Put back the previous properties. An update never
                    // changes an edge's endpoints or type, so only its
                    // record needs writing.
                    self.edge_store.replaceProperties(
                        payload.edge_id,
                        payload.source,
                        payload.target,
                        payload.type_id,
                        properties,
                    ) catch |err| switch (err) {
                        edge_mod.EdgeError.NotFound => self.edge_store.createWithId(
                            payload.edge_id,
                            payload.source,
                            payload.target,
                            payload.type_id,
                            properties,
                        ) catch {},
                        else => {},
                    };
                },
            },
            .property => switch (entry.op_type) {
                // Undo of property insert is delete the property
                .insert => {
                    // Get current node and remove the property
                    var node = self.node_store.get(entry.entity_id) catch return;
                    defer node.deinit(self.allocator);

                    var new_props: std.ArrayListUnmanaged(node_mod.Property) = .empty;
                    defer new_props.deinit(self.allocator);

                    // Copy all properties except the one being removed
                    for (node.properties) |prop| {
                        if (prop.key_id != entry.type_id) {
                            new_props.append(self.allocator, prop) catch continue;
                        }
                    }

                    self.node_store.update(entry.entity_id, node.labels, new_props.items) catch {};
                },
                .update, .delete => {
                    // Restore from prev_data (same as node .update)
                    if (entry.prev_data) |data| {
                        const update_payload = wal_payload.deserializePropertyUpdate(data) catch return;

                        // Intern the key to get key_id for comparison
                        const key_id = self.symbol_table.intern(update_payload.key) catch return;

                        var node = self.node_store.get(entry.entity_id) catch return;
                        defer node.deinit(self.allocator);

                        var new_props: std.ArrayListUnmanaged(node_mod.Property) = .empty;
                        defer new_props.deinit(self.allocator);

                        // Track deserialized string values that need freeing after update()
                        var deserialized_string: ?[]const u8 = null;

                        var found = false;
                        for (node.properties) |prop| {
                            if (prop.key_id == key_id) {
                                found = true;
                                if (update_payload.old_value) |old_bytes| {
                                    const old_val = wal_payload.deserializePropertyValueFromBytes(self.allocator, old_bytes) catch continue;
                                    if (old_val == .string_val) {
                                        deserialized_string = old_val.string_val;
                                    }
                                    new_props.append(self.allocator, .{ .key_id = prop.key_id, .value = old_val }) catch continue;
                                }
                            } else {
                                new_props.append(self.allocator, prop) catch continue;
                            }
                        }

                        // If property was deleted, we need to add it back
                        if (!found and update_payload.old_value != null) {
                            if (update_payload.old_value) |old_bytes| {
                                const old_val = wal_payload.deserializePropertyValueFromBytes(self.allocator, old_bytes) catch return;
                                if (old_val == .string_val) {
                                    deserialized_string = old_val.string_val;
                                }
                                new_props.append(self.allocator, .{ .key_id = key_id, .value = old_val }) catch return;
                            }
                        }

                        self.node_store.update(entry.entity_id, node.labels, new_props.items) catch {};

                        // Free deserialized string after update() has copied it
                        if (deserialized_string) |s| {
                            self.allocator.free(s);
                        }
                    }
                },
            },
            .label => switch (entry.op_type) {
                // Undo of label insert is remove the label
                .insert => {
                    const label_id: symbols_mod.SymbolId = entry.type_id;

                    // Get current node
                    var node = self.node_store.get(entry.entity_id) catch return;
                    defer node.deinit(self.allocator);

                    // Build new labels array without the removed label
                    var new_labels: std.ArrayListUnmanaged(symbols_mod.SymbolId) = .empty;
                    defer new_labels.deinit(self.allocator);

                    for (node.labels) |l| {
                        if (l != label_id) {
                            new_labels.append(self.allocator, l) catch continue;
                        }
                    }

                    // Update the node
                    self.node_store.update(entry.entity_id, new_labels.items, node.properties) catch {};

                    // Update label index
                    self.label_index.remove(label_id, entry.entity_id) catch {};
                },
                // Undo of label delete is add the label back
                .delete => {
                    const label_id: symbols_mod.SymbolId = entry.type_id;

                    // Get current node
                    var node = self.node_store.get(entry.entity_id) catch return;
                    defer node.deinit(self.allocator);

                    // Check if label already exists
                    for (node.labels) |l| {
                        if (l == label_id) return; // Already has this label
                    }

                    // Build new labels array with the added label
                    var new_labels: std.ArrayListUnmanaged(symbols_mod.SymbolId) = .empty;
                    defer new_labels.deinit(self.allocator);

                    for (node.labels) |l| {
                        new_labels.append(self.allocator, l) catch continue;
                    }
                    new_labels.append(self.allocator, label_id) catch return;

                    // Update the node
                    self.node_store.update(entry.entity_id, new_labels.items, node.properties) catch {};

                    // Update label index
                    self.label_index.add(label_id, entry.entity_id) catch {};
                },
                .update => {},
            },
        }
    }

    // ========================================================================
    // Tree Initialization
    // ========================================================================

    fn initNewTrees(self: *Self) DatabaseError!void {
        // Create all B+Trees
        self.node_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };

        self.edge_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };
        self.edge_id_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };

        self.label_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };

        self.symbol_forward_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };

        self.symbol_reverse_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };

        self.fts_dict_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };

        self.fts_lengths_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };

        if (self.config.enable_fts) {
            self.fts_reverse_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
                return DatabaseError.TreeInitFailed;
            };
        } else {
            self.fts_reverse_tree = null;
        }

        // hnsw_node_tree is created lazily on first sync when vectors exist
        self.hnsw_node_tree = null;

        self.stream_meta_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };
        self.stream_events_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };
        self.stream_offsets_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };
        self.property_index_catalog_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };
        self.node_property_index_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };
        self.edge_property_index_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
            return DatabaseError.TreeInitFailed;
        };

        // Save root pages to header
        try self.saveTreeRoots();
    }

    fn loadExistingTrees(self: *Self) DatabaseError!void {
        const header = self.page_manager.getHeader();

        self.node_tree = BTree.open(
            self.allocator,
            &self.buffer_pool,
            header.getTreeRoot(.node),
        );

        self.edge_tree = BTree.open(
            self.allocator,
            &self.buffer_pool,
            header.getTreeRoot(.edge),
        );
        const edge_id_root = header.getTreeRoot(.edge_id_index);
        if (edge_id_root != NULL_PAGE) {
            self.edge_id_tree = BTree.open(
                self.allocator,
                &self.buffer_pool,
                edge_id_root,
            );
        } else {
            // New index for edge_id -> locator mappings.
            self.edge_id_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
                return DatabaseError.TreeInitFailed;
            };
        }

        self.label_tree = BTree.open(
            self.allocator,
            &self.buffer_pool,
            header.getTreeRoot(.label),
        );

        self.symbol_forward_tree = BTree.open(
            self.allocator,
            &self.buffer_pool,
            header.getTreeRoot(.symbol_forward),
        );

        self.symbol_reverse_tree = BTree.open(
            self.allocator,
            &self.buffer_pool,
            header.getTreeRoot(.symbol_reverse),
        );

        self.fts_dict_tree = BTree.open(
            self.allocator,
            &self.buffer_pool,
            header.getTreeRoot(.fts_dict),
        );

        self.fts_lengths_tree = BTree.open(
            self.allocator,
            &self.buffer_pool,
            header.getTreeRoot(.fts_lengths),
        );

        const fts_reverse_root = header.getTreeRoot(.fts_reverse);
        if (fts_reverse_root != NULL_PAGE) {
            self.fts_reverse_tree = BTree.open(
                self.allocator,
                &self.buffer_pool,
                fts_reverse_root,
            );
        } else {
            self.fts_reverse_tree = null;
        }

        const hnsw_node_root = header.getTreeRoot(.hnsw_node);
        if (hnsw_node_root != NULL_PAGE) {
            self.hnsw_node_tree = BTree.open(
                self.allocator,
                &self.buffer_pool,
                hnsw_node_root,
            );
        } else {
            self.hnsw_node_tree = null;
        }

        const stream_meta_root = header.getTreeRoot(.stream_meta);
        self.stream_meta_tree = if (stream_meta_root != NULL_PAGE)
            BTree.open(self.allocator, &self.buffer_pool, stream_meta_root)
        else
            null;

        const stream_events_root = header.getTreeRoot(.stream_events);
        self.stream_events_tree = if (stream_events_root != NULL_PAGE)
            BTree.open(self.allocator, &self.buffer_pool, stream_events_root)
        else
            null;

        const stream_offsets_root = header.getTreeRoot(.stream_offsets);
        self.stream_offsets_tree = if (stream_offsets_root != NULL_PAGE)
            BTree.open(self.allocator, &self.buffer_pool, stream_offsets_root)
        else
            null;

        const property_catalog_root = header.getTreeRoot(.property_index_catalog);
        self.property_index_catalog_tree = if (property_catalog_root != NULL_PAGE)
            BTree.open(self.allocator, &self.buffer_pool, property_catalog_root)
        else
            null;
        const node_property_root = header.getTreeRoot(.node_property_index);
        self.node_property_index_tree = if (node_property_root != NULL_PAGE)
            BTree.open(self.allocator, &self.buffer_pool, node_property_root)
        else
            null;
        const edge_property_root = header.getTreeRoot(.edge_property_index);
        self.edge_property_index_tree = if (edge_property_root != NULL_PAGE)
            BTree.open(self.allocator, &self.buffer_pool, edge_property_root)
        else
            null;
    }

    fn ensurePropertyIndexTreesForWrite(self: *Self) DatabaseError!void {
        if (self.read_only) return DatabaseError.ReadOnly;
        var created = false;
        if (self.property_index_catalog_tree == null) {
            self.property_index_catalog_tree = BTree.init(self.allocator, &self.buffer_pool) catch return DatabaseError.TreeInitFailed;
            created = true;
        }
        if (self.node_property_index_tree == null) {
            self.node_property_index_tree = BTree.init(self.allocator, &self.buffer_pool) catch return DatabaseError.TreeInitFailed;
            created = true;
        }
        if (self.edge_property_index_tree == null) {
            self.edge_property_index_tree = BTree.init(self.allocator, &self.buffer_pool) catch return DatabaseError.TreeInitFailed;
            created = true;
        }
        if (created) try self.saveTreeRoots();
    }

    fn initializePropertyIndex(self: *Self) void {
        const catalog = if (self.property_index_catalog_tree) |*tree| tree else {
            self.property_index = null;
            return;
        };
        const nodes = if (self.node_property_index_tree) |*tree| tree else {
            self.property_index = null;
            return;
        };
        const edges = if (self.edge_property_index_tree) |*tree| tree else {
            self.property_index = null;
            return;
        };
        self.property_index = PropertyIndex.init(self.allocator, catalog, nodes, edges);
    }

    fn ensureStreamTreesForWrite(self: *Self) DatabaseError!void {
        if (self.read_only) return DatabaseError.ReadOnly;

        var created = false;
        if (self.stream_meta_tree == null) {
            self.stream_meta_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
                return DatabaseError.TreeInitFailed;
            };
            created = true;
        }
        if (self.stream_events_tree == null) {
            self.stream_events_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
                return DatabaseError.TreeInitFailed;
            };
            created = true;
        }
        if (self.stream_offsets_tree == null) {
            self.stream_offsets_tree = BTree.init(self.allocator, &self.buffer_pool) catch {
                return DatabaseError.TreeInitFailed;
            };
            created = true;
        }
        if (created) {
            try self.saveTreeRoots();
        }
    }

    fn streamTrees(self: *Self) ?stream_store_mod.TreeSet {
        const meta = if (self.stream_meta_tree) |*tree| tree else return null;
        const events = if (self.stream_events_tree) |*tree| tree else return null;
        const offsets = if (self.stream_offsets_tree) |*tree| tree else return null;
        return .{
            .meta = meta,
            .events = events,
            .offsets = offsets,
        };
    }

    fn streamTreesForWrite(self: *Self) DatabaseError!stream_store_mod.TreeSet {
        try self.ensureStreamTreesForWrite();
        return self.streamTrees() orelse DatabaseError.IoError;
    }

    fn saveTreeRoots(self: *Self) DatabaseError!void {
        var header = self.headerWithCurrentRoots();
        self.page_manager.updateHeader(&header) catch {
            return DatabaseError.IoError;
        };
    }

    fn headerWithCurrentRoots(self: *Self) page_mod.FileHeader {
        var header = self.page_manager.getHeader().*;

        header.setTreeRoot(.node, self.node_tree.getRootPage());
        header.setTreeRoot(.edge, self.edge_tree.getRootPage());
        header.setTreeRoot(.edge_id_index, self.edge_id_tree.getRootPage());
        header.setTreeRoot(.label, self.label_tree.getRootPage());
        header.setTreeRoot(.symbol_forward, self.symbol_forward_tree.getRootPage());
        header.setTreeRoot(.symbol_reverse, self.symbol_reverse_tree.getRootPage());
        header.setTreeRoot(.fts_dict, self.fts_dict_tree.getRootPage());
        header.setTreeRoot(.fts_lengths, self.fts_lengths_tree.getRootPage());

        if (self.fts_reverse_tree) |*tree| {
            header.setTreeRoot(.fts_reverse, tree.getRootPage());
        }

        if (self.hnsw_node_tree) |*tree| {
            header.setTreeRoot(.hnsw_node, tree.getRootPage());
        }

        if (self.stream_meta_tree) |*tree| {
            header.setTreeRoot(.stream_meta, tree.getRootPage());
        }
        if (self.stream_events_tree) |*tree| {
            header.setTreeRoot(.stream_events, tree.getRootPage());
        }
        if (self.stream_offsets_tree) |*tree| {
            header.setTreeRoot(.stream_offsets, tree.getRootPage());
        }
        if (self.property_index_catalog_tree) |*tree| {
            header.setTreeRoot(.property_index_catalog, tree.getRootPage());
        }
        if (self.node_property_index_tree) |*tree| {
            header.setTreeRoot(.node_property_index, tree.getRootPage());
        }
        if (self.edge_property_index_tree) |*tree| {
            header.setTreeRoot(.edge_property_index, tree.getRootPage());
        }

        // Save vector storage first page for persistence
        if (self.vector_storage) |vs| {
            header.vector_segment_page = vs.first_page;
            if (header.hasExtension()) {
                header.vector_sq8_segment_page = vs.sq8FirstPage();
            }
        }

        // The node id counter and optional BLOBS tree root travel with the
        // pages they describe: every flush writes this header together with the trees.
        if (header.hasExtension()) {
            header.next_node_id = self.node_store.next_id;
            header.setBlobsRootPage(self.blob_store.rootPage());
        }

        return header;
    }

    fn propertyIndexDefinition(
        self: *Self,
        kind: PropertyIndexEntityKind,
        scope: []const u8,
        property: []const u8,
        create_symbols: bool,
    ) DatabaseError!PropertyIndexDefinition {
        const scope_id = if (create_symbols)
            self.symbol_table.intern(scope) catch return DatabaseError.IoError
        else
            self.symbol_table.lookup(scope) catch |err| switch (err) {
                symbols_mod.SymbolError.NotFound => return DatabaseError.MissingIndex,
                else => return DatabaseError.IoError,
            };
        const property_id = if (create_symbols)
            self.symbol_table.intern(property) catch return DatabaseError.IoError
        else
            self.symbol_table.lookup(property) catch |err| switch (err) {
                symbols_mod.SymbolError.NotFound => return DatabaseError.MissingIndex,
                else => return DatabaseError.IoError,
            };
        return .{ .kind = kind, .scope_id = scope_id, .property_id = property_id };
    }

    fn populatePropertyIndexDefinition(self: *Self, definition: PropertyIndexDefinition) DatabaseError!void {
        var index = &(self.property_index orelse return DatabaseError.MissingIndex);
        switch (definition.kind) {
            .node => {
                const node_ids = self.label_index.getNodesByLabel(definition.scope_id) catch return DatabaseError.IoError;
                defer self.allocator.free(node_ids);
                for (node_ids) |node_id| {
                    var state = (try self.readBaseNodeState(node_id)) orelse continue;
                    defer state.deinit(self.allocator);
                    if (findPropertyById(state.properties, definition.property_id)) |property| {
                        index.add(definition, node_id, property.value) catch |err| return mapPropertyIndexError(err);
                    } else if (definition.encoding == .ordered_dense) {
                        index.add(definition, node_id, .{ .null_val = {} }) catch |err| return mapPropertyIndexError(err);
                    }
                }
            },
            .edge => {
                var iter = self.edge_store.scanRefs() catch return DatabaseError.IoError;
                defer iter.deinit();
                while (iter.next() catch return DatabaseError.IoError) |edge_ref| {
                    if (edge_ref.edge_type != definition.scope_id) continue;
                    var state = (try self.readBaseEdgeState(edge_ref.id)) orelse continue;
                    defer state.deinit(self.allocator);
                    if (findPropertyById(state.properties, definition.property_id)) |property| {
                        index.add(definition, edge_ref.id, property.value) catch |err| return mapPropertyIndexError(err);
                    }
                }
            },
        }
    }

    fn rebuildPropertyIndexes(self: *Self) DatabaseError!void {
        var index = if (self.property_index) |*property_index| property_index else return;
        inline for (.{ PropertyIndexEntityKind.node, PropertyIndexEntityKind.edge }) |kind| {
            var iter: PropertyIndex.DefinitionIterator = undefined;
            index.iterateDefinitions(kind, &iter) catch |err| return mapPropertyIndexError(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapPropertyIndexError(err)) |definition| {
                index.clearEntries(definition) catch |err| return mapPropertyIndexError(err);
                try self.populatePropertyIndexDefinition(definition);
            }
        }
    }

    fn createPropertyIndex(
        self: *Self,
        kind: PropertyIndexEntityKind,
        scope: []const u8,
        property: []const u8,
    ) DatabaseError!void {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (scope.len == 0 or property.len == 0) return DatabaseError.InvalidArgument;
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;
        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        try self.ensurePropertyIndexTreesForWrite();
        self.initializePropertyIndex();

        var definition = try self.propertyIndexDefinition(kind, scope, property, true);
        // A label's index holds every node with the label, so that it can
        // be read in ORDER BY's order with the nulls; a relationship type's
        // only the edges with the property.
        definition.encoding = PropertyIndexEncoding.current(kind);
        var index = &(self.property_index orelse return DatabaseError.IoError);
        if (index.hasDefinition(definition) catch |err| return mapPropertyIndexError(err)) {
            return DatabaseError.AlreadyExists;
        }
        try self.closePropertyIndexesToOlderReaders();
        index.clearEntries(definition) catch |err| return mapPropertyIndexError(err);
        try self.populatePropertyIndexDefinition(definition);
        index.createDefinition(definition) catch |err| return mapPropertyIndexError(err);
        // A declaration runs outside any transaction, so the log never sees
        // it. Until the pages and header reach the file, a crash would lose
        // a declaration this call said it made.
        try self.sync();
        self.page_manager.sync() catch return DatabaseError.IoError;
        if (self.query_cache) |cache| cache.bumpSchemaVersion();
    }

    /// 0.16.0 would take ordered keys for digests and find nothing under
    /// them, and leave them stale as it wrote. The file says so before it
    /// holds any, so that release refuses to open it.
    fn closePropertyIndexesToOlderReaders(self: *Self) DatabaseError!void {
        const header = self.page_manager.getHeader();
        const reason = page_mod.FileHeader.ReaderReason.ordered_property_index;
        if (!header.requiresReaderFor(reason)) {
            var raised = header.*;
            raised.raiseMinReader(reason);
            self.page_manager.updateHeader(&raised) catch return DatabaseError.IoError;
            try self.sync();
            self.page_manager.sync() catch return DatabaseError.IoError;
        }
    }

    /// A declared property index as `propertyIndexes` lists it.
    pub const PropertyIndexInfo = struct {
        kind: PropertyIndexEntityKind,
        /// The label or relationship type.
        scope: []u8,
        property: []u8,
        encoding: PropertyIndexEncoding,
    };

    /// Every declared property index, nodes first, with the encoding its
    /// entries are in. Free with `freePropertyIndexes`.
    pub fn propertyIndexes(self: *Self, allocator: Allocator) DatabaseError![]PropertyIndexInfo {
        var out: std.ArrayList(PropertyIndexInfo) = .empty;
        errdefer {
            for (out.items) |info| {
                allocator.free(info.scope);
                allocator.free(info.property);
            }
            out.deinit(allocator);
        }
        var index = if (self.property_index) |*property_index| property_index else return out.toOwnedSlice(allocator) catch DatabaseError.OutOfMemory;
        inline for (.{ PropertyIndexEntityKind.node, PropertyIndexEntityKind.edge }) |kind| {
            var iter: PropertyIndex.DefinitionIterator = undefined;
            index.iterateDefinitions(kind, &iter) catch |err| return mapPropertyIndexError(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapPropertyIndexError(err)) |definition| {
                const scope = try self.symbolNameCopy(allocator, definition.scope_id);
                errdefer allocator.free(scope);
                const property = try self.symbolNameCopy(allocator, definition.property_id);
                errdefer allocator.free(property);
                out.append(allocator, .{ .kind = kind, .scope = scope, .property = property, .encoding = definition.encoding }) catch
                    return DatabaseError.OutOfMemory;
            }
        }
        return out.toOwnedSlice(allocator) catch DatabaseError.OutOfMemory;
    }

    pub fn freePropertyIndexes(allocator: Allocator, infos: []PropertyIndexInfo) void {
        for (infos) |info| {
            allocator.free(info.scope);
            allocator.free(info.property);
        }
        allocator.free(infos);
    }

    fn symbolNameCopy(self: *Self, allocator: Allocator, id: symbols_mod.SymbolId) DatabaseError![]u8 {
        const name = self.symbol_table.resolve(id) catch return DatabaseError.IoError;
        defer self.symbol_table.freeString(name);
        return allocator.dupe(u8, name) catch DatabaseError.OutOfMemory;
    }

    /// Rebuild every declared property index whose encoding is not the one
    /// this release creates, in place, and return how many there were.
    ///
    /// An index 0.16.0 created keys a digest and answers equality only; a
    /// label's index without entries for the nodes lacking the property
    /// cannot be read in ORDER BY's order. Rebuilt, each answers ranges,
    /// prefixes and sorting as one created now does. Like creating an index
    /// it raises the minimum reader version, so 0.16.0 no longer opens the
    /// file, and it needs the database to itself. An index stays usable at
    /// every point: a crash before its new encoding is recorded leaves the
    /// old one, whose entries recovery rebuilds.
    pub fn upgradePropertyIndexes(self: *Self) DatabaseError!usize {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;
        var index = if (self.property_index) |*property_index| property_index else return 0;

        // Collected first: rewriting the catalog while walking it would
        // move the walk.
        var stale: std.ArrayList(PropertyIndexDefinition) = .empty;
        defer stale.deinit(self.allocator);
        inline for (.{ PropertyIndexEntityKind.node, PropertyIndexEntityKind.edge }) |kind| {
            var iter: PropertyIndex.DefinitionIterator = undefined;
            index.iterateDefinitions(kind, &iter) catch |err| return mapPropertyIndexError(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapPropertyIndexError(err)) |definition| {
                if (definition.encoding == PropertyIndexEncoding.current(kind)) continue;
                stale.append(self.allocator, definition) catch return DatabaseError.OutOfMemory;
            }
        }
        if (stale.items.len == 0) return 0;

        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        try self.closePropertyIndexesToOlderReaders();
        for (stale.items) |old| {
            var definition = old;
            definition.encoding = PropertyIndexEncoding.current(definition.kind);
            index.clearEntries(definition) catch |err| return mapPropertyIndexError(err);
            try self.populatePropertyIndexDefinition(definition);
            index.setEncoding(definition) catch |err| return mapPropertyIndexError(err);
        }
        try self.sync();
        self.page_manager.sync() catch return DatabaseError.IoError;
        if (self.query_cache) |cache| cache.bumpSchemaVersion();
        return stale.items.len;
    }

    fn dropPropertyIndex(
        self: *Self,
        kind: PropertyIndexEntityKind,
        scope: []const u8,
        property: []const u8,
    ) DatabaseError!void {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (scope.len == 0 or property.len == 0) return DatabaseError.InvalidArgument;
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;
        const definition = try self.propertyIndexDefinition(kind, scope, property, false);
        var index = &(self.property_index orelse return DatabaseError.MissingIndex);
        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        index.dropDefinition(definition) catch |err| return mapPropertyIndexError(err);
        // Durable for the same reason as a declaration: a drop the file never
        // saw would bring the index back after a crash.
        try self.sync();
        self.page_manager.sync() catch return DatabaseError.IoError;
        if (self.query_cache) |cache| cache.bumpSchemaVersion();
    }

    pub fn createNodePropertyIndex(self: *Self, label: []const u8, property: []const u8) DatabaseError!void {
        try self.createPropertyIndex(.node, label, property);
    }

    pub fn hasNodePropertyIndex(self: *Self, label: []const u8, property: []const u8) DatabaseError!bool {
        const definition = self.propertyIndexDefinition(.node, label, property, false) catch |err| switch (err) {
            DatabaseError.MissingIndex => return false,
            else => return err,
        };
        var index = &(self.property_index orelse return false);
        return index.hasDefinition(definition) catch |err| return mapPropertyIndexError(err);
    }

    /// The declared index on a label's property as the catalog holds it, with
    /// its encoding, or null when there is none.
    pub fn nodePropertyIndex(self: *Self, label: []const u8, property: []const u8) DatabaseError!?PropertyIndexDefinition {
        const definition = self.propertyIndexDefinition(.node, label, property, false) catch |err| switch (err) {
            DatabaseError.MissingIndex => return null,
            else => return err,
        };
        var index = &(self.property_index orelse return null);
        return index.resolve(definition) catch |err| return mapPropertyIndexError(err);
    }

    /// The declared index on a relationship type's property as the catalog
    /// holds it, with its encoding, or null when there is none.
    pub fn edgePropertyIndex(self: *Self, edge_type: []const u8, property: []const u8) DatabaseError!?PropertyIndexDefinition {
        const definition = self.propertyIndexDefinition(.edge, edge_type, property, false) catch |err| switch (err) {
            DatabaseError.MissingIndex => return null,
            else => return err,
        };
        var index = &(self.property_index orelse return null);
        return index.resolve(definition) catch |err| return mapPropertyIndexError(err);
    }

    pub fn dropNodePropertyIndex(self: *Self, label: []const u8, property: []const u8) DatabaseError!void {
        try self.dropPropertyIndex(.node, label, property);
    }

    pub fn createEdgePropertyIndex(self: *Self, edge_type: []const u8, property: []const u8) DatabaseError!void {
        try self.createPropertyIndex(.edge, edge_type, property);
    }

    pub fn dropEdgePropertyIndex(self: *Self, edge_type: []const u8, property: []const u8) DatabaseError!void {
        try self.dropPropertyIndex(.edge, edge_type, property);
    }

    // ========================================================================
    // Declared full-text indexes
    // ========================================================================

    /// The declared full-text indexes.
    ///
    /// They live in the same catalog tree as the property indexes, under their own
    /// kind discriminators, so there is nothing extra to create or load for them.
    /// Null means that tree does not exist yet, which is to say nothing has ever
    /// been declared.
    pub fn ftsCatalog(self: *Self) ?FtsCatalog {
        const tree = if (self.property_index_catalog_tree) |*t| t else return null;
        return FtsCatalog.init(tree);
    }

    /// Whether the catalog holds any full-text declaration at all.
    ///
    /// Asked once when the database opens, and then kept in `fts_declared` so the
    /// write path does not repeat it.
    fn ftsDeclarationsExist(self: *Self) bool {
        var catalog = self.ftsCatalog() orelse return false;
        inline for (.{ FtsEntityKind.node, FtsEntityKind.edge }) |kind| {
            var iter: FtsCatalog.DefinitionIterator = undefined;
            catalog.iterate(kind, &iter) catch return false;
            defer iter.deinit();
            if ((iter.next() catch null) != null) return true;
        }
        return false;
    }

    /// An index confined to one declaration.
    ///
    /// Built per call rather than kept, because it holds nothing worth keeping:
    /// the trees belong to the database and the scope is four bytes derived from
    /// the definition, and everything it reads, counts included, is in the trees.
    fn ftsConfigWithOptions(self: *const Self, opts: FtsIndexOptions) FtsConfig {
        var cfg = self.config.fts_config;
        cfg.tokenizer.use_stemming = opts.use_stemming;
        cfg.tokenizer.split_identifiers = opts.split_identifiers;
        cfg.tokenizer.trigrams = opts.trigrams;
        cfg.tokenizer.remove_stop_words = opts.remove_stop_words;
        cfg.tokenizer.remove_accents = opts.remove_accents;
        cfg.store_positions = opts.store_positions;
        return cfg;
    }

    fn defaultFtsIndexOptions(self: *const Self) FtsIndexOptions {
        return .{
            .use_stemming = self.config.fts_config.tokenizer.use_stemming,
            .split_identifiers = self.config.fts_config.tokenizer.split_identifiers,
            .trigrams = self.config.fts_config.tokenizer.trigrams,
            .remove_stop_words = self.config.fts_config.tokenizer.remove_stop_words,
            .remove_accents = self.config.fts_config.tokenizer.remove_accents,
            .store_positions = self.config.fts_config.store_positions,
        };
    }

    fn ftsIndexForWithOptions(self: *Self, definition: FtsDefinition, explicit_opts: ?FtsIndexOptions) FtsIndex {
        var cfg = self.config.fts_config;
        if (explicit_opts) |opts| {
            cfg = self.ftsConfigWithOptions(opts);
        } else if (self.ftsCatalog()) |cat_val| {
            var catalog = cat_val;
            if (catalog.getOptions(definition, self.defaultFtsIndexOptions()) catch null) |stored_opts| {
                cfg = self.ftsConfigWithOptions(stored_opts);
            }
        }
        return FtsIndex.initScoped(
            self.allocator,
            &self.buffer_pool,
            &self.fts_dict_tree,
            &self.fts_lengths_tree,
            if (self.fts_reverse_tree) |*t| t else null,
            cfg,
            self.id_key_order,
            fts_catalog_mod.scopePrefix(definition),
        );
    }

    pub fn ftsIndexFor(self: *Self, definition: FtsDefinition) FtsIndex {
        return self.ftsIndexForWithOptions(definition, null);
    }

    pub fn ftsDefinitionFor(
        self: *Self,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
        create_symbols: bool,
    ) DatabaseError!FtsDefinition {
        const scope_id = if (create_symbols)
            self.symbol_table.intern(scope) catch return DatabaseError.IoError
        else
            self.symbol_table.lookup(scope) catch |err| switch (err) {
                symbols_mod.SymbolError.NotFound => return DatabaseError.MissingIndex,
                else => return DatabaseError.IoError,
            };
        const property_id = if (create_symbols)
            self.symbol_table.intern(property) catch return DatabaseError.IoError
        else
            self.symbol_table.lookup(property) catch |err| switch (err) {
                symbols_mod.SymbolError.NotFound => return DatabaseError.MissingIndex,
                else => return DatabaseError.IoError,
            };
        return .{ .kind = kind, .scope_id = scope_id, .property_id = property_id };
    }

    fn populateFtsDefinition(self: *Self, definition: FtsDefinition, options: ?FtsIndexOptions) DatabaseError!void {
        var index = self.ftsIndexForWithOptions(definition, options);
        if (options) |opts| {
            if (!opts.isDefault()) {
                index.recordConfiguredAnalysis() catch |err| return mapFtsError(err);
            }
        }
        switch (definition.kind) {
            .node => {
                const node_ids = self.label_index.getNodesByLabel(definition.scope_id) catch return DatabaseError.IoError;
                defer self.allocator.free(node_ids);
                for (node_ids) |node_id| {
                    var state = (try self.readBaseNodeState(node_id)) orelse continue;
                    defer state.deinit(self.allocator);
                    const prop = findPropertyById(state.properties, definition.property_id) orelse continue;
                    switch (prop.value) {
                        .string_val => |text| {
                            _ = index.indexDocument(node_id, text) catch |err| return mapFtsError(err);
                        },
                        .span_val => |sp| {
                            const meta = (self.blob_store.getMeta(sp.blob_id) catch |err| return mapBlobError(err)) orelse continue;
                            if (!meta.isText()) continue;
                            const text = self.blob_store.materializeCommittedSpan(self.allocator, sp, false) catch |err| return mapBlobError(err);
                            defer self.allocator.free(text);
                            _ = index.indexDocument(node_id, text) catch |err| return mapFtsError(err);
                        },
                        else => {},
                    }
                }
            },
            .edge => {
                var iter = self.edge_store.scanRefs() catch return DatabaseError.IoError;
                defer iter.deinit();
                while (iter.next() catch return DatabaseError.IoError) |edge_ref| {
                    if (edge_ref.edge_type != definition.scope_id) continue;
                    var state = (try self.readBaseEdgeState(edge_ref.id)) orelse continue;
                    defer state.deinit(self.allocator);
                    const prop = findPropertyById(state.properties, definition.property_id) orelse continue;
                    switch (prop.value) {
                        .string_val => |text| {
                            _ = index.indexDocument(edge_ref.id, text) catch |err| return mapFtsError(err);
                        },
                        .span_val => |sp| {
                            const meta = (self.blob_store.getMeta(sp.blob_id) catch |err| return mapBlobError(err)) orelse continue;
                            if (!meta.isText()) continue;
                            const text = self.blob_store.materializeCommittedSpan(self.allocator, sp, false) catch |err| return mapBlobError(err);
                            defer self.allocator.free(text);
                            _ = index.indexDocument(edge_ref.id, text) catch |err| return mapFtsError(err);
                        },
                        else => {},
                    }
                }
            },
        }
    }

    fn createFtsIndex(
        self: *Self,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
        options: ?FtsIndexOptions,
    ) DatabaseError!void {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (scope.len == 0 or property.len == 0) return DatabaseError.InvalidArgument;
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;
        // Removing a document needs the reverse index to say which terms it wrote
        // and where, and that tree exists only when full-text search is enabled.
        // Declaring an index that could not be maintained would leave a stale term
        // behind on the first update, which is worse than refusing here.
        if (self.fts_reverse_tree == null) return DatabaseError.InvalidArgument;
        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        try self.ensurePropertyIndexTreesForWrite();

        const definition = try self.ftsDefinitionFor(kind, scope, property, true);
        var catalog = self.ftsCatalog() orelse return DatabaseError.IoError;
        if (catalog.has(definition) catch |err| return mapFtsCatalogError(err)) {
            return DatabaseError.AlreadyExists;
        }
        // Labels and relationship types share one symbol table, and an index's
        // storage is keyed by symbol and property alone, so `(:Review).text` and
        // `[:Review].text` would write the same keys: each would return the
        // other's ids and overwrite the other's document lengths. Telling them
        // apart needs a different key layout, which databases already written
        // cannot have, so the second of the pair is refused instead.
        var other_kind = definition;
        other_kind.kind = if (kind == .node) .edge else .node;
        if (catalog.has(other_kind) catch |err| return mapFtsCatalogError(err)) {
            return DatabaseError.AlreadyExists;
        }
        // Indexing appends, so whatever an earlier attempt that failed part way
        // left under this scope would be indexed a second time. Start from an
        // empty scope, as `createPropertyIndex` does, and leave one behind if
        // this attempt fails before the declaration is recorded.
        try self.clearFtsDefinition(definition);
        {
            errdefer self.clearFtsDefinition(definition) catch {};
            try self.populateFtsDefinition(definition, options);
            catalog.createWithOptions(definition, options) catch |err| return mapFtsCatalogError(err);
        }
        {
            // A declaration the file did not get is taken back, so the error
            // means the index does not exist and asking again builds it,
            // rather than answering AlreadyExists for an index that a reopen
            // would not have.
            errdefer {
                catalog.drop(definition) catch {};
                self.clearFtsDefinition(definition) catch {};
                self.fts_declared = self.ftsDeclarationsExist();
            }
            self.fts_declared = true;
            try self.sync();
            self.page_manager.sync() catch return DatabaseError.IoError;
        }
        if (self.query_cache) |cache| cache.bumpSchemaVersion();
    }

    fn dropFtsIndex(
        self: *Self,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
    ) DatabaseError!void {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (scope.len == 0 or property.len == 0) return DatabaseError.InvalidArgument;
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;
        const definition = try self.ftsDefinitionFor(kind, scope, property, false);
        var catalog = self.ftsCatalog() orelse return DatabaseError.MissingIndex;
        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        catalog.drop(definition) catch |err| return mapFtsCatalogError(err);
        try self.clearFtsDefinition(definition);
        self.fts_declared = self.ftsDeclarationsExist();
        // Durable as the declaration is: a drop the file never saw would
        // bring back a declaration whose terms are already partly gone.
        try self.sync();
        self.page_manager.sync() catch return DatabaseError.IoError;
        if (self.query_cache) |cache| cache.bumpSchemaVersion();
    }

    /// Remove everything a dropped index put in the shared trees.
    ///
    /// Leaving it costs space forever and, worse, redeclaring the same label and
    /// property would land on the same scope and find the old terms still sitting
    /// there.
    fn clearFtsDefinition(self: *Self, definition: FtsDefinition) DatabaseError!void {
        var index = self.ftsIndexFor(definition);
        index.clearScope() catch |err| return mapFtsError(err);
    }

    /// Remove the full-text entries no declared index can reach: those of the
    /// single index releases before 0.15.0 kept, and any a drop cut short left
    /// (see `fts/legacy.zig` for how each is told apart). Their posting pages
    /// go to the freelist. `compact` does this rather than opening, because
    /// the old index may be the only place some text was searchable, and only
    /// the user knows they have moved on from it.
    fn reclaimUnreachableFts(self: *Self) DatabaseError!void {
        if (self.fts_index == null) return;
        var prefixes: std.ArrayListUnmanaged([fts_catalog_mod.SCOPE_PREFIX_SIZE]u8) = .empty;
        defer prefixes.deinit(self.allocator);
        if (self.ftsCatalog()) |catalog_value| {
            var catalog = catalog_value;
            inline for (.{ FtsEntityKind.node, FtsEntityKind.edge }) |kind| {
                var iter: FtsCatalog.DefinitionIterator = undefined;
                catalog.iterate(kind, &iter) catch |err| return mapFtsCatalogError(err);
                defer iter.deinit();
                while (iter.next() catch |err| return mapFtsCatalogError(err)) |definition| {
                    prefixes.append(self.allocator, fts_catalog_mod.scopePrefix(definition)) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        const stats = fts_legacy.reclaimUnreachable(
            self.allocator,
            &self.buffer_pool,
            &self.fts_dict_tree,
            &self.fts_lengths_tree,
            if (self.fts_reverse_tree) |*t| t else null,
            prefixes.items,
        ) catch |err| return switch (err) {
            error.OutOfMemory => DatabaseError.OutOfMemory,
            error.StorageError => DatabaseError.IoError,
        };
        if (stats.terms + stats.length_keys + stats.reverse_keys != 0) try self.sync();
    }

    /// Rebuild every declared index from the entities as they now stand.
    ///
    /// Recovery replays into the stores directly rather than through the write
    /// path, so nothing maintained the indexes while it did. Clearing by scope
    /// rather than walking documents matters here: an entity the redo deleted is
    /// no longer there to walk, and its terms would otherwise stay behind and keep
    /// matching.
    fn rebuildFtsIndexes(self: *Self) DatabaseError!void {
        var catalog = self.ftsCatalog() orelse return;
        inline for (.{ FtsEntityKind.node, FtsEntityKind.edge }) |kind| {
            var iter: FtsCatalog.DefinitionIterator = undefined;
            catalog.iterate(kind, &iter) catch |err| return mapFtsCatalogError(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapFtsCatalogError(err)) |definition| {
                const stored_opts = catalog.getOptions(definition, self.defaultFtsIndexOptions()) catch null;
                try self.clearFtsDefinition(definition);
                try self.populateFtsDefinition(definition, stored_opts);
            }
        }
    }

    fn hasFtsIndex(
        self: *Self,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
    ) DatabaseError!bool {
        const definition = self.ftsDefinitionFor(kind, scope, property, false) catch |err| switch (err) {
            DatabaseError.MissingIndex => return false,
            else => return err,
        };
        var catalog = self.ftsCatalog() orelse return false;
        return catalog.has(definition) catch |err| return mapFtsCatalogError(err);
    }

    /// Search one declared index.
    ///
    /// Results come back scored against that index's own corpus, so a term that is
    /// common in titles and rare in bodies is judged separately in each rather
    /// than averaged across both.
    ///
    /// `MissingIndex` when nothing was declared for this label and property. That
    /// is deliberately not an empty result: no index and no matches are different
    /// situations, and returning nothing for both would leave a typo in a property
    /// name looking like a query that simply found nothing.
    pub fn ftsSearchIndex(
        self: *Self,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
        query_text: []const u8,
        limit: u32,
    ) DatabaseError![]FtsSearchResult {
        return self.ftsSearchIndexInTxn(null, kind, scope, property, query_text, limit);
    }

    /// Search one declared index, including what an open transaction has written
    /// but not yet committed.
    ///
    /// A node whose text changed in this transaction is scored from the pending
    /// text rather than the indexed text, and a node whose text stopped matching
    /// drops out. Without that, a query inside a transaction would answer from
    /// the state before its own writes, which is the one place a reader is
    /// entitled to see them.
    ///
    /// The pending text is scored with the same BM25 and the index's corpus
    /// statistics, so it ranks among committed documents as it will once
    /// committed, give or take what its own commit changes in the statistics.
    pub fn ftsSearchIndexInTxn(
        self: *Self,
        txn: ?*Transaction,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
        query_text: []const u8,
        limit: u32,
    ) DatabaseError![]FtsSearchResult {
        return self.ftsSearchIndexWhereInTxn(txn, kind, scope, property, query_text, limit, null);
    }

    pub fn ftsSearchIndexWhereInTxn(
        self: *Self,
        txn: ?*Transaction,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
        query_text: []const u8,
        limit: u32,
        filter: ?VectorFilter,
    ) DatabaseError![]FtsSearchResult {
        const definition = try self.ftsDefinitionFor(kind, scope, property, false);
        var catalog = self.ftsCatalog() orelse return DatabaseError.MissingIndex;
        if (!(catalog.has(definition) catch |err| return mapFtsCatalogError(err))) {
            return DatabaseError.MissingIndex;
        }
        return self.ftsSearchDefinitionWhereInTxn(txn, definition, query_text, limit, filter);
    }

    /// Search one declared index with exact BM25 OR semantics across query units
    /// (any query term/phrase/compound unit matches, ranked by summed BM25),
    /// reconciling uncommitted transaction writes without scanning the dictionary
    /// for Levenshtein edits.
    pub fn ftsSearchIndexOrWhereInTxn(
        self: *Self,
        txn: ?*Transaction,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
        query_text: []const u8,
        limit: u32,
        filter: ?VectorFilter,
    ) DatabaseError![]FtsSearchResult {
        return self.ftsSearchIndexFuzzyWhereInTxn(
            txn,
            kind,
            scope,
            property,
            query_text,
            limit,
            0,
            4,
            filter,
        );
    }

    /// Search one declared index, tolerating typos in the query.
    ///
    /// The transactional form used to take `max_distance` and `min_term_length`,
    /// discard both, and run an exact search. A query for `quck` found nothing
    /// inside a transaction and the intended document outside one, with the
    /// arguments that were supposed to control that sitting unused. Both forms go
    /// through the same fuzzy matcher now.
    ///
    /// Uncommitted text is matched with the same edit distances, so a typo finds
    /// a document this transaction has only just written as it would a
    /// committed one.
    pub fn ftsSearchIndexFuzzy(
        self: *Self,
        txn: ?*Transaction,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
        query_text: []const u8,
        limit: u32,
        max_distance: u32,
        min_term_length: u32,
    ) DatabaseError![]FtsSearchResult {
        return self.ftsSearchIndexFuzzyWhereInTxn(
            txn,
            kind,
            scope,
            property,
            query_text,
            limit,
            max_distance,
            min_term_length,
            null,
        );
    }

    pub fn ftsSearchIndexFuzzyWhereInTxn(
        self: *Self,
        txn: ?*Transaction,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
        query_text: []const u8,
        limit: u32,
        max_distance: u32,
        min_term_length: u32,
        filter: ?VectorFilter,
    ) DatabaseError![]FtsSearchResult {
        const definition = try self.ftsDefinitionFor(kind, scope, property, false);
        var catalog = self.ftsCatalog() orelse return DatabaseError.MissingIndex;
        if (!(catalog.has(definition) catch |err| return mapFtsCatalogError(err))) {
            return DatabaseError.MissingIndex;
        }

        const start_ns = @import("compat").nanoTimestamp();
        defer {
            _ = self.metrics.fts_searches_total.fetchAdd(1, .monotonic);
            self.metrics.fts_search_latency.recordNs(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));
        }

        var index = self.ftsIndexFor(definition);
        const config = fuzzy_mod.FuzzyConfig{
            .max_distance = max_distance,
            .min_term_length = min_term_length,
        };
        const overlay = blk: {
            const t = txn orelse break :blk null;
            const found = self.getTxnOverlay(t) orelse break :blk null;
            const pending = switch (definition.kind) {
                .node => found.node_states.count(),
                .edge => found.edge_states.count(),
            };
            if (pending == 0) break :blk null;
            break :blk found;
        };
        const pending = overlay orelse {
            return index.searchFuzzyFiltered(query_text, config, limit, filter) catch |err| return mapFtsError(err);
        };

        // Each pending entity can knock at most one indexed result out, so asking
        // for that many more keeps the merge from coming up short. Saturating, as
        // in `ftsSearchDefinitionInTxn`.
        const extra: u32 = @intCast(switch (definition.kind) {
            .node => pending.node_states.count(),
            .edge => pending.edge_states.count(),
        });
        const base = index.searchFuzzyFiltered(query_text, config, limit +| extra, filter) catch |err| return mapFtsError(err);
        defer self.freeFtsSearchResults(base);

        return self.mergePendingFtsWhere(definition, pending, base, query_text, config, limit, filter);
    }

    /// Roughly how many entities a query would match in one declared index.
    ///
    /// Used to choose between two full-text predicates that could each be the way
    /// into the data. Seeking the rarer one and filtering by the other reads far
    /// less than the reverse.
    ///
    /// Null when there is no opinion to offer: no index declared, or nothing left
    /// of the query after the analyzer. Uncommitted writes are not counted, so a
    /// transaction that has just written a great deal is estimated from what is
    /// committed. That skews the choice rather than the answer, which the filter
    /// above the seek still checks.
    pub fn ftsEstimateMatches(
        self: *Self,
        kind: FtsEntityKind,
        scope: []const u8,
        property: []const u8,
        query_text: []const u8,
    ) ?u32 {
        const definition = self.ftsDefinitionFor(kind, scope, property, false) catch return null;
        var catalog = self.ftsCatalog() orelse return null;
        if (!(catalog.has(definition) catch return null)) return null;

        var index = self.ftsIndexFor(definition);
        return index.estimateMatches(query_text) catch null;
    }

    /// The search itself, once the definition is known to exist.
    ///
    /// Callers that already hold a definition use this rather than turning it back
    /// into label and property strings for the other entry point to look up again.
    fn ftsSearchDefinitionInTxn(
        self: *Self,
        txn: ?*Transaction,
        definition: FtsDefinition,
        query_text: []const u8,
        limit: u32,
    ) DatabaseError![]FtsSearchResult {
        return self.ftsSearchDefinitionWhereInTxn(txn, definition, query_text, limit, null);
    }

    fn ftsSearchDefinitionWhereInTxn(
        self: *Self,
        txn: ?*Transaction,
        definition: FtsDefinition,
        query_text: []const u8,
        limit: u32,
        filter: ?VectorFilter,
    ) DatabaseError![]FtsSearchResult {
        const start_ns = @import("compat").nanoTimestamp();
        defer {
            _ = self.metrics.fts_searches_total.fetchAdd(1, .monotonic);
            self.metrics.fts_search_latency.recordNs(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));
        }

        const overlay = blk: {
            const t = txn orelse break :blk null;
            const found = self.getTxnOverlay(t) orelse break :blk null;
            const pending = switch (definition.kind) {
                .node => found.node_states.count(),
                .edge => found.edge_states.count(),
            };
            if (pending == 0) break :blk null;
            break :blk found;
        };

        var index = self.ftsIndexFor(definition);
        if (overlay == null) {
            return index.searchFiltered(query_text, limit, filter) catch |err| return mapFtsError(err);
        }
        const pending = overlay.?;

        const extra: u32 = @intCast(switch (definition.kind) {
            .node => pending.node_states.count(),
            .edge => pending.edge_states.count(),
        });
        // Saturating: a caller wanting every match passes the largest u32 there
        // is, and asking for a few more than that wraps to nearly none.
        const base_results = index.searchFiltered(query_text, limit +| extra, filter) catch |err| return mapFtsError(err);
        defer self.freeFtsSearchResults(base_results);

        return self.mergePendingFtsWhere(definition, pending, base_results, query_text, null, limit, filter);
    }

    /// Reconcile indexed results with what an open transaction has pending.
    ///
    /// A node the transaction has written is scored from its pending text rather
    /// than the indexed text, and drops out if that text no longer matches. Nodes
    /// the transaction wrote that the index has never seen are scored and added.
    /// `base` stays the caller's to free.
    fn mergePendingFts(
        self: *Self,
        definition: FtsDefinition,
        pending: *TxnOverlay,
        base: []const FtsSearchResult,
        query_text: []const u8,
        fuzzy: ?fuzzy_mod.FuzzyConfig,
        limit: u32,
    ) DatabaseError![]FtsSearchResult {
        return self.mergePendingFtsWhere(definition, pending, base, query_text, fuzzy, limit, null);
    }

    fn mergePendingFtsWhere(
        self: *Self,
        definition: FtsDefinition,
        pending: *TxnOverlay,
        base: []const FtsSearchResult,
        query_text: []const u8,
        fuzzy: ?fuzzy_mod.FuzzyConfig,
        limit: u32,
        filter: ?VectorFilter,
    ) DatabaseError![]FtsSearchResult {
        var merged: std.ArrayListUnmanaged(FtsSearchResult) = .empty;
        errdefer merged.deinit(self.allocator);

        var seen: std.AutoHashMapUnmanaged(NodeId, void) = .{};
        defer seen.deinit(self.allocator);

        // The query is analysed once for every pending document.
        var index = self.ftsIndexFor(definition);
        var matcher = index.queryMatcher(query_text, fuzzy) catch |err| return mapFtsError(err);
        defer matcher.deinit();

        for (base) |result| {
            try seen.put(self.allocator, result.doc_id, {});
            if (filter) |f| {
                if (!f.allows(result.doc_id)) continue;
            }
            if (try self.pendingFtsFor(definition, pending, result.doc_id, &matcher)) |staged| {
                if (staged.score) |score| {
                    merged.append(self.allocator, .{ .doc_id = result.doc_id, .score = score }) catch {
                        return DatabaseError.OutOfMemory;
                    };
                }
                continue;
            }
            merged.append(self.allocator, result) catch return DatabaseError.OutOfMemory;
        }

        switch (definition.kind) {
            .node => {
                var overlay_iter = pending.node_states.iterator();
                while (overlay_iter.next()) |entry| {
                    if (seen.contains(entry.key_ptr.*)) continue;
                    if (filter) |f| {
                        if (!f.allows(entry.key_ptr.*)) continue;
                    }
                    if (try self.pendingNodeFtsScore(definition, pending, entry.value_ptr.*, &matcher)) |score| {
                        merged.append(self.allocator, .{ .doc_id = entry.key_ptr.*, .score = score }) catch {
                            return DatabaseError.OutOfMemory;
                        };
                    }
                }
            },
            .edge => {
                var overlay_iter = pending.edge_states.iterator();
                while (overlay_iter.next()) |entry| {
                    if (seen.contains(entry.key_ptr.*)) continue;
                    if (filter) |f| {
                        if (!f.allows(entry.key_ptr.*)) continue;
                    }
                    if (try self.pendingEdgeFtsScore(definition, pending, entry.value_ptr.*, &matcher)) |score| {
                        merged.append(self.allocator, .{ .doc_id = entry.key_ptr.*, .score = score }) catch {
                            return DatabaseError.OutOfMemory;
                        };
                    }
                }
            },
        }

        std.mem.sort(FtsSearchResult, merged.items, {}, FtsSearchResult.lessThan);
        if (merged.items.len > limit) merged.items.len = limit;
        return merged.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Whether an entity has pending state for this index, and what it scores.
    ///
    /// The outer optional says "this transaction has written this entity", which
    /// is what decides whether the indexed result is replaced. The inner one says
    /// whether the pending state matches, so a document whose text stopped
    /// matching drops out rather than keeping its old score.
    fn pendingFtsFor(
        self: *Self,
        definition: FtsDefinition,
        pending: *TxnOverlay,
        doc_id: NodeId,
        matcher: *FtsIndex.QueryMatcher,
    ) DatabaseError!?struct { score: ?f32 } {
        switch (definition.kind) {
            .node => {
                const state = pending.node_states.get(doc_id) orelse return null;
                return .{ .score = try self.pendingNodeFtsScore(definition, pending, state, matcher) };
            },
            .edge => {
                const state = pending.edge_states.get(doc_id) orelse return null;
                return .{ .score = try self.pendingEdgeFtsScore(definition, pending, state, matcher) };
            },
        }
    }

    fn scorePendingFtsProperties(
        self: *Self,
        definition: FtsDefinition,
        pending: *const TxnOverlay,
        properties: []const node_mod.Property,
        matcher: *FtsIndex.QueryMatcher,
    ) DatabaseError!?f32 {
        const prop = findPropertyById(properties, definition.property_id) orelse return null;
        return switch (prop.value) {
            .string_val => |text| overlayFtsScore(matcher, text),
            .span_val => |sp| {
                if (pending.staged_blob_by_id.get(sp.blob_id)) |idx| {
                    const sb = pending.staged_blobs.items[idx];
                    if (!sb.is_text) return null;
                    if (@as(u64, sp.offset) + @as(u64, sp.length) > sb.data.len) return DatabaseError.InvalidArgument;
                    return overlayFtsScore(matcher, sb.data[sp.offset..][0..sp.length]);
                }
                const meta = (self.blob_store.getMeta(sp.blob_id) catch |err| return mapBlobError(err)) orelse return null;
                if (!meta.isText()) return null;
                const text = self.blob_store.materializeCommittedSpan(self.allocator, sp, false) catch |err| return mapBlobError(err);
                defer self.allocator.free(text);
                return overlayFtsScore(matcher, text);
            },
            else => null,
        };
    }

    /// What an uncommitted edge state would score, or null when it would not be
    /// in this index at all.
    fn pendingEdgeFtsScore(
        self: *Self,
        definition: FtsDefinition,
        pending: *const TxnOverlay,
        state: TxnEdgeState,
        matcher: *FtsIndex.QueryMatcher,
    ) DatabaseError!?f32 {
        if (!state.exists) return null;
        if (state.edge_type != definition.scope_id) return null;
        return self.scorePendingFtsProperties(definition, pending, state.properties, matcher);
    }

    /// What an uncommitted node state would score for a declared index, or null
    /// when it would not be in that index at all.
    fn pendingNodeFtsScore(
        self: *Self,
        definition: FtsDefinition,
        pending: *const TxnOverlay,
        state: TxnNodeState,
        matcher: *FtsIndex.QueryMatcher,
    ) DatabaseError!?f32 {
        if (!state.exists) return null;
        if (!containsSymbolId(state.labels, definition.scope_id)) return null;
        return self.scorePendingFtsProperties(definition, pending, state.properties, matcher);
    }

    /// Whether one node matches a query through the index declared for a property.
    ///
    /// Used where `@@` sits inside a larger condition and the planner could not
    /// turn the whole WHERE into an index scan. The label comes from the node
    /// itself rather than from the pattern, because by this point there is a real
    /// node in hand and its own labels are the more specific answer.
    ///
    /// Null means no index is declared for this property on any label the node
    /// carries, which the caller reports rather than reading as "did not match".
    pub fn ftsNodeMatches(
        self: *Self,
        cache: ?*executor_mod.FtsFilterCache,
        txn: ?*Transaction,
        node_id: NodeId,
        property: []const u8,
        query_text: []const u8,
        limit: u32,
    ) DatabaseError!?bool {
        const property_id = self.symbol_table.lookup(property) catch |err| return switch (err) {
            symbols_mod.SymbolError.NotFound => null,
            symbols_mod.SymbolError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };

        var node = (try self.getNodeInTxn(txn, node_id)) orelse return null;
        defer node.deinit(self.allocator);

        return self.ftsScopedMatch(txn, .node, node.labels, node_id, property_id, query_text, limit, cache);
    }

    /// The same for an edge, whose scope is its one type rather than a set of
    /// labels.
    pub fn ftsEdgeMatches(
        self: *Self,
        cache: ?*executor_mod.FtsFilterCache,
        txn: ?*Transaction,
        edge_id: EdgeId,
        property: []const u8,
        query_text: []const u8,
        limit: u32,
    ) DatabaseError!?bool {
        const property_id = self.symbol_table.lookup(property) catch |err| return switch (err) {
            symbols_mod.SymbolError.NotFound => null,
            symbols_mod.SymbolError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };

        var edge = (try self.getEdgeInTxn(txn, edge_id)) orelse return null;
        defer edge.deinit(self.allocator);

        const scopes = [_]symbols_mod.SymbolId{edge.edge_type};
        return self.ftsScopedMatch(txn, .edge, &scopes, edge_id, property_id, query_text, limit, cache);
    }

    /// Whether one entity matches through whichever of its scopes declares an
    /// index on the property.
    fn ftsScopedMatch(
        self: *Self,
        txn: ?*Transaction,
        kind: FtsEntityKind,
        scopes: []const symbols_mod.SymbolId,
        doc_id: NodeId,
        property_id: symbols_mod.SymbolId,
        query_text: []const u8,
        limit: u32,
        cache: ?*executor_mod.FtsFilterCache,
    ) DatabaseError!?bool {
        var catalog = self.ftsCatalog() orelse return null;
        for (scopes) |scope_id| {
            const definition = FtsDefinition{
                .kind = kind,
                .scope_id = scope_id,
                .property_id = property_id,
            };
            if (!(catalog.has(definition) catch |err| return mapFtsCatalogError(err))) continue;

            // Every row asks the same index the same question. Answering it once
            // is the difference between linear and quadratic in the corpus.
            if (cache) |c| {
                var key_buf: [512]u8 = undefined;
                const key = std.fmt.bufPrint(&key_buf, "{d}:{d}:{d}:{s}", .{
                    @intFromEnum(kind), scope_id, property_id, query_text,
                }) catch null;

                if (key) |k| {
                    if (c.get(k)) |ids| return ids.contains(doc_id);

                    const results = try self.ftsSearchDefinitionInTxn(txn, definition, query_text, limit);
                    defer self.freeFtsSearchResults(results);

                    var ids: std.AutoHashMapUnmanaged(u64, void) = .{};
                    errdefer ids.deinit(self.allocator);
                    for (results) |hit| {
                        ids.put(self.allocator, hit.doc_id, {}) catch return DatabaseError.OutOfMemory;
                    }
                    const found = ids.contains(doc_id);
                    c.put(k, ids) catch {
                        ids.deinit(self.allocator);
                        return found;
                    };
                    return found;
                }
            }

            const results = try self.ftsSearchDefinitionInTxn(txn, definition, query_text, limit);
            defer self.freeFtsSearchResults(results);
            for (results) |hit| {
                if (hit.doc_id == doc_id) return true;
            }
            return false;
        }
        return null;
    }

    /// Declare a full-text index on a node property.
    ///
    /// `AlreadyExists` if this index exists, or if an edge index is declared on
    /// a relationship type with the same name and the same property: the two
    /// would share storage.
    pub fn createNodeFtsIndex(self: *Self, label: []const u8, property: []const u8) DatabaseError!void {
        try self.createFtsIndex(.node, label, property, null);
    }

    pub fn createNodeFtsIndexWithOptions(
        self: *Self,
        label: []const u8,
        property: []const u8,
        options: FtsIndexOptions,
    ) DatabaseError!void {
        try self.createFtsIndex(.node, label, property, options);
    }

    pub fn dropNodeFtsIndex(self: *Self, label: []const u8, property: []const u8) DatabaseError!void {
        try self.dropFtsIndex(.node, label, property);
    }

    pub fn hasNodeFtsIndex(self: *Self, label: []const u8, property: []const u8) DatabaseError!bool {
        return self.hasFtsIndex(.node, label, property);
    }

    /// Declare a full-text index on a relationship property.
    ///
    /// `AlreadyExists` if this index exists, or if a node index is declared on
    /// a label with the same name and the same property: the two would share
    /// storage.
    pub fn createEdgeFtsIndex(self: *Self, edge_type: []const u8, property: []const u8) DatabaseError!void {
        try self.createFtsIndex(.edge, edge_type, property, null);
    }

    pub fn createEdgeFtsIndexWithOptions(
        self: *Self,
        edge_type: []const u8,
        property: []const u8,
        options: FtsIndexOptions,
    ) DatabaseError!void {
        try self.createFtsIndex(.edge, edge_type, property, options);
    }

    pub fn dropEdgeFtsIndex(self: *Self, edge_type: []const u8, property: []const u8) DatabaseError!void {
        try self.dropFtsIndex(.edge, edge_type, property);
    }

    pub fn hasEdgeFtsIndex(self: *Self, edge_type: []const u8, property: []const u8) DatabaseError!bool {
        return self.hasFtsIndex(.edge, edge_type, property);
    }

    /// Bring the declared full-text indexes in line with a change to one node.
    ///
    /// Empty old state means a create and empty new state means a delete, so every
    /// write path calls this one function rather than choosing between three.
    fn ftsReplaceNode(
        self: *Self,
        node_id: NodeId,
        old_labels: []const symbols_mod.SymbolId,
        old_properties: []const node_mod.Property,
        new_labels: []const symbols_mod.SymbolId,
        new_properties: []const node_mod.Property,
    ) DatabaseError!void {
        if (!self.fts_declared) return;
        var catalog = self.ftsCatalog() orelse return;
        var iter: FtsCatalog.DefinitionIterator = undefined;
        catalog.iterate(.node, &iter) catch |err| return mapFtsCatalogError(err);
        defer iter.deinit();
        while (iter.next() catch |err| return mapFtsCatalogError(err)) |definition| {
            const was_prop = if (containsSymbolId(old_labels, definition.scope_id))
                findPropertyById(old_properties, definition.property_id)
            else
                null;
            const now_prop = if (containsSymbolId(new_labels, definition.scope_id))
                findPropertyById(new_properties, definition.property_id)
            else
                null;
            try self.ftsReplaceProperty(
                definition,
                node_id,
                if (was_prop) |p| p.value else null,
                if (now_prop) |p| p.value else null,
            );
        }
    }

    /// The same for an edge, which is scoped by its type rather than its labels.
    fn ftsReplaceEdge(
        self: *Self,
        edge_id: EdgeId,
        old_type: symbols_mod.SymbolId,
        old_properties: []const node_mod.Property,
        new_type: symbols_mod.SymbolId,
        new_properties: []const node_mod.Property,
        had_old: bool,
        has_new: bool,
    ) DatabaseError!void {
        if (!self.fts_declared) return;
        var catalog = self.ftsCatalog() orelse return;
        var iter: FtsCatalog.DefinitionIterator = undefined;
        catalog.iterate(.edge, &iter) catch |err| return mapFtsCatalogError(err);
        defer iter.deinit();
        while (iter.next() catch |err| return mapFtsCatalogError(err)) |definition| {
            const was_prop = if (had_old and old_type == definition.scope_id)
                findPropertyById(old_properties, definition.property_id)
            else
                null;
            const now_prop = if (has_new and new_type == definition.scope_id)
                findPropertyById(new_properties, definition.property_id)
            else
                null;
            try self.ftsReplaceProperty(
                definition,
                edge_id,
                if (was_prop) |p| p.value else null,
                if (now_prop) |p| p.value else null,
            );
        }
    }

    const FtsIndexableSource = union(enum) {
        none: void,
        borrowed: []const u8,
        text_span: struct {
            span: types.Span,
            meta: blobs_mod.BlobMeta,
        },
    };

    fn classifyFtsSource(self: *Self, val_opt: ?PropertyValue) DatabaseError!FtsIndexableSource {
        const val = val_opt orelse return .none;
        return switch (val) {
            .string_val => |s| .{ .borrowed = s },
            .span_val => |sp| {
                const meta = (self.blob_store.getMeta(sp.blob_id) catch |err| return mapBlobError(err)) orelse return .none;
                if (!meta.isText()) return .none;
                return .{ .text_span = .{ .span = sp, .meta = meta } };
            },
            else => .none,
        };
    }

    fn ftsReplaceProperty(
        self: *Self,
        definition: FtsDefinition,
        doc_id: NodeId,
        was_val: ?PropertyValue,
        now_val: ?PropertyValue,
    ) DatabaseError!void {
        // Fast zero-read shortcut before touching `blob_store`: identical spans
        // (e.g. unrelated flag/property update on a node) require 0 chunk or meta reads.
        if (was_val != null and now_val != null and was_val.? == .span_val and now_val.? == .span_val) {
            if (was_val.?.span_val.eql(now_val.?.span_val)) return;
        }

        const was_src = try self.classifyFtsSource(was_val);
        const now_src = try self.classifyFtsSource(now_val);

        if (was_src == .none and now_src == .none) return;

        if (was_src == .borrowed and now_src == .borrowed) {
            if (std.mem.eql(u8, was_src.borrowed, now_src.borrowed)) return;
            var index = self.ftsIndexFor(definition);
            index.removeDocument(doc_id) catch |err| switch (err) {
                FtsError.NotFound => {},
                else => return mapFtsError(err),
            };
            _ = index.indexDocument(doc_id, now_src.borrowed) catch |err| return mapFtsError(err);
            return;
        }

        var owned_now: ?[]u8 = null;
        defer if (owned_now) |b| self.allocator.free(b);

        // Moved-span & equal-length comparison shortcut
        if (was_src == .text_span and now_src == .text_span) {
            const ws = was_src.text_span;
            const ns = now_src.text_span;
            if (ws.span.length == ns.span.length) {
                // Full-blob BLAKE3 equality shortcut (0 chunk reads!)
                if (ws.span.offset == 0 and ns.span.offset == 0 and
                    ws.meta.byte_length == ws.span.length and ns.meta.byte_length == ns.span.length and
                    std.mem.eql(u8, &ws.meta.blake3_hash, &ns.meta.blake3_hash))
                {
                    return;
                }
                const old_bytes = self.blob_store.materializeCommittedSpan(self.allocator, ws.span, false) catch |err| return mapBlobError(err);
                defer self.allocator.free(old_bytes);
                const new_bytes = self.blob_store.materializeCommittedSpan(self.allocator, ns.span, false) catch |err| return mapBlobError(err);
                if (std.mem.eql(u8, old_bytes, new_bytes)) {
                    self.allocator.free(new_bytes);
                    return;
                }
                owned_now = new_bytes;
            }
        } else if (was_src == .borrowed and now_src == .text_span) {
            if (was_src.borrowed.len == now_src.text_span.span.length) {
                const new_bytes = self.blob_store.materializeCommittedSpan(self.allocator, now_src.text_span.span, false) catch |err| return mapBlobError(err);
                if (std.mem.eql(u8, was_src.borrowed, new_bytes)) {
                    self.allocator.free(new_bytes);
                    return;
                }
                owned_now = new_bytes;
            }
        } else if (was_src == .text_span and now_src == .borrowed) {
            if (was_src.text_span.span.length == now_src.borrowed.len) {
                const old_bytes = self.blob_store.materializeCommittedSpan(self.allocator, was_src.text_span.span, false) catch |err| return mapBlobError(err);
                defer self.allocator.free(old_bytes);
                if (std.mem.eql(u8, old_bytes, now_src.borrowed)) return;
            }
        }

        var index = self.ftsIndexFor(definition);
        if (was_src != .none) {
            index.removeDocument(doc_id) catch |err| switch (err) {
                FtsError.NotFound => {},
                else => return mapFtsError(err),
            };
        }
        switch (now_src) {
            .none => {},
            .borrowed => |text| {
                _ = index.indexDocument(doc_id, text) catch |err| return mapFtsError(err);
            },
            .text_span => |ns| {
                const text = if (owned_now) |b| b else blk: {
                    const m = self.blob_store.materializeCommittedSpan(self.allocator, ns.span, false) catch |err| return mapBlobError(err);
                    owned_now = m;
                    break :blk m;
                };
                _ = index.indexDocument(doc_id, text) catch |err| return mapFtsError(err);
            },
        }
    }

    fn nodeStateMatchesPropertyIndex(
        state: TxnNodeState,
        definition: PropertyIndexDefinition,
        value: PropertyValue,
    ) bool {
        if (!state.exists or !containsSymbolId(state.labels, definition.scope_id)) return false;
        const property = findPropertyById(state.properties, definition.property_id) orelse return false;
        return propertyValueEqual(property.value, value);
    }

    fn edgeStateMatchesPropertyIndex(
        state: TxnEdgeState,
        definition: PropertyIndexDefinition,
        value: PropertyValue,
    ) bool {
        if (!state.exists or state.edge_type != definition.scope_id) return false;
        const property = findPropertyById(state.properties, definition.property_id) orelse return false;
        return propertyValueEqual(property.value, value);
    }

    pub fn findNodesByLabelProperty(
        self: *Self,
        txn: ?*Transaction,
        label: []const u8,
        property: []const u8,
        value: PropertyValue,
        limit: usize,
    ) DatabaseError![]NodeId {
        if (limit == 0) return self.allocator.alloc(NodeId, 0) catch return DatabaseError.OutOfMemory;
        const definition = try self.propertyIndexDefinition(.node, label, property, false);
        var index = &(self.property_index orelse return DatabaseError.MissingIndex);
        const candidates = index.lookup(definition, value, std.math.maxInt(usize)) catch |err| return mapPropertyIndexError(err);
        defer self.allocator.free(candidates);

        var ids: std.ArrayList(NodeId) = .empty;
        errdefer ids.deinit(self.allocator);
        var seen: std.AutoHashMapUnmanaged(NodeId, void) = .{};
        defer seen.deinit(self.allocator);

        for (candidates) |node_id| {
            var state = (try self.readVisibleNodeState(txn, node_id)) orelse continue;
            defer state.deinit(self.allocator);
            if (!nodeStateMatchesPropertyIndex(state, definition, value)) continue;
            try seen.put(self.allocator, node_id, {});
            ids.append(self.allocator, node_id) catch return DatabaseError.OutOfMemory;
        }
        if (txn) |active_txn| {
            if (self.getTxnOverlay(active_txn)) |overlay| {
                for (try self.overlayNodeCandidates(overlay, definition, value)) |node_id| {
                    const state = overlay.node_states.getPtr(node_id) orelse continue;
                    if (seen.contains(node_id) or !nodeStateMatchesPropertyIndex(state.*, definition, value)) continue;
                    try seen.put(self.allocator, node_id, {});
                    ids.append(self.allocator, node_id) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        std.mem.sort(NodeId, ids.items, {}, std.sort.asc(NodeId));
        if (ids.items.len > limit) ids.shrinkRetainingCapacity(limit);
        return ids.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    pub fn findEdgesByTypeProperty(
        self: *Self,
        txn: ?*Transaction,
        edge_type: []const u8,
        property: []const u8,
        value: PropertyValue,
        limit: usize,
    ) DatabaseError![]EdgeId {
        if (limit == 0) return self.allocator.alloc(EdgeId, 0) catch return DatabaseError.OutOfMemory;
        const definition = try self.propertyIndexDefinition(.edge, edge_type, property, false);
        var index = &(self.property_index orelse return DatabaseError.MissingIndex);
        const candidates = index.lookup(definition, value, std.math.maxInt(usize)) catch |err| return mapPropertyIndexError(err);
        defer self.allocator.free(candidates);

        var ids: std.ArrayList(EdgeId) = .empty;
        errdefer ids.deinit(self.allocator);
        var seen: std.AutoHashMapUnmanaged(EdgeId, void) = .{};
        defer seen.deinit(self.allocator);

        for (candidates) |edge_id| {
            var state = (try self.readVisibleEdgeState(txn, edge_id)) orelse continue;
            defer state.deinit(self.allocator);
            if (!edgeStateMatchesPropertyIndex(state, definition, value)) continue;
            try seen.put(self.allocator, edge_id, {});
            ids.append(self.allocator, edge_id) catch return DatabaseError.OutOfMemory;
        }
        if (txn) |active_txn| {
            if (self.getTxnOverlay(active_txn)) |overlay| {
                for (try self.overlayEdgeCandidates(overlay, definition, value)) |edge_id| {
                    const state = overlay.edge_states.getPtr(edge_id) orelse continue;
                    if (seen.contains(edge_id) or !edgeStateMatchesPropertyIndex(state.*, definition, value)) continue;
                    try seen.put(self.allocator, edge_id, {});
                    ids.append(self.allocator, edge_id) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        std.mem.sort(EdgeId, ids.items, {}, std.sort.asc(EdgeId));
        if (ids.items.len > limit) ids.shrinkRetainingCapacity(limit);
        return ids.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Rebuild the HNSW index from persisted vectors
    fn rebuildHnswIndex(self: *Self, vs: *VectorStorage, hnsw: *HnswIndex) DatabaseError!void {
        const entries = vs.getAllEntries(self.allocator) catch |err| return mapVectorStorageError(err);
        defer if (entries.len > 0) self.allocator.free(entries);

        // Legacy databases may contain append-only replacement records. Later
        // records are authoritative, and superseded slots can be reclaimed.
        var latest = std.AutoHashMap(u64, VectorLocation).init(self.allocator);
        defer latest.deinit();
        for (entries) |entry| {
            if (latest.get(entry.id)) |old_location| {
                if (!self.read_only) {
                    vs.delete(old_location, entry.id) catch |err| return mapVectorStorageError(err);
                }
            }
            latest.put(entry.id, entry.location) catch return DatabaseError.OutOfMemory;
        }

        var iter = latest.iterator();
        while (iter.next()) |entry| {
            const vector_id = entry.key_ptr.*;
            const location = entry.value_ptr.*;
            if (!(try self.nodeExists(vector_id))) {
                if (!self.read_only) {
                    vs.delete(location, vector_id) catch |err| return mapVectorStorageError(err);
                }
                continue;
            }

            const vector = vs.getByLocation(location) catch |err| return mapVectorStorageError(err);
            defer vs.free(vector);
            if (!self.read_only) {
                vs.ensureSq8Stored(vector_id, vector) catch |err| return mapVectorStorageError(err);
            }
            hnsw.insertStored(vector_id, location, vector) catch |err| return mapHnswError(err);
        }
    }

    // ========================================================================
    // Statistics
    // ========================================================================

    /// Get the number of nodes in the database
    /// Whether this database file was built with a vector index.
    ///
    /// This reads the file header rather than the handle's config, because a
    /// handle opened without `enable_vector` still describes a file that has
    /// one. Reporting the config would say "disabled" for every database that
    /// was not explicitly opened for vector use.
    pub fn hasPersistedVectorIndex(self: *const Self) bool {
        return self.page_manager.getHeader().vector_segment_page != NULL_PAGE;
    }

    /// Whether this database file was built with full-text search.
    ///
    /// The dictionary and length trees are created for every database, so they
    /// cannot tell us anything. The reverse tree is the one built only when
    /// full-text search is enabled, which makes its root the honest marker.
    pub fn hasPersistedFtsIndex(self: *const Self) bool {
        return self.page_manager.getHeader().getTreeRoot(.fts_reverse) != NULL_PAGE;
    }

    pub fn nodeCount(self: *Self) u64 {
        var iter = self.node_tree.range(null, null) catch return 0;
        defer iter.deinit();

        var count: u64 = 0;
        while (true) {
            const entry = iter.next() catch break;
            if (entry == null) break;
            count += 1;
        }

        return count;
    }

    /// Get the number of edges in the database
    pub fn edgeCount(self: *Self) u64 {
        var iter = self.edge_tree.range(null, null) catch return 0;
        defer iter.deinit();

        var count: u64 = 0;
        while (true) {
            const entry = iter.next() catch break;
            if (entry) |e| {
                if (e.key.len >= 11 and e.key[8] == 0) {
                    count += 1;
                }
            } else {
                break;
            }
        }

        return count;
    }

    /// Get database file path
    pub fn getPath(self: *const Self) []const u8 {
        return self.path;
    }

    /// Check if database is read-only
    pub fn isReadOnly(self: *const Self) bool {
        return self.read_only;
    }

    // ========================================================================
    // Graph Operations - Nodes
    // ========================================================================

    /// Translate node-store errors into the user-facing DatabaseError set.
    /// Reserved for call sites that want the `BufferTooSmall → ValueTooLarge`
    /// translation; internal recovery paths may still use `catch {}`.
    fn mapNodeStoreError(err: node_mod.NodeError) DatabaseError {
        return switch (err) {
            node_mod.NodeError.NotFound => DatabaseError.NotFound,
            node_mod.NodeError.AlreadyExists => DatabaseError.AlreadyExists,
            node_mod.NodeError.OutOfMemory => DatabaseError.OutOfMemory,
            node_mod.NodeError.BufferPoolFull => DatabaseError.BufferPoolFull,
            node_mod.NodeError.BufferTooSmall => DatabaseError.ValueTooLarge,
            else => DatabaseError.IoError,
        };
    }

    fn mapEdgeStoreError(err: edge_mod.EdgeError) DatabaseError {
        return switch (err) {
            edge_mod.EdgeError.NotFound => DatabaseError.NotFound,
            edge_mod.EdgeError.AlreadyExists => DatabaseError.AlreadyExists,
            edge_mod.EdgeError.OutOfMemory => DatabaseError.OutOfMemory,
            edge_mod.EdgeError.BufferTooSmall => DatabaseError.ValueTooLarge,
            else => DatabaseError.IoError,
        };
    }

    fn mapStreamError(self: *Self, err: stream_store_mod.StreamError) DatabaseError {
        _ = self;
        return switch (err) {
            stream_store_mod.StreamError.InvalidName,
            stream_store_mod.StreamError.ReservedName,
            stream_store_mod.StreamError.InvalidKind,
            stream_store_mod.StreamError.InvalidConsumer,
            stream_store_mod.StreamError.InvalidRecord,
            => DatabaseError.InvalidArgument,
            stream_store_mod.StreamError.OutOfMemory => DatabaseError.OutOfMemory,
            stream_store_mod.StreamError.ValueTooLarge => DatabaseError.ValueTooLarge,
            stream_store_mod.StreamError.IoError => DatabaseError.IoError,
        };
    }

    fn mapVectorStorageError(err: VectorStorageError) DatabaseError {
        return switch (err) {
            VectorStorageError.DimensionMismatch,
            VectorStorageError.InvalidDimensions,
            VectorStorageError.VectorTooLarge,
            => DatabaseError.InvalidArgument,
            VectorStorageError.OutOfMemory => DatabaseError.OutOfMemory,
            VectorStorageError.StorageFull => DatabaseError.BufferPoolFull,
            VectorStorageError.Corruption => DatabaseError.InvalidDatabase,
            else => DatabaseError.IoError,
        };
    }

    fn mapHnswError(err: HnswError) DatabaseError {
        return switch (err) {
            HnswError.DimensionMismatch => DatabaseError.InvalidArgument,
            HnswError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
    }

    /// Refuse a vector this database cannot store or search with:
    /// `MissingIndex` when it was created without a vector index (it used to
    /// be `IoError`, which read like a disk fault), `InvalidArgument` for the
    /// wrong dimensions or a NaN or infinite component.
    fn validateVectorValue(self: *Self, vector: []const f32) DatabaseError!void {
        const vs = self.vector_storage orelse return DatabaseError.MissingIndex;
        if (!types.isValidVectorDimensions(vector.len)) return DatabaseError.InvalidArgument;
        if (vector.len != vs.dimensions) return DatabaseError.InvalidArgument;
        // A NaN or infinite component makes every distance to it NaN or
        // infinite, which breaks the ordering the index search relies on.
        for (vector) |component| {
            if (!std.math.isFinite(component)) return DatabaseError.InvalidArgument;
        }
    }

    fn stageStreamAppend(
        self: *Self,
        overlay: *TxnOverlay,
        stream: []const u8,
        kind: []const u8,
        payload: PropertyValue,
        user_publish: bool,
    ) DatabaseError!u64 {
        if (user_publish) {
            stream_store_mod.validateUserStreamName(stream) catch |err| return self.mapStreamError(err);
        } else {
            stream_store_mod.validateStreamNameForRead(stream) catch |err| return self.mapStreamError(err);
        }
        stream_store_mod.validateKind(kind) catch |err| return self.mapStreamError(err);
        const trees = try self.streamTreesForWrite();
        stream_store_mod.validateAppendFits(trees, stream, kind, payload) catch |err| return self.mapStreamError(err);

        const sequence = try self.nextStreamSequence(overlay, stream);
        const stream_copy = self.allocator.dupe(u8, stream) catch return DatabaseError.OutOfMemory;
        errdefer self.allocator.free(stream_copy);
        const kind_copy = self.allocator.dupe(u8, kind) catch return DatabaseError.OutOfMemory;
        errdefer self.allocator.free(kind_copy);
        const payload_copy = payload.clone(self.allocator) catch return DatabaseError.OutOfMemory;
        errdefer {
            var owned = payload_copy;
            owned.deinit(self.allocator);
        }

        // Reserve both slots first so the append and its sequence are
        // recorded together or not at all.
        overlay.stream_appends.ensureUnusedCapacity(self.allocator, 1) catch return DatabaseError.OutOfMemory;
        overlay.stream_last_sequences.ensureUnusedCapacity(self.allocator, 1) catch return DatabaseError.OutOfMemory;
        overlay.stream_appends.appendAssumeCapacity(.{
            .stream = stream_copy,
            .kind = kind_copy,
            .payload = payload_copy,
            .sequence = sequence,
        });
        noteStreamSequence(overlay, stream_copy, sequence);
        overlay.markDirty();
        return sequence;
    }

    /// The sequence the next append to `stream` in this transaction gets.
    ///
    /// Only one write transaction runs at a time and only its commit moves a
    /// stream's committed last sequence, so the committed value read for the
    /// first append to a stream stays current for the rest of the
    /// transaction; later appends continue from the overlay's own record.
    fn nextStreamSequence(self: *Self, overlay: *const TxnOverlay, stream: []const u8) DatabaseError!u64 {
        const last = overlay.stream_last_sequences.get(stream) orelse blk: {
            const trees = try self.streamTreesForWrite();
            break :blk stream_store_mod.getLastSequence(
                trees,
                self.allocator,
                stream,
            ) catch |err| return self.mapStreamError(err);
        };

        if (last == std.math.maxInt(u64)) return DatabaseError.ValueTooLarge;
        return last + 1;
    }

    /// Record `sequence` as staged for `owned_stream`, whose bytes must live
    /// as long as the overlay. The caller reserves capacity first.
    fn noteStreamSequence(overlay: *TxnOverlay, owned_stream: []const u8, sequence: u64) void {
        const entry = overlay.stream_last_sequences.getOrPutAssumeCapacity(owned_stream);
        if (!entry.found_existing or sequence > entry.value_ptr.*) {
            entry.value_ptr.* = sequence;
        }
    }

    fn assignStreamSequences(self: *Self, overlay: *TxnOverlay) DatabaseError!void {
        if (overlay.changefeed.count() > 0) {
            const trees = try self.streamTreesForWrite();
            const last = changefeed_mod.lastSequence(trees) catch |err| return mapChangefeedError(err);
            if (last > std.math.maxInt(u64) - @as(u64, overlay.changefeed.count())) return DatabaseError.ValueTooLarge;
            overlay.changefeed.first_sequence = last + 1;
        }
        for (overlay.stream_appends.items) |*append| {
            if (append.sequence != null) continue;

            const sequence = try self.nextStreamSequence(overlay, append.stream);
            overlay.stream_last_sequences.ensureUnusedCapacity(self.allocator, 1) catch return DatabaseError.OutOfMemory;
            append.sequence = sequence;
            noteStreamSequence(overlay, append.stream, sequence);
        }
    }

    pub fn publishStreamGetSequence(
        self: *Self,
        txn: *Transaction,
        stream: []const u8,
        kind: ?[]const u8,
        payload: PropertyValue,
    ) DatabaseError!u64 {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (!txn.isActive()) return DatabaseError.TransactionNotActive;
        if (txn.mode == .read_only) return DatabaseError.TransactionReadOnly;
        const overlay = self.getTxnOverlay(txn) orelse return DatabaseError.TransactionNotActive;
        try self.ensureStreamTreesForWrite();
        return self.stageStreamAppend(
            overlay,
            stream,
            kind orelse stream_store_mod.default_kind,
            payload,
            true,
        );
    }

    pub fn publishStream(
        self: *Self,
        txn: *Transaction,
        stream: []const u8,
        kind: ?[]const u8,
        payload: PropertyValue,
    ) DatabaseError!void {
        _ = try self.publishStreamGetSequence(txn, stream, kind, payload);
    }

    pub fn setStreamOffset(
        self: *Self,
        txn: *Transaction,
        stream: []const u8,
        consumer: []const u8,
        sequence: u64,
    ) DatabaseError!void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (!txn.isActive()) return DatabaseError.TransactionNotActive;
        if (txn.mode == .read_only) return DatabaseError.TransactionReadOnly;
        stream_store_mod.validateStreamNameForRead(stream) catch |err| return self.mapStreamError(err);
        stream_store_mod.validateConsumer(consumer) catch |err| return self.mapStreamError(err);
        const overlay = self.getTxnOverlay(txn) orelse return DatabaseError.TransactionNotActive;
        try self.ensureStreamTreesForWrite();

        const stream_copy = self.allocator.dupe(u8, stream) catch return DatabaseError.OutOfMemory;
        errdefer self.allocator.free(stream_copy);
        const consumer_copy = self.allocator.dupe(u8, consumer) catch return DatabaseError.OutOfMemory;
        errdefer self.allocator.free(consumer_copy);

        overlay.stream_offsets.append(self.allocator, .{
            .stream = stream_copy,
            .consumer = consumer_copy,
            .sequence = sequence,
        }) catch return DatabaseError.OutOfMemory;
        overlay.markDirty();
    }

    pub fn trimStream(
        self: *Self,
        txn: *Transaction,
        stream: []const u8,
        through_sequence: u64,
    ) DatabaseError!void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (!txn.isActive()) return DatabaseError.TransactionNotActive;
        if (txn.mode == .read_only) return DatabaseError.TransactionReadOnly;
        stream_store_mod.validateStreamNameForRead(stream) catch |err| return self.mapStreamError(err);
        const overlay = self.getTxnOverlay(txn) orelse return DatabaseError.TransactionNotActive;
        try self.ensureStreamTreesForWrite();

        const stream_copy = self.allocator.dupe(u8, stream) catch return DatabaseError.OutOfMemory;
        errdefer self.allocator.free(stream_copy);
        overlay.stream_trims.append(self.allocator, .{
            .stream = stream_copy,
            .through_sequence = through_sequence,
        }) catch return DatabaseError.OutOfMemory;
        overlay.markDirty();
    }

    pub fn getStreamOffset(
        self: *Self,
        stream: []const u8,
        consumer: []const u8,
    ) DatabaseError!?u64 {
        return stream_store_mod.getOffset(
            self.streamTrees(),
            self.allocator,
            stream,
            consumer,
        ) catch |err| return self.mapStreamError(err);
    }

    pub fn getStreamLastSequence(
        self: *Self,
        stream: []const u8,
    ) DatabaseError!u64 {
        const trees = self.streamTrees() orelse {
            stream_store_mod.validateStreamNameForRead(stream) catch |err| return self.mapStreamError(err);
            return 0;
        };
        return stream_store_mod.getLastSequence(
            trees,
            self.allocator,
            stream,
        ) catch |err| return self.mapStreamError(err);
    }

    fn readStreamOnce(
        self: *Self,
        stream: []const u8,
        after_sequence: u64,
        limit: usize,
    ) DatabaseError!StreamBatch {
        if (std.mem.eql(u8, stream, stream_store_mod.changes_stream)) {
            return self.readChangesOnce(after_sequence, limit);
        }
        return stream_store_mod.read(
            self.streamTrees(),
            self.allocator,
            stream,
            after_sequence,
            limit,
        ) catch |err| return self.mapStreamError(err);
    }

    pub fn readStream(
        self: *Self,
        stream: []const u8,
        after_sequence: u64,
        limit: usize,
        timeout_ms: u64,
    ) DatabaseError!StreamBatch {
        if (limit == 0) return DatabaseError.InvalidArgument;

        var batch = try self.readStreamOnce(stream, after_sequence, limit);
        if (batch.records.len > 0 or timeout_ms == 0) return batch;
        batch.deinit();

        const timeout_ns: i128 = @as(i128, @intCast(timeout_ms)) * std.time.ns_per_ms;
        const start_ns = @import("compat").nanoTimestamp();

        self.stream_mutex.lock();
        var observed_epoch = self.stream_epoch;
        self.stream_mutex.unlock();

        while (true) {
            const elapsed = @import("compat").nanoTimestamp() - start_ns;
            if (elapsed >= timeout_ns) {
                return try self.readStreamOnce(stream, after_sequence, limit);
            }
            const remaining_ns: u64 = @intCast(timeout_ns - elapsed);

            self.stream_mutex.lock();
            if (self.stream_epoch == observed_epoch) {
                self.stream_cond.timedWait(&self.stream_mutex, remaining_ns) catch {};
            }
            observed_epoch = self.stream_epoch;
            self.stream_mutex.unlock();

            batch = try self.readStreamOnce(stream, after_sequence, limit);
            if (batch.records.len > 0) return batch;
            batch.deinit();
        }
    }

    pub fn readChanges(self: *Self, after_sequence: u64, limit: usize, timeout_ms: u64) DatabaseError!StreamBatch {
        return self.readStream(stream_store_mod.changes_stream, after_sequence, limit, timeout_ms);
    }

    // -----------------------------------------------------------------------
    // The changefeed: reading, retention, status
    // -----------------------------------------------------------------------

    fn mapChangefeedError(err: changefeed_mod.Error) DatabaseError {
        return switch (err) {
            changefeed_mod.Error.OutOfMemory => DatabaseError.OutOfMemory,
            changefeed_mod.Error.ValueTooLarge => DatabaseError.ValueTooLarge,
            changefeed_mod.Error.InvalidRecord => DatabaseError.InvalidDatabase,
            changefeed_mod.Error.IoError => DatabaseError.IoError,
        };
    }

    fn resolveSymbolForChangefeed(context: *anyopaque, id: u16) changefeed_mod.Error![]const u8 {
        const self: *Self = @ptrCast(@alignCast(context));
        return self.symbol_table.resolve(id) catch |err| switch (err) {
            error.OutOfMemory => changefeed_mod.Error.OutOfMemory,
            else => changefeed_mod.Error.InvalidRecord,
        };
    }

    fn freeSymbolForChangefeed(context: *anyopaque, name: []const u8) void {
        const self: *Self = @ptrCast(@alignCast(context));
        self.allocator.free(name);
    }

    fn resolveBorrowedSymbolForChangefeed(context: *anyopaque, id: u16) changefeed_mod.Error![]const u8 {
        const self: *Self = @ptrCast(@alignCast(context));
        if (self.symbol_table.resolveBorrowed(id) catch return changefeed_mod.Error.InvalidRecord) |borrowed| {
            return borrowed;
        }
        return changefeed_mod.Error.InvalidRecord;
    }

    fn noopFreeSymbolForChangefeed(_: *anyopaque, _: []const u8) void {}

    fn borrowedChangefeedResolver(self: *Self) changefeed_mod.Resolver {
        return .{
            .context = self,
            .resolve = resolveBorrowedSymbolForChangefeed,
            .free = noopFreeSymbolForChangefeed,
        };
    }

    fn logChangefeedBatch(
        self: *Self,
        logger: *TxnManager.BatchLogger,
        batch: *const changefeed_mod.Batch,
    ) DatabaseError!void {
        const count = batch.count();
        if (count == 0) return;
        const resolver = if (self.symbol_table.cache_complete)
            self.borrowedChangefeedResolver()
        else
            self.changefeedResolver();
        var names: changefeed_mod.SymbolNames = .{};
        defer names.deinit(self.allocator);
        var symbol_bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer symbol_bytes.deinit(self.allocator);
        var out: std.ArrayListUnmanaged(u8) = .empty;
        defer out.deinit(self.allocator);

        var from: usize = 0;
        while (from < count) {
            var to = from + 1;
            var bytes: usize = batch.event(from).len;
            while (to < count) : (to += 1) {
                const next = batch.event(to).len;
                if (bytes + next > changefeed_mod.LOG_CHUNK_BYTES) break;
                bytes += next;
            }
            const payload = changefeed_mod.encodeLogRecordInto(
                self.allocator,
                batch,
                from,
                to,
                resolver,
                &names,
                &symbol_bytes,
                &out,
            ) catch |err| return mapChangefeedError(err);
            _ = logger.logOperation(.insert, payload) catch |err| return mapTxnError(err);
            from = to;
        }
    }

    fn changefeedResolver(self: *Self) changefeed_mod.Resolver {
        return .{
            .context = self,
            .resolve = resolveSymbolForChangefeed,
            .free = freeSymbolForChangefeed,
        };
    }

    fn readChangesOnce(self: *Self, after_sequence: u64, limit: usize) DatabaseError!StreamBatch {
        if (self.changefeed_retention == .off) return DatabaseError.ChangefeedOff;
        const trees = self.streamTrees() orelse return .{
            .allocator = self.allocator,
            .records = self.allocator.alloc(stream_store_mod.Record, 0) catch return DatabaseError.OutOfMemory,
        };
        const from = changefeed_mod.readStart(trees, after_sequence) catch |err| return switch (err) {
            error.Trimmed => DatabaseError.ChangesTrimmed,
            else => |e| mapChangefeedError(e),
        };
        if (from == std.math.maxInt(u64) and after_sequence == std.math.maxInt(u64)) {
            return .{
                .allocator = self.allocator,
                .records = self.allocator.alloc(stream_store_mod.Record, 0) catch return DatabaseError.OutOfMemory,
            };
        }
        return changefeed_mod.read(trees, self.allocator, from, limit, self.changefeedResolver()) catch |err| mapChangefeedError(err);
    }

    /// Log a transaction's changefeed events, a frame's worth per record.
    /// Each record carries the names of the symbols its events use, because
    /// the symbol table is not logged: after a crash, replay interns the
    /// names again and may give them other ids.
    fn logChangefeed(self: *Self, txn: *Transaction, batch: *const changefeed_mod.Batch) DatabaseError!void {
        const count = batch.count();
        if (count == 0) return;
        const tm = &(self.txn_manager orelse return DatabaseError.TransactionsNotEnabled);
        var from: usize = 0;
        while (from < count) {
            var to = from + 1;
            var bytes: usize = batch.event(from).len;
            while (to < count) : (to += 1) {
                const next = batch.event(to).len;
                if (bytes + next > changefeed_mod.LOG_CHUNK_BYTES) break;
                bytes += next;
            }
            const payload = changefeed_mod.encodeLogRecord(self.allocator, batch, from, to, self.changefeedResolver()) catch |err| return mapChangefeedError(err);
            defer self.allocator.free(payload);
            _ = tm.logOperation(txn, .insert, payload) catch |err| return mapTxnError(err);
            from = to;
        }
    }

    /// Events a checkpoint's retention pass may drop beyond those committed
    /// since the last pass, so a backlog (a stricter policy, a feed turned
    /// off) is worked off over several checkpoints instead of stalling one.
    const changefeed_trim_slack: u64 = 4096;

    /// Drop the events the retention policy no longer keeps, at most
    /// `max_events` of them. The deletes are not logged: the floor, written
    /// first and flushed with them, keeps replay from bringing them back.
    fn applyChangefeedRetention(self: *Self, max_events: u64) DatabaseError!changefeed_mod.TrimResult {
        if (self.read_only or self.failed) return .{};
        const trees = self.streamTrees() orelse return .{};
        const target = changefeed_mod.retentionTarget(
            trees,
            self.allocator,
            self.changefeed_retention,
            @intCast(@max(0, @import("compat").milliTimestamp())),
            max_events,
        ) catch |err| return mapChangefeedError(err);
        const result = changefeed_mod.trimBelow(trees, self.allocator, target, max_events) catch |err| return mapChangefeedError(err);
        if (result.done) self.changefeed_appended_since_trim = 0;
        return result;
    }

    /// Without a log there are no checkpoints, and retention acts at the
    /// flushes instead, which is where a checkpoint would have written the
    /// same pages: `sync`, close, and the flush after a commit once the
    /// cache is half dirty. The events dropped go to the file in the same
    /// flush as the floor, so a crash keeps both or neither.
    fn applyChangefeedRetentionWithoutLog(self: *Self) DatabaseError!void {
        if (self.wal != null) return;
        if (self.changefeed_retention == .keep_all) return;
        // A writer between its statements: its staged events are not in
        // the trees yet, and trimming may wait for its commit.
        if (self.active_writer_txn_id != null) return;
        _ = try self.applyChangefeedRetention(changefeed_trim_slack + self.changefeed_appended_since_trim);
    }

    /// Apply the retention policy in full now, rather than a bounded part
    /// of it at each checkpoint, and make the result durable. Returns the
    /// number of events dropped. Fails with `TransactionConflict` while a
    /// write transaction is open.
    pub fn trimChangefeed(self: *Self) DatabaseError!u64 {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (self.failed) return DatabaseError.IoError;
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;
        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        const result = try self.applyChangefeedRetention(std.math.maxInt(u64));
        if (result.removed > 0) try self.sync();
        return result.removed;
    }

    /// Persist changefeed transaction tracking with no active writer. Callers
    /// sharing the database across threads must provide exclusive access.
    /// An older retained floor may remain uncertified after enrollment.
    pub fn enableChangeTransactions(self: *Self) DatabaseError!void {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (self.failed) return DatabaseError.IoError;
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;
        if (self.changefeed_retention == .off) return DatabaseError.ChangefeedOff;
        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        const trees = try self.streamTreesForWrite();
        changefeed_mod.enableTransactionReads(trees) catch |err| return mapChangefeedError(err);
        try self.sync();
        self.page_manager.sync() catch return DatabaseError.IoError;
    }

    /// Return one complete committed changefeed transaction. Callers sharing
    /// the database across threads must prevent concurrent mutations. The
    /// caller owns the batch and resumes with its last sequence after
    /// processing it.
    pub fn readChangeTransaction(
        self: *Self,
        after: ?u64,
        max_events: usize,
    ) (DatabaseError || changefeed_mod.TransactionReadError)!?StreamBatch {
        if (self.failed) return DatabaseError.IoError;
        if (self.changefeed_retention == .off) return DatabaseError.ChangefeedOff;
        const trees = self.streamTrees() orelse return error.TrackingUnavailable;
        return changefeed_mod.readTransaction(trees, self.allocator, after, max_events, self.changefeedResolver()) catch |err| switch (err) {
            error.TrackingUnavailable, error.HistoryGap, error.InvalidPosition, error.BatchTooLarge => |domain| domain,
            else => |storage_error| mapChangefeedError(storage_error),
        };
    }

    pub const ChangefeedStatus = struct {
        retention: changefeed_mod.Retention,
        /// The oldest event held, or null when none is.
        oldest_sequence: ?u64,
        /// The last sequence handed out, 0 if none ever was.
        last_sequence: u64,
    };

    pub fn changefeedStatus(self: *Self) DatabaseError!ChangefeedStatus {
        const trees = self.streamTrees() orelse return .{
            .retention = self.changefeed_retention,
            .oldest_sequence = null,
            .last_sequence = 0,
        };
        return .{
            .retention = self.changefeed_retention,
            .oldest_sequence = changefeed_mod.oldestSequence(trees, self.allocator) catch |err| return mapChangefeedError(err),
            .last_sequence = changefeed_mod.lastSequence(trees) catch |err| return mapChangefeedError(err),
        };
    }

    /// How many events the changefeed holds and the bytes their keys and
    /// values take. Walks every event.
    pub fn changefeedSize(self: *Self) DatabaseError!changefeed_mod.Size {
        const trees = self.streamTrees() orelse return .{};
        return changefeed_mod.size(trees, self.allocator) catch |err| mapChangefeedError(err);
    }

    /// Settle the retention policy at open: an explicit one replaces the
    /// file's, the environment supplies one for a new file, and otherwise
    /// the file's stands. A change is synced to the file at once, so it
    /// cannot be half there after a crash.
    fn openChangefeedRetention(self: *Self, options: OpenOptions, is_new: bool) DatabaseError!void {
        const stored: ?changefeed_mod.Retention = if (self.streamTrees()) |trees|
            changefeed_mod.storedRetention(trees) catch |err| return mapChangefeedError(err)
        else
            null;
        const current = stored orelse changefeed_mod.Retention.keep_all;
        self.changefeed_retention = current;
        if (options.read_only) return;

        var wanted = options.config.changefeed_retention;
        if (wanted == null and is_new) {
            if (std.c.getenv("LATTICE_CHANGEFEED_RETENTION")) |value| {
                wanted = changefeed_mod.Retention.parse(std.mem.span(value));
            }
        }
        const new = wanted orelse return;
        if (new.eql(current) and (stored != null or new == .keep_all)) return;

        const trees = try self.streamTreesForWrite();
        changefeed_mod.storeRetention(trees, current, new) catch |err| return mapChangefeedError(err);
        self.changefeed_retention = new;
        try self.sync();
        self.page_manager.sync() catch return DatabaseError.IoError;
    }

    pub fn propertyValueEqual(a: PropertyValue, b: PropertyValue) bool {
        return switch (a) {
            .null_val => b == .null_val,
            .bool_val => |v| b == .bool_val and b.bool_val == v,
            .int_val => |v| b == .int_val and b.int_val == v,
            .float_val => |v| b == .float_val and b.float_val == v,
            .string_val => |v| b == .string_val and std.mem.eql(u8, b.string_val, v),
            .bytes_val => |v| b == .bytes_val and std.mem.eql(u8, b.bytes_val, v),
            .vector_val => |v| b == .vector_val and std.mem.eql(f32, b.vector_val, v),
            .list_val => |list| blk: {
                if (b != .list_val or b.list_val.len != list.len) break :blk false;
                for (list, b.list_val) |lhs, rhs| {
                    if (!propertyValueEqual(lhs, rhs)) break :blk false;
                }
                break :blk true;
            },
            .map_val => |map| blk: {
                if (b != .map_val or b.map_val.len != map.len) break :blk false;
                for (map, b.map_val) |lhs, rhs| {
                    if (!std.mem.eql(u8, lhs.key, rhs.key)) break :blk false;
                    if (!propertyValueEqual(lhs.value, rhs.value)) break :blk false;
                }
                break :blk true;
            },
            .span_val => |sp| b == .span_val and sp.eql(b.span_val),
        };
    }

    fn idValue(id: u64) PropertyValue {
        return .{ .int_val = @intCast(id) };
    }

    fn propertyValueTypeName(value: PropertyValue) []const u8 {
        return switch (value) {
            .null_val => "null",
            .bool_val => "bool",
            .int_val => "int",
            .float_val => "float",
            .string_val => "string",
            .bytes_val => "bytes",
            .vector_val => "vector",
            .list_val => "list",
            .map_val => "map",
            .span_val => "span",
        };
    }

    fn intValueFromSize(size: usize) PropertyValue {
        const capped: u64 = @min(@as(u64, size), @as(u64, std.math.maxInt(i64)));
        return .{ .int_val = @intCast(capped) };
    }

    fn summarizedChangefeedValue(
        value: PropertyValue,
        entries: *[3]PropertyValue.MapEntry,
    ) PropertyValue {
        entries.* = .{
            .{ .key = "__lattice_value_omitted", .value = .{ .bool_val = true } },
            .{ .key = "type", .value = .{ .string_val = propertyValueTypeName(value) } },
            .{ .key = "encoded_bytes", .value = intValueFromSize(wal_payload.propertyValueSize(value)) },
        };
        return .{ .map_val = entries[0..] };
    }

    fn streamAppendPayloadFits(kind: []const u8, payload: PropertyValue) bool {
        const payload_len = stream_payload_mod.encodedSize(payload);
        if (payload_len > std.math.maxInt(u32)) return false;

        const record_prefix = std.math.add(usize, 1 + kind.len, 4) catch return false;
        const record_value_len = std.math.add(usize, record_prefix, payload_len) catch return false;
        if (record_value_len > btree_mod.MAX_VALUE_SIZE) return false;

        const wal_prefix = std.math.add(usize, 1 + 1 + stream_store_mod.changes_stream.len + 8 + 1 + kind.len, 4) catch return false;
        const wal_payload_len = std.math.add(usize, wal_prefix, payload_len) catch return false;
        return wal_payload_len <= wal_mod.MAX_LOGICAL_RECORD_PAYLOAD_SIZE;
    }

    fn changePayloadFits(kind: []const u8, entries: []const PropertyValue.MapEntry) bool {
        return streamAppendPayloadFits(kind, .{ .map_val = entries });
    }

    /// The old and new values a property event records: the values
    /// themselves, or in place of one too large for the record a short
    /// summary map (`__lattice_value_omitted`, `type`, `encoded_bytes`),
    /// chosen exactly as the changefeed has always chosen it, by the size of
    /// the record 0.16.0 wrote. `entries` and the summary arrays hold what
    /// the returned values point into.
    fn fitPropertyChangePayload(
        kind: []const u8,
        entries: *[6]PropertyValue.MapEntry,
        old_summary_entries: *[3]PropertyValue.MapEntry,
        new_summary_entries: *[3]PropertyValue.MapEntry,
        old_value: ?PropertyValue,
        new_value: ?PropertyValue,
    ) DatabaseError!void {
        entries[4].value = old_value orelse .{ .null_val = {} };
        entries[5].value = new_value orelse .{ .null_val = {} };
        if (changePayloadFits(kind, entries[0..])) return;

        if (old_value) |value| {
            entries[4].value = summarizedChangefeedValue(value, old_summary_entries);
            if (changePayloadFits(kind, entries[0..])) return;
        }
        if (new_value) |value| {
            entries[5].value = summarizedChangefeedValue(value, new_summary_entries);
            if (changePayloadFits(kind, entries[0..])) return;
        }
        return DatabaseError.ValueTooLarge;
    }

    /// Values this small leave the record far below every size limit, so
    /// they are recorded as they are without working out the record's size.
    const changefeed_inline_value_limit: usize = 1 << 20;

    fn stageChangefeedEvent(
        self: *Self,
        overlay: *TxnOverlay,
        event: changefeed_mod.Event,
        commit_ms: u64,
    ) DatabaseError!void {
        overlay.changefeed.append(self.allocator, event, commit_ms) catch |err| return mapChangefeedError(err);
    }

    fn stageChangefeedProperty(
        self: *Self,
        overlay: *TxnOverlay,
        op: changefeed_mod.Op,
        id: u64,
        key_id: symbols_mod.SymbolId,
        old_value: ?PropertyValue,
        new_value: ?PropertyValue,
        commit_ms: u64,
    ) DatabaseError!void {
        const null_value = PropertyValue{ .null_val = {} };
        var old_recorded = old_value orelse null_value;
        var new_recorded = new_value orelse null_value;
        const old_size = wal_payload.propertyValueSize(old_recorded);
        const new_size = wal_payload.propertyValueSize(new_recorded);

        var entries: [6]PropertyValue.MapEntry = undefined;
        var old_summary: [3]PropertyValue.MapEntry = undefined;
        var new_summary: [3]PropertyValue.MapEntry = undefined;
        var key_name: ?[]const u8 = null;
        defer if (key_name) |name| self.allocator.free(name);
        var old_len = old_size;
        var new_len = new_size;
        if (old_size > changefeed_inline_value_limit or new_size > changefeed_inline_value_limit) {
            key_name = self.symbol_table.resolve(key_id) catch return DatabaseError.IoError;
            const entity: []const u8 = if (op.isEdge()) "edge" else "node";
            entries = .{
                .{ .key = "entity", .value = .{ .string_val = entity } },
                .{ .key = "op", .value = .{ .string_val = if (op == .node_property_set or op == .edge_property_set) "property_set" else "property_remove" } },
                .{ .key = if (op.isEdge()) "edge_id" else "node_id", .value = idValue(id) },
                .{ .key = "key", .value = .{ .string_val = key_name.? } },
                .{ .key = "old_value", .value = null_value },
                .{ .key = "new_value", .value = null_value },
            };
            try fitPropertyChangePayload(op.kind(), &entries, &old_summary, &new_summary, old_value, new_value);
            old_recorded = entries[4].value;
            new_recorded = entries[5].value;
            old_len = wal_payload.propertyValueSize(old_recorded);
            new_len = wal_payload.propertyValueSize(new_recorded);
        }

        var stack_buf: [256]u8 = undefined;
        const buf: []u8 = if (old_len + new_len <= stack_buf.len)
            stack_buf[0 .. old_len + new_len]
        else blk: {
            const scratch = &self.changefeed_scratch;
            scratch.resize(self.allocator, old_len + new_len) catch return DatabaseError.OutOfMemory;
            break :blk scratch.items;
        };
        _ = wal_payload.serializePropertyValueToBuf(buf[0..old_len], old_recorded) catch return DatabaseError.IoError;
        _ = wal_payload.serializePropertyValueToBuf(buf[old_len..], new_recorded) catch return DatabaseError.IoError;
        try self.stageChangefeedEvent(overlay, .{
            .op = op,
            .id = id,
            .symbol = .{ .id = key_id },
            .old_value = buf[0..old_len],
            .new_value = buf[old_len..],
        }, commit_ms);
    }

    /// Stage the changefeed events for what this transaction changes, by
    /// comparing each node and edge it touched with its committed state.
    /// Events are encoded as they are found (see `stream/changefeed.zig`);
    /// symbols go in by id, and the log carries their names.
    ///
    /// The events are the transaction's net effect, in an order a consumer
    /// applying them in sequence can replay: first the edges it deletes,
    /// then the nodes that exist after it, then the edges that exist after
    /// it, then the nodes it deletes, each group in ascending id order. So an edge is created after both its nodes and
    /// deleted before either, a change to an entity comes after its
    /// creation, and a node's deletion is the last event that names it. A
    /// property set several times is one event, from its value before the
    /// transaction to its value after.
    ///
    /// A commit that fails before its commit point leaves the transaction
    /// open, and the caller may change it further and commit again, so
    /// everything is staged afresh each time: the events, the sorted ids and
    /// the stored states from an earlier attempt describe a transaction that
    /// no longer exists (the ids and states are redone by
    /// `readStoredStatesForCommit`, which runs first).
    fn stageGraphChangefeed(self: *Self, overlay: *TxnOverlay) DatabaseError!void {
        overlay.changefeed.deinit(self.allocator);
        if (self.changefeed_retention == .off) return;
        if (overlay.node_states.count() == 0 and overlay.edge_states.count() == 0) return;
        const commit_ms: u64 = @intCast(@max(0, @import("compat").milliTimestamp()));

        // Sorted when the stored states were read, on this attempt.
        const node_ids = overlay.sortedNodeIds() orelse return DatabaseError.IoError;
        const edge_ids = overlay.sortedEdgeIds() orelse return DatabaseError.IoError;

        const est_events = node_ids.len * 3 + edge_ids.len;
        overlay.changefeed.ends.ensureTotalCapacity(self.allocator, est_events) catch {};
        overlay.changefeed.symbols.ensureTotalCapacity(self.allocator, est_events) catch {};
        overlay.changefeed.bytes.ensureTotalCapacity(self.allocator, est_events * 16) catch {};

        for (edge_ids) |id| {
            const state = overlay.edge_states.get(id).?;
            if (!state.exists) try self.stageEdgeChangefeed(overlay, id, state, commit_ms);
        }
        for (node_ids) |id| {
            const state = overlay.node_states.get(id).?;
            if (state.exists) try self.stageNodeChangefeed(overlay, id, state, commit_ms);
        }
        for (edge_ids) |id| {
            const state = overlay.edge_states.get(id).?;
            if (state.exists) try self.stageEdgeChangefeed(overlay, id, state, commit_ms);
        }
        for (node_ids) |id| {
            const state = overlay.node_states.get(id).?;
            if (!state.exists) try self.stageNodeChangefeed(overlay, id, state, commit_ms);
        }
        if (self.fail_after_changefeed_staging_for_testing) {
            self.fail_after_changefeed_staging_for_testing = false;
            return DatabaseError.IoError;
        }
    }

    /// The events for one node: the difference between its committed state
    /// and `state`.
    fn stageNodeChangefeed(self: *Self, overlay: *TxnOverlay, node_id: NodeId, state: TxnNodeState, commit_ms: u64) DatabaseError!void {
        const current = if (state.created_in_txn) null else overlay.stored_nodes.get(node_id);

        if (!state.exists) {
            if (current != null) {
                try self.stageChangefeedEvent(overlay, .{ .op = .node_delete, .id = node_id }, commit_ms);
            }
            return;
        }

        if (current) |existing| {
            for (existing.labels) |label_id| {
                if (!containsSymbolId(state.labels, label_id)) {
                    try self.stageChangefeedEvent(overlay, .{ .op = .node_label_remove, .id = node_id, .symbol = .{ .id = label_id } }, commit_ms);
                }
            }
            for (state.labels) |label_id| {
                if (!containsSymbolId(existing.labels, label_id)) {
                    try self.stageChangefeedEvent(overlay, .{ .op = .node_label_add, .id = node_id, .symbol = .{ .id = label_id } }, commit_ms);
                }
            }

            for (existing.properties) |prop| {
                if (findPropertyById(state.properties, prop.key_id) == null) {
                    try self.stageChangefeedProperty(overlay, .node_property_remove, node_id, prop.key_id, prop.value, null, commit_ms);
                }
            }
            for (state.properties) |prop| {
                const old_prop = findPropertyById(existing.properties, prop.key_id);
                if (old_prop) |old| {
                    if (propertyValueEqual(old.value, prop.value)) continue;
                }
                try self.stageChangefeedProperty(
                    overlay,
                    .node_property_set,
                    node_id,
                    prop.key_id,
                    if (old_prop) |old| old.value else null,
                    prop.value,
                    commit_ms,
                );
            }
        } else {
            try self.stageChangefeedEvent(overlay, .{ .op = .node_insert, .id = node_id }, commit_ms);
            for (state.labels) |label_id| {
                try self.stageChangefeedEvent(overlay, .{ .op = .node_label_add, .id = node_id, .symbol = .{ .id = label_id } }, commit_ms);
            }
            for (state.properties) |prop| {
                try self.stageChangefeedProperty(overlay, .node_property_set, node_id, prop.key_id, null, prop.value, commit_ms);
            }
        }
    }

    /// The events for one edge: the difference between its committed state
    /// and `state`.
    fn stageEdgeChangefeed(self: *Self, overlay: *TxnOverlay, edge_id: EdgeId, state: TxnEdgeState, commit_ms: u64) DatabaseError!void {
        const current = if (state.created_in_txn) null else overlay.stored_edges.get(edge_id);

        if (!state.exists) {
            if (current) |existing| {
                try self.stageChangefeedEvent(overlay, .{
                    .op = .edge_delete,
                    .id = edge_id,
                    .source = existing.source,
                    .target = existing.target,
                    .symbol = .{ .id = existing.edge_type },
                }, commit_ms);
            }
            return;
        }

        if (current) |existing| {
            for (existing.properties) |prop| {
                if (findPropertyById(state.properties, prop.key_id) == null) {
                    try self.stageChangefeedProperty(overlay, .edge_property_remove, edge_id, prop.key_id, prop.value, null, commit_ms);
                }
            }
            for (state.properties) |prop| {
                const old_prop = findPropertyById(existing.properties, prop.key_id);
                if (old_prop) |old| {
                    if (propertyValueEqual(old.value, prop.value)) continue;
                }
                try self.stageChangefeedProperty(
                    overlay,
                    .edge_property_set,
                    edge_id,
                    prop.key_id,
                    if (old_prop) |old| old.value else null,
                    prop.value,
                    commit_ms,
                );
            }
        } else {
            try self.stageChangefeedEvent(overlay, .{
                .op = .edge_insert,
                .id = edge_id,
                .source = state.source,
                .target = state.target,
                .symbol = .{ .id = state.edge_type },
            }, commit_ms);
            for (state.properties) |prop| {
                try self.stageChangefeedProperty(overlay, .edge_property_set, edge_id, prop.key_id, null, prop.value, commit_ms);
            }
        }
    }

    pub fn getTxnOverlay(self: *Self, txn: *const Transaction) ?*TxnOverlay {
        return self.txn_overlays.getPtr(txn.id);
    }

    fn readBaseNodeState(self: *Self, node_id: NodeId) DatabaseError!?TxnNodeState {
        const node = self.node_store.get(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.NotFound => null,
                node_mod.NodeError.OutOfMemory => DatabaseError.OutOfMemory,
                else => DatabaseError.IoError,
            };
        };
        // The decoded node is already a private copy in this allocator; the
        // state takes it over rather than copying it a second time.
        return .{
            .exists = true,
            .labels = node.labels,
            .properties = node.properties,
        };
    }

    fn readVisibleNodeState(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError!?TxnNodeState {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.node_states.get(node_id)) |state| {
                    return state.clone(self.allocator) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        return self.readBaseNodeState(node_id);
    }

    fn storeNodeOverlayState(
        self: *Self,
        overlay: *TxnOverlay,
        node_id: NodeId,
        state: TxnNodeState,
    ) DatabaseError!void {
        if (state.exists and !self.node_store.canFitNode(node_id, state.labels, state.properties)) {
            var owned_state = state;
            owned_state.deinit(self.allocator);
            return DatabaseError.ValueTooLarge;
        }

        if (!state.arena_owned) overlay.has_non_arena_nodes = true;

        var next_state = state;
        const gop = overlay.node_states.getOrPut(self.allocator, node_id) catch {
            var owned_state = next_state;
            owned_state.deinit(self.allocator);
            return DatabaseError.OutOfMemory;
        };
        if (gop.found_existing) {
            next_state.created_in_txn = next_state.created_in_txn or gop.value_ptr.created_in_txn;
            gop.value_ptr.deinit(self.allocator);
            gop.value_ptr.* = next_state;
        } else {
            overlay.noteNewStagedNodeId(self.allocator, node_id);
            gop.value_ptr.* = next_state;
        }
        try noteOverlayNode(overlay, self.allocator, node_id, next_state);
    }

    /// Note a staged node under its values for the declarations that index
    /// lookups in this transaction have asked about. None until the first.
    fn noteOverlayNode(overlay: *TxnOverlay, allocator: Allocator, node_id: NodeId, state: TxnNodeState) DatabaseError!void {
        if (!state.exists) return;
        for (overlay.node_lookup.covered.items) |definition| {
            if (!containsSymbolId(state.labels, definition.scope_id)) continue;
            const property = findPropertyById(state.properties, definition.property_id) orelse continue;
            overlay.node_lookup.note(allocator, definition, node_id, property.value) catch return DatabaseError.OutOfMemory;
        }
    }

    fn noteOverlayEdge(overlay: *TxnOverlay, allocator: Allocator, edge_id: EdgeId, state: TxnEdgeState) DatabaseError!void {
        if (!state.exists) return;
        for (overlay.edge_lookup.covered.items) |definition| {
            if (state.edge_type != definition.scope_id) continue;
            const property = findPropertyById(state.properties, definition.property_id) orelse continue;
            overlay.edge_lookup.note(allocator, definition, edge_id, property.value) catch return DatabaseError.OutOfMemory;
        }
    }

    /// The staged nodes that may hold `value` under `definition`, to be
    /// checked against their staged state. The first call for a declaration
    /// notes every node staged so far.
    fn overlayNodeCandidates(self: *Self, overlay: *TxnOverlay, definition: PropertyIndexDefinition, value: PropertyValue) DatabaseError![]const u64 {
        if (overlay.node_states.count() == 0) return &.{};
        if (!overlay.node_lookup.covers(definition)) {
            overlay.node_lookup.cover(self.allocator, definition) catch return DatabaseError.OutOfMemory;
            var iter = overlay.node_states.iterator();
            while (iter.next()) |entry| {
                const state = entry.value_ptr;
                if (!state.exists or !containsSymbolId(state.labels, definition.scope_id)) continue;
                const property = findPropertyById(state.properties, definition.property_id) orelse continue;
                overlay.node_lookup.note(self.allocator, definition, entry.key_ptr.*, property.value) catch return DatabaseError.OutOfMemory;
            }
        }
        return overlay.node_lookup.candidates(definition, value);
    }

    fn overlayEdgeCandidates(self: *Self, overlay: *TxnOverlay, definition: PropertyIndexDefinition, value: PropertyValue) DatabaseError![]const u64 {
        if (overlay.edge_states.count() == 0) return &.{};
        if (!overlay.edge_lookup.covers(definition)) {
            overlay.edge_lookup.cover(self.allocator, definition) catch return DatabaseError.OutOfMemory;
            var iter = overlay.edge_states.iterator();
            while (iter.next()) |entry| {
                const state = entry.value_ptr;
                if (!state.exists or state.edge_type != definition.scope_id) continue;
                const property = findPropertyById(state.properties, definition.property_id) orelse continue;
                overlay.edge_lookup.note(self.allocator, definition, entry.key_ptr.*, property.value) catch return DatabaseError.OutOfMemory;
            }
        }
        return overlay.edge_lookup.candidates(definition, value);
    }

    fn readBaseEdgeState(self: *Self, edge_id: EdgeId) DatabaseError!?TxnEdgeState {
        const edge = self.edge_store.getById(edge_id) catch |err| {
            return switch (err) {
                edge_mod.EdgeError.NotFound => null,
                edge_mod.EdgeError.OutOfMemory => DatabaseError.OutOfMemory,
                else => DatabaseError.IoError,
            };
        };
        // Taken over, as in readBaseNodeState.
        return .{
            .exists = true,
            .source = edge.source,
            .target = edge.target,
            .edge_type = edge.edge_type,
            .properties = edge.properties,
        };
    }

    fn readVisibleEdgeState(self: *Self, txn: ?*Transaction, edge_id: EdgeId) DatabaseError!?TxnEdgeState {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.edge_states.get(edge_id)) |state| {
                    return state.clone(self.allocator) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        return self.readBaseEdgeState(edge_id);
    }

    fn storeEdgeOverlayState(
        self: *Self,
        overlay: *TxnOverlay,
        edge_id: EdgeId,
        state: TxnEdgeState,
    ) DatabaseError!void {
        if (state.exists and !self.edge_store.canFitEdge(edge_id, state.source, state.target, state.edge_type, state.properties)) {
            var owned_state = state;
            owned_state.deinit(self.allocator);
            return DatabaseError.ValueTooLarge;
        }

        if (!state.arena_owned) overlay.has_non_arena_edges = true;

        var next_state = state;
        if (overlay.edge_states.getPtr(edge_id)) |existing| {
            next_state.created_in_txn = next_state.created_in_txn or existing.created_in_txn;
            if (next_state.exists and !existing.exists) {
                indexOverlayEdge(self.allocator, overlay, edge_id, next_state) catch {
                    var owned_state = next_state;
                    owned_state.deinit(self.allocator);
                    return DatabaseError.OutOfMemory;
                };
            }
            existing.deinit(self.allocator);
            existing.* = next_state;
        } else {
            if (next_state.exists) {
                indexOverlayEdge(self.allocator, overlay, edge_id, next_state) catch {
                    var owned_state = next_state;
                    owned_state.deinit(self.allocator);
                    return DatabaseError.OutOfMemory;
                };
            }
            overlay.edge_states.put(self.allocator, edge_id, next_state) catch {
                var owned_state = next_state;
                owned_state.deinit(self.allocator);
                return DatabaseError.OutOfMemory;
            };
            overlay.noteNewStagedEdgeId(self.allocator, edge_id);
        }
        try noteOverlayEdge(overlay, self.allocator, edge_id, next_state);
    }

    /// File a pending edge under its endpoints in `edges_by_node`. A
    /// self-loop is filed once. An entry with no state behind it, left by a
    /// failed put, is harmless: readers look the state up and skip it.
    fn indexOverlayEdge(
        allocator: Allocator,
        overlay: *TxnOverlay,
        edge_id: EdgeId,
        state: TxnEdgeState,
    ) Allocator.Error!void {
        const source = try overlay.edges_by_node.getOrPut(allocator, state.source);
        if (!source.found_existing) source.value_ptr.* = .empty;
        try source.value_ptr.append(allocator, edge_id);
        if (state.target == state.source) return;
        const target = try overlay.edges_by_node.getOrPut(allocator, state.target);
        if (!target.found_existing) target.value_ptr.* = .empty;
        try target.value_ptr.append(allocator, edge_id);
    }

    /// Whether the committed state holds a vector for this node.
    fn baseHasVector(self: *Self, node_id: NodeId) bool {
        var hnsw = self.hnsw_index orelse return false;
        return hnsw.getNode(node_id) != null;
    }

    fn readBaseVectorState(self: *Self, node_id: NodeId) DatabaseError!TxnVectorState {
        var hnsw = self.hnsw_index orelse return .{ .absent = {} };
        // By pointer: borrowing can fill the storage's scratch buffers.
        const vector_storage = if (self.vector_storage) |*vs| vs else return .{ .absent = {} };
        if (hnsw.getNode(node_id)) |entry| {
            const borrowed = vector_storage.borrowByLocation(entry.vector_loc) catch return DatabaseError.IoError;
            defer borrowed.release();
            return .{ .value = self.allocator.dupe(f32, borrowed.data) catch return DatabaseError.OutOfMemory };
        }
        return .{ .absent = {} };
    }

    fn readVisibleVectorState(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError!TxnVectorState {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.vector_states.get(node_id)) |state| {
                    return state.clone(self.allocator) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        return self.readBaseVectorState(node_id);
    }

    fn storeVectorOverlayState(
        self: *Self,
        overlay: *TxnOverlay,
        node_id: NodeId,
        state: TxnVectorState,
    ) DatabaseError!void {
        if (overlay.vector_states.getPtr(node_id)) |existing| {
            existing.deinit(self.allocator);
            existing.* = state;
            return;
        }
        overlay.vector_states.put(self.allocator, node_id, state) catch {
            var owned_state = state;
            owned_state.deinit(self.allocator);
            return DatabaseError.OutOfMemory;
        };
    }

    /// Ids of every node `txn` sees, ascending.
    ///
    /// In a file created before format 5 the node tree's keys are
    /// little-endian, so its own order is not id order (256 before 2), and
    /// the overlay's ids come after the tree's in any file; the ids are
    /// sorted so that `MATCH (n)` comes back in the order a label scan does.
    fn collectVisibleNodeIds(self: *Self, txn: ?*Transaction) DatabaseError![]NodeId {
        var ids: std.ArrayListUnmanaged(NodeId) = .empty;
        errdefer ids.deinit(self.allocator);

        const overlay: ?*TxnOverlay = if (txn) |t| self.getTxnOverlay(t) else null;
        const has_node_states = if (overlay) |o| o.node_states.count() > 0 else false;

        var iter = self.node_tree.range(null, null) catch return DatabaseError.IoError;
        defer iter.deinit();

        while (true) {
            const entry = iter.next() catch return DatabaseError.IoError;
            if (entry) |e| {
                if (e.key.len < 8) continue;
                const node_id = self.id_key_order.decode(e.key[0..8]);
                // The overlay decides every node it holds; it is walked below.
                if (has_node_states and overlay.?.node_states.contains(node_id)) continue;
                try ids.append(self.allocator, node_id);
            } else {
                break;
            }
        }

        if (has_node_states) {
            var overlay_iter = overlay.?.node_states.iterator();
            while (overlay_iter.next()) |entry| {
                if (!entry.value_ptr.exists) continue;
                try ids.append(self.allocator, entry.key_ptr.*);
            }
        }

        std.mem.sort(NodeId, ids.items, {}, std.sort.asc(NodeId));
        return ids.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    pub fn getAllNodeIdsInTxn(self: *Self, txn: ?*Transaction) DatabaseError![]NodeId {
        return self.collectVisibleNodeIds(txn);
    }

    /// Ids of the nodes that carry `label_id` as `txn` sees them, ascending.
    ///
    /// Committed members come from the label index, which the commit path
    /// keeps in step with the node store. The transaction's overlay then
    /// decides every node it holds a state for: that covers the writer's own
    /// creates, deletes and label changes, and the pre-images a reader's
    /// overlay receives when a writer commits under it. A node in the
    /// overlay counts only if its overlay state exists and has the label;
    /// any other node counts if the index lists it.
    pub fn getNodesByLabelIdInTxn(self: *Self, txn: ?*Transaction, label_id: symbols_mod.SymbolId) DatabaseError![]NodeId {
        const committed = self.label_index.getNodesByLabel(label_id) catch |err| return switch (err) {
            label_index_mod.LabelIndexError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };

        const t = txn orelse return committed;
        const overlay = self.getTxnOverlay(t) orelse return committed;
        if (overlay.node_states.count() == 0) return committed;
        defer self.allocator.free(committed);

        var matches: std.ArrayListUnmanaged(NodeId) = .empty;
        errdefer matches.deinit(self.allocator);
        matches.ensureTotalCapacity(self.allocator, committed.len) catch return DatabaseError.OutOfMemory;

        for (committed) |node_id| {
            if (overlay.node_states.getPtr(node_id)) |state| {
                if (!state.exists or !containsSymbolId(state.labels, label_id)) continue;
            }
            matches.appendAssumeCapacity(node_id);
        }

        // Nodes the index does not list but the overlay gives the label to:
        // created or relabelled in this transaction, or deleted by a writer
        // that committed after this reader's snapshot.
        var added = false;
        var overlay_iter = overlay.node_states.iterator();
        while (overlay_iter.next()) |entry| {
            const state = entry.value_ptr;
            if (!state.exists or !containsSymbolId(state.labels, label_id)) continue;
            if (std.sort.binarySearch(NodeId, committed, entry.key_ptr.*, orderNodeId) != null) continue;
            matches.append(self.allocator, entry.key_ptr.*) catch return DatabaseError.OutOfMemory;
            added = true;
        }
        if (added) std.mem.sort(NodeId, matches.items, {}, std.sort.asc(NodeId));

        return matches.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// The nodes `txn`'s overlay holds with `label_id`, ascending; empty
    /// without an overlay. Owned by `self.allocator`.
    ///
    /// With `overlayNodeHasLabel` and the label index's `readNodesByLabel`
    /// this gives what getNodesByLabelIdInTxn does, a piece at a time.
    pub fn overlayNodesWithLabel(self: *Self, txn: ?*Transaction, label_id: symbols_mod.SymbolId) DatabaseError![]NodeId {
        var matches: std.ArrayListUnmanaged(NodeId) = .empty;
        errdefer matches.deinit(self.allocator);
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                var iter = overlay.node_states.iterator();
                while (iter.next()) |entry| {
                    const state = entry.value_ptr;
                    if (!state.exists or !containsSymbolId(state.labels, label_id)) continue;
                    matches.append(self.allocator, entry.key_ptr.*) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        std.mem.sort(NodeId, matches.items, {}, std.sort.asc(NodeId));
        return matches.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Whether `txn`'s overlay gives a node `label_id`, or null when the
    /// overlay does not hold the node and the committed state decides.
    pub fn overlayNodeHasLabel(self: *Self, txn: ?*Transaction, node_id: NodeId, label_id: symbols_mod.SymbolId) ?bool {
        const t = txn orelse return null;
        const overlay = self.getTxnOverlay(t) orelse return null;
        const state = overlay.node_states.getPtr(node_id) orelse return null;
        return state.exists and containsSymbolId(state.labels, label_id);
    }

    /// Whether the transaction's overlay holds this edge, which then
    /// decides whether and how it exists.
    pub fn overlayHoldsEdge(self: *Self, txn: ?*Transaction, edge_id: EdgeId) bool {
        const t = txn orelse return false;
        const overlay = self.getTxnOverlay(t) orelse return false;
        return overlay.edge_states.contains(edge_id);
    }

    /// An edge's endpoints and type as `txn` sees it, without its
    /// properties; null when the edge does not exist.
    pub fn getEdgeRefInTxn(self: *Self, txn: ?*Transaction, edge_id: EdgeId) DatabaseError!?EdgeRef {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.edge_states.getPtr(edge_id)) |state| {
                    return if (state.exists) edgeStateToRef(edge_id, state.*) else null;
                }
            }
        }
        return self.edge_store.getRefById(edge_id) catch |err| switch (err) {
            edge_mod.EdgeError.NotFound => null,
            edge_mod.EdgeError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
    }

    /// Whether a node exists as `txn` sees it, without decoding it.
    pub fn nodeVisibleInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError!bool {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.node_states.getPtr(node_id)) |state| return state.exists;
            }
        }
        return self.nodeExists(node_id);
    }

    /// Whether the transaction's overlay holds any edge.
    pub fn overlayHasEdges(self: *Self, txn: ?*Transaction) bool {
        const t = txn orelse return false;
        const overlay = self.getTxnOverlay(t) orelse return false;
        return overlay.edge_states.count() > 0;
    }

    /// The edges the overlay holds that exist and have one of `types`, in id
    /// order. The slice belongs to `self.allocator`.
    pub fn overlayEdgesOfTypes(self: *Self, txn: ?*Transaction, edge_types: []const symbols_mod.SymbolId) DatabaseError![]EdgeRef {
        var refs: std.ArrayListUnmanaged(EdgeRef) = .empty;
        errdefer refs.deinit(self.allocator);
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                var iter = overlay.edge_states.iterator();
                while (iter.next()) |entry| {
                    const state = entry.value_ptr.*;
                    if (!state.exists or !containsSymbolId(edge_types, state.edge_type)) continue;
                    refs.append(self.allocator, edgeStateToRef(entry.key_ptr.*, state)) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        std.mem.sort(EdgeRef, refs.items, {}, struct {
            fn lessThan(_: void, a: EdgeRef, b: EdgeRef) bool {
                return a.id < b.id;
            }
        }.lessThan);
        return refs.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    fn orderNodeId(target: NodeId, item: NodeId) std.math.Order {
        return std.math.order(target, item);
    }

    fn edgeStateToRef(edge_id: EdgeId, state: TxnEdgeState) EdgeRef {
        return .{
            .id = edge_id,
            .source = state.source,
            .target = state.target,
            .edge_type = state.edge_type,
        };
    }

    fn edgeStateMatches(
        state: TxnEdgeState,
        node_id: NodeId,
        direction: edge_mod.Direction,
        edge_type: ?symbols_mod.SymbolId,
    ) bool {
        if (!state.exists) return false;
        if (edge_type) |type_id| {
            if (state.edge_type != type_id) return false;
        }
        return switch (direction) {
            .outgoing => state.source == node_id,
            .incoming => state.target == node_id,
        };
    }

    fn edgeStateMatchesType(state: TxnEdgeState, edge_type: ?symbols_mod.SymbolId) bool {
        if (!state.exists) return false;
        if (edge_type) |type_id| {
            if (state.edge_type != type_id) return false;
        }
        return true;
    }

    fn edgeTypeIdOrEmpty(self: *Self, edge_type: []const u8) DatabaseError!?symbols_mod.SymbolId {
        return self.symbol_table.lookup(edge_type) catch |err| switch (err) {
            symbols_mod.SymbolError.NotFound => null,
            else => DatabaseError.IoError,
        };
    }

    fn edgeRefsToInfos(self: *Self, refs: []const EdgeRef) DatabaseError![]EdgeInfo {
        var edges: std.ArrayListUnmanaged(EdgeInfo) = .empty;
        errdefer edges.deinit(self.allocator);

        for (refs) |edge_ref| {
            const edge_type_str = self.symbol_table.resolve(edge_ref.edge_type) catch continue;
            edges.append(self.allocator, .{
                .id = edge_ref.id,
                .source = edge_ref.source,
                .target = edge_ref.target,
                .edge_type = edge_type_str,
            }) catch {
                self.allocator.free(edge_type_str);
                return DatabaseError.OutOfMemory;
            };
        }

        return edges.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    fn edgeLimitReached(count: usize, limit: usize) bool {
        return limit != 0 and count >= limit;
    }

    fn collectVisibleEdgeRefs(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        direction: edge_mod.Direction,
        edge_type: ?symbols_mod.SymbolId,
        limit: usize,
    ) DatabaseError![]EdgeRef {
        var refs: std.ArrayListUnmanaged(EdgeRef) = .empty;
        errdefer refs.deinit(self.allocator);

        // Without staged edges, the committed ones are the answer: no
        // overlay lookup per edge, and no set of the ids seen.
        const overlay: ?*TxnOverlay = if (txn) |t| self.getTxnOverlay(t) else null;
        const staged = if (overlay) |o| o.edge_states.count() > 0 else false;
        // Only this node's pending edges, not the transaction's.
        const pending: []const EdgeId = if (!staged) &.{} else if (overlay.?.edges_by_node.get(node_id)) |list| list.items else &.{};

        // The committed edges seen, so that a pending edge already given is
        // not given again; needed only when this node has pending ones.
        var seen: std.AutoHashMapUnmanaged(EdgeId, void) = .{};
        defer seen.deinit(self.allocator);

        var base_iter = blk: {
            if (direction == .outgoing) {
                if (edge_type) |type_id| {
                    break :blk self.edge_store.getOutgoingRefsByType(node_id, type_id) catch return DatabaseError.IoError;
                }
                break :blk self.edge_store.getOutgoingRefs(node_id) catch return DatabaseError.IoError;
            }
            if (edge_type) |type_id| {
                break :blk self.edge_store.getIncomingRefsByType(node_id, type_id) catch return DatabaseError.IoError;
            }
            break :blk self.edge_store.getIncomingRefs(node_id) catch return DatabaseError.IoError;
        };
        defer base_iter.deinit();

        while (base_iter.next() catch return DatabaseError.IoError) |base_ref| {
            if (pending.len > 0) try seen.put(self.allocator, base_ref.id, {});

            if (staged) {
                if (overlay.?.edge_states.get(base_ref.id)) |state| {
                    if (edgeStateMatches(state, node_id, direction, edge_type)) {
                        refs.append(self.allocator, edgeStateToRef(base_ref.id, state)) catch return DatabaseError.OutOfMemory;
                        if (edgeLimitReached(refs.items.len, limit)) break;
                    }
                    continue;
                }
            }

            refs.append(self.allocator, base_ref) catch return DatabaseError.OutOfMemory;
            if (edgeLimitReached(refs.items.len, limit)) break;
        }

        if (!edgeLimitReached(refs.items.len, limit)) {
            for (pending) |edge_id| {
                // Also skips an edge filed twice by a retried write.
                if ((try seen.getOrPut(self.allocator, edge_id)).found_existing) continue;
                const state = overlay.?.edge_states.get(edge_id) orelse continue;
                if (!edgeStateMatches(state, node_id, direction, edge_type)) continue;
                refs.append(self.allocator, edgeStateToRef(edge_id, state)) catch return DatabaseError.OutOfMemory;
                if (edgeLimitReached(refs.items.len, limit)) break;
            }
        }

        return refs.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    fn collectVisibleAllEdgeRefs(
        self: *Self,
        txn: ?*Transaction,
        edge_type: ?symbols_mod.SymbolId,
        limit: usize,
    ) DatabaseError![]EdgeRef {
        var refs: std.ArrayListUnmanaged(EdgeRef) = .empty;
        errdefer refs.deinit(self.allocator);

        // The committed edges seen, to tell the staged edges that are new
        // from those that change a committed one; only with staged edges.
        const overlay: ?*TxnOverlay = if (txn) |t| self.getTxnOverlay(t) else null;
        const staged = if (overlay) |o| o.edge_states.count() > 0 else false;
        var seen: std.AutoHashMapUnmanaged(EdgeId, void) = .{};
        defer seen.deinit(self.allocator);

        var base_iter = self.edge_store.scanRefs() catch return DatabaseError.IoError;
        defer base_iter.deinit();

        while (base_iter.next() catch return DatabaseError.IoError) |base_ref| {
            if (staged) {
                try seen.put(self.allocator, base_ref.id, {});
                if (overlay.?.edge_states.get(base_ref.id)) |state| {
                    if (edgeStateMatchesType(state, edge_type)) {
                        refs.append(self.allocator, edgeStateToRef(base_ref.id, state)) catch return DatabaseError.OutOfMemory;
                        if (edgeLimitReached(refs.items.len, limit)) break;
                    }
                    continue;
                }
            }

            if (edge_type) |type_id| {
                if (base_ref.edge_type != type_id) continue;
            }
            refs.append(self.allocator, base_ref) catch return DatabaseError.OutOfMemory;
            if (edgeLimitReached(refs.items.len, limit)) break;
        }

        if (staged and !edgeLimitReached(refs.items.len, limit)) {
            var overlay_iter = overlay.?.edge_states.iterator();
            while (overlay_iter.next()) |entry| {
                if (seen.contains(entry.key_ptr.*)) continue;
                if (!edgeStateMatchesType(entry.value_ptr.*, edge_type)) continue;
                refs.append(self.allocator, edgeStateToRef(entry.key_ptr.*, entry.value_ptr.*)) catch return DatabaseError.OutOfMemory;
                if (edgeLimitReached(refs.items.len, limit)) break;
            }
        }

        return refs.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    fn findVisibleEdgeId(
        self: *Self,
        txn: ?*Transaction,
        source: NodeId,
        target: NodeId,
        edge_type: symbols_mod.SymbolId,
    ) DatabaseError!?EdgeId {
        const refs = try self.collectVisibleEdgeRefs(txn, source, .outgoing, edge_type, 0);
        defer self.allocator.free(refs);

        var found: ?EdgeId = null;
        for (refs) |edge_ref| {
            if (edge_ref.target != target) continue;
            if (found == null or edge_ref.id < found.?) {
                found = edge_ref.id;
            }
        }
        return found;
    }

    /// Create a new node with the given labels
    /// Returns the new node's ID
    /// If txn is null, the operation is auto-committed
    ///
    /// The id belongs to the node once the transaction's commit has returned.
    /// Ids are never handed out twice within a process, and an id that a
    /// committed node had is never handed out again, crash or not. After a
    /// crash the counter resumes past the highest id any committed
    /// transaction created and past the counter of the last flush, so the
    /// only ids that can come back are ones that transactions which did not
    /// commit received after both: ids that were never in the database, the
    /// log, or any result another transaction could read. A program that
    /// copies an id out of the database before its commit returns must treat
    /// it as unassigned if the commit fails or the process dies first, as it
    /// would for a rollback; if the process died during the commit call, read
    /// the node back to learn whether the commit happened.
    pub const PropertySpec = struct {
        key: []const u8,
        value: PropertyValue,
    };

    pub const NodeSpec = struct {
        labels: []const []const u8,
        properties: []const PropertySpec,
    };

    fn internOverlaySymbol(self: *Self, overlay: *TxnOverlay, name: []const u8) DatabaseError!symbols_mod.SymbolId {
        if (name.len > 0 and name.len <= 32) {
            for (&overlay.recent_symbols) |*entry| {
                if (entry.len == name.len and std.mem.eql(u8, entry.buf[0..entry.len], name)) {
                    return entry.id;
                }
            }
            const id = self.symbol_table.intern(name) catch |err| return switch (err) {
                symbols_mod.SymbolError.OutOfMemory => DatabaseError.OutOfMemory,
                else => DatabaseError.IoError,
            };
            const slot = overlay.recent_symbol_cursor & 7;
            overlay.recent_symbol_cursor +%= 1;
            @memcpy(overlay.recent_symbols[slot].buf[0..name.len], name);
            overlay.recent_symbols[slot].len = @intCast(name.len);
            overlay.recent_symbols[slot].id = id;
            return id;
        }
        return self.symbol_table.intern(name) catch |err| switch (err) {
            symbols_mod.SymbolError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
    }

    /// Create a single node together with its initial properties in one pass.
    pub fn createNodeWithProperties(
        self: *Self,
        txn: ?*Transaction,
        labels: []const []const u8,
        properties: []const PropertySpec,
    ) !NodeId {
        var ids: [1]NodeId = undefined;
        const specs = [_]NodeSpec{.{
            .labels = labels,
            .properties = properties,
        }};
        _ = try self.batchCreateNodes(txn, &specs, &ids);
        return ids[0];
    }

    /// Create a batch of nodes (each with labels and arbitrary properties) in a
    /// single arena-backed pass, returning how many nodes were created.
    pub fn batchCreateNodes(
        self: *Self,
        txn: ?*Transaction,
        specs: []const NodeSpec,
        ids_out: []NodeId,
    ) !usize {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (ids_out.len < specs.len) return DatabaseError.InvalidArgument;
        if (specs.len == 0) return 0;

        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                overlay.node_states.ensureUnusedCapacity(self.allocator, @intCast(specs.len)) catch return DatabaseError.OutOfMemory;
                if (overlay.ascending_nodes_only) {
                    overlay.staged_node_order.ensureUnusedCapacity(self.allocator, specs.len) catch {
                        overlay.ascending_nodes_only = false;
                    };
                }

                var arena = overlay.arena_state.promote(self.allocator);
                defer overlay.arena_state = arena.state;
                const arena_alloc = arena.allocator();

                const has_scoped_vec = self.scoped_vector_indexes.items.len > 0;
                const has_lookup = overlay.node_lookup.covered.items.len > 0;

                // Fast pointer-equality memo for homogeneous batches (e.g. C/binding specs sharing key string pointers).
                var last_sym_ptr: [*]const u8 = undefined;
                var last_sym_len: usize = 0;
                var last_sym_id: symbols_mod.SymbolId = 0;
                var has_last_sym = false;

                var created: usize = 0;
                for (specs, 0..) |spec, idx| {
                    const label_ids = arena_alloc.alloc(symbols_mod.SymbolId, spec.labels.len) catch return DatabaseError.OutOfMemory;
                    for (spec.labels, 0..) |label, li| {
                        if (has_last_sym and label.ptr == last_sym_ptr and label.len == last_sym_len) {
                            label_ids[li] = last_sym_id;
                        } else {
                            const lid = try self.internOverlaySymbol(overlay, label);
                            label_ids[li] = lid;
                            last_sym_ptr = label.ptr;
                            last_sym_len = label.len;
                            last_sym_id = lid;
                            has_last_sym = true;
                        }
                    }

                    var non_null_count: usize = 0;
                    for (spec.properties) |p| {
                        if (p.value != .null_val) non_null_count += 1;
                    }
                    if (non_null_count > std.math.maxInt(u16)) return DatabaseError.ValueTooLarge;

                    const prop_cap: u16 = @intCast(non_null_count);
                    var empty_props: [0]node_mod.Property = .{};
                    const prop_buf: []node_mod.Property = if (non_null_count > 0)
                        arena_alloc.alloc(node_mod.Property, non_null_count) catch return DatabaseError.OutOfMemory
                    else
                        &empty_props;

                    var filled: usize = 0;
                    var approx_bytes: usize = 4 + label_ids.len * 2;
                    for (spec.properties) |p| {
                        if (p.value == .null_val) continue;
                        const kid = if (has_last_sym and p.key.ptr == last_sym_ptr and p.key.len == last_sym_len)
                            last_sym_id
                        else blk: {
                            const interned = try self.internOverlaySymbol(overlay, p.key);
                            last_sym_ptr = p.key.ptr;
                            last_sym_len = p.key.len;
                            last_sym_id = interned;
                            has_last_sym = true;
                            break :blk interned;
                        };

                        var coerced_vec: ?[]f32 = null;
                        if (has_scoped_vec) {
                            coerced_vec = try self.validateAndCoerceScopedVector(label_ids, kid, p.value);
                        }
                        defer if (coerced_vec) |cv| self.allocator.free(cv);
                        const store_val: PropertyValue = if (coerced_vec) |cv| .{ .vector_val = cv } else p.value;
                        const cloned_val = store_val.clone(arena_alloc) catch return DatabaseError.OutOfMemory;
                        approx_bytes += switch (cloned_val) {
                            .string_val => |s| 8 + s.len,
                            .bytes_val => |b| 8 + b.len,
                            .vector_val => |v| 8 + v.len * 4,
                            .list_val, .map_val => 2048,
                            else => 12,
                        };

                        // Deduplicate repeated keys in the same spec (last wins, matching Cypher/map semantics).
                        var dup_idx: ?usize = null;
                        for (prop_buf[0..filled], 0..) |existing_prop, pi| {
                            if (existing_prop.key_id == kid) {
                                dup_idx = pi;
                                break;
                            }
                        }
                        if (dup_idx) |pi| {
                            prop_buf[pi].value = cloned_val;
                        } else {
                            prop_buf[filled] = .{ .key_id = kid, .value = cloned_val };
                            filled += 1;
                        }
                    }

                    const final_props = prop_buf[0..filled];
                    const candidate_id = self.node_store.next_id;
                    if (approx_bytes > 1500 and !self.node_store.canFitNode(candidate_id, label_ids, final_props)) {
                        return DatabaseError.ValueTooLarge;
                    }

                    self.node_store.next_id = candidate_id + 1;
                    const state = TxnNodeState{
                        .exists = true,
                        .created_in_txn = true,
                        .arena_owned = true,
                        .properties_cap = prop_cap,
                        .labels = label_ids,
                        .properties = final_props,
                    };
                    overlay.node_states.putAssumeCapacityNoClobber(candidate_id, state);
                    if (overlay.ascending_nodes_only) {
                        if (overlay.staged_node_order.items.len > 0 and candidate_id <= overlay.last_staged_node_id) {
                            overlay.ascending_nodes_only = false;
                        } else {
                            overlay.staged_node_order.appendAssumeCapacity(candidate_id);
                            overlay.last_staged_node_id = candidate_id;
                        }
                    }
                    if (has_lookup) {
                        try noteOverlayNode(overlay, self.allocator, candidate_id, state);
                    }

                    ids_out[idx] = candidate_id;
                    created += 1;
                }

                overlay.markDirty();
                return created;
            }
        }

        // Auto-commit / non-overlay fallback
        var created: usize = 0;
        for (specs, 0..) |spec, idx| {
            const nid = try self.createNode(txn, spec.labels);
            for (spec.properties) |p| {
                if (p.value == .null_val) continue;
                try self.setNodeProperty(txn, nid, p.key, p.value);
            }
            ids_out[idx] = nid;
            created += 1;
        }
        return created;
    }

    pub const EdgeSpec = struct {
        source: NodeId,
        target: NodeId,
        edge_type: []const u8,
        properties: []const PropertySpec = &.{},
    };

    /// Create a batch of typed, property-bearing relationships in a single
    /// arena-backed pass, returning how many edges were created.
    pub fn batchCreateEdges(
        self: *Self,
        txn: ?*Transaction,
        specs: []const EdgeSpec,
        ids_out: []EdgeId,
    ) !usize {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (ids_out.len < specs.len) return DatabaseError.InvalidArgument;
        if (specs.len == 0) return 0;

        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                // Pre-validate all endpoints and edge types before staging so an
                // invalid spec or missing endpoint leaves zero partial edges.
                var vis_a: NodeId = 0;
                var vis_b: NodeId = 0;
                var has_vis_a = false;
                var has_vis_b = false;
                for (specs) |spec| {
                    if (spec.edge_type.len == 0) return DatabaseError.InvalidArgument;
                    inline for (.{ spec.source, spec.target }) |ep| {
                        const hit_a = has_vis_a and ep == vis_a;
                        const hit_b = has_vis_b and ep == vis_b;
                        if (!hit_a and !hit_b) {
                            if (!(try self.nodeVisibleForEdge(txn, ep))) return DatabaseError.NotFound;
                            vis_b = vis_a;
                            has_vis_b = has_vis_a;
                            vis_a = ep;
                            has_vis_a = true;
                        }
                    }
                }

                overlay.edge_states.ensureUnusedCapacity(self.allocator, @intCast(specs.len)) catch return DatabaseError.OutOfMemory;
                if (overlay.ascending_edges_only) {
                    overlay.staged_edge_order.ensureUnusedCapacity(self.allocator, specs.len) catch {
                        overlay.ascending_edges_only = false;
                    };
                }

                var arena = overlay.arena_state.promote(self.allocator);
                defer overlay.arena_state = arena.state;
                const arena_alloc = arena.allocator();

                const has_lookup = overlay.edge_lookup.covered.items.len > 0;

                var last_type_slice: []const u8 = "";
                var last_type_id: symbols_mod.SymbolId = 0;
                var has_last_type = false;

                var last_key_slice: []const u8 = "";
                var last_key_id: symbols_mod.SymbolId = 0;
                var has_last_key = false;

                var created: usize = 0;
                for (specs, 0..) |spec, idx| {
                    const type_id = if (has_last_type and
                        (spec.edge_type.ptr == last_type_slice.ptr and spec.edge_type.len == last_type_slice.len or
                            std.mem.eql(u8, spec.edge_type, last_type_slice)))
                        last_type_id
                    else blk: {
                        const interned = try self.internOverlaySymbol(overlay, spec.edge_type);
                        last_type_slice = spec.edge_type;
                        last_type_id = interned;
                        has_last_type = true;
                        break :blk interned;
                    };

                    var non_null_count: usize = 0;
                    for (spec.properties) |p| {
                        if (p.value != .null_val) non_null_count += 1;
                    }
                    if (non_null_count > std.math.maxInt(u16)) return DatabaseError.ValueTooLarge;

                    const prop_cap: u16 = @intCast(non_null_count);
                    var empty_props: [0]node_mod.Property = .{};
                    const prop_buf: []node_mod.Property = if (non_null_count > 0)
                        arena_alloc.alloc(node_mod.Property, non_null_count) catch return DatabaseError.OutOfMemory
                    else
                        &empty_props;

                    var filled: usize = 0;
                    var approx_bytes: usize = 32;
                    for (spec.properties) |p| {
                        if (p.value == .null_val) continue;
                        const kid = if (has_last_key and
                            (p.key.ptr == last_key_slice.ptr and p.key.len == last_key_slice.len or
                                std.mem.eql(u8, p.key, last_key_slice)))
                            last_key_id
                        else blk: {
                            const interned = try self.internOverlaySymbol(overlay, p.key);
                            last_key_slice = p.key;
                            last_key_id = interned;
                            has_last_key = true;
                            break :blk interned;
                        };

                        const cloned_val = p.value.clone(arena_alloc) catch return DatabaseError.OutOfMemory;
                        approx_bytes += switch (cloned_val) {
                            .string_val => |s| 8 + s.len,
                            .bytes_val => |b| 8 + b.len,
                            .vector_val => |v| 8 + v.len * 4,
                            .list_val, .map_val => 2048,
                            else => 12,
                        };

                        var dup_idx: ?usize = null;
                        for (prop_buf[0..filled], 0..) |existing_prop, pi| {
                            if (existing_prop.key_id == kid) {
                                dup_idx = pi;
                                break;
                            }
                        }
                        if (dup_idx) |pi| {
                            prop_buf[pi].value = cloned_val;
                        } else {
                            prop_buf[filled] = .{ .key_id = kid, .value = cloned_val };
                            filled += 1;
                        }
                    }

                    const final_props = prop_buf[0..filled];
                    const candidate_edge_id = self.edge_store.next_edge_id;
                    if (approx_bytes > 1500 and !self.edge_store.canFitEdge(candidate_edge_id, spec.source, spec.target, type_id, final_props)) {
                        return DatabaseError.ValueTooLarge;
                    }

                    const edge_id = self.edge_store.reserveNextEdgeId();
                    const state = TxnEdgeState{
                        .exists = true,
                        .created_in_txn = true,
                        .arena_owned = true,
                        .properties_cap = prop_cap,
                        .source = spec.source,
                        .target = spec.target,
                        .edge_type = type_id,
                        .properties = final_props,
                    };

                    indexOverlayEdge(self.allocator, overlay, edge_id, state) catch return DatabaseError.OutOfMemory;
                    overlay.edge_states.putAssumeCapacityNoClobber(edge_id, state);
                    if (overlay.ascending_edges_only) {
                        if (overlay.staged_edge_order.items.len > 0 and edge_id <= overlay.last_staged_edge_id) {
                            overlay.ascending_edges_only = false;
                        } else {
                            overlay.staged_edge_order.appendAssumeCapacity(edge_id);
                            overlay.last_staged_edge_id = edge_id;
                        }
                    }
                    if (has_lookup) {
                        try noteOverlayEdge(overlay, self.allocator, edge_id, state);
                    }

                    ids_out[idx] = edge_id;
                    created += 1;
                }

                overlay.markDirty();
                return created;
            }
        }

        var created: usize = 0;
        for (specs, 0..) |spec, idx| {
            if (spec.edge_type.len == 0) return DatabaseError.InvalidArgument;
            const eid = try self.createEdgeAndGetId(txn, spec.source, spec.target, spec.edge_type);
            for (spec.properties) |p| {
                if (p.value == .null_val) continue;
                try self.setEdgePropertyById(txn, eid, p.key, p.value);
            }
            ids_out[idx] = eid;
            created += 1;
        }
        return created;
    }

    pub fn createNode(self: *Self, txn: ?*Transaction, labels: []const []const u8) !NodeId {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        // Validate transaction if provided
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                var arena = overlay.arena_state.promote(self.allocator);
                defer overlay.arena_state = arena.state;
                const arena_alloc = arena.allocator();

                const label_ids = arena_alloc.alloc(symbols_mod.SymbolId, labels.len) catch {
                    return DatabaseError.OutOfMemory;
                };

                for (labels, 0..) |label, i| {
                    label_ids[i] = try self.internOverlaySymbol(overlay, label);
                }

                const init_prop_cap: u16 = 4;
                const prop_buf = arena_alloc.alloc(node_mod.Property, init_prop_cap) catch {
                    return DatabaseError.OutOfMemory;
                };

                const node_id = self.node_store.next_id;
                self.node_store.next_id += 1;

                try self.storeNodeOverlayState(overlay, node_id, .{
                    .exists = true,
                    .created_in_txn = true,
                    .arena_owned = true,
                    .properties_cap = init_prop_cap,
                    .labels = label_ids,
                    .properties = prop_buf[0..0],
                });
                overlay.markDirty();

                return node_id;
            }
        }

        // Intern all labels
        var label_ids = self.allocator.alloc(symbols_mod.SymbolId, labels.len) catch {
            return DatabaseError.OutOfMemory;
        };
        defer self.allocator.free(label_ids);

        for (labels, 0..) |label, i| {
            label_ids[i] = self.symbol_table.intern(label) catch {
                return DatabaseError.IoError;
            };
        }

        // Create node with no properties (can be added later with setNodeProperty)
        const node_id = self.node_store.create(label_ids, &[_]node_mod.Property{}) catch |err| {
            return mapNodeStoreError(err);
        };

        // Update label index
        for (label_ids) |label_id| {
            self.label_index.add(label_id, node_id) catch |err| {
                // Note: Node is already created at this point. If label index fails,
                // the node exists but won't be queryable by this label.
                // In a transaction, the caller should rollback.
                return switch (err) {
                    label_index_mod.LabelIndexError.OutOfMemory => DatabaseError.OutOfMemory,
                    else => DatabaseError.IoError,
                };
            };
        }

        // Log to WAL and add undo entry if transaction is provided
        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                var buf: [1024]u8 = undefined;
                const payload = wal_payload.serializeNodeInsert(&buf, node_id, labels) catch {
                    return DatabaseError.IoError;
                };
                _ = tm.logOperation(t, .insert, payload) catch {
                    return DatabaseError.IoError;
                };
                // Undo of insert is delete
                tm.addUndoEntry(t, .insert, .node, node_id, 0, 0, null) catch {
                    return DatabaseError.IoError;
                };
            }
        }

        self.noteForkTouchedNode(node_id);
        return node_id;
    }

    /// Get a node by ID
    pub fn getNode(self: *Self, node_id: NodeId) !?node_mod.Node {
        const node = self.node_store.get(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.NotFound => null,
                else => DatabaseError.IoError,
            };
        };
        return node;
    }

    pub fn getNodeInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError!?node_mod.Node {
        if (try self.readVisibleNodeState(txn, node_id)) |state| {
            defer {
                var owned = state;
                owned.deinit(self.allocator);
            }
            if (!state.exists) return null;
            return state.toNode(self.allocator, node_id) catch return DatabaseError.OutOfMemory;
        }
        return null;
    }

    /// Whether `txn` sees any relationship of `node_id`, in either direction.
    ///
    /// One probe of the edge tree answers for the committed edges, since
    /// every edge is filed under both of its endpoints; only when the
    /// transaction has changed edges is more needed. The first committed edge
    /// the transaction has not deleted ends the search, so a node with many
    /// edges costs no more than one with a single edge. What the transaction
    /// created is then found among the node's own pending edges
    /// (`edges_by_node`), not by walking every edge the transaction changed.
    pub fn nodeHasRelationshipsInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError!bool {
        const overlay: ?*TxnOverlay = if (txn) |t| self.getTxnOverlay(t) else null;
        const changed_edges: ?*const std.AutoHashMapUnmanaged(EdgeId, TxnEdgeState) = if (overlay) |o|
            (if (o.edge_states.count() > 0) &o.edge_states else null)
        else
            null;

        var iter = self.edge_store.getAllRefs(node_id) catch |err| return mapEdgeReadError(err);
        defer iter.deinit();
        while (iter.next() catch |err| return mapEdgeReadError(err)) |edge_ref| {
            const states = changed_edges orelse return true;
            const state = states.getPtr(edge_ref.id) orelse return true;
            if (state.exists) return true;
        }

        const states = changed_edges orelse return false;
        const pending = overlay.?.edges_by_node.get(node_id) orelse return false;
        for (pending.items) |edge_id| {
            const state = states.getPtr(edge_id) orelse continue;
            if (state.exists) return true;
        }
        return false;
    }

    fn mapEdgeReadError(err: anyerror) DatabaseError {
        return switch (err) {
            error.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
    }

    /// Delete a node and every relationship it has, as Cypher's DETACH DELETE
    /// does. In a transaction it is all or nothing with the rest of it.
    pub fn detachDeleteNode(self: *Self, txn: ?*Transaction, node_id: NodeId) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
        }
        // Deleted by id, so parallel edges of one type between the same two
        // nodes each go once.
        inline for (.{ edge_mod.Direction.outgoing, edge_mod.Direction.incoming }) |direction| {
            const refs = try self.collectVisibleEdgeRefs(txn, node_id, direction, null, 0);
            defer self.allocator.free(refs);
            for (refs) |edge_ref| {
                self.deleteEdgeById(txn, edge_ref.id) catch |err| switch (err) {
                    // A self-loop is listed both ways; the first pass took it.
                    error.NotFound => {},
                    else => return err,
                };
            }
        }
        try self.deleteNode(txn, node_id);
    }

    /// Delete a node.
    ///
    /// Refuses with `NodeHasRelationships` while the node has relationships
    /// that `txn` can see, as Cypher's DELETE does: removing the node alone
    /// would leave edges that point at nothing. `detachDeleteNode` removes
    /// them with it. Deleting a node that does not exist does nothing.
    /// If txn is null, the operation is auto-committed
    pub fn deleteNode(self: *Self, txn: ?*Transaction, node_id: NodeId) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        // Validate transaction if provided
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
        }
        if (try self.nodeHasRelationshipsInTxn(txn, node_id)) return DatabaseError.NodeHasRelationships;
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                const existing = try self.readVisibleNodeState(txn, node_id);
                if (existing) |state| {
                    var owned_state = state;
                    defer owned_state.deinit(self.allocator);
                    if (!owned_state.exists) return;
                } else {
                    return;
                }

                try self.storeNodeOverlayState(overlay, node_id, .{
                    .exists = false,
                    .labels = self.allocator.alloc(symbols_mod.SymbolId, 0) catch return DatabaseError.OutOfMemory,
                    .properties = self.allocator.alloc(node_mod.Property, 0) catch return DatabaseError.OutOfMemory,
                });
                if (self.hnsw_index != null) {
                    try self.storeVectorOverlayState(overlay, node_id, .{ .absent = {} });
                }
                overlay.markDirty();

                return;
            }
        }

        // Get node to find its labels for index cleanup and WAL logging
        var node_labels: []const u16 = &[_]u16{};
        if (try self.getNode(node_id)) |n| {
            var node = n;
            defer node.deinit(self.allocator);

            node_labels = node.labels;

            // Log to WAL and add undo entry before deletion
            if (txn) |t| {
                if (self.txn_manager) |*tm| {
                    // Serialize properties for undo
                    const prop_bytes = wal_payload.serializeProperties(self.allocator, @ptrCast(node.properties)) catch {
                        return DatabaseError.OutOfMemory;
                    };
                    defer self.allocator.free(prop_bytes);

                    // Sized from wal_payload.nodeDeleteSize so a node with
                    // large property blobs serializes into an exact-fit
                    // buffer rather than hitting the old 4 KiB stack cap.
                    const payload_buf = self.allocator.alloc(
                        u8,
                        wal_payload.nodeDeleteSize(node.labels.len, prop_bytes.len),
                    ) catch return DatabaseError.OutOfMemory;
                    defer self.allocator.free(payload_buf);
                    const payload = wal_payload.serializeNodeDelete(
                        payload_buf,
                        node_id,
                        node.labels,
                        prop_bytes,
                    ) catch return DatabaseError.IoError;
                    _ = tm.logOperation(t, .delete, payload) catch {
                        return DatabaseError.IoError;
                    };
                    // Undo of delete is re-insert; store serialized node data
                    tm.addUndoEntry(t, .delete, .node, node_id, 0, 0, payload) catch {
                        return DatabaseError.IoError;
                    };
                }
            }

            // Remove from label index
            if (self.property_index) |*index| {
                index.removeNode(node_id, node.labels, node.properties) catch |err| return mapPropertyIndexError(err);
            }
            try self.ftsReplaceNode(node_id, node.labels, node.properties, &.{}, &.{});
            try self.scopedVectorReplaceNode(node_id, node.labels, node.properties, &.{}, &.{});
            for (node.labels) |label_id| {
                self.label_index.remove(label_id, node_id) catch |err| {
                    return switch (err) {
                        label_index_mod.LabelIndexError.OutOfMemory => DatabaseError.OutOfMemory,
                        else => DatabaseError.IoError,
                    };
                };
            }
        }

        // Delete from node store
        self.node_store.delete(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.NotFound => {},
                else => DatabaseError.IoError,
            };
        };

        if (self.hnsw_index) |*hnsw| {
            hnsw.remove(node_id) catch |err| return mapHnswError(err);
        }
        self.noteForkTouchedNode(node_id);
    }

    /// Whether `txn` sees `node_id`, checked as cheaply as possible: the
    /// transaction's own state for the node if it has one, else a probe for
    /// the key in the node tree, without reading the record.
    fn nodeVisibleForEdge(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError!bool {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.node_states.getPtr(node_id)) |state| return state.exists;
            }
        }
        return self.nodeExists(node_id);
    }

    /// Check if a node exists
    pub fn nodeExists(self: *Self, node_id: NodeId) DatabaseError!bool {
        return self.node_store.exists(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.BufferPoolFull => DatabaseError.BufferPoolFull,
                else => DatabaseError.IoError,
            };
        };
    }

    pub fn nodeExistsInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError!bool {
        if (try self.readVisibleNodeState(txn, node_id)) |state| {
            defer {
                var owned = state;
                owned.deinit(self.allocator);
            }
            return state.exists;
        }
        return false;
    }

    /// Set a property on a node
    /// If txn is null, the operation is auto-committed
    ///
    /// A null value removes the property, as Cypher's `SET n.x = null` does,
    /// and does nothing when the node has no such property: no write path
    /// stores a null. Up to 0.18.0 this stored the null as a property.
    pub fn setNodeProperty(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key: []const u8,
        value: PropertyValue,
    ) !void {
        if (value == .null_val) return self.removeNodeProperty(txn, node_id, key);
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        // Validate transaction if provided
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.node_states.getPtr(node_id)) |existing_ptr| {
                    if (existing_ptr.arena_owned) {
                        if (!existing_ptr.exists) return DatabaseError.NotFound;
                        const key_id = try self.internOverlaySymbol(overlay, key);
                        const coerced_vec = try self.validateAndCoerceScopedVector(existing_ptr.labels, key_id, value);
                        defer if (coerced_vec) |cv| self.allocator.free(cv);
                        const store_val: PropertyValue = if (coerced_vec) |cv| .{ .vector_val = cv } else value;

                        var arena = overlay.arena_state.promote(self.allocator);
                        defer overlay.arena_state = arena.state;
                        const arena_alloc = arena.allocator();

                        const cloned_val = store_val.clone(arena_alloc) catch return DatabaseError.OutOfMemory;
                        const found_idx: ?usize = for (existing_ptr.properties, 0..) |prop, i| {
                            if (prop.key_id == key_id) break i;
                        } else null;

                        if (found_idx) |idx| {
                            const prev_val = existing_ptr.properties[idx].value;
                            existing_ptr.properties[idx].value = cloned_val;
                            if (!self.node_store.canFitNode(node_id, existing_ptr.labels, existing_ptr.properties)) {
                                existing_ptr.properties[idx].value = prev_val;
                                return DatabaseError.ValueTooLarge;
                            }
                        } else {
                            const len = existing_ptr.properties.len;
                            if (len < existing_ptr.properties_cap) {
                                const buf = existing_ptr.properties.ptr[0..existing_ptr.properties_cap];
                                buf[len] = .{ .key_id = key_id, .value = cloned_val };
                                if (!self.node_store.canFitNode(node_id, existing_ptr.labels, buf[0 .. len + 1])) {
                                    return DatabaseError.ValueTooLarge;
                                }
                                existing_ptr.properties = buf[0 .. len + 1];
                            } else {
                                const new_cap_usize = @min(@as(usize, std.math.maxInt(u16)), @max(len * 2, 4));
                                if (len + 1 > new_cap_usize) return DatabaseError.ValueTooLarge;
                                const new_cap: u16 = @intCast(new_cap_usize);
                                const new_buf = arena_alloc.alloc(node_mod.Property, new_cap) catch return DatabaseError.OutOfMemory;
                                @memcpy(new_buf[0..len], existing_ptr.properties);
                                new_buf[len] = .{ .key_id = key_id, .value = cloned_val };
                                if (!self.node_store.canFitNode(node_id, existing_ptr.labels, new_buf[0 .. len + 1])) {
                                    return DatabaseError.ValueTooLarge;
                                }
                                existing_ptr.properties = new_buf[0 .. len + 1];
                                existing_ptr.properties_cap = new_cap;
                            }
                        }
                        if (overlay.node_lookup.covered.items.len > 0) {
                            try noteOverlayNode(overlay, self.allocator, node_id, existing_ptr.*);
                        }
                        overlay.markDirty();
                        return;
                    }
                }
                var state = (try self.readVisibleNodeState(txn, node_id)) orelse return DatabaseError.NotFound;
                if (!state.exists) {
                    state.deinit(self.allocator);
                    return DatabaseError.NotFound;
                }
                const key_id = self.symbol_table.intern(key) catch {
                    state.deinit(self.allocator);
                    return DatabaseError.IoError;
                };
                const coerced_vec = self.validateAndCoerceScopedVector(state.labels, key_id, value) catch |err| {
                    state.deinit(self.allocator);
                    return err;
                };
                defer if (coerced_vec) |cv| self.allocator.free(cv);
                const store_val: PropertyValue = if (coerced_vec) |cv| .{ .vector_val = cv } else value;
                // The state is this call's own copy: change the one property
                // in it rather than copying every other one again.
                _ = editProperties(self.allocator, &state.properties, key_id, store_val) catch {
                    state.deinit(self.allocator);
                    return DatabaseError.OutOfMemory;
                };
                try self.storeNodeOverlayState(overlay, node_id, state);
                overlay.markDirty();
                return;
            }
        }

        // Get the existing node
        var existing_node = self.node_store.get(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer existing_node.deinit(self.allocator);

        const key_id = self.symbol_table.intern(key) catch {
            return DatabaseError.IoError;
        };
        const coerced_vec = try self.validateAndCoerceScopedVector(existing_node.labels, key_id, value);
        defer if (coerced_vec) |cv| self.allocator.free(cv);
        const store_val: PropertyValue = if (coerced_vec) |cv| .{ .vector_val = cv } else value;

        // Build new properties array with the updated/added property
        var new_props: std.ArrayListUnmanaged(node_mod.Property) = .empty;
        defer new_props.deinit(self.allocator);

        // Copy existing properties, replacing if key matches
        // Also capture old value for undo
        var found = false;
        var old_value: ?PropertyValue = null;
        for (existing_node.properties) |prop| {
            if (prop.key_id == key_id) {
                old_value = prop.value; // Capture old value for undo
                new_props.append(self.allocator, .{ .key_id = key_id, .value = store_val }) catch {
                    return DatabaseError.IoError;
                };
                found = true;
            } else {
                new_props.append(self.allocator, prop) catch {
                    return DatabaseError.IoError;
                };
            }
        }

        // Add new property if not found
        if (!found) {
            new_props.append(self.allocator, .{ .key_id = key_id, .value = store_val }) catch {
                return DatabaseError.IoError;
            };
        }

        // Update the node
        self.node_store.update(node_id, existing_node.labels, new_props.items) catch |err| {
            return mapNodeStoreError(err);
        };
        try self.replaceNodePropertyIndex(
            node_id,
            existing_node.labels,
            existing_node.properties,
            existing_node.labels,
            new_props.items,
        );
        self.noteForkTouchedNode(node_id);

        // Log to WAL and add undo entry if transaction is provided.
        // Every buffer below is sized from `wal_payload.*Size` helpers and
        // heap-allocated so STRING/BYTES property values of arbitrary
        // length round-trip through the write-ahead log. The previous
        // fixed [512]u8 / [2048]u8 stack buffers capped values at ~507
        // bytes and composite payloads at ~2 KiB.
        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                const old_value_bytes = try self.serializePropertyValueAlloc(old_value);
                defer if (old_value_bytes) |b| self.allocator.free(b);

                const new_value_bytes = try self.serializePropertyValueAlloc(store_val) orelse unreachable;
                defer self.allocator.free(new_value_bytes);

                const old_len = if (old_value_bytes) |b| b.len else 0;
                const payload_buf = self.allocator.alloc(
                    u8,
                    wal_payload.propertyUpdateSize(key.len, old_len, new_value_bytes.len),
                ) catch return DatabaseError.OutOfMemory;
                defer self.allocator.free(payload_buf);
                const payload = wal_payload.serializePropertyUpdate(
                    payload_buf,
                    node_id,
                    key,
                    old_value_bytes,
                    new_value_bytes,
                ) catch return DatabaseError.IoError;

                _ = tm.logOperation(t, .update, payload) catch {
                    return DatabaseError.IoError;
                };
                // Undo of update: store payload containing old value.
                // For new properties (found=false), undo is delete; for existing, restore old value.
                const undo_op: UndoOpType = if (found) .update else .insert;
                tm.addUndoEntry(t, undo_op, .property, node_id, 0, key_id, payload) catch {
                    return DatabaseError.IoError;
                };
            }
        }
    }

    /// Heap-allocate and serialize a PropertyValue into a fresh WAL-format
    /// byte slice. Returns null when `value` is null. Caller owns the
    /// returned memory and must free it.
    fn serializePropertyValueAlloc(self: *Self, value: ?PropertyValue) !?[]u8 {
        const v = value orelse return null;
        const size = wal_payload.propertyValueSize(v);
        const buf = self.allocator.alloc(u8, size) catch return DatabaseError.OutOfMemory;
        errdefer self.allocator.free(buf);
        const written = wal_payload.serializePropertyValueToBuf(buf, v) catch return DatabaseError.IoError;
        if (written != size) return DatabaseError.IoError;
        return buf;
    }

    /// Remove a property from a node.
    pub fn removeNodeProperty(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key: []const u8,
    ) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                var state = (try self.readVisibleNodeState(txn, node_id)) orelse return DatabaseError.NotFound;
                if (!state.exists) {
                    state.deinit(self.allocator);
                    return DatabaseError.NotFound;
                }
                const key_id = self.symbol_table.intern(key) catch {
                    state.deinit(self.allocator);
                    return DatabaseError.IoError;
                };
                _ = editProperties(self.allocator, &state.properties, key_id, null) catch {
                    state.deinit(self.allocator);
                    return DatabaseError.OutOfMemory;
                };
                try self.storeNodeOverlayState(overlay, node_id, state);
                overlay.markDirty();
                return;
            }
        }

        var existing_node = self.node_store.get(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer existing_node.deinit(self.allocator);

        const key_id = self.symbol_table.intern(key) catch {
            return DatabaseError.IoError;
        };

        // Find and capture the old value for undo
        var old_value: ?PropertyValue = null;
        for (existing_node.properties) |prop| {
            if (prop.key_id == key_id) {
                old_value = prop.value;
                break;
            }
        }

        // If property doesn't exist, nothing to remove
        if (old_value == null) return;

        // Build new properties array without the specified key
        var new_props: std.ArrayListUnmanaged(node_mod.Property) = .empty;
        defer new_props.deinit(self.allocator);

        for (existing_node.properties) |prop| {
            if (prop.key_id != key_id) {
                new_props.append(self.allocator, prop) catch {
                    return DatabaseError.IoError;
                };
            }
        }

        // Update the node
        self.node_store.update(node_id, existing_node.labels, new_props.items) catch |err| {
            return mapNodeStoreError(err);
        };
        try self.replaceNodePropertyIndex(
            node_id,
            existing_node.labels,
            existing_node.properties,
            existing_node.labels,
            new_props.items,
        );
        self.noteForkTouchedNode(node_id);

        // Log to WAL and add undo entry if transaction is provided.
        // Buffer sizes come from `wal_payload.*Size` helpers so arbitrarily
        // large old-value payloads fit (previously capped by [512]u8 and
        // [2048]u8 stack buffers at ~507 B and ~2 KiB respectively).
        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                const old_value_bytes = try self.serializePropertyValueAlloc(old_value);
                defer if (old_value_bytes) |b| self.allocator.free(b);

                const old_len = if (old_value_bytes) |b| b.len else 0;
                const payload_buf = self.allocator.alloc(
                    u8,
                    wal_payload.propertyUpdateSize(key.len, old_len, 0),
                ) catch return DatabaseError.OutOfMemory;
                defer self.allocator.free(payload_buf);
                // Serialize property delete for WAL (old value, no new value)
                const payload = wal_payload.serializePropertyUpdate(
                    payload_buf,
                    node_id,
                    key,
                    old_value_bytes,
                    &[_]u8{},
                ) catch return DatabaseError.IoError;

                _ = tm.logOperation(t, .delete, payload) catch {
                    return DatabaseError.IoError;
                };
                // Undo of delete is restore the old value
                tm.addUndoEntry(t, .delete, .property, node_id, 0, key_id, payload) catch {
                    return DatabaseError.IoError;
                };
            }
        }
    }

    /// Add a label to a node.
    pub fn addNodeLabel(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        label: []const u8,
    ) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                var state = (try self.readVisibleNodeState(txn, node_id)) orelse return DatabaseError.NotFound;
                defer state.deinit(self.allocator);
                if (!state.exists) return DatabaseError.NotFound;

                const label_id = self.symbol_table.intern(label) catch return DatabaseError.IoError;
                for (state.labels) |existing| {
                    if (existing == label_id) return;
                }

                var new_labels: std.ArrayListUnmanaged(symbols_mod.SymbolId) = .empty;
                errdefer new_labels.deinit(self.allocator);
                for (state.labels) |existing| {
                    new_labels.append(self.allocator, existing) catch return DatabaseError.OutOfMemory;
                }
                new_labels.append(self.allocator, label_id) catch return DatabaseError.OutOfMemory;

                var cloned_props = cloneProperties(self.allocator, state.properties) catch return DatabaseError.OutOfMemory;
                errdefer freeProperties(self.allocator, cloned_props);
                try self.validateAndCoerceNodePropertiesForLabels(new_labels.items, &cloned_props);

                try self.storeNodeOverlayState(overlay, node_id, .{
                    .exists = true,
                    .labels = new_labels.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory,
                    .properties = cloned_props,
                });
                overlay.markDirty();

                return;
            }
        }

        var existing_node = self.node_store.get(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer existing_node.deinit(self.allocator);

        const label_id = self.symbol_table.intern(label) catch {
            return DatabaseError.IoError;
        };

        // Check if label already exists
        for (existing_node.labels) |l| {
            if (l == label_id) return; // Already has this label
        }

        // Build new labels array with the added label
        var new_labels: std.ArrayList(symbols_mod.SymbolId) = .empty;
        defer new_labels.deinit(self.allocator);

        for (existing_node.labels) |l| {
            new_labels.append(self.allocator, l) catch {
                return DatabaseError.IoError;
            };
        }
        new_labels.append(self.allocator, label_id) catch {
            return DatabaseError.IoError;
        };

        var updated_props = cloneProperties(self.allocator, existing_node.properties) catch return DatabaseError.OutOfMemory;
        defer freeProperties(self.allocator, updated_props);
        try self.validateAndCoerceNodePropertiesForLabels(new_labels.items, &updated_props);

        // Update the node
        self.node_store.update(node_id, new_labels.items, updated_props) catch {
            return DatabaseError.IoError;
        };

        // Update label index
        self.label_index.add(label_id, node_id) catch {
            return DatabaseError.IoError;
        };
        try self.replaceNodePropertyIndex(
            node_id,
            existing_node.labels,
            existing_node.properties,
            new_labels.items,
            updated_props,
        );
        self.noteForkTouchedNode(node_id);

        // Log undo entry for transaction rollback
        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                var payload_buf: [512]u8 = undefined;
                const payload = wal_payload.serializeLabelAdd(&payload_buf, node_id, label) catch {
                    self.label_index.remove(label_id, node_id) catch {};
                    self.node_store.update(node_id, existing_node.labels, existing_node.properties) catch {};
                    return DatabaseError.IoError;
                };
                _ = tm.logOperation(t, .update, payload) catch |err| {
                    self.label_index.remove(label_id, node_id) catch {};
                    self.node_store.update(node_id, existing_node.labels, existing_node.properties) catch {};
                    return switch (err) {
                        TxnError.OutOfMemory => DatabaseError.OutOfMemory,
                        else => DatabaseError.IoError,
                    };
                };
                tm.addUndoEntry(t, .insert, .label, node_id, 0, label_id, null) catch |err| {
                    // Rollback: remove label from index and restore node
                    self.label_index.remove(label_id, node_id) catch {};
                    self.node_store.update(node_id, existing_node.labels, existing_node.properties) catch {};
                    return switch (err) {
                        TxnError.OutOfMemory => DatabaseError.OutOfMemory,
                        else => DatabaseError.IoError,
                    };
                };
            }
        }
    }

    /// Remove a label from a node.
    pub fn removeNodeLabel(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        label: []const u8,
    ) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                var state = (try self.readVisibleNodeState(txn, node_id)) orelse return DatabaseError.NotFound;
                defer state.deinit(self.allocator);
                if (!state.exists) return DatabaseError.NotFound;

                const label_id = self.symbol_table.lookup(label) catch return;

                var new_labels: std.ArrayListUnmanaged(symbols_mod.SymbolId) = .empty;
                errdefer new_labels.deinit(self.allocator);

                var found = false;
                for (state.labels) |existing| {
                    if (existing == label_id) {
                        found = true;
                    } else {
                        new_labels.append(self.allocator, existing) catch return DatabaseError.OutOfMemory;
                    }
                }
                if (!found) return;

                const owned_labels = new_labels.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
                const owned_properties = cloneProperties(self.allocator, state.properties) catch {
                    self.allocator.free(owned_labels);
                    return DatabaseError.OutOfMemory;
                };
                try self.storeNodeOverlayState(overlay, node_id, .{
                    .exists = true,
                    .labels = owned_labels,
                    .properties = owned_properties,
                });
                overlay.markDirty();

                return;
            }
        }

        var existing_node = self.node_store.get(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer existing_node.deinit(self.allocator);

        const label_id = self.symbol_table.lookup(label) catch {
            return; // Label doesn't exist, nothing to remove
        };

        // Build new labels array without the removed label
        var new_labels: std.ArrayList(symbols_mod.SymbolId) = .empty;
        defer new_labels.deinit(self.allocator);

        var found = false;
        for (existing_node.labels) |l| {
            if (l == label_id) {
                found = true;
            } else {
                new_labels.append(self.allocator, l) catch {
                    return DatabaseError.IoError;
                };
            }
        }

        if (!found) return; // Label wasn't on this node

        // Update the node
        self.node_store.update(node_id, new_labels.items, existing_node.properties) catch {
            return DatabaseError.IoError;
        };

        // Update label index
        self.label_index.remove(label_id, node_id) catch {
            return DatabaseError.IoError;
        };
        try self.replaceNodePropertyIndex(
            node_id,
            existing_node.labels,
            existing_node.properties,
            new_labels.items,
            existing_node.properties,
        );
        self.noteForkTouchedNode(node_id);

        // Log undo entry for transaction rollback
        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                var payload_buf: [512]u8 = undefined;
                const payload = wal_payload.serializeLabelRemove(&payload_buf, node_id, label) catch {
                    self.label_index.add(label_id, node_id) catch {};
                    self.node_store.update(node_id, existing_node.labels, existing_node.properties) catch {};
                    return DatabaseError.IoError;
                };
                _ = tm.logOperation(t, .update, payload) catch |err| {
                    self.label_index.add(label_id, node_id) catch {};
                    self.node_store.update(node_id, existing_node.labels, existing_node.properties) catch {};
                    return switch (err) {
                        TxnError.OutOfMemory => DatabaseError.OutOfMemory,
                        else => DatabaseError.IoError,
                    };
                };
                tm.addUndoEntry(t, .delete, .label, node_id, 0, label_id, null) catch |err| {
                    // Rollback: re-add label to index and restore node
                    self.label_index.add(label_id, node_id) catch {};
                    self.node_store.update(node_id, existing_node.labels, existing_node.properties) catch {};
                    return switch (err) {
                        TxnError.OutOfMemory => DatabaseError.OutOfMemory,
                        else => DatabaseError.IoError,
                    };
                };
            }
        }
    }

    /// Clear all properties from a node.
    pub fn clearNodeProperties(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
    ) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                var state = (try self.readVisibleNodeState(txn, node_id)) orelse return DatabaseError.NotFound;
                defer state.deinit(self.allocator);
                if (!state.exists) return DatabaseError.NotFound;

                try self.storeNodeOverlayState(overlay, node_id, .{
                    .exists = true,
                    .labels = cloneSymbolIds(self.allocator, state.labels) catch return DatabaseError.OutOfMemory,
                    .properties = self.allocator.alloc(node_mod.Property, 0) catch return DatabaseError.OutOfMemory,
                });
                overlay.markDirty();
                return;
            }
        }

        var existing_node = self.node_store.get(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer existing_node.deinit(self.allocator);

        // Update node with empty properties
        self.node_store.update(node_id, existing_node.labels, &[_]node_mod.Property{}) catch {
            return DatabaseError.IoError;
        };
        try self.replaceNodePropertyIndex(
            node_id,
            existing_node.labels,
            existing_node.properties,
            existing_node.labels,
            &.{},
        );
    }

    /// Get a property from a node.
    /// Note: The caller owns the returned PropertyValue and must call deinit on it
    /// for any heap-backed value to avoid memory leaks.
    pub fn getNodeProperty(
        self: *Self,
        node_id: NodeId,
        key: []const u8,
    ) !?PropertyValue {
        // Get the node
        var existing_node = self.node_store.get(node_id) catch |err| {
            return switch (err) {
                node_mod.NodeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer existing_node.deinit(self.allocator);

        const key_id = self.symbol_table.lookup(key) catch |err| {
            return switch (err) {
                symbols_mod.SymbolError.NotFound => null,
                else => DatabaseError.IoError,
            };
        };

        // Find the property and clone it
        for (existing_node.properties) |prop| {
            if (prop.key_id == key_id) {
                return prop.value.clone(self.allocator) catch return DatabaseError.OutOfMemory;
            }
        }

        return null;
    }

    pub fn getNodePropertyInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key: []const u8,
    ) DatabaseError!?PropertyValue {
        var state = (try self.readVisibleNodeState(txn, node_id)) orelse return null;
        defer state.deinit(self.allocator);
        if (!state.exists) return null;

        const key_id = self.symbol_table.lookup(key) catch |err| {
            return switch (err) {
                symbols_mod.SymbolError.NotFound => null,
                else => DatabaseError.IoError,
            };
        };

        for (state.properties) |prop| {
            if (prop.key_id == key_id) {
                return prop.value.clone(self.allocator) catch return DatabaseError.OutOfMemory;
            }
        }
        return null;
    }

    /// One property of a node as `txn` sees it, decoded into `allocator`;
    /// null when the node does not exist or lacks the property.
    ///
    /// For the query engine's per-row reads: it takes a resolved key id and
    /// decodes only the one value, where getNodePropertyInTxn copies the
    /// whole node and looks the key up again. `cache`, when given, keeps the
    /// last committed record read (see NodeStore.getPropertyCached); pass
    /// one only while nothing writes to the store.
    pub fn getNodePropertyByKeyInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key_id: symbols_mod.SymbolId,
        allocator: Allocator,
        cache: ?*node_mod.RecordCache,
    ) DatabaseError!?PropertyValue {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.node_states.getPtr(node_id)) |state| {
                    if (!state.exists) return null;
                    for (state.properties) |prop| {
                        if (prop.key_id == key_id) return prop.value.clone(allocator) catch return DatabaseError.OutOfMemory;
                    }
                    return null;
                }
            }
        }
        const found = if (cache) |c|
            self.node_store.getPropertyCached(c, node_id, key_id, allocator)
        else
            self.node_store.getProperty(node_id, key_id, allocator);
        return found catch |err| switch (err) {
            node_mod.NodeError.NotFound => null,
            node_mod.NodeError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
    }

    /// Whether a node has a label as `txn` sees it, answered from the label
    /// index rather than by reading the node. False for a node that does
    /// not exist.
    pub fn nodeHasLabelInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        label_id: symbols_mod.SymbolId,
    ) DatabaseError!bool {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.node_states.getPtr(node_id)) |state| {
                    return state.exists and containsSymbolId(state.labels, label_id);
                }
            }
        }
        return self.label_index.contains(label_id, node_id) catch |err| switch (err) {
            label_index_mod.LabelIndexError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
    }

    // ========================================================================
    // Vector Operations
    // ========================================================================

    /// Set a vector embedding on a node.
    /// The vector is stored in the vector storage and indexed in HNSW for similarity search.
    pub fn setNodeVector(
        self: *Self,
        node_id: NodeId,
        vector: []const f32,
    ) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;

        // A database created without a vector index has nowhere to put it.
        try self.validateVectorValue(vector);

        // Verify node exists
        if (!(try self.nodeExists(node_id))) {
            return DatabaseError.NotFound;
        }

        // HNSW stores the vector internally while indexing it for similarity search.
        if (self.hnsw_index) |*hnsw| {
            hnsw.insert(node_id, vector) catch |err| return mapHnswError(err);
        }
        self.noteForkTouchedNode(node_id);
    }

    pub fn setNodeVectorInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        vector: []const f32,
    ) DatabaseError!void {
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                try self.validateVectorValue(vector);
                if (!(try self.nodeExistsInTxn(txn, node_id))) return DatabaseError.NotFound;
                try self.storeVectorOverlayState(overlay, node_id, .{
                    .value = self.allocator.dupe(f32, vector) catch return DatabaseError.OutOfMemory,
                });
                overlay.markDirty();
                return;
            }
        }
        try self.setNodeVector(node_id, vector);
    }

    /// Remove a node's vector. The node keeps its labels and properties; it
    /// no longer reads back a vector and no vector search returns it.
    /// Removing a vector the node does not have, or on a database without a
    /// vector index, does nothing. `NotFound` if the node does not exist.
    pub fn removeNodeVector(self: *Self, node_id: NodeId) DatabaseError!void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (!(try self.nodeExists(node_id))) return DatabaseError.NotFound;
        if (self.hnsw_index) |*hnsw| {
            hnsw.remove(node_id) catch |err| return mapHnswError(err);
        }
        self.noteForkTouchedNode(node_id);
    }

    /// `removeNodeVector` in `txn`: the removal is visible to the
    /// transaction's own reads and searches at once, and to everyone else
    /// when it commits. It is logged and replayed as the removal that deleting
    /// a node logs.
    pub fn removeNodeVectorInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError!void {
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                if (!(try self.nodeExistsInTxn(txn, node_id))) return DatabaseError.NotFound;
                // Nothing staged and nothing committed: nothing to remove.
                if (self.hnsw_index == null) return;
                if (!overlay.vector_states.contains(node_id) and !self.baseHasVector(node_id)) return;
                try self.storeVectorOverlayState(overlay, node_id, .{ .absent = {} });
                overlay.markDirty();
                return;
            }
        }
        try self.removeNodeVector(node_id);
    }

    /// The vector visible to `txn` for a node, or null if it has none.
    ///
    /// Under the cosine metric, the default, the index stores each vector
    /// scaled to unit length and the file keeps no other copy, so a committed
    /// vector reads back normalised: storing (3, 4) reads back as (0.6, 0.8).
    /// The direction, and so every cosine distance, is unchanged. Under the
    /// euclidean and inner-product metrics vectors are stored as given. A
    /// vector written earlier in the same transaction and not yet committed
    /// reads back as written.
    pub fn getNodeVectorInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError!?[]f32 {
        var state = try self.readVisibleVectorState(txn, node_id);
        return switch (state) {
            .absent => blk: {
                state.deinit(self.allocator);
                break :blk null;
            },
            .value => |vector| vector,
        };
    }

    /// Whether the vector `txn` sees for a node is `vector`. A vector written
    /// in `txn` compares as written; a committed one as the index stores it,
    /// so under the cosine metric `vector` is first scaled to unit length, as
    /// storing it would.
    pub fn nodeVectorEqualsInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId, vector: []const f32) bool {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.vector_states.get(node_id)) |state| return switch (state) {
                    .absent => false,
                    .value => |pending| std.mem.eql(f32, pending, vector),
                };
            }
        }
        const hnsw = if (self.hnsw_index) |*h| h else return false;
        return hnsw.holdsVector(node_id, vector);
    }

    /// Score a transaction's pending vector exactly as the committed index
    /// would score it once stored, so pending and committed results rank on
    /// one scale.
    fn vectorDistanceForSearch(self: *Self, query_vector: []const f32, candidate: []const f32) f32 {
        if (self.hnsw_index) |*hnsw| {
            return hnsw.distanceForSearch(query_vector, candidate);
        }
        return vector_distance.euclideanDistance(query_vector, candidate);
    }

    /// The distance between two vectors under this database's vector metric,
    /// as a vector search would report it: what Cypher's `<=>` returns.
    /// Cosine when the database has no vector index.
    pub fn vectorDistance(self: *Self, a: []const f32, b: []const f32) f32 {
        std.debug.assert(a.len == b.len);
        const metric: VectorMetric = if (self.hnsw_index) |*hnsw| switch (hnsw.config.metric) {
            .euclidean => .euclidean,
            .inner_product => .dot_product,
            .cosine => .cosine,
        } else .cosine;
        return switch (metric) {
            .euclidean => vector_distance.euclideanDistance(a, b),
            .dot_product => vector_distance.innerProductDistance(a, b),
            else => vector_distance.cosineDistance(a, b),
        };
    }

    /// The vector index's configuration, or null when the database has none.
    pub fn vectorConfig(self: *const Self) ?VectorConfig {
        const hnsw = if (self.hnsw_index) |*h| h else return null;
        const quantization: VectorQuantization = if (self.vector_storage) |*vs|
            vs.quantizationMode()
        else
            .sq8;
        return .{
            .dimensions = hnsw.config.dimensions,
            .metric = switch (hnsw.config.metric) {
                .euclidean => .euclidean,
                .inner_product => .dot_product,
                .cosine => .cosine,
            },
            .m = hnsw.config.m,
            .m_max0 = hnsw.config.m_max0,
            .ef_construction = hnsw.config.ef_construction,
            .quantization = quantization,
        };
    }

    pub fn vectorSearchInTxn(
        self: *Self,
        txn: ?*Transaction,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
    ) DatabaseError![]VectorSearchResult {
        return self.vectorSearchWhereInTxn(txn, query_vector, k, ef_search, null);
    }

    /// The k nearest nodes `filter` allows (every node, when null), as `txn`
    /// sees them: its pending vectors in place of the committed ones, and
    /// without the nodes it deleted.
    pub fn vectorSearchWhereInTxn(
        self: *Self,
        txn: ?*Transaction,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        filter: ?VectorFilter,
    ) DatabaseError![]VectorSearchResult {
        return self.vectorSearchWhereBoundedInTxn(txn, query_vector, k, ef_search, filter, null);
    }

    pub fn vectorSearchWhereBoundedInTxn(
        self: *Self,
        txn: ?*Transaction,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        filter: ?VectorFilter,
        max_distance: ?f32,
    ) DatabaseError![]VectorSearchResult {
        try self.validateVectorValue(query_vector);

        const overlay = (if (txn) |t| self.getTxnOverlay(t) else null) orelse
            return self.vectorSearchWhereBounded(query_vector, k, ef_search, filter, max_distance);
        if (overlay.vector_states.count() == 0) {
            return self.vectorSearchWhereBounded(query_vector, k, ef_search, filter, max_distance);
        }

        const extra: u32 = @intCast(overlay.vector_states.count());
        const base_results = try self.vectorSearchWhereBounded(query_vector, k +| extra, ef_search, filter, max_distance);
        defer self.freeVectorSearchResults(base_results);

        var merged: std.ArrayListUnmanaged(VectorSearchResult) = .empty;
        errdefer merged.deinit(self.allocator);

        var seen: std.AutoHashMapUnmanaged(NodeId, void) = .{};
        defer seen.deinit(self.allocator);

        for (base_results) |result| {
            try seen.put(self.allocator, result.node_id, {});
            // The committed node exists (the search checked); only what
            // the transaction did to it can hide it.
            if (overlay.node_states.getPtr(result.node_id)) |state| {
                if (!state.exists) continue;
            }
            if (overlay.vector_states.get(result.node_id)) |state| {
                switch (state) {
                    .absent => continue,
                    .value => |vector| {
                        merged.append(self.allocator, .{
                            .node_id = result.node_id,
                            .distance = self.vectorDistanceForSearch(query_vector, vector),
                        }) catch return DatabaseError.OutOfMemory;
                    },
                }
                continue;
            }
            merged.append(self.allocator, result) catch return DatabaseError.OutOfMemory;
        }

        var overlay_iter = overlay.vector_states.iterator();
        while (overlay_iter.next()) |entry| {
            const node_id = entry.key_ptr.*;
            if (seen.contains(node_id)) continue;
            if (filter) |f| {
                if (!f.allows(node_id)) continue;
            }
            const vector = switch (entry.value_ptr.*) {
                .absent => continue,
                .value => |vector| vector,
            };
            if (!(try self.nodeVisibleInOverlay(overlay, node_id))) continue;
            merged.append(self.allocator, .{
                .node_id = node_id,
                .distance = self.vectorDistanceForSearch(query_vector, vector),
            }) catch return DatabaseError.OutOfMemory;
        }

        sortVectorResults(merged.items);
        if (merged.items.len > k) {
            merged.items.len = k;
        }
        return merged.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Whether a node exists for a transaction: as it left the node, or as
    /// committed when it did not touch it.
    fn nodeVisibleInOverlay(self: *Self, overlay: *TxnOverlay, node_id: NodeId) DatabaseError!bool {
        if (overlay.node_states.getPtr(node_id)) |state| return state.exists;
        return self.nodeExists(node_id);
    }

    fn sortVectorResults(results: []VectorSearchResult) void {
        std.mem.sort(VectorSearchResult, results, {}, struct {
            fn lessThan(_: void, lhs: VectorSearchResult, rhs: VectorSearchResult) bool {
                return lhs.distance < rhs.distance;
            }
        }.lessThan);
    }

    /// The k nearest of the nodes `ids` names (each once), as `txn` sees
    /// them. `member`, when given, tells whether a node is one of `ids`
    /// without the search building a set of them.
    ///
    /// A small set is measured node by node, which is exact; a larger one is
    /// searched through the graph with a filter (`vectorSearchWhereInTxn`),
    /// which costs less once the set is large enough that the beam finds its
    /// members quickly. `exactScanPays` is where one starts to cost less
    /// than the other.
    pub fn vectorSearchAmongInTxn(
        self: *Self,
        txn: ?*Transaction,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        ids: []const NodeId,
        member: ?VectorFilter,
    ) DatabaseError![]VectorSearchResult {
        return self.vectorSearchAmongBoundedInTxn(txn, query_vector, k, ef_search, ids, member, null);
    }

    pub fn vectorSearchAmongBoundedInTxn(
        self: *Self,
        txn: ?*Transaction,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        ids: []const NodeId,
        member: ?VectorFilter,
        max_distance: ?f32,
    ) DatabaseError![]VectorSearchResult {
        try self.validateVectorValue(query_vector);
        const hnsw = &(self.hnsw_index orelse return DatabaseError.MissingIndex);

        if (!exactScanPays(ids.len, hnsw.vector_count, ef_search orelse hnsw.config.ef_search, hnsw.config.m_max0)) {
            if (member) |m| return self.vectorSearchWhereBoundedInTxn(txn, query_vector, k, ef_search, m, max_distance);
            var set: std.AutoHashMapUnmanaged(NodeId, void) = .{};
            defer set.deinit(self.allocator);
            set.ensureTotalCapacity(self.allocator, @intCast(ids.len)) catch return DatabaseError.OutOfMemory;
            for (ids) |id| set.putAssumeCapacity(id, {});
            return self.vectorSearchWhereBoundedInTxn(txn, query_vector, k, ef_search, .{
                .context = &set,
                .allowsFn = struct {
                    fn allows(context: *const anyopaque, node_id: NodeId) bool {
                        const s: *const std.AutoHashMapUnmanaged(NodeId, void) = @ptrCast(@alignCast(context));
                        return s.contains(node_id);
                    }
                }.allows,
            }, max_distance);
        }

        const start_ns = @import("compat").nanoTimestamp();
        defer {
            _ = self.metrics.vector_searches_total.fetchAdd(1, .monotonic);
            self.metrics.vector_search_latency.recordNs(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));
        }

        const overlay = if (txn) |t| self.getTxnOverlay(t) else null;
        var merged: std.ArrayListUnmanaged(VectorSearchResult) = .empty;
        errdefer merged.deinit(self.allocator);
        var committed: std.ArrayListUnmanaged(NodeId) = .empty;
        defer committed.deinit(self.allocator);
        committed.ensureTotalCapacity(self.allocator, ids.len) catch return DatabaseError.OutOfMemory;

        for (ids) |id| {
            if (overlay) |o| {
                if (o.node_states.getPtr(id)) |state| {
                    if (!state.exists) continue;
                }
                if (o.vector_states.get(id)) |state| {
                    switch (state) {
                        .absent => {},
                        .value => |vector| {
                            if (try self.nodeVisibleInOverlay(o, id)) {
                                merged.append(self.allocator, .{
                                    .node_id = id,
                                    .distance = self.vectorDistanceForSearch(query_vector, vector),
                                }) catch return DatabaseError.OutOfMemory;
                            }
                        },
                    }
                    continue;
                }
            }
            committed.appendAssumeCapacity(id);
        }

        // The committed vectors, measured; a node the index still holds but
        // the store does not is skipped, as `vectorSearch` skips it.
        var want: u32 = k;
        while (true) {
            const raw = hnsw.searchExactBounded(query_vector, want, committed.items, max_distance) catch |err| return mapVectorSearchError(err);
            defer hnsw.freeResults(raw);
            const before = merged.items.len;
            var kept: u32 = 0;
            for (raw) |result| {
                if (kept >= k) break;
                if (!(try self.nodeExists(result.node_id))) continue;
                merged.append(self.allocator, result) catch return DatabaseError.OutOfMemory;
                kept += 1;
            }
            if (kept >= k or raw.len < want or want >= committed.items.len) break;
            merged.items.len = before;
            want = @intCast(@min(@as(u64, want) * 2, committed.items.len));
        }

        sortVectorResults(merged.items);
        if (merged.items.len > k) merged.items.len = k;
        return merged.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Whether measuring each of `count` nodes costs less than a filtered
    /// walk of a graph of `total` vectors that allows them.
    ///
    /// The walk visits roughly `ef * m_max0` nodes per beam's worth of
    /// members, and finds a member among every `total / count` it visits,
    /// so it measures about `ef * m_max0 * total / count` vectors against
    /// the scan's `count`. They cross where `count^2 = ef * m_max0 * total`;
    /// the constant is from measuring both at 10k and 100k vectors of 128
    /// dimensions (notes, item 9).
    pub fn exactScanPays(count: usize, total: u64, ef: u16, m_max0: u16) bool {
        const c: u128 = count;
        return c * c <= @as(u128, EXACT_SCAN_FACTOR) * ef * m_max0 * total;
    }

    /// The most nodes `exactScanPays` measures one by one.
    pub fn exactScanCount(total: u64, ef: u16, m_max0: u16) usize {
        const bound: u128 = @as(u128, EXACT_SCAN_FACTOR) * ef * m_max0 * total;
        return @intCast(std.math.sqrt(bound));
    }

    const EXACT_SCAN_FACTOR: u32 = 1;

    fn mapVectorSearchError(err: HnswError) DatabaseError {
        return switch (err) {
            HnswError.DimensionMismatch => DatabaseError.InvalidArgument,
            HnswError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
    }

    /// Search for similar vectors using HNSW index.
    /// Returns node IDs and distances sorted by similarity (closest first).
    pub fn vectorSearch(
        self: *Self,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
    ) DatabaseError![]VectorSearchResult {
        return self.vectorSearchWhere(query_vector, k, ef_search, null);
    }

    /// The k nearest committed nodes that `filter` allows (every node, when
    /// null), through the graph.
    pub fn vectorSearchWhere(
        self: *Self,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        filter: ?VectorFilter,
    ) DatabaseError![]VectorSearchResult {
        return self.vectorSearchWhereBounded(query_vector, k, ef_search, filter, null);
    }

    pub fn vectorSearchWhereBounded(
        self: *Self,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        filter: ?VectorFilter,
        max_distance: ?f32,
    ) DatabaseError![]VectorSearchResult {
        try self.validateVectorValue(query_vector);
        const hnsw = &(self.hnsw_index orelse return DatabaseError.MissingIndex);
        const start_ns = @import("compat").nanoTimestamp();
        defer {
            _ = self.metrics.vector_searches_total.fetchAdd(1, .monotonic);
            self.metrics.vector_search_latency.recordNs(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));
        }
        if (k == 0 or hnsw.vector_count == 0) {
            return self.allocator.alloc(VectorSearchResult, 0) catch return DatabaseError.OutOfMemory;
        }

        const beam: u64 = @max(k, ef_search orelse hnsw.config.ef_search);
        const max_limit: u32 = @intCast(@min(hnsw.vector_count, beam));

        // Request `k` first so two-stage SQ8 branch-and-bound rescores only the
        // finalists needed for `k` (while HNSW still walks the full `ef` beam).
        // Only widen to `max_limit` in the rare case an orphaned HNSW ID is skipped.
        var ask: u32 = @min(k, max_limit);
        while (true) {
            const raw_results = hnsw.searchFilteredBounded(query_vector, ask, ef_search, filter, max_distance) catch |err| {
                return switch (err) {
                    HnswError.EmptyIndex => self.allocator.alloc(VectorSearchResult, 0) catch return DatabaseError.OutOfMemory,
                    HnswError.NotFound => self.allocator.alloc(VectorSearchResult, 0) catch return DatabaseError.OutOfMemory,
                    HnswError.DimensionMismatch => DatabaseError.InvalidArgument,
                    HnswError.OutOfMemory => DatabaseError.OutOfMemory,
                    else => DatabaseError.IoError,
                };
            };
            defer hnsw.freeResults(raw_results);

            var filtered: std.ArrayListUnmanaged(VectorSearchResult) = .empty;
            errdefer filtered.deinit(self.allocator);

            for (raw_results) |result| {
                if (filtered.items.len >= k) break;
                if (!(try self.nodeExists(result.node_id))) continue;
                filtered.append(self.allocator, result) catch return DatabaseError.OutOfMemory;
            }

            if (filtered.items.len >= k or raw_results.len < ask or ask >= max_limit) {
                return filtered.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
            }
            filtered.deinit(self.allocator);
            ask = max_limit;
        }
    }

    /// Free vector search results allocated by vectorSearch.
    pub fn freeVectorSearchResults(self: *Self, results: []VectorSearchResult) void {
        self.allocator.free(results);
    }

    // ========================================================================
    // Scoped Per-(Label, property) Vector Indexes
    // ========================================================================

    pub const NodeVectorIndexConfig = struct {
        dimensions: u16,
        metric: VectorMetric = .cosine,
        m: u16 = 16,
        ef_construction: u16 = 200,
        quantization: VectorQuantization = .sq8,
    };

    pub const NodeVectorIndexInfo = struct {
        label: []u8,
        property: []u8,
        dimensions: u16,
        metric: VectorMetric,
        quantization: VectorQuantization = .sq8,
        m: u16,
        ef_construction: u16,
        has_sq8: bool,
    };

    pub const ScopedVectorIndex = struct {
        definition: VectorDefinition,
        vector_storage: VectorStorage,
        hnsw_tree: BTree,
        hnsw_index: HnswIndex,

        pub fn deinit(self: *ScopedVectorIndex) void {
            self.hnsw_index.deinit();
            self.vector_storage.deinit();
        }
    };

    fn vectorCatalog(self: *Self) ?VectorCatalog {
        const tree = if (self.property_index_catalog_tree) |*t| t else return null;
        return VectorCatalog.init(tree);
    }

    fn mapVectorCatalogError(err: VectorCatalogError) DatabaseError {
        return switch (err) {
            VectorCatalogError.NotFound => DatabaseError.MissingIndex,
            VectorCatalogError.AlreadyExists => DatabaseError.AlreadyExists,
            VectorCatalogError.InvalidData => DatabaseError.InvalidDatabase,
            VectorCatalogError.OutOfMemory => DatabaseError.OutOfMemory,
            VectorCatalogError.IoError => DatabaseError.IoError,
        };
    }

    fn sq8MetricFor(metric: VectorMetric) vector_distance.Sq8Metric {
        return switch (metric) {
            .cosine => .cosine,
            .euclidean => .euclidean,
            .dot_product => .inner_product,
            _ => .cosine,
        };
    }

    fn hnswConfigForDefinition(def: VectorDefinition) HnswConfig {
        return .{
            .dimensions = def.dimensions,
            .m = def.m,
            .m_max0 = def.m_max0,
            .ef_construction = def.ef_construction,
            .metric = switch (def.metric) {
                .euclidean => .euclidean,
                .dot_product => .inner_product,
                else => .cosine,
            },
        };
    }

    fn deinitScopedVectorIndexes(self: *Self) void {
        for (self.scoped_vector_indexes.items) |inst| {
            inst.deinit();
            self.allocator.destroy(inst);
        }
        self.scoped_vector_indexes.deinit(self.allocator);
        self.scoped_vector_indexes = .empty;
    }

    fn freeBTreePages(self: *Self, tree: *BTree) DatabaseError!void {
        const PageCollector = struct {
            allocator: Allocator,
            pages: std.ArrayListUnmanaged(PageId) = .empty,

            pub fn visit(ctx: *@This(), page_id: PageId, kind: BTree.PageKind) BTreeError!void {
                _ = kind;
                ctx.pages.append(ctx.allocator, page_id) catch return BTreeError.OutOfMemory;
            }
        };
        var collector = PageCollector{ .allocator = self.allocator };
        defer collector.pages.deinit(self.allocator);
        tree.forEachPage(&collector) catch |err| return switch (err) {
            BTreeError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
        for (collector.pages.items) |pid| {
            self.buffer_pool.freePage(pid) catch return DatabaseError.IoError;
        }
    }

    fn loadScopedVectorIndexes(self: *Self, read_only: bool) DatabaseError!void {
        var catalog = self.vectorCatalog() orelse return;
        var defs: std.ArrayListUnmanaged(VectorDefinition) = .empty;
        defer defs.deinit(self.allocator);

        {
            var iter: VectorCatalog.DefinitionIterator = undefined;
            catalog.iterate(.node, &iter) catch |err| return mapVectorCatalogError(err);
            defer iter.deinit();
            while (iter.next() catch |err| return mapVectorCatalogError(err)) |def| {
                defs.append(self.allocator, def) catch return DatabaseError.OutOfMemory;
            }
        }

        for (defs.items) |def| {
            if (def.vector_first_page == NULL_PAGE or def.hnsw_tree_root == NULL_PAGE) {
                return DatabaseError.InvalidDatabase;
            }
            const inst = self.allocator.create(ScopedVectorIndex) catch return DatabaseError.OutOfMemory;
            errdefer self.allocator.destroy(inst);

            const sq8_metric = sq8MetricFor(def.metric);
            inst.definition = def;
            inst.vector_storage = VectorStorage.openTwoTierQuantized(
                self.allocator,
                &self.buffer_pool,
                def.vector_first_page,
                def.vector_sq8_first_page,
                def.isSq8SyncValid(),
                def.dimensions,
                sq8_metric,
                def.quantization,
                !read_only,
            ) catch |err| return mapVectorStorageError(err);
            errdefer inst.vector_storage.deinit();

            inst.hnsw_tree = BTree.open(self.allocator, &self.buffer_pool, def.hnsw_tree_root);
            inst.hnsw_index = HnswIndex.init(
                self.allocator,
                &self.buffer_pool,
                &inst.vector_storage,
                hnswConfigForDefinition(def),
            );
            errdefer inst.hnsw_index.deinit();

            var loaded = false;
            if (inst.hnsw_index.loadFromTree(&inst.hnsw_tree, .big)) |ok| {
                loaded = ok;
            } else |_| {
                inst.hnsw_index.resetForRebuild();
            }

            if (!loaded) {
                try self.rebuildHnswIndex(&inst.vector_storage, &inst.hnsw_index);
            } else if (inst.vector_storage.hasSq8()) {
                var sq8_complete = true;
                var n_it = inst.hnsw_index.nodes.keyIterator();
                while (n_it.next()) |vid| {
                    if (inst.vector_storage.getSq8Location(vid.*) == null) {
                        sq8_complete = false;
                        break;
                    }
                }
                if (!sq8_complete) {
                    if (!read_only) {
                        inst.vector_storage.rebuildSq8FromF32(sq8_metric) catch |err| return mapVectorStorageError(err);
                    } else {
                        inst.vector_storage.sq8.?.deinit();
                        inst.vector_storage.sq8 = null;
                    }
                }
            }

            self.scoped_vector_indexes.append(self.allocator, inst) catch return DatabaseError.OutOfMemory;
        }
    }

    fn persistScopedVectorIndexes(self: *Self) DatabaseError!void {
        if (self.scoped_vector_indexes.items.len == 0 or self.read_only) return;
        var catalog = self.vectorCatalog() orelse return;
        for (self.scoped_vector_indexes.items) |inst| {
            if (inst.hnsw_index.dirty) {
                inst.hnsw_index.saveToTree(&inst.hnsw_tree, .big) catch return DatabaseError.IoError;
            }
            const sq8_page = inst.vector_storage.sq8FirstPage();
            const sq8_tag: u16 = if (sq8_page != NULL_PAGE) vector_catalog_mod.syncTagForQuantization(inst.definition.quantization) else 0;
            const tree_root = inst.hnsw_tree.getRootPage();
            if (inst.definition.vector_first_page != inst.vector_storage.first_page or
                inst.definition.vector_sq8_first_page != sq8_page or
                inst.definition.sq8_sync_tag != sq8_tag or
                inst.definition.hnsw_tree_root != tree_root)
            {
                inst.definition.vector_first_page = inst.vector_storage.first_page;
                inst.definition.vector_sq8_first_page = sq8_page;
                inst.definition.sq8_sync_tag = sq8_tag;
                inst.definition.hnsw_tree_root = tree_root;
                catalog.update(inst.definition) catch |err| return mapVectorCatalogError(err);
            }
        }
    }

    fn rebuildScopedVectorIndexes(self: *Self) DatabaseError!void {
        if (self.scoped_vector_indexes.items.len == 0) return;
        var catalog = self.vectorCatalog() orelse return;
        for (self.scoped_vector_indexes.items) |inst| {
            const def = inst.definition;
            self.freeBTreePages(&inst.hnsw_tree) catch {};
            inst.hnsw_index.freeAllPages() catch {};
            inst.vector_storage.freeAllPages() catch {};
            inst.deinit();

            const sq8_metric = sq8MetricFor(def.metric);
            inst.vector_storage = VectorStorage.initTwoTierQuantized(
                self.allocator,
                &self.buffer_pool,
                def.dimensions,
                sq8_metric,
                def.quantization,
            ) catch |err| return mapVectorStorageError(err);
            inst.hnsw_tree = BTree.init(self.allocator, &self.buffer_pool) catch return DatabaseError.IoError;
            inst.hnsw_index = HnswIndex.init(
                self.allocator,
                &self.buffer_pool,
                &inst.vector_storage,
                hnswConfigForDefinition(def),
            );
            try self.populateScopedVectorIndex(inst, true);
            inst.hnsw_index.saveToTree(&inst.hnsw_tree, .big) catch return DatabaseError.IoError;
            inst.definition.vector_first_page = inst.vector_storage.first_page;
            inst.definition.vector_sq8_first_page = inst.vector_storage.sq8FirstPage();
            inst.definition.sq8_sync_tag = if (inst.definition.vector_sq8_first_page != NULL_PAGE)
                vector_catalog_mod.syncTagForQuantization(def.quantization)
            else
                0;
            inst.definition.hnsw_tree_root = inst.hnsw_tree.getRootPage();
            catalog.update(inst.definition) catch |err| return mapVectorCatalogError(err);
        }
    }

    fn populateScopedVectorIndex(self: *Self, inst: *ScopedVectorIndex, skip_invalid: bool) DatabaseError!void {
        const node_ids = self.label_index.getNodesByLabel(inst.definition.scope_id) catch return DatabaseError.IoError;
        defer self.allocator.free(node_ids);
        if (node_ids.len == 0) return;

        const dims: usize = inst.definition.dimensions;
        const chunk_cap: usize = @min(node_ids.len, 256);
        const flat_vecs = self.allocator.alloc(f32, chunk_cap * dims) catch return DatabaseError.OutOfMemory;
        defer self.allocator.free(flat_vecs);
        const batch_items = self.allocator.alloc(hnsw_mod.HnswIndex.BatchItem, chunk_cap) catch return DatabaseError.OutOfMemory;
        defer self.allocator.free(batch_items);

        var buffered: usize = 0;
        for (node_ids) |node_id| {
            var state = (try self.readBaseNodeState(node_id)) orelse continue;
            defer state.deinit(self.allocator);

            const prop = findPropertyById(state.properties, inst.definition.property_id) orelse continue;
            const parsed = self.extractOrCoerceScopedVectorSlice(inst.definition.dimensions, prop.value) catch |err| {
                if (skip_invalid and err == DatabaseError.InvalidArgument) continue;
                return err;
            };
            defer if (parsed.owned) self.allocator.free(@constCast(parsed.slice));

            if (parsed.owned) {
                _ = editProperties(self.allocator, &state.properties, inst.definition.property_id, .{ .vector_val = parsed.slice }) catch return DatabaseError.OutOfMemory;
                self.node_store.update(node_id, state.labels, state.properties) catch |err| return mapNodeStoreError(err);
            }

            const dst = flat_vecs[buffered * dims .. (buffered + 1) * dims];
            @memcpy(dst, parsed.slice);
            batch_items[buffered] = .{ .vector_id = node_id, .vector = dst };
            buffered += 1;

            if (buffered == chunk_cap) {
                inst.hnsw_index.insertBatch(batch_items[0..buffered]) catch |err| return mapHnswError(err);
                buffered = 0;
            }
        }

        if (buffered > 0) {
            inst.hnsw_index.insertBatch(batch_items[0..buffered]) catch |err| return mapHnswError(err);
        }
    }

    const ExtractedVector = struct {
        slice: []const f32,
        owned: bool,
    };

    fn extractOrCoerceScopedVectorSlice(self: *Self, expected_dims: u16, value: PropertyValue) DatabaseError!ExtractedVector {
        switch (value) {
            .vector_val => |vec| {
                if (vec.len != expected_dims) return DatabaseError.InvalidArgument;
                for (vec) |c| {
                    if (!std.math.isFinite(c)) return DatabaseError.InvalidArgument;
                }
                return .{ .slice = vec, .owned = false };
            },
            .list_val => |items| {
                if (items.len != expected_dims) return DatabaseError.InvalidArgument;
                const buf = self.allocator.alloc(f32, items.len) catch return DatabaseError.OutOfMemory;
                for (items, 0..) |item, i| {
                    const c: f32 = switch (item) {
                        .int_val => |n| @floatFromInt(n),
                        .float_val => |f| @floatCast(f),
                        else => {
                            self.allocator.free(buf);
                            return DatabaseError.InvalidArgument;
                        },
                    };
                    if (!std.math.isFinite(c)) {
                        self.allocator.free(buf);
                        return DatabaseError.InvalidArgument;
                    }
                    buf[i] = c;
                }
                return .{ .slice = buf, .owned = true };
            },
            else => return DatabaseError.InvalidArgument,
        }
    }

    fn validateAndCoerceScopedVector(
        self: *Self,
        labels: []const symbols_mod.SymbolId,
        key_id: symbols_mod.SymbolId,
        value: PropertyValue,
    ) DatabaseError!?[]f32 {
        if (self.scoped_vector_indexes.items.len == 0) return null;
        var required_dims: ?u16 = null;
        for (self.scoped_vector_indexes.items) |inst| {
            if (inst.definition.property_id != key_id) continue;
            if (!containsSymbolId(labels, inst.definition.scope_id)) continue;
            if (required_dims) |dims| {
                if (dims != inst.definition.dimensions) return DatabaseError.InvalidArgument;
            } else {
                required_dims = inst.definition.dimensions;
            }
        }
        const dims = required_dims orelse return null;
        const extracted = try self.extractOrCoerceScopedVectorSlice(dims, value);
        if (extracted.owned) return @constCast(extracted.slice);
        return null;
    }

    fn validateAndCoerceNodePropertiesForLabels(
        self: *Self,
        labels: []const symbols_mod.SymbolId,
        properties: *[]node_mod.Property,
    ) DatabaseError!void {
        if (self.scoped_vector_indexes.items.len == 0) return;
        var idx: usize = 0;
        while (idx < properties.*.len) : (idx += 1) {
            const prop = properties.*[idx];
            if (try self.validateAndCoerceScopedVector(labels, prop.key_id, prop.value)) |coerced| {
                defer self.allocator.free(coerced);
                _ = editProperties(self.allocator, properties, prop.key_id, .{ .vector_val = coerced }) catch return DatabaseError.OutOfMemory;
            }
        }
    }

    fn extractStoredScopedVector(property_id: symbols_mod.SymbolId, properties: []const node_mod.Property) ?[]const f32 {
        const prop = findPropertyById(properties, property_id) orelse return null;
        return switch (prop.value) {
            .vector_val => |v| v,
            else => null,
        };
    }

    fn scopedVectorReplaceNode(
        self: *Self,
        node_id: NodeId,
        old_labels: []const symbols_mod.SymbolId,
        old_properties: []const node_mod.Property,
        new_labels: []const symbols_mod.SymbolId,
        new_properties: []const node_mod.Property,
    ) DatabaseError!void {
        if (self.scoped_vector_indexes.items.len == 0) return;
        for (self.scoped_vector_indexes.items) |inst| {
            const def = inst.definition;
            const was = if (containsSymbolId(old_labels, def.scope_id))
                extractStoredScopedVector(def.property_id, old_properties)
            else
                null;
            const now = if (containsSymbolId(new_labels, def.scope_id))
                extractStoredScopedVector(def.property_id, new_properties)
            else
                null;

            if (was == null and now == null) continue;
            if (was != null and now != null and
                was.?.len == now.?.len and
                std.mem.eql(u8, std.mem.sliceAsBytes(was.?), std.mem.sliceAsBytes(now.?)))
            {
                continue;
            }
            if (now) |vec| {
                if (vec.len == def.dimensions) {
                    inst.hnsw_index.insert(node_id, vec) catch |err| return mapHnswError(err);
                }
            } else if (was != null) {
                inst.hnsw_index.remove(node_id) catch |err| return mapHnswError(err);
            }
        }
    }

    pub fn createNodeVectorIndex(
        self: *Self,
        label: []const u8,
        property: []const u8,
        config: NodeVectorIndexConfig,
    ) DatabaseError!void {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (label.len == 0 or property.len == 0) return DatabaseError.InvalidArgument;
        if (!types.isValidVectorDimensions(config.dimensions)) return DatabaseError.InvalidArgument;
        if (config.m < 2 or config.m > 32) return DatabaseError.InvalidArgument;
        if (config.ef_construction == 0 or config.ef_construction > 4096) return DatabaseError.InvalidArgument;
        switch (config.metric) {
            .cosine, .euclidean, .dot_product => {},
            _ => return DatabaseError.InvalidArgument,
        }
        switch (config.quantization) {
            .sq8, .sq4, .bq1, .f32 => {},
            _ => return DatabaseError.InvalidArgument,
        }
        if (!config.quantization.isValidForDimensions(config.dimensions)) {
            return DatabaseError.InvalidArgument;
        }
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;
        if (self.hnsw_index != null and std.mem.eql(u8, property, "embedding")) {
            return DatabaseError.AlreadyExists;
        }

        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        try self.ensurePropertyIndexTreesForWrite();
        const scope_id = self.symbol_table.intern(label) catch return DatabaseError.IoError;
        const property_id = self.symbol_table.intern(property) catch return DatabaseError.IoError;

        var catalog = self.vectorCatalog() orelse return DatabaseError.IoError;
        if (catalog.has(.node, scope_id, property_id) catch |err| return mapVectorCatalogError(err)) {
            return DatabaseError.AlreadyExists;
        }

        const inst = self.allocator.create(ScopedVectorIndex) catch return DatabaseError.OutOfMemory;
        var owned_inst = true;
        errdefer if (owned_inst) self.allocator.destroy(inst);

        const sq8_metric = sq8MetricFor(config.metric);
        inst.vector_storage = VectorStorage.initTwoTierQuantized(
            self.allocator,
            &self.buffer_pool,
            config.dimensions,
            sq8_metric,
            config.quantization,
        ) catch |err| return mapVectorStorageError(err);
        errdefer if (owned_inst) {
            inst.vector_storage.freeAllPages() catch {};
            inst.vector_storage.deinit();
        };

        inst.hnsw_tree = BTree.init(self.allocator, &self.buffer_pool) catch return DatabaseError.IoError;
        errdefer if (owned_inst) {
            self.freeBTreePages(&inst.hnsw_tree) catch {};
        };

        const sq8_page = inst.vector_storage.sq8FirstPage();
        const valid_tag = vector_catalog_mod.syncTagForQuantization(config.quantization);
        inst.definition = .{
            .kind = .node,
            .scope_id = scope_id,
            .property_id = property_id,
            .dimensions = config.dimensions,
            .metric = config.metric,
            .quantization = config.quantization,
            .m = config.m,
            .m_max0 = config.m * 2,
            .ef_construction = config.ef_construction,
            .sq8_sync_tag = if (sq8_page != NULL_PAGE) valid_tag else 0,
            .vector_first_page = inst.vector_storage.first_page,
            .vector_sq8_first_page = sq8_page,
            .hnsw_tree_root = inst.hnsw_tree.getRootPage(),
        };

        inst.hnsw_index = HnswIndex.init(
            self.allocator,
            &self.buffer_pool,
            &inst.vector_storage,
            hnswConfigForDefinition(inst.definition),
        );
        errdefer if (owned_inst) {
            inst.hnsw_index.freeAllPages() catch {};
            inst.hnsw_index.deinit();
        };

        try self.populateScopedVectorIndex(inst, false);
        inst.hnsw_index.saveToTree(&inst.hnsw_tree, .big) catch return DatabaseError.IoError;
        inst.definition.vector_first_page = inst.vector_storage.first_page;
        inst.definition.vector_sq8_first_page = inst.vector_storage.sq8FirstPage();
        inst.definition.sq8_sync_tag = if (inst.definition.vector_sq8_first_page != NULL_PAGE) valid_tag else 0;
        inst.definition.hnsw_tree_root = inst.hnsw_tree.getRootPage();

        catalog.create(inst.definition) catch |err| return mapVectorCatalogError(err);
        errdefer if (owned_inst) {
            catalog.drop(.node, scope_id, property_id) catch {};
        };

        self.scoped_vector_indexes.append(self.allocator, inst) catch return DatabaseError.OutOfMemory;
        owned_inst = false;

        self.page_manager.raiseMinReaderVersion(page_mod.FileHeader.ReaderReason.ordered_property_index);
        if (config.quantization != .sq8) {
            self.page_manager.raiseMinReaderVersion(page_mod.FileHeader.ReaderReason.vector_quantization);
        }
        try self.sync();
        self.page_manager.sync() catch return DatabaseError.IoError;
        if (self.query_cache) |cache| cache.bumpSchemaVersion();
    }

    pub fn dropNodeVectorIndex(self: *Self, label: []const u8, property: []const u8) DatabaseError!void {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (label.len == 0 or property.len == 0) return DatabaseError.InvalidArgument;
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;

        const scope_id = self.symbol_table.lookup(label) catch |err| switch (err) {
            symbols_mod.SymbolError.NotFound => return DatabaseError.MissingIndex,
            else => return DatabaseError.IoError,
        };
        const property_id = self.symbol_table.lookup(property) catch |err| switch (err) {
            symbols_mod.SymbolError.NotFound => return DatabaseError.MissingIndex,
            else => return DatabaseError.IoError,
        };

        var found_idx: ?usize = null;
        for (self.scoped_vector_indexes.items, 0..) |inst, i| {
            if (inst.definition.scope_id == scope_id and inst.definition.property_id == property_id) {
                found_idx = i;
                break;
            }
        }
        const idx = found_idx orelse return DatabaseError.MissingIndex;
        var catalog = self.vectorCatalog() orelse return DatabaseError.MissingIndex;
        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();
        catalog.drop(.node, scope_id, property_id) catch |err| return mapVectorCatalogError(err);

        const inst = self.scoped_vector_indexes.orderedRemove(idx);
        self.freeBTreePages(&inst.hnsw_tree) catch {};
        inst.hnsw_index.freeAllPages() catch {};
        inst.vector_storage.freeAllPages() catch {};
        inst.deinit();
        self.allocator.destroy(inst);

        try self.sync();
        self.page_manager.sync() catch return DatabaseError.IoError;
        if (self.query_cache) |cache| cache.bumpSchemaVersion();
    }

    pub fn hasNodeVectorIndex(self: *Self, label: []const u8, property: []const u8) DatabaseError!bool {
        if (label.len == 0 or property.len == 0) return DatabaseError.InvalidArgument;
        return self.findScopedVectorIndex(label, property) != null;
    }

    pub fn findScopedVectorIndexById(
        self: *const Self,
        scope_id: symbols_mod.SymbolId,
        property_id: symbols_mod.SymbolId,
    ) ?*ScopedVectorIndex {
        for (self.scoped_vector_indexes.items) |inst| {
            if (inst.definition.scope_id == scope_id and inst.definition.property_id == property_id) {
                return inst;
            }
        }
        return null;
    }

    pub fn findScopedVectorIndex(self: *Self, label: []const u8, property: []const u8) ?*ScopedVectorIndex {
        const scope_id = self.symbol_table.lookup(label) catch return null;
        const property_id = self.symbol_table.lookup(property) catch return null;
        return self.findScopedVectorIndexById(scope_id, property_id);
    }

    pub fn hasAnyScopedVectorIndexForProperty(self: *Self, property: []const u8) bool {
        if (self.scoped_vector_indexes.items.len == 0) return false;
        const property_id = self.symbol_table.lookup(property) catch return false;
        for (self.scoped_vector_indexes.items) |inst| {
            if (inst.definition.property_id == property_id) return true;
        }
        return false;
    }

    pub fn listNodeVectorIndexes(self: *Self, allocator: Allocator) DatabaseError![]NodeVectorIndexInfo {
        var list: std.ArrayListUnmanaged(NodeVectorIndexInfo) = .empty;
        errdefer {
            for (list.items) |info| {
                allocator.free(info.label);
                allocator.free(info.property);
            }
            list.deinit(allocator);
        }
        for (self.scoped_vector_indexes.items) |inst| {
            const label_str = self.symbol_table.resolve(inst.definition.scope_id) catch return DatabaseError.IoError;
            defer self.symbol_table.freeString(label_str);
            const prop_str = self.symbol_table.resolve(inst.definition.property_id) catch return DatabaseError.IoError;
            defer self.symbol_table.freeString(prop_str);

            const owned_label = allocator.dupe(u8, label_str) catch return DatabaseError.OutOfMemory;
            errdefer allocator.free(owned_label);
            const owned_prop = allocator.dupe(u8, prop_str) catch return DatabaseError.OutOfMemory;
            errdefer allocator.free(owned_prop);

            list.append(allocator, .{
                .label = owned_label,
                .property = owned_prop,
                .dimensions = inst.definition.dimensions,
                .metric = inst.definition.metric,
                .quantization = inst.definition.quantization,
                .m = inst.definition.m,
                .ef_construction = inst.definition.ef_construction,
                .has_sq8 = inst.vector_storage.hasSq8(),
            }) catch return DatabaseError.OutOfMemory;
        }
        return list.toOwnedSlice(allocator) catch return DatabaseError.OutOfMemory;
    }

    pub fn freeNodeVectorIndexInfos(allocator: Allocator, infos: []NodeVectorIndexInfo) void {
        for (infos) |info| {
            allocator.free(info.label);
            allocator.free(info.property);
        }
        allocator.free(infos);
    }

    fn resolveScopedIndexForNodeKeyInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key: []const u8,
    ) DatabaseError!?*ScopedVectorIndex {
        var state = (try self.readVisibleNodeState(txn, node_id)) orelse return DatabaseError.NotFound;
        defer state.deinit(self.allocator);
        if (!state.exists) return DatabaseError.NotFound;
        if (self.scoped_vector_indexes.items.len == 0) return null;
        const prop_id = self.symbol_table.lookup(key) catch |err| switch (err) {
            symbols_mod.SymbolError.NotFound => return null,
            else => return DatabaseError.IoError,
        };

        var matched: ?*ScopedVectorIndex = null;
        for (self.scoped_vector_indexes.items) |inst| {
            if (inst.definition.property_id != prop_id) continue;
            if (!containsSymbolId(state.labels, inst.definition.scope_id)) continue;
            if (matched) |prev| {
                if (prev.definition.dimensions != inst.definition.dimensions) {
                    return DatabaseError.InvalidArgument;
                }
            } else {
                matched = inst;
            }
        }
        return matched;
    }

    pub fn setNodeVectorByKeyInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key: ?[]const u8,
        vector: []const f32,
    ) DatabaseError!void {
        const eff_key = if (key) |k| (if (k.len == 0) "embedding" else k) else "embedding";
        if (std.mem.eql(u8, eff_key, "embedding") and self.hnsw_index != null) {
            return self.setNodeVectorInTxn(txn, node_id, vector);
        }
        const inst = (try self.resolveScopedIndexForNodeKeyInTxn(txn, node_id, eff_key)) orelse
            return DatabaseError.MissingIndex;
        try validateVectorSliceForDimensions(vector, inst.definition.dimensions);
        self.setNodeProperty(txn, node_id, eff_key, .{ .vector_val = vector }) catch |err| return switch (err) {
            error.OutOfMemory => DatabaseError.OutOfMemory,
            error.NotFound => DatabaseError.NotFound,
            error.PermissionDenied => DatabaseError.PermissionDenied,
            error.TransactionNotActive => DatabaseError.TransactionNotActive,
            error.TransactionReadOnly => DatabaseError.TransactionReadOnly,
            error.InvalidArgument => DatabaseError.InvalidArgument,
            else => DatabaseError.IoError,
        };
    }

    pub fn hasNodeVectorByKeyInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key: ?[]const u8,
    ) DatabaseError!bool {
        if (!(try self.nodeExistsInTxn(txn, node_id))) return DatabaseError.NotFound;
        const eff_key = if (key) |k| (if (k.len == 0) "embedding" else k) else "embedding";

        if (std.mem.eql(u8, eff_key, "embedding") and self.hnsw_index != null) {
            const has_global = blk: {
                if (txn) |t| {
                    if (self.getTxnOverlay(t)) |overlay| {
                        if (overlay.vector_states.get(node_id)) |state| {
                            break :blk switch (state) {
                                .absent => false,
                                .value => true,
                            };
                        }
                    }
                }
                break :blk self.baseHasVector(node_id);
            };
            if (has_global) return true;
        }

        const inst = (try self.resolveScopedIndexForNodeKeyInTxn(txn, node_id, eff_key)) orelse return false;
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.node_states.getPtr(node_id)) |state| {
                    if (!state.exists) return DatabaseError.NotFound;
                    if (extractStoredScopedVector(inst.definition.property_id, state.properties)) |vec| {
                        return vec.len == inst.definition.dimensions;
                    }
                    return false;
                }
            }
        }
        return inst.hnsw_index.getNode(node_id) != null;
    }

    pub fn nodeHasPropertyValueInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key: []const u8,
        expected: PropertyValue,
    ) bool {
        if (key.len == 0) return false;
        const key_sym: ?symbols_mod.SymbolId = self.symbol_table.lookup(key) catch null;
        if (key_sym == null) {
            return expected == .null_val and (self.nodeExistsInTxn(txn, node_id) catch false);
        }
        var stack_buf: [512]u8 = undefined;
        var fba = std.heap.FixedBufferAllocator.init(&stack_buf);
        if (self.getNodePropertyByKeyInTxn(txn, node_id, key_sym.?, fba.allocator(), null)) |val_opt| {
            if (val_opt) |val| {
                return propertyValueEqual(val, expected);
            }
            return expected == .null_val and (self.nodeExistsInTxn(txn, node_id) catch false);
        } else |_| {
            const val_opt = (self.getNodePropertyInTxn(txn, node_id, key) catch return false) orelse {
                return expected == .null_val and (self.nodeExistsInTxn(txn, node_id) catch false);
            };
            defer {
                var owned = val_opt;
                owned.deinit(self.allocator);
            }
            return propertyValueEqual(val_opt, expected);
        }
    }

    pub fn ftsSearchFilteredInTxn(
        self: *Self,
        txn: ?*Transaction,
        label: []const u8,
        fts_property: []const u8,
        query_text: []const u8,
        limit: u32,
        filter_property: []const u8,
        filter_value: PropertyValue,
    ) DatabaseError![]FtsSearchResult {
        if (label.len == 0 or fts_property.len == 0 or filter_property.len == 0) {
            return DatabaseError.InvalidArgument;
        }
        if (filter_value != .null_val and (try self.hasNodePropertyIndex(label, filter_property))) {
            const definition = try self.ftsDefinitionFor(.node, label, fts_property, false);
            var catalog = self.ftsCatalog() orelse return DatabaseError.MissingIndex;
            if (!(catalog.has(definition) catch |err| return mapFtsCatalogError(err))) {
                return DatabaseError.MissingIndex;
            }

            const allowed_ids = try self.findNodesByLabelProperty(
                txn,
                label,
                filter_property,
                filter_value,
                std.math.maxInt(usize),
            );
            defer self.allocator.free(allowed_ids);
            if (allowed_ids.len == 0 or limit == 0) {
                return self.allocator.alloc(FtsSearchResult, 0) catch return DatabaseError.OutOfMemory;
            }

            var set: std.AutoHashMapUnmanaged(NodeId, void) = .{};
            defer set.deinit(self.allocator);
            set.ensureTotalCapacity(self.allocator, @intCast(allowed_ids.len)) catch return DatabaseError.OutOfMemory;
            for (allowed_ids) |id| set.putAssumeCapacity(id, {});

            return self.ftsSearchDefinitionWhereInTxn(txn, definition, query_text, limit, .{
                .context = &set,
                .allowsFn = struct {
                    fn allows(ctx: *const anyopaque, doc_id: NodeId) bool {
                        const s: *const std.AutoHashMapUnmanaged(NodeId, void) = @ptrCast(@alignCast(ctx));
                        return s.contains(doc_id);
                    }
                }.allows,
            });
        }

        const PredCtx = struct {
            db: *Self,
            txn: ?*Transaction,
            prop: []const u8,
            val: PropertyValue,

            fn allows(raw: *const anyopaque, doc_id: NodeId) bool {
                const c: *const @This() = @ptrCast(@alignCast(raw));
                return c.db.nodeHasPropertyValueInTxn(c.txn, doc_id, c.prop, c.val);
            }
        };
        const pred = PredCtx{
            .db = self,
            .txn = txn,
            .prop = filter_property,
            .val = filter_value,
        };
        return self.ftsSearchIndexWhereInTxn(txn, .node, label, fts_property, query_text, limit, .{
            .context = &pred,
            .allowsFn = PredCtx.allows,
        });
    }

    pub fn vectorSearchFilteredInTxn(
        self: *Self,
        txn: ?*Transaction,
        label: ?[]const u8,
        vector_property: ?[]const u8,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        filter_property: []const u8,
        filter_value: PropertyValue,
    ) DatabaseError![]VectorSearchResult {
        if (filter_property.len == 0) return DatabaseError.InvalidArgument;
        const clean_label: ?[]const u8 = if (label) |l| (if (l.len > 0) l else null) else null;
        const clean_vprop: ?[]const u8 = if (vector_property) |vp| (if (vp.len > 0) vp else null) else null;

        if (clean_label == null and clean_vprop != null and !std.mem.eql(u8, clean_vprop.?, "embedding")) {
            return DatabaseError.InvalidArgument;
        }

        if (clean_label) |lbl| {
            var scoped_inst: ?*ScopedVectorIndex = null;
            if (clean_vprop) |vprop| {
                scoped_inst = self.findScopedVectorIndex(lbl, vprop) orelse blk: {
                    if (std.mem.eql(u8, vprop, "embedding") and self.hnsw_index != null) break :blk null;
                    return DatabaseError.MissingIndex;
                };
            }

            if (filter_value != .null_val and (try self.hasNodePropertyIndex(lbl, filter_property))) {
                const allowed_ids = try self.findNodesByLabelProperty(
                    txn,
                    lbl,
                    filter_property,
                    filter_value,
                    std.math.maxInt(usize),
                );
                defer self.allocator.free(allowed_ids);

                if (scoped_inst) |inst| {
                    return self.scopedVectorSearchAmongBoundedInTxn(inst, txn, query_vector, k, ef_search, allowed_ids, null, null);
                }
                return self.vectorSearchAmongBoundedInTxn(txn, query_vector, k, ef_search, allowed_ids, null, null);
            }

            const ScopedPredCtx = struct {
                db: *Self,
                txn: ?*Transaction,
                label_sym: ?symbols_mod.SymbolId,
                require_label: bool,
                prop: []const u8,
                val: PropertyValue,

                fn allows(raw: *const anyopaque, node_id: NodeId) bool {
                    const c: *const @This() = @ptrCast(@alignCast(raw));
                    if (c.require_label) {
                        const lsym = c.label_sym orelse return false;
                        var state = (c.db.readVisibleNodeState(c.txn, node_id) catch return false) orelse return false;
                        defer state.deinit(c.db.allocator);
                        if (!state.exists or !containsSymbolId(state.labels, lsym)) return false;
                    }
                    return c.db.nodeHasPropertyValueInTxn(c.txn, node_id, c.prop, c.val);
                }
            };

            const label_sym: ?symbols_mod.SymbolId = self.symbol_table.lookup(lbl) catch null;
            const pred = ScopedPredCtx{
                .db = self,
                .txn = txn,
                .label_sym = label_sym,
                .require_label = scoped_inst == null,
                .prop = filter_property,
                .val = filter_value,
            };
            const filter = VectorFilter{
                .context = &pred,
                .allowsFn = ScopedPredCtx.allows,
            };
            const eff_ef: ?u16 = if (ef_search) |ef| ef else @intCast(@min(@max(@as(u32, k) * 4, 256), std.math.maxInt(u16)));
            if (scoped_inst) |inst| {
                return self.scopedVectorSearchWhereExhaustiveInTxn(inst, txn, query_vector, k, eff_ef, filter, null);
            }
            return self.vectorSearchWhereExhaustiveInTxn(txn, query_vector, k, eff_ef, filter, null);
        }

        const GlobalPredCtx = struct {
            db: *Self,
            txn: ?*Transaction,
            prop: []const u8,
            val: PropertyValue,

            fn allows(raw: *const anyopaque, node_id: NodeId) bool {
                const c: *const @This() = @ptrCast(@alignCast(raw));
                return c.db.nodeHasPropertyValueInTxn(c.txn, node_id, c.prop, c.val);
            }
        };
        const pred = GlobalPredCtx{
            .db = self,
            .txn = txn,
            .prop = filter_property,
            .val = filter_value,
        };
        const eff_ef: ?u16 = if (ef_search) |ef| ef else @intCast(@min(@max(@as(u32, k) * 4, 256), std.math.maxInt(u16)));
        return self.vectorSearchWhereExhaustiveInTxn(txn, query_vector, k, eff_ef, .{
            .context = &pred,
            .allowsFn = GlobalPredCtx.allows,
        }, null);
    }

    pub fn vectorSearchWhereExhaustiveInTxn(
        self: *Self,
        txn: ?*Transaction,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        filter: ?VectorFilter,
        max_distance: ?f32,
    ) DatabaseError![]VectorSearchResult {
        const hits = try self.vectorSearchWhereBoundedInTxn(txn, query_vector, k, ef_search, filter, max_distance);
        const f = filter orelse return hits;
        if (hits.len >= k) return hits;

        const hnsw = &(self.hnsw_index orelse return hits);
        var allowed: std.ArrayListUnmanaged(NodeId) = .empty;
        defer allowed.deinit(self.allocator);
        var seen: std.AutoHashMapUnmanaged(NodeId, void) = .{};
        defer seen.deinit(self.allocator);

        var key_it = hnsw.nodes.keyIterator();
        while (key_it.next()) |nid_ptr| {
            const nid = nid_ptr.*;
            seen.put(self.allocator, nid, {}) catch {
                self.freeVectorSearchResults(hits);
                return DatabaseError.OutOfMemory;
            };
            if (f.allows(nid)) {
                allowed.append(self.allocator, nid) catch {
                    self.freeVectorSearchResults(hits);
                    return DatabaseError.OutOfMemory;
                };
            }
        }
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                var ov_it = overlay.vector_states.keyIterator();
                while (ov_it.next()) |nid_ptr| {
                    const nid = nid_ptr.*;
                    const gop = seen.getOrPut(self.allocator, nid) catch {
                        self.freeVectorSearchResults(hits);
                        return DatabaseError.OutOfMemory;
                    };
                    if (!gop.found_existing and f.allows(nid)) {
                        allowed.append(self.allocator, nid) catch {
                            self.freeVectorSearchResults(hits);
                            return DatabaseError.OutOfMemory;
                        };
                    }
                }
            }
        }
        if (allowed.items.len <= hits.len) return hits;
        self.freeVectorSearchResults(hits);
        return self.vectorSearchAmongBoundedInTxn(txn, query_vector, k, ef_search, allowed.items, f, max_distance);
    }

    pub fn scopedVectorSearchWhereExhaustiveInTxn(
        self: *Self,
        inst: *ScopedVectorIndex,
        txn: ?*Transaction,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        filter: ?VectorFilter,
        max_distance: ?f32,
    ) DatabaseError![]VectorSearchResult {
        const hits = try self.scopedVectorSearchWhereBoundedInTxn(inst, txn, query_vector, k, ef_search, filter, max_distance);
        const f = filter orelse return hits;
        if (hits.len >= k) return hits;

        var allowed: std.ArrayListUnmanaged(NodeId) = .empty;
        defer allowed.deinit(self.allocator);
        var seen: std.AutoHashMapUnmanaged(NodeId, void) = .{};
        defer seen.deinit(self.allocator);

        var key_it = inst.hnsw_index.nodes.keyIterator();
        while (key_it.next()) |nid_ptr| {
            const nid = nid_ptr.*;
            seen.put(self.allocator, nid, {}) catch {
                self.freeVectorSearchResults(hits);
                return DatabaseError.OutOfMemory;
            };
            if (f.allows(nid)) {
                allowed.append(self.allocator, nid) catch {
                    self.freeVectorSearchResults(hits);
                    return DatabaseError.OutOfMemory;
                };
            }
        }
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                var ov_it = overlay.node_states.keyIterator();
                while (ov_it.next()) |nid_ptr| {
                    const nid = nid_ptr.*;
                    const gop = seen.getOrPut(self.allocator, nid) catch {
                        self.freeVectorSearchResults(hits);
                        return DatabaseError.OutOfMemory;
                    };
                    if (!gop.found_existing and f.allows(nid)) {
                        allowed.append(self.allocator, nid) catch {
                            self.freeVectorSearchResults(hits);
                            return DatabaseError.OutOfMemory;
                        };
                    }
                }
            }
        }
        if (allowed.items.len <= hits.len) return hits;
        self.freeVectorSearchResults(hits);
        return self.scopedVectorSearchAmongBoundedInTxn(inst, txn, query_vector, k, ef_search, allowed.items, f, max_distance);
    }

    pub fn getNodeVectorByKeyInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key: ?[]const u8,
    ) DatabaseError!?[]f32 {
        if (!(try self.nodeExistsInTxn(txn, node_id))) return DatabaseError.NotFound;
        const eff_key = if (key) |k| (if (k.len == 0) "embedding" else k) else "embedding";
        if (std.mem.eql(u8, eff_key, "embedding") and self.hnsw_index != null) {
            return self.getNodeVectorInTxn(txn, node_id);
        }
        if (self.scoped_vector_indexes.items.len == 0) {
            if (std.mem.eql(u8, eff_key, "embedding")) {
                if (!(try self.nodeExistsInTxn(txn, node_id))) return DatabaseError.NotFound;
                return null;
            }
            return DatabaseError.MissingIndex;
        }
        const inst = (try self.resolveScopedIndexForNodeKeyInTxn(txn, node_id, eff_key)) orelse {
            if (std.mem.eql(u8, eff_key, "embedding")) return null;
            return DatabaseError.MissingIndex;
        };

        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.node_states.getPtr(node_id)) |state| {
                    if (!state.exists) return DatabaseError.NotFound;
                    if (extractStoredScopedVector(inst.definition.property_id, state.properties)) |vec| {
                        return self.allocator.dupe(f32, vec) catch return DatabaseError.OutOfMemory;
                    }
                    return null;
                }
            }
        }
        if (inst.hnsw_index.nodes.get(node_id)) |entry| {
            const borrowed = inst.vector_storage.borrowByLocation(entry.vector_loc) catch return DatabaseError.IoError;
            defer borrowed.release();
            return self.allocator.dupe(f32, borrowed.data) catch return DatabaseError.OutOfMemory;
        }
        return null;
    }

    pub fn removeNodeVectorByKeyInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        key: ?[]const u8,
    ) DatabaseError!void {
        const eff_key = if (key) |k| (if (k.len == 0) "embedding" else k) else "embedding";
        if (std.mem.eql(u8, eff_key, "embedding") and self.hnsw_index != null) {
            return self.removeNodeVectorInTxn(txn, node_id);
        }
        if (self.scoped_vector_indexes.items.len == 0 and std.mem.eql(u8, eff_key, "embedding")) {
            return self.removeNodeVectorInTxn(txn, node_id);
        }
        _ = (try self.resolveScopedIndexForNodeKeyInTxn(txn, node_id, eff_key)) orelse {
            if (std.mem.eql(u8, eff_key, "embedding")) return self.removeNodeVectorInTxn(txn, node_id);
            return DatabaseError.MissingIndex;
        };
        self.removeNodeProperty(txn, node_id, eff_key) catch |err| return switch (err) {
            error.OutOfMemory => DatabaseError.OutOfMemory,
            error.NotFound => DatabaseError.NotFound,
            error.PermissionDenied => DatabaseError.PermissionDenied,
            error.TransactionNotActive => DatabaseError.TransactionNotActive,
            error.TransactionReadOnly => DatabaseError.TransactionReadOnly,
            else => DatabaseError.IoError,
        };
    }

    fn validateVectorSliceForDimensions(vector: []const f32, expected_dims: u16) DatabaseError!void {
        if (!types.isValidVectorDimensions(vector.len)) return DatabaseError.InvalidArgument;
        if (vector.len != expected_dims) return DatabaseError.InvalidArgument;
        for (vector) |component| {
            if (!std.math.isFinite(component)) return DatabaseError.InvalidArgument;
        }
    }

    pub fn vectorDistanceWithMetric(metric: VectorMetric, a: []const f32, b: []const f32) f32 {
        std.debug.assert(a.len == b.len);
        return switch (metric) {
            .euclidean => vector_distance.euclideanDistance(a, b),
            .dot_product => vector_distance.innerProductDistance(a, b),
            else => vector_distance.cosineDistance(a, b),
        };
    }

    pub fn scopedVectorSearchInTxn(
        self: *Self,
        txn: ?*Transaction,
        label: []const u8,
        property: []const u8,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
    ) DatabaseError![]VectorSearchResult {
        const inst = self.findScopedVectorIndex(label, property) orelse return DatabaseError.MissingIndex;
        return self.scopedVectorSearchWhereBoundedInTxn(inst, txn, query_vector, k, ef_search, null, null);
    }

    pub fn scopedVectorSearchWhereBounded(
        self: *Self,
        inst: *ScopedVectorIndex,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        filter: ?VectorFilter,
        max_distance: ?f32,
    ) DatabaseError![]VectorSearchResult {
        try validateVectorSliceForDimensions(query_vector, inst.definition.dimensions);
        const start_ns = @import("compat").nanoTimestamp();
        defer {
            _ = self.metrics.vector_searches_total.fetchAdd(1, .monotonic);
            self.metrics.vector_search_latency.recordNs(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));
        }
        const hnsw = &inst.hnsw_index;
        if (k == 0 or hnsw.vector_count == 0) {
            return self.allocator.alloc(VectorSearchResult, 0) catch return DatabaseError.OutOfMemory;
        }

        const beam: u64 = @max(k, ef_search orelse hnsw.config.ef_search);
        const max_limit: u32 = @intCast(@min(hnsw.vector_count, beam));

        var ask: u32 = @min(k, max_limit);
        while (true) {
            const raw_results = hnsw.searchFilteredBounded(query_vector, ask, ef_search, filter, max_distance) catch |err| {
                return switch (err) {
                    HnswError.EmptyIndex, HnswError.NotFound => self.allocator.alloc(VectorSearchResult, 0) catch return DatabaseError.OutOfMemory,
                    HnswError.DimensionMismatch => DatabaseError.InvalidArgument,
                    HnswError.OutOfMemory => DatabaseError.OutOfMemory,
                    else => DatabaseError.IoError,
                };
            };
            defer hnsw.freeResults(raw_results);

            var filtered: std.ArrayListUnmanaged(VectorSearchResult) = .empty;
            errdefer filtered.deinit(self.allocator);

            for (raw_results) |result| {
                if (filtered.items.len >= k) break;
                if (!(try self.nodeExists(result.node_id))) continue;
                filtered.append(self.allocator, result) catch return DatabaseError.OutOfMemory;
            }

            if (filtered.items.len >= k or raw_results.len < ask or ask >= max_limit) {
                return filtered.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
            }
            filtered.deinit(self.allocator);
            ask = max_limit;
        }
    }

    pub fn scopedVectorSearchWhereBoundedInTxn(
        self: *Self,
        inst: *ScopedVectorIndex,
        txn: ?*Transaction,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        filter: ?VectorFilter,
        max_distance: ?f32,
    ) DatabaseError![]VectorSearchResult {
        try validateVectorSliceForDimensions(query_vector, inst.definition.dimensions);

        const overlay = (if (txn) |t| self.getTxnOverlay(t) else null) orelse
            return self.scopedVectorSearchWhereBounded(inst, query_vector, k, ef_search, filter, max_distance);
        if (overlay.node_states.count() == 0) {
            return self.scopedVectorSearchWhereBounded(inst, query_vector, k, ef_search, filter, max_distance);
        }

        const extra: u32 = @intCast(overlay.node_states.count());
        const base_results = try self.scopedVectorSearchWhereBounded(inst, query_vector, k +| extra, ef_search, filter, max_distance);
        defer self.freeVectorSearchResults(base_results);

        var merged: std.ArrayListUnmanaged(VectorSearchResult) = .empty;
        errdefer merged.deinit(self.allocator);

        var seen: std.AutoHashMapUnmanaged(NodeId, void) = .{};
        defer seen.deinit(self.allocator);

        for (base_results) |result| {
            try seen.put(self.allocator, result.node_id, {});
            if (overlay.node_states.getPtr(result.node_id)) |state| {
                if (!state.exists or !containsSymbolId(state.labels, inst.definition.scope_id)) continue;
                const vec = extractStoredScopedVector(inst.definition.property_id, state.properties) orelse continue;
                if (vec.len != inst.definition.dimensions) continue;
                const dist = inst.hnsw_index.distanceForSearch(query_vector, vec);
                if (max_distance) |md| {
                    if (dist > md) continue;
                }
                merged.append(self.allocator, .{
                    .node_id = result.node_id,
                    .distance = dist,
                }) catch return DatabaseError.OutOfMemory;
                continue;
            }
            merged.append(self.allocator, result) catch return DatabaseError.OutOfMemory;
        }

        var overlay_iter = overlay.node_states.iterator();
        while (overlay_iter.next()) |entry| {
            const node_id = entry.key_ptr.*;
            if (seen.contains(node_id)) continue;
            if (filter) |f| {
                if (!f.allows(node_id)) continue;
            }
            const state = entry.value_ptr.*;
            if (!state.exists or !containsSymbolId(state.labels, inst.definition.scope_id)) continue;
            const vec = extractStoredScopedVector(inst.definition.property_id, state.properties) orelse continue;
            if (vec.len != inst.definition.dimensions) continue;
            const dist = inst.hnsw_index.distanceForSearch(query_vector, vec);
            if (max_distance) |md| {
                if (dist > md) continue;
            }
            merged.append(self.allocator, .{
                .node_id = node_id,
                .distance = dist,
            }) catch return DatabaseError.OutOfMemory;
        }

        sortVectorResults(merged.items);
        if (merged.items.len > k) merged.items.len = k;
        return merged.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    pub fn scopedVectorSearchAmongBoundedInTxn(
        self: *Self,
        inst: *ScopedVectorIndex,
        txn: ?*Transaction,
        query_vector: []const f32,
        k: u32,
        ef_search: ?u16,
        ids: []const NodeId,
        member: ?VectorFilter,
        max_distance: ?f32,
    ) DatabaseError![]VectorSearchResult {
        try validateVectorSliceForDimensions(query_vector, inst.definition.dimensions);
        const hnsw = &inst.hnsw_index;

        if (!exactScanPays(ids.len, hnsw.vector_count, ef_search orelse hnsw.config.ef_search, hnsw.config.m_max0)) {
            if (member) |m| return self.scopedVectorSearchWhereBoundedInTxn(inst, txn, query_vector, k, ef_search, m, max_distance);
            var set: std.AutoHashMapUnmanaged(NodeId, void) = .{};
            defer set.deinit(self.allocator);
            set.ensureTotalCapacity(self.allocator, @intCast(ids.len)) catch return DatabaseError.OutOfMemory;
            for (ids) |id| set.putAssumeCapacity(id, {});
            return self.scopedVectorSearchWhereBoundedInTxn(inst, txn, query_vector, k, ef_search, .{
                .context = &set,
                .allowsFn = struct {
                    fn allows(context: *const anyopaque, node_id: NodeId) bool {
                        const s: *const std.AutoHashMapUnmanaged(NodeId, void) = @ptrCast(@alignCast(context));
                        return s.contains(node_id);
                    }
                }.allows,
            }, max_distance);
        }

        const start_ns = @import("compat").nanoTimestamp();
        defer {
            _ = self.metrics.vector_searches_total.fetchAdd(1, .monotonic);
            self.metrics.vector_search_latency.recordNs(@intCast(@max(0, @import("compat").nanoTimestamp() - start_ns)));
        }

        const overlay = if (txn) |t| self.getTxnOverlay(t) else null;
        var merged: std.ArrayListUnmanaged(VectorSearchResult) = .empty;
        errdefer merged.deinit(self.allocator);
        var committed: std.ArrayListUnmanaged(NodeId) = .empty;
        defer committed.deinit(self.allocator);
        committed.ensureTotalCapacity(self.allocator, ids.len) catch return DatabaseError.OutOfMemory;

        for (ids) |id| {
            if (overlay) |o| {
                if (o.node_states.getPtr(id)) |state| {
                    if (!state.exists or !containsSymbolId(state.labels, inst.definition.scope_id)) continue;
                    if (extractStoredScopedVector(inst.definition.property_id, state.properties)) |vec| {
                        if (vec.len == inst.definition.dimensions) {
                            const dist = hnsw.distanceForSearch(query_vector, vec);
                            const within = if (max_distance) |md| dist <= md else true;
                            if (within) {
                                merged.append(self.allocator, .{
                                    .node_id = id,
                                    .distance = dist,
                                }) catch return DatabaseError.OutOfMemory;
                            }
                        }
                    }
                    continue;
                }
            }
            committed.appendAssumeCapacity(id);
        }

        var want: u32 = k;
        while (true) {
            const raw = hnsw.searchExactBounded(query_vector, want, committed.items, max_distance) catch |err| return mapVectorSearchError(err);
            defer hnsw.freeResults(raw);
            const before = merged.items.len;
            var kept: u32 = 0;
            for (raw) |result| {
                if (kept >= k) break;
                if (!(try self.nodeExists(result.node_id))) continue;
                merged.append(self.allocator, result) catch return DatabaseError.OutOfMemory;
                kept += 1;
            }
            if (kept >= k or raw.len < want or want >= committed.items.len) break;
            merged.items.len = before;
            want = @intCast(@min(@as(u64, want) * 2, committed.items.len));
        }

        sortVectorResults(merged.items);
        if (merged.items.len > k) merged.items.len = k;
        return merged.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    // ========================================================================
    // Full-Text Search Operations
    // ========================================================================
    //
    // Searching is `ftsSearchIndex` and its transactional form, declared beside
    // the rest of the index catalog. There is no unscoped search: a query names
    // the label and property whose index answers it.

    /// Score uncommitted text as the index would score it, or null when it
    /// does not match. Matching substrings instead let "cat" find
    /// "concatenate", and kept stop words and punctuation that indexing drops.
    fn overlayFtsScore(matcher: *FtsIndex.QueryMatcher, text: []const u8) DatabaseError!?f32 {
        return matcher.score(text) catch |err| return mapFtsError(err);
    }

    /// Free FTS search results.
    ///
    /// They are a plain slice from this allocator. This used to reach through the
    /// unscoped index to call free on its behalf, which stopped meaning anything
    /// once every index was built per search.
    pub fn freeFtsSearchResults(self: *Self, results: []FtsSearchResult) void {
        if (results.len == 0) return;
        self.allocator.free(results);
    }

    // ========================================================================
    // Graph Operations - Edges
    // ========================================================================

    /// Create an edge between two nodes and return its stable edge ID.
    /// If txn is null, the operation is auto-committed.
    pub fn createEdgeAndGetId(
        self: *Self,
        txn: ?*Transaction,
        source: NodeId,
        target: NodeId,
        edge_type: []const u8,
    ) !EdgeId {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        // Validate transaction if provided
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
        }

        // Both ends must exist as this transaction sees them, or the edge
        // would point at nothing.
        if (!try self.nodeVisibleForEdge(txn, source)) return DatabaseError.NotFound;
        if (target != source and !try self.nodeVisibleForEdge(txn, target)) return DatabaseError.NotFound;

        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                const type_id = try self.internOverlaySymbol(overlay, edge_type);
                const edge_id = self.edge_store.reserveNextEdgeId();
                try self.storeEdgeOverlayState(overlay, edge_id, .{
                    .exists = true,
                    .created_in_txn = true,
                    .arena_owned = true,
                    .properties_cap = 0,
                    .source = source,
                    .target = target,
                    .edge_type = type_id,
                    .properties = &[_]node_mod.Property{},
                });
                overlay.markDirty();
                return edge_id;
            }
        }

        // Intern edge type
        const type_id = self.symbol_table.intern(edge_type) catch {
            return DatabaseError.IoError;
        };

        // Create edge with no properties and get stable edge ID.
        const edge_id = self.edge_store.createAndGetId(source, target, type_id, &[_]node_mod.Property{}) catch |err| {
            return mapEdgeStoreError(err);
        };

        // Log to WAL and add undo entry if transaction is provided.
        // Buffer sized via edgeInsertSize so arbitrarily long edge_type
        // names survive (previously capped at ~240 bytes by [256]u8).
        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                const payload_buf = self.allocator.alloc(
                    u8,
                    wal_payload.edgeInsertSize(edge_type),
                ) catch return DatabaseError.OutOfMemory;
                defer self.allocator.free(payload_buf);
                const payload = wal_payload.serializeEdgeInsert(
                    payload_buf,
                    edge_id,
                    source,
                    target,
                    edge_type,
                ) catch return DatabaseError.IoError;
                _ = tm.logOperation(t, .insert, payload) catch {
                    return DatabaseError.IoError;
                };
                // Undo of insert is delete
                tm.addUndoEntry(t, .insert, .edge, edge_id, 0, 0, null) catch {
                    return DatabaseError.IoError;
                };
            }
        }

        // Invalidate adjacency cache for source node
        if (self.adjacency_cache) |*cache| {
            cache.invalidate(source);
        }

        self.noteForkTouchedEdge(edge_id);
        return edge_id;
    }

    /// Create an edge between two nodes.
    /// If txn is null, the operation is auto-committed.
    pub fn createEdge(
        self: *Self,
        txn: ?*Transaction,
        source: NodeId,
        target: NodeId,
        edge_type: []const u8,
    ) !void {
        _ = try self.createEdgeAndGetId(txn, source, target, edge_type);
    }

    /// Delete an edge
    /// If txn is null, the operation is auto-committed
    pub fn deleteEdge(
        self: *Self,
        txn: ?*Transaction,
        source: NodeId,
        target: NodeId,
        edge_type: []const u8,
    ) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        // Validate transaction if provided
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                const type_id = self.symbol_table.intern(edge_type) catch return DatabaseError.IoError;
                const edge_id = (try self.findVisibleEdgeId(txn, source, target, type_id)) orelse return DatabaseError.NotFound;
                var existing = (try self.readVisibleEdgeState(txn, edge_id)) orelse return DatabaseError.NotFound;
                defer existing.deinit(self.allocator);
                if (!existing.exists) return DatabaseError.NotFound;
                try self.storeEdgeOverlayState(overlay, edge_id, .{
                    .exists = false,
                    .source = existing.source,
                    .target = existing.target,
                    .edge_type = existing.edge_type,
                    .properties = cloneProperties(self.allocator, existing.properties) catch return DatabaseError.OutOfMemory,
                });
                overlay.markDirty();
                return;
            }
        }

        // Intern edge type
        const type_id = self.symbol_table.intern(edge_type) catch {
            return DatabaseError.IoError;
        };

        var edge = self.edge_store.get(source, target, type_id) catch {
            return DatabaseError.NotFound;
        };
        defer edge.deinit(self.allocator);
        const edge_id = edge.id;

        // Log to WAL and add undo entry before deletion.
        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                var prop_bytes: []u8 = &[_]u8{};
                var owns_prop_bytes = false;
                if (edge.properties.len > 0) {
                    prop_bytes = wal_payload.serializeProperties(self.allocator, @ptrCast(edge.properties)) catch &[_]u8{};
                    owns_prop_bytes = prop_bytes.len > 0;
                }
                defer if (owns_prop_bytes) self.allocator.free(prop_bytes);

                const payload_buf = self.allocator.alloc(
                    u8,
                    wal_payload.edgeDeleteSize(prop_bytes.len),
                ) catch return DatabaseError.OutOfMemory;
                defer self.allocator.free(payload_buf);
                const payload = wal_payload.serializeEdgeDelete(
                    payload_buf,
                    edge_id,
                    source,
                    target,
                    type_id,
                    prop_bytes,
                ) catch return DatabaseError.IoError;
                _ = tm.logOperation(t, .delete, payload) catch {
                    return DatabaseError.IoError;
                };
                // Undo of delete is re-insert with original edge identity.
                tm.addUndoEntry(t, .delete, .edge, edge_id, 0, 0, payload) catch {
                    return DatabaseError.IoError;
                };
            }
        }

        if (self.property_index) |*index| {
            index.removeEdge(edge_id, edge.edge_type, edge.properties) catch |err| return mapPropertyIndexError(err);
        }
        try self.ftsReplaceEdge(edge_id, edge.edge_type, edge.properties, 0, &.{}, true, false);
        self.edge_store.deleteById(edge_id) catch {
            return DatabaseError.IoError;
        };

        // Invalidate adjacency cache for source node
        if (self.adjacency_cache) |*cache| {
            cache.invalidate(source);
            cache.invalidate(target);
        }
        self.noteForkTouchedEdge(edge_id);
    }

    /// Delete an edge by stable edge ID.
    /// If txn is null, the operation is auto-committed.
    pub fn deleteEdgeById(
        self: *Self,
        txn: ?*Transaction,
        edge_id: EdgeId,
    ) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                const existing = try self.readVisibleEdgeState(txn, edge_id);
                if (existing) |state| {
                    var owned_state = state;
                    defer owned_state.deinit(self.allocator);
                    if (!owned_state.exists) return DatabaseError.NotFound;

                    try self.storeEdgeOverlayState(overlay, edge_id, .{
                        .exists = false,
                        .source = owned_state.source,
                        .target = owned_state.target,
                        .edge_type = owned_state.edge_type,
                        .properties = cloneProperties(self.allocator, owned_state.properties) catch return DatabaseError.OutOfMemory,
                    });
                    overlay.markDirty();
                    return;
                }
                return DatabaseError.NotFound;
            }
        }

        // Resolve edge data before deletion for WAL/undo/cache invalidation.
        var edge = self.edge_store.getById(edge_id) catch return DatabaseError.NotFound;
        defer edge.deinit(self.allocator);
        const source = edge.source;
        const target = edge.target;

        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                var prop_bytes: []u8 = &[_]u8{};
                var owns_prop_bytes = false;
                if (edge.properties.len > 0) {
                    prop_bytes = wal_payload.serializeProperties(self.allocator, @ptrCast(edge.properties)) catch &[_]u8{};
                    owns_prop_bytes = prop_bytes.len > 0;
                }
                defer if (owns_prop_bytes) self.allocator.free(prop_bytes);

                const payload_buf = self.allocator.alloc(
                    u8,
                    wal_payload.edgeDeleteSize(prop_bytes.len),
                ) catch return DatabaseError.OutOfMemory;
                defer self.allocator.free(payload_buf);
                const payload = wal_payload.serializeEdgeDelete(
                    payload_buf,
                    edge.id,
                    edge.source,
                    edge.target,
                    edge.edge_type,
                    prop_bytes,
                ) catch return DatabaseError.IoError;
                _ = tm.logOperation(t, .delete, payload) catch return DatabaseError.IoError;
                tm.addUndoEntry(t, .delete, .edge, edge.id, 0, 0, payload) catch return DatabaseError.IoError;
            }
        }

        if (self.property_index) |*index| {
            index.removeEdge(edge_id, edge.edge_type, edge.properties) catch |err| return mapPropertyIndexError(err);
        }
        try self.ftsReplaceEdge(edge_id, edge.edge_type, edge.properties, 0, &.{}, true, false);
        self.edge_store.deleteById(edge_id) catch return DatabaseError.IoError;

        if (self.adjacency_cache) |*cache| {
            cache.invalidate(source);
            cache.invalidate(target);
        }
    }

    /// Set a property on an edge by stable edge ID.
    ///
    /// A null value removes the property, and does nothing when the edge has
    /// no such property, as `setNodeProperty` does.
    pub fn setEdgePropertyById(
        self: *Self,
        txn: ?*Transaction,
        edge_id: EdgeId,
        key: []const u8,
        value: PropertyValue,
    ) !void {
        if (value == .null_val) return self.removeEdgePropertyById(txn, edge_id, key);
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.edge_states.getPtr(edge_id)) |existing_ptr| {
                    if (existing_ptr.arena_owned) {
                        if (!existing_ptr.exists) return DatabaseError.NotFound;
                        const key_id = self.symbol_table.intern(key) catch return DatabaseError.IoError;

                        var arena = overlay.arena_state.promote(self.allocator);
                        defer overlay.arena_state = arena.state;
                        const arena_alloc = arena.allocator();

                        const cloned_val = value.clone(arena_alloc) catch return DatabaseError.OutOfMemory;
                        const found_idx: ?usize = for (existing_ptr.properties, 0..) |prop, i| {
                            if (prop.key_id == key_id) break i;
                        } else null;

                        if (found_idx) |idx| {
                            const prev_val = existing_ptr.properties[idx].value;
                            existing_ptr.properties[idx].value = cloned_val;
                            if (!self.edge_store.canFitEdge(edge_id, existing_ptr.source, existing_ptr.target, existing_ptr.edge_type, existing_ptr.properties)) {
                                existing_ptr.properties[idx].value = prev_val;
                                return DatabaseError.ValueTooLarge;
                            }
                        } else {
                            const len = existing_ptr.properties.len;
                            if (len < existing_ptr.properties_cap) {
                                const buf = existing_ptr.properties.ptr[0..existing_ptr.properties_cap];
                                buf[len] = .{ .key_id = key_id, .value = cloned_val };
                                if (!self.edge_store.canFitEdge(edge_id, existing_ptr.source, existing_ptr.target, existing_ptr.edge_type, buf[0 .. len + 1])) {
                                    return DatabaseError.ValueTooLarge;
                                }
                                existing_ptr.properties = buf[0 .. len + 1];
                            } else {
                                const new_cap_usize = @min(@as(usize, std.math.maxInt(u16)), @max(len * 2, 2));
                                if (len + 1 > new_cap_usize) return DatabaseError.ValueTooLarge;
                                const new_cap: u16 = @intCast(new_cap_usize);
                                const new_buf = arena_alloc.alloc(node_mod.Property, new_cap) catch return DatabaseError.OutOfMemory;
                                if (len > 0) @memcpy(new_buf[0..len], existing_ptr.properties);
                                new_buf[len] = .{ .key_id = key_id, .value = cloned_val };
                                if (!self.edge_store.canFitEdge(edge_id, existing_ptr.source, existing_ptr.target, existing_ptr.edge_type, new_buf[0 .. len + 1])) {
                                    return DatabaseError.ValueTooLarge;
                                }
                                existing_ptr.properties = new_buf[0 .. len + 1];
                                existing_ptr.properties_cap = new_cap;
                            }
                        }
                        if (overlay.edge_lookup.covered.items.len > 0) {
                            try noteOverlayEdge(overlay, self.allocator, edge_id, existing_ptr.*);
                        }
                        overlay.markDirty();
                        return;
                    }
                }
                var state = (try self.readVisibleEdgeState(txn, edge_id)) orelse return DatabaseError.NotFound;
                if (!state.exists) {
                    state.deinit(self.allocator);
                    return DatabaseError.NotFound;
                }
                const key_id = self.symbol_table.intern(key) catch {
                    state.deinit(self.allocator);
                    return DatabaseError.IoError;
                };
                _ = editProperties(self.allocator, &state.properties, key_id, value) catch {
                    state.deinit(self.allocator);
                    return DatabaseError.OutOfMemory;
                };
                try self.storeEdgeOverlayState(overlay, edge_id, state);
                overlay.markDirty();
                return;
            }
        }

        var edge = self.edge_store.getById(edge_id) catch |err| {
            return switch (err) {
                edge_mod.EdgeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer edge.deinit(self.allocator);

        const key_id = self.symbol_table.intern(key) catch return DatabaseError.IoError;

        var new_props: std.ArrayListUnmanaged(node_mod.Property) = .empty;
        defer new_props.deinit(self.allocator);

        var found = false;
        var old_value: ?PropertyValue = null;
        for (edge.properties) |prop| {
            if (prop.key_id == key_id) {
                old_value = prop.value;
                new_props.append(self.allocator, .{ .key_id = key_id, .value = value }) catch return DatabaseError.IoError;
                found = true;
            } else {
                new_props.append(self.allocator, prop) catch return DatabaseError.IoError;
            }
        }
        if (!found) {
            new_props.append(self.allocator, .{ .key_id = key_id, .value = value }) catch return DatabaseError.IoError;
        }

        if (!self.edge_store.canFitEdge(edge_id, edge.source, edge.target, edge.edge_type, new_props.items)) {
            return DatabaseError.ValueTooLarge;
        }

        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                const old_value_bytes = try self.serializePropertyValueAlloc(old_value);
                defer if (old_value_bytes) |b| self.allocator.free(b);

                var old_prop_bytes: []u8 = &[_]u8{};
                var owns_old_prop_bytes = false;
                if (edge.properties.len > 0) {
                    old_prop_bytes = wal_payload.serializeProperties(self.allocator, @ptrCast(edge.properties)) catch &[_]u8{};
                    owns_old_prop_bytes = old_prop_bytes.len > 0;
                }
                defer if (owns_old_prop_bytes) self.allocator.free(old_prop_bytes);

                const old_payload_buf = self.allocator.alloc(
                    u8,
                    wal_payload.edgeDeleteSize(old_prop_bytes.len),
                ) catch return DatabaseError.OutOfMemory;
                defer self.allocator.free(old_payload_buf);
                const old_payload = wal_payload.serializeEdgeDelete(
                    old_payload_buf,
                    edge.id,
                    edge.source,
                    edge.target,
                    edge.edge_type,
                    old_prop_bytes,
                ) catch return DatabaseError.IoError;

                const new_value_bytes = try self.serializePropertyValueAlloc(value) orelse unreachable;
                defer self.allocator.free(new_value_bytes);

                const old_len = if (old_value_bytes) |b| b.len else 0;
                const wal_payload_buf = self.allocator.alloc(
                    u8,
                    wal_payload.edgePropertyUpdateSize(key.len, old_len, new_value_bytes.len),
                ) catch return DatabaseError.OutOfMemory;
                defer self.allocator.free(wal_payload_buf);
                const wal_payload_bytes = wal_payload.serializeEdgePropertyUpdate(
                    wal_payload_buf,
                    edge.id,
                    key,
                    old_value_bytes,
                    new_value_bytes,
                ) catch return DatabaseError.IoError;

                _ = tm.logOperation(t, .update, wal_payload_bytes) catch return DatabaseError.IoError;
                tm.addUndoEntry(t, .update, .edge, edge.id, 0, 0, old_payload) catch return DatabaseError.IoError;
            }
        }

        // All or nothing: a failure leaves the old record in place.
        self.edge_store.replaceProperties(edge_id, edge.source, edge.target, edge.edge_type, new_props.items) catch |err| {
            return mapEdgeStoreError(err);
        };
        try self.replaceEdgePropertyIndex(
            edge_id,
            edge.edge_type,
            edge.properties,
            edge.edge_type,
            new_props.items,
        );
        self.noteForkTouchedEdge(edge_id);
    }

    /// Remove a property from an edge by stable edge ID.
    pub fn removeEdgePropertyById(
        self: *Self,
        txn: ?*Transaction,
        edge_id: EdgeId,
        key: []const u8,
    ) !void {
        if (self.read_only) return DatabaseError.PermissionDenied;
        if (txn == null) self.relieveBufferPressure();

        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (t.mode == .read_only) return DatabaseError.TransactionReadOnly;
            if (self.getTxnOverlay(t)) |overlay| {
                var state = (try self.readVisibleEdgeState(txn, edge_id)) orelse return DatabaseError.NotFound;
                if (!state.exists) {
                    state.deinit(self.allocator);
                    return DatabaseError.NotFound;
                }
                const key_id = self.symbol_table.intern(key) catch {
                    state.deinit(self.allocator);
                    return DatabaseError.IoError;
                };
                _ = editProperties(self.allocator, &state.properties, key_id, null) catch {
                    state.deinit(self.allocator);
                    return DatabaseError.OutOfMemory;
                };
                try self.storeEdgeOverlayState(overlay, edge_id, state);
                overlay.markDirty();
                return;
            }
        }

        var edge = self.edge_store.getById(edge_id) catch |err| {
            return switch (err) {
                edge_mod.EdgeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer edge.deinit(self.allocator);

        const key_id = self.symbol_table.intern(key) catch return DatabaseError.IoError;

        var new_props: std.ArrayListUnmanaged(node_mod.Property) = .empty;
        defer new_props.deinit(self.allocator);

        var found = false;
        var old_value: ?PropertyValue = null;
        for (edge.properties) |prop| {
            if (prop.key_id == key_id) {
                found = true;
                old_value = prop.value;
            } else {
                new_props.append(self.allocator, prop) catch return DatabaseError.IoError;
            }
        }

        // Property absent: no-op.
        if (!found) return;

        if (!self.edge_store.canFitEdge(edge_id, edge.source, edge.target, edge.edge_type, new_props.items)) {
            return DatabaseError.ValueTooLarge;
        }

        if (txn) |t| {
            if (self.txn_manager) |*tm| {
                const old_value_bytes = try self.serializePropertyValueAlloc(old_value);
                defer if (old_value_bytes) |b| self.allocator.free(b);

                var old_prop_bytes: []u8 = &[_]u8{};
                var owns_old_prop_bytes = false;
                if (edge.properties.len > 0) {
                    old_prop_bytes = wal_payload.serializeProperties(self.allocator, @ptrCast(edge.properties)) catch &[_]u8{};
                    owns_old_prop_bytes = old_prop_bytes.len > 0;
                }
                defer if (owns_old_prop_bytes) self.allocator.free(old_prop_bytes);

                const old_payload_buf = self.allocator.alloc(
                    u8,
                    wal_payload.edgeDeleteSize(old_prop_bytes.len),
                ) catch return DatabaseError.OutOfMemory;
                defer self.allocator.free(old_payload_buf);
                const old_payload = wal_payload.serializeEdgeDelete(
                    old_payload_buf,
                    edge.id,
                    edge.source,
                    edge.target,
                    edge.edge_type,
                    old_prop_bytes,
                ) catch return DatabaseError.IoError;

                const old_len = if (old_value_bytes) |b| b.len else 0;
                const wal_payload_buf = self.allocator.alloc(
                    u8,
                    wal_payload.edgePropertyUpdateSize(key.len, old_len, 0),
                ) catch return DatabaseError.OutOfMemory;
                defer self.allocator.free(wal_payload_buf);
                const wal_payload_bytes = wal_payload.serializeEdgePropertyUpdate(
                    wal_payload_buf,
                    edge.id,
                    key,
                    old_value_bytes,
                    &[_]u8{},
                ) catch return DatabaseError.IoError;

                _ = tm.logOperation(t, .update, wal_payload_bytes) catch return DatabaseError.IoError;
                tm.addUndoEntry(t, .update, .edge, edge.id, 0, 0, old_payload) catch return DatabaseError.IoError;
            }
        }

        // All or nothing: a failure leaves the old record in place.
        self.edge_store.replaceProperties(edge_id, edge.source, edge.target, edge.edge_type, new_props.items) catch |err| {
            return mapEdgeStoreError(err);
        };
        try self.replaceEdgePropertyIndex(
            edge_id,
            edge.edge_type,
            edge.properties,
            edge.edge_type,
            new_props.items,
        );
        self.noteForkTouchedEdge(edge_id);
    }

    /// Check if an edge exists
    pub fn edgeExists(
        self: *Self,
        source: NodeId,
        target: NodeId,
        edge_type: []const u8,
    ) bool {
        const type_id = self.symbol_table.lookup(edge_type) catch return false;
        return self.edge_store.exists(source, target, type_id);
    }

    /// Edge info for traversal results
    pub const EdgeInfo = struct {
        id: EdgeId,
        source: NodeId,
        target: NodeId,
        edge_type: []const u8,
    };

    /// Get all outgoing edges from a node.
    /// Caller owns the returned slice and must free it with freeEdgeInfos.
    pub fn getOutgoingEdges(self: *Self, node_id: NodeId) ![]EdgeInfo {
        var iter = self.edge_store.getOutgoingRefs(node_id) catch {
            return DatabaseError.IoError;
        };
        defer iter.deinit();

        var edges: std.ArrayList(EdgeInfo) = .empty;
        errdefer edges.deinit(self.allocator);

        while (try iter.next()) |edge| {
            const edge_type_str = self.symbol_table.resolve(edge.edge_type) catch {
                continue;
            };
            edges.append(self.allocator, .{
                .id = edge.id,
                .source = edge.source,
                .target = edge.target,
                .edge_type = edge_type_str,
            }) catch {
                self.allocator.free(edge_type_str);
                return DatabaseError.OutOfMemory;
            };
        }

        return edges.toOwnedSlice(self.allocator);
    }

    /// Get all incoming edges to a node.
    /// Caller owns the returned slice and must free it with freeEdgeInfos.
    pub fn getIncomingEdges(self: *Self, node_id: NodeId) ![]EdgeInfo {
        var iter = self.edge_store.getIncomingRefs(node_id) catch {
            return DatabaseError.IoError;
        };
        defer iter.deinit();

        var edges: std.ArrayList(EdgeInfo) = .empty;
        errdefer edges.deinit(self.allocator);

        while (try iter.next()) |edge| {
            const edge_type_str = self.symbol_table.resolve(edge.edge_type) catch {
                continue;
            };
            edges.append(self.allocator, .{
                .id = edge.id,
                .source = edge.source,
                .target = edge.target,
                .edge_type = edge_type_str,
            }) catch {
                self.allocator.free(edge_type_str);
                return DatabaseError.OutOfMemory;
            };
        }

        return edges.toOwnedSlice(self.allocator);
    }

    pub fn getOutgoingEdgesInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId, limit: usize) DatabaseError![]EdgeInfo {
        const refs = try self.collectVisibleEdgeRefs(txn, node_id, .outgoing, null, limit);
        defer self.allocator.free(refs);

        return self.edgeRefsToInfos(refs);
    }

    pub fn getIncomingEdgesInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId, limit: usize) DatabaseError![]EdgeInfo {
        const refs = try self.collectVisibleEdgeRefs(txn, node_id, .incoming, null, limit);
        defer self.allocator.free(refs);

        return self.edgeRefsToInfos(refs);
    }

    pub fn getOutgoingEdgesByTypeInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        edge_type: []const u8,
        limit: usize,
    ) DatabaseError![]EdgeInfo {
        const type_id = (try self.edgeTypeIdOrEmpty(edge_type)) orelse return self.allocator.alloc(EdgeInfo, 0) catch return DatabaseError.OutOfMemory;
        const refs = try self.collectVisibleEdgeRefs(txn, node_id, .outgoing, type_id, limit);
        defer self.allocator.free(refs);

        return self.edgeRefsToInfos(refs);
    }

    pub fn getIncomingEdgesByTypeInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        edge_type: []const u8,
        limit: usize,
    ) DatabaseError![]EdgeInfo {
        const type_id = (try self.edgeTypeIdOrEmpty(edge_type)) orelse return self.allocator.alloc(EdgeInfo, 0) catch return DatabaseError.OutOfMemory;
        const refs = try self.collectVisibleEdgeRefs(txn, node_id, .incoming, type_id, limit);
        defer self.allocator.free(refs);

        return self.edgeRefsToInfos(refs);
    }

    pub fn scanEdgeRefsInTxn(
        self: *Self,
        txn: ?*Transaction,
        edge_type: ?[]const u8,
    ) DatabaseError![]EdgeRef {
        const type_id = if (edge_type) |value|
            (try self.edgeTypeIdOrEmpty(value)) orelse return self.allocator.alloc(EdgeRef, 0) catch return DatabaseError.OutOfMemory
        else
            null;
        return self.collectVisibleAllEdgeRefs(txn, type_id, 0);
    }

    pub fn scanEdgesInTxn(
        self: *Self,
        txn: ?*Transaction,
        edge_type: ?[]const u8,
        limit: usize,
    ) DatabaseError![]EdgeInfo {
        const type_id = if (edge_type) |value|
            (try self.edgeTypeIdOrEmpty(value)) orelse return self.allocator.alloc(EdgeInfo, 0) catch return DatabaseError.OutOfMemory
        else
            null;
        const refs = try self.collectVisibleAllEdgeRefs(txn, type_id, limit);
        defer self.allocator.free(refs);

        return self.edgeRefsToInfos(refs);
    }

    /// Free edge info slice returned by getOutgoingEdges or getIncomingEdges.
    pub fn freeEdgeInfos(self: *Self, edges: []EdgeInfo) void {
        for (edges) |edge| {
            self.allocator.free(edge.edge_type);
        }
        self.allocator.free(edges);
    }

    pub fn getEdgeInTxn(self: *Self, txn: ?*Transaction, edge_id: EdgeId) DatabaseError!?edge_mod.Edge {
        var state = (try self.readVisibleEdgeState(txn, edge_id)) orelse return null;
        defer state.deinit(self.allocator);
        if (!state.exists) return null;

        return .{
            .id = edge_id,
            .source = state.source,
            .target = state.target,
            .edge_type = state.edge_type,
            .properties = cloneProperties(self.allocator, state.properties) catch return DatabaseError.OutOfMemory,
        };
    }

    /// Get a property from an edge by stable edge ID.
    pub fn getEdgePropertyById(
        self: *Self,
        edge_id: EdgeId,
        key: []const u8,
    ) DatabaseError!?PropertyValue {
        var edge = self.edge_store.getById(edge_id) catch |err| {
            return switch (err) {
                edge_mod.EdgeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer edge.deinit(self.allocator);

        const key_id = self.symbol_table.lookup(key) catch |err| {
            return switch (err) {
                symbols_mod.SymbolError.NotFound => null,
                else => DatabaseError.IoError,
            };
        };

        for (edge.properties) |prop| {
            if (prop.key_id == key_id) {
                return prop.value.clone(self.allocator) catch return DatabaseError.OutOfMemory;
            }
        }

        return null;
    }

    pub fn getEdgePropertyByIdInTxn(
        self: *Self,
        txn: ?*Transaction,
        edge_id: EdgeId,
        key: []const u8,
    ) DatabaseError!?PropertyValue {
        var state = (try self.readVisibleEdgeState(txn, edge_id)) orelse return null;
        defer state.deinit(self.allocator);
        if (!state.exists) return null;

        const key_id = self.symbol_table.lookup(key) catch |err| {
            return switch (err) {
                symbols_mod.SymbolError.NotFound => null,
                else => DatabaseError.IoError,
            };
        };

        for (state.properties) |prop| {
            if (prop.key_id == key_id) {
                return prop.value.clone(self.allocator) catch return DatabaseError.OutOfMemory;
            }
        }

        return null;
    }

    /// One property of an edge as `txn` sees it, decoded into `allocator`;
    /// null when the edge does not exist or lacks the property.
    ///
    /// The edge counterpart of getNodePropertyByKeyInTxn, for the query
    /// engine's per-row reads: getEdgePropertyByIdInTxn copies the whole
    /// edge, twice, and resolves the key name again, to return one value.
    pub fn getEdgePropertyByKeyInTxn(
        self: *Self,
        txn: ?*Transaction,
        edge_id: EdgeId,
        key_id: symbols_mod.SymbolId,
        allocator: Allocator,
        cache: ?*node_mod.RecordCache,
    ) DatabaseError!?PropertyValue {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.edge_states.getPtr(edge_id)) |state| {
                    if (!state.exists) return null;
                    for (state.properties) |prop| {
                        if (prop.key_id == key_id) return prop.value.clone(allocator) catch return DatabaseError.OutOfMemory;
                    }
                    return null;
                }
            }
        }
        return self.edge_store.getProperty(edge_id, key_id, allocator, cache) catch |err| switch (err) {
            edge_mod.EdgeError.NotFound => null,
            edge_mod.EdgeError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
    }

    /// An edge's type as `txn` sees it, without reading its properties;
    /// null when the edge does not exist.
    pub fn getEdgeTypeInTxn(self: *Self, txn: ?*Transaction, edge_id: EdgeId) DatabaseError!?symbols_mod.SymbolId {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.edge_states.getPtr(edge_id)) |state| {
                    return if (state.exists) state.edge_type else null;
                }
            }
        }
        const ref = self.edge_store.getRefById(edge_id) catch |err| return switch (err) {
            edge_mod.EdgeError.NotFound => null,
            edge_mod.EdgeError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
        return ref.edge_type;
    }

    /// A node's label ids as `txn` sees it, copied into `allocator`, without
    /// reading its properties; null when the node does not exist.
    pub fn getNodeLabelIdsInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        allocator: Allocator,
    ) DatabaseError!?[]symbols_mod.SymbolId {
        if (txn) |t| {
            if (self.getTxnOverlay(t)) |overlay| {
                if (overlay.node_states.getPtr(node_id)) |state| {
                    if (!state.exists) return null;
                    return allocator.dupe(symbols_mod.SymbolId, state.labels) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        return self.node_store.getLabelIds(node_id, allocator) catch |err| switch (err) {
            node_mod.NodeError.NotFound => null,
            node_mod.NodeError.OutOfMemory => DatabaseError.OutOfMemory,
            else => DatabaseError.IoError,
        };
    }

    /// Get all properties for an edge by stable edge ID.
    /// Returns an allocated slice that the caller must free with freePropertyEntries.
    pub fn getEdgeProperties(self: *Self, edge_id: EdgeId) DatabaseError![]PropertyEntry {
        var edge = self.edge_store.getById(edge_id) catch |err| {
            return switch (err) {
                edge_mod.EdgeError.NotFound => DatabaseError.NotFound,
                else => DatabaseError.IoError,
            };
        };
        defer edge.deinit(self.allocator);

        var props: std.ArrayListUnmanaged(PropertyEntry) = .empty;
        errdefer {
            for (props.items) |prop| {
                self.allocator.free(prop.key);
                var value = prop.value;
                value.deinit(self.allocator);
            }
            props.deinit(self.allocator);
        }

        for (edge.properties) |prop| {
            const key_name = self.symbol_table.resolve(prop.key_id) catch continue;
            errdefer self.allocator.free(key_name);

            const value = prop.value.clone(self.allocator) catch {
                self.allocator.free(key_name);
                return DatabaseError.OutOfMemory;
            };
            errdefer {
                var owned_value = value;
                owned_value.deinit(self.allocator);
            }

            props.append(self.allocator, .{
                .key = key_name,
                .value = value,
            }) catch {
                self.allocator.free(key_name);
                var owned_value = value;
                owned_value.deinit(self.allocator);
                return DatabaseError.OutOfMemory;
            };
        }

        return props.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    pub fn getEdgePropertiesInTxn(self: *Self, txn: ?*Transaction, edge_id: EdgeId) DatabaseError![]PropertyEntry {
        var state = (try self.readVisibleEdgeState(txn, edge_id)) orelse {
            return self.allocator.alloc(PropertyEntry, 0) catch return DatabaseError.OutOfMemory;
        };
        defer state.deinit(self.allocator);
        if (!state.exists) {
            return self.allocator.alloc(PropertyEntry, 0) catch return DatabaseError.OutOfMemory;
        }

        var props: std.ArrayListUnmanaged(PropertyEntry) = .empty;
        errdefer {
            for (props.items) |prop| {
                self.allocator.free(prop.key);
                var value = prop.value;
                value.deinit(self.allocator);
            }
            props.deinit(self.allocator);
        }

        for (state.properties) |prop| {
            const key_name = self.symbol_table.resolve(prop.key_id) catch continue;
            errdefer self.allocator.free(key_name);

            const value = prop.value.clone(self.allocator) catch {
                self.allocator.free(key_name);
                return DatabaseError.OutOfMemory;
            };
            errdefer {
                var owned_value = value;
                owned_value.deinit(self.allocator);
            }

            props.append(self.allocator, .{
                .key = key_name,
                .value = value,
            }) catch {
                self.allocator.free(key_name);
                var owned_value = value;
                owned_value.deinit(self.allocator);
                return DatabaseError.OutOfMemory;
            };
        }

        return props.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Get lightweight iterator for outgoing edges (no property deserialization).
    /// Returns EdgeRef containing (id, source, target, edge_type_id).
    /// Ideal for graph traversal (BFS/DFS) where properties are not needed.
    /// Caller must call iter.deinit() when done.
    pub fn getOutgoingEdgeRefs(self: *Self, node_id: NodeId) !EdgeRefIterator {
        return self.edge_store.getOutgoingRefs(node_id) catch {
            return DatabaseError.IoError;
        };
    }

    pub fn getOutgoingEdgeRefsInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError![]EdgeRef {
        return self.collectVisibleEdgeRefs(txn, node_id, .outgoing, null, 0);
    }

    pub fn getOutgoingEdgeRefsByTypeInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        edge_type: symbols_mod.SymbolId,
    ) DatabaseError![]EdgeRef {
        return self.collectVisibleEdgeRefs(txn, node_id, .outgoing, edge_type, 0);
    }

    /// Get cached outgoing edges for a node. If the adjacency cache is enabled
    /// and the node is cached, returns the cached slice directly (no B+Tree access).
    /// On cache miss, populates the cache from the B+Tree and returns the result.
    /// Returns null if the cache is disabled; the caller then iterates the edges.
    /// The edges are the committed ones: a transaction's staged edges are not
    /// in it until it commits. The slice is valid until the next edge change.
    pub fn getOutgoingEdgesCached(self: *Self, node_id: NodeId) !?[]const CachedEdge {
        if (self.adjacency_cache) |*cache| {
            if (cache.get(node_id)) |edges| {
                return edges;
            }
            // Cache miss - populate from edge store
            cache.populateNode(&self.edge_store, node_id) catch {
                return null; // Fall back to uncached path
            };
            return cache.get(node_id);
        }
        return null; // Cache not enabled
    }

    /// Pre-warm the adjacency cache for the given node IDs.
    /// Populates cache entries by reading from the edge B+Tree in sorted order
    /// to exploit key locality. No-op if the adjacency cache is disabled.
    pub fn warmAdjacencyCache(self: *Self, node_ids: []const NodeId) void {
        if (self.adjacency_cache) |*cache| {
            cache.populateFrom(&self.edge_store, node_ids) catch {};
        }
    }

    /// Get lightweight iterator for incoming edges (no property deserialization).
    /// Returns EdgeRef containing (id, source, target, edge_type_id).
    /// Caller must call iter.deinit() when done.
    pub fn getIncomingEdgeRefs(self: *Self, node_id: NodeId) !EdgeRefIterator {
        return self.edge_store.getIncomingRefs(node_id) catch {
            return DatabaseError.IoError;
        };
    }

    pub fn getIncomingEdgeRefsInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError![]EdgeRef {
        return self.collectVisibleEdgeRefs(txn, node_id, .incoming, null, 0);
    }

    pub fn getIncomingEdgeRefsByTypeInTxn(
        self: *Self,
        txn: ?*Transaction,
        node_id: NodeId,
        edge_type: symbols_mod.SymbolId,
    ) DatabaseError![]EdgeRef {
        return self.collectVisibleEdgeRefs(txn, node_id, .incoming, edge_type, 0);
    }

    /// Get outgoing edge refs for multiple nodes in a single B+Tree scan.
    /// Optimized for BFS workloads - exploits B+Tree key ordering.
    /// Returns BatchEdgeResults with edges for all input nodes.
    /// Caller must call result.deinit() when done.
    pub fn getOutgoingEdgeRefsBatch(
        self: *Self,
        node_ids: []const NodeId,
        allocator: Allocator,
    ) DatabaseError!edge_mod.BatchEdgeResults {
        return self.edge_store.getOutgoingRefsBatch(node_ids, allocator) catch {
            return DatabaseError.IoError;
        };
    }

    // ========================================================================
    // Label Operations
    // ========================================================================

    /// Label info with name and count
    pub const LabelInfo = struct {
        name: []const u8,
        count: u64,
    };

    /// Edge type info with name and count
    pub const EdgeTypeInfo = struct {
        name: []const u8,
        count: u64,
    };

    /// Get all labels in the database with their node counts.
    /// Returns an allocated slice that the caller must free with freeLabelInfos.
    pub fn getAllLabels(self: *Self) DatabaseError![]LabelInfo {
        // Iterate the label tree to find unique label_ids
        var label_set = std.AutoHashMap(symbols_mod.SymbolId, u64).init(self.allocator);
        defer label_set.deinit();

        // Iterate all entries in the label tree
        var iter = self.label_tree.range(null, null) catch {
            return DatabaseError.IoError;
        };
        defer iter.deinit();

        while (true) {
            const entry = iter.next() catch {
                break;
            };
            if (entry) |e| {
                // Parse the label key: (label_id: u16, node_id: u64)
                if (e.key.len >= 2) {
                    const label_id = std.mem.readInt(u16, e.key[0..2], .big);
                    // Increment count for this label
                    const gop = label_set.getOrPut(label_id) catch {
                        return DatabaseError.OutOfMemory;
                    };
                    if (gop.found_existing) {
                        gop.value_ptr.* += 1;
                    } else {
                        gop.value_ptr.* = 1;
                    }
                }
            } else {
                break;
            }
        }

        // Convert to array of LabelInfo
        var result: std.ArrayList(LabelInfo) = .empty;
        errdefer {
            for (result.items) |info| {
                self.allocator.free(info.name);
            }
            result.deinit(self.allocator);
        }

        var set_iter = label_set.iterator();
        while (set_iter.next()) |kv| {
            const label_name = self.symbol_table.resolve(kv.key_ptr.*) catch continue;
            result.append(self.allocator, .{
                .name = label_name,
                .count = kv.value_ptr.*,
            }) catch {
                self.allocator.free(label_name);
                return DatabaseError.OutOfMemory;
            };
        }

        return result.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Free label info slice returned by getAllLabels.
    pub fn freeLabelInfos(self: *Self, labels: []LabelInfo) void {
        for (labels) |info| {
            self.allocator.free(info.name);
        }
        self.allocator.free(labels);
    }

    /// Get all labels for a specific node.
    /// Returns an allocated slice that the caller must free.
    /// The labels of a committed node, by name, in label id order (the
    /// order the label index keeps them in); none for a node that does not
    /// exist. Read from the node's record, one lookup, rather than by
    /// walking the label index, which made every export quadratic.
    pub fn getNodeLabels(self: *Self, node_id: NodeId) DatabaseError![][]const u8 {
        var state = (try self.readBaseNodeState(node_id)) orelse
            return self.allocator.alloc([]const u8, 0) catch return DatabaseError.OutOfMemory;
        defer state.deinit(self.allocator);
        std.mem.sortUnstable(symbols_mod.SymbolId, state.labels, {}, std.sort.asc(symbols_mod.SymbolId));

        var labels_list: std.ArrayListUnmanaged([]const u8) = .empty;
        errdefer {
            for (labels_list.items) |label| {
                self.allocator.free(label);
            }
            labels_list.deinit(self.allocator);
        }
        for (state.labels) |label_id| {
            const label_name = self.symbol_table.resolve(label_id) catch continue;
            labels_list.append(self.allocator, label_name) catch {
                self.allocator.free(label_name);
                return DatabaseError.OutOfMemory;
            };
        }

        return labels_list.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    pub fn getNodeLabelsInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError![][]const u8 {
        var labels_list: std.ArrayListUnmanaged([]const u8) = .empty;
        errdefer {
            for (labels_list.items) |label| {
                self.allocator.free(label);
            }
            labels_list.deinit(self.allocator);
        }

        var state = (try self.readVisibleNodeState(txn, node_id)) orelse {
            return labels_list.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
        };
        defer state.deinit(self.allocator);
        if (!state.exists) {
            return labels_list.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
        }

        for (state.labels) |label_id| {
            const label_name = self.symbol_table.resolve(label_id) catch continue;
            labels_list.append(self.allocator, label_name) catch {
                self.allocator.free(label_name);
                return DatabaseError.OutOfMemory;
            };
        }

        return labels_list.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Property entry for property iteration
    pub const PropertyEntry = struct {
        key: []const u8,
        value: PropertyValue,
    };

    /// Get all properties for a node.
    /// Returns an allocated slice that the caller must free with freePropertyEntries.
    pub fn getNodeProperties(self: *Self, node_id: NodeId) DatabaseError![]PropertyEntry {
        var node = (try self.getNode(node_id)) orelse {
            return self.allocator.alloc(PropertyEntry, 0) catch return DatabaseError.OutOfMemory;
        };
        defer node.deinit(self.allocator);

        var props: std.ArrayListUnmanaged(PropertyEntry) = .empty;
        errdefer {
            for (props.items) |prop| {
                self.allocator.free(prop.key);
                var value = prop.value;
                value.deinit(self.allocator);
            }
            props.deinit(self.allocator);
        }

        for (node.properties) |prop| {
            const key_name = self.symbol_table.resolve(prop.key_id) catch continue;
            errdefer self.allocator.free(key_name);

            const value = prop.value.clone(self.allocator) catch {
                self.allocator.free(key_name);
                return DatabaseError.OutOfMemory;
            };
            errdefer {
                var owned_value = value;
                owned_value.deinit(self.allocator);
            }

            props.append(self.allocator, .{ .key = key_name, .value = value }) catch {
                self.allocator.free(key_name);
                var owned_value = value;
                owned_value.deinit(self.allocator);
                return DatabaseError.OutOfMemory;
            };
        }

        return props.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    pub fn getNodePropertiesInTxn(self: *Self, txn: ?*Transaction, node_id: NodeId) DatabaseError![]PropertyEntry {
        var state = (try self.readVisibleNodeState(txn, node_id)) orelse {
            return self.allocator.alloc(PropertyEntry, 0) catch return DatabaseError.OutOfMemory;
        };
        defer state.deinit(self.allocator);
        if (!state.exists) {
            return self.allocator.alloc(PropertyEntry, 0) catch return DatabaseError.OutOfMemory;
        }

        var props: std.ArrayListUnmanaged(PropertyEntry) = .empty;
        errdefer {
            for (props.items) |prop| {
                self.allocator.free(prop.key);
                var value = prop.value;
                value.deinit(self.allocator);
            }
            props.deinit(self.allocator);
        }

        for (state.properties) |prop| {
            const key_name = self.symbol_table.resolve(prop.key_id) catch continue;
            errdefer self.allocator.free(key_name);

            const value = prop.value.clone(self.allocator) catch {
                self.allocator.free(key_name);
                return DatabaseError.OutOfMemory;
            };
            errdefer {
                var owned_value = value;
                owned_value.deinit(self.allocator);
            }

            props.append(self.allocator, .{ .key = key_name, .value = value }) catch {
                self.allocator.free(key_name);
                var owned_value = value;
                owned_value.deinit(self.allocator);
                return DatabaseError.OutOfMemory;
            };
        }

        return props.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Free property entries returned by getNodeProperties.
    pub fn freePropertyEntries(self: *Self, props: []PropertyEntry) void {
        for (props) |prop| {
            self.allocator.free(prop.key);
            var value = prop.value;
            value.deinit(self.allocator);
        }
        self.allocator.free(props);
    }

    /// Get all edge types in the database with their counts.
    /// Returns an allocated slice that the caller must free with freeEdgeTypeInfos.
    pub fn getAllEdgeTypes(self: *Self) DatabaseError![]EdgeTypeInfo {
        // Iterate the edge tree to find unique type_ids from outgoing edges only
        var type_set = std.AutoHashMap(symbols_mod.SymbolId, u64).init(self.allocator);
        defer type_set.deinit();

        // Iterate all entries in the edge tree
        var iter = self.edge_tree.range(null, null) catch {
            return DatabaseError.IoError;
        };
        defer iter.deinit();

        while (true) {
            const entry = iter.next() catch {
                break;
            };
            if (entry) |e| {
                // Parse edge key: (source_id: u64, direction: u8, type_id: u16, target_id: u64)
                if (e.key.len >= 11) {
                    const direction = e.key[8];
                    // Only count outgoing edges (direction=0) to avoid double counting
                    if (direction == 0) {
                        const type_id = std.mem.readInt(u16, e.key[9..11], .big);
                        // Increment count for this edge type
                        const gop = type_set.getOrPut(type_id) catch {
                            return DatabaseError.OutOfMemory;
                        };
                        if (gop.found_existing) {
                            gop.value_ptr.* += 1;
                        } else {
                            gop.value_ptr.* = 1;
                        }
                    }
                }
            } else {
                break;
            }
        }

        // Convert to array of EdgeTypeInfo
        var result: std.ArrayList(EdgeTypeInfo) = .empty;
        errdefer {
            for (result.items) |info| {
                self.allocator.free(info.name);
            }
            result.deinit(self.allocator);
        }

        var set_iter = type_set.iterator();
        while (set_iter.next()) |kv| {
            const type_name = self.symbol_table.resolve(kv.key_ptr.*) catch continue;
            result.append(self.allocator, .{
                .name = type_name,
                .count = kv.value_ptr.*,
            }) catch {
                self.allocator.free(type_name);
                return DatabaseError.OutOfMemory;
            };
        }

        return result.toOwnedSlice(self.allocator) catch return DatabaseError.OutOfMemory;
    }

    /// Free edge type info slice returned by getAllEdgeTypes.
    pub fn freeEdgeTypeInfos(self: *Self, edge_types: []EdgeTypeInfo) void {
        for (edge_types) |info| {
            self.allocator.free(info.name);
        }
        self.allocator.free(edge_types);
    }

    /// Get all nodes with a specific label
    pub fn getNodesByLabel(self: *Self, label: []const u8) ![]NodeId {
        const label_id = self.symbol_table.lookup(label) catch |err| {
            return switch (err) {
                symbols_mod.SymbolError.NotFound => self.allocator.alloc(NodeId, 0) catch return DatabaseError.OutOfMemory,
                else => DatabaseError.IoError,
            };
        };

        return self.label_index.getNodesByLabel(label_id) catch {
            return DatabaseError.IoError;
        };
    }

    pub fn getNodesByLabelInTxn(self: *Self, txn: ?*Transaction, label: []const u8) DatabaseError![]NodeId {
        const label_id = self.symbol_table.lookup(label) catch |err| {
            return switch (err) {
                symbols_mod.SymbolError.NotFound => self.allocator.alloc(NodeId, 0) catch return DatabaseError.OutOfMemory,
                else => DatabaseError.IoError,
            };
        };

        return self.getNodesByLabelIdInTxn(txn, label_id);
    }

    // ========================================================================
    // Query Execution
    // ========================================================================

    /// Execute a Cypher query and return results.
    ///
    /// Example:
    /// ```
    /// const result = try db.query("MATCH (n:Person) RETURN n");
    /// defer result.deinit();
    ///
    /// for (result.rows) |row| {
    ///     for (row.values) |val| {
    ///         // process value
    ///     }
    /// }
    /// ```
    /// Whether running `cypher` could change the database.
    ///
    /// Callers use this to pick a transaction mode. Only one write transaction
    /// may be open at a time, so running every query as a writer serialises
    /// reads that could have run concurrently, while running every query as a
    /// reader makes writes impossible. Answering per query avoids both.
    ///
    /// A query that does not parse is reported as read-only. Execution will
    /// reject it with a parse error either way, and a read transaction is the
    /// weaker thing to have opened.
    pub fn queryWrites(self: *Self, cypher: []const u8) bool {
        var parser = Parser.init(self.allocator, cypher);
        defer parser.deinit();

        const parse_result = parser.parse();
        const parsed = parse_result.query orelse return false;
        return parsed.writesData();
    }

    pub fn query(self: *Self, cypher: []const u8) QueryError!QueryResult {
        var detailed = try self.queryDetailedInTxn(null, cypher);
        switch (detailed) {
            .success => |result| return result,
            .failure => |*failure| {
                const legacy = failure.toLegacyError();
                failure.deinit();
                return legacy;
            },
        }
    }

    /// Execute a Cypher query with bound parameters.
    pub fn queryWithParams(
        self: *Self,
        cypher: []const u8,
        params: *const std.StringHashMap(types.PropertyValue),
    ) QueryError!QueryResult {
        var detailed = try self.queryWithParamsDetailedInTxn(null, cypher, params);
        switch (detailed) {
            .success => |result| return result,
            .failure => |*failure| {
                const legacy = failure.toLegacyError();
                failure.deinit();
                return legacy;
            },
        }
    }

    /// Execute a Cypher query and return either query results or structured failure details.
    pub fn queryDetailed(self: *Self, cypher: []const u8) QueryError!QueryDetailedResult {
        return self.queryDetailedInTxn(null, cypher);
    }

    /// Execute a Cypher query with bound parameters and return structured success/failure output.
    pub fn queryWithParamsDetailed(
        self: *Self,
        cypher: []const u8,
        params: *const std.StringHashMap(types.PropertyValue),
    ) QueryError!QueryDetailedResult {
        return self.queryWithParamsDetailedInTxn(null, cypher, params);
    }

    pub fn queryInTxn(self: *Self, txn: ?*Transaction, cypher: []const u8) QueryError!QueryResult {
        var detailed = try self.queryDetailedInTxn(txn, cypher);
        switch (detailed) {
            .success => |result| return result,
            .failure => |*failure| {
                const legacy = failure.toLegacyError();
                failure.deinit();
                return legacy;
            },
        }
    }

    pub fn queryWithParamsInTxn(
        self: *Self,
        txn: ?*Transaction,
        cypher: []const u8,
        params: *const std.StringHashMap(types.PropertyValue),
    ) QueryError!QueryResult {
        var detailed = try self.queryWithParamsDetailedInTxn(txn, cypher, params);
        switch (detailed) {
            .success => |result| return result,
            .failure => |*failure| {
                const legacy = failure.toLegacyError();
                failure.deinit();
                return legacy;
            },
        }
    }

    pub fn queryDetailedInTxn(
        self: *Self,
        txn: ?*Transaction,
        cypher: []const u8,
    ) QueryError!QueryDetailedResult {
        return self.executeQueryDetailed(txn, cypher, null);
    }

    pub fn queryWithParamsDetailedInTxn(
        self: *Self,
        txn: ?*Transaction,
        cypher: []const u8,
        params: *const std.StringHashMap(types.PropertyValue),
    ) QueryError!QueryDetailedResult {
        return self.executeQueryDetailed(txn, cypher, params);
    }

    /// Clear the query cache (if enabled).
    pub fn clearQueryCache(self: *Self) void {
        if (self.query_cache) |cache| {
            cache.clear();
        }
    }

    /// Get query cache statistics.
    pub fn queryCacheStats(self: *Self) cache_mod.CacheStats {
        if (self.query_cache) |cache| {
            return cache.getStats();
        }
        return .{ .entries = 0, .hits = 0, .misses = 0 };
    }

    /// Run Forward-Push Local Personalized PageRank over the live graph.
    pub fn personalizedPageRank(
        self: *Self,
        allocator: Allocator,
        seeds: []const context_mod.PprSeed,
        options: context_mod.PprOptions,
    ) DatabaseError![]context_mod.PprNode {
        return context_mod.personalizedPageRankInTxn(allocator, self, null, seeds, options);
    }

    /// Run Forward-Push Local Personalized PageRank within a transaction snapshot.
    pub fn personalizedPageRankInTxn(
        self: *Self,
        allocator: Allocator,
        txn: ?*Transaction,
        seeds: []const context_mod.PprSeed,
        options: context_mod.PprOptions,
    ) DatabaseError![]context_mod.PprNode {
        return context_mod.personalizedPageRankInTxn(allocator, self, txn, seeds, options);
    }

    /// Retrieve token-budgeted GraphRAG context combining FTS, HNSW vector search, RRF, and Local PPR.
    pub fn retrieveContext(
        self: *Self,
        allocator: Allocator,
        options: context_mod.ContextOptions,
    ) DatabaseError!context_mod.ContextResult {
        return context_mod.retrieveContextInTxn(allocator, self, null, options);
    }

    /// Retrieve token-budgeted GraphRAG context within a transaction snapshot.
    pub fn retrieveContextInTxn(
        self: *Self,
        allocator: Allocator,
        txn: ?*Transaction,
        options: context_mod.ContextOptions,
    ) DatabaseError!context_mod.ContextResult {
        return context_mod.retrieveContextInTxn(allocator, self, txn, options);
    }

    /// Unified multi-field BM25F + Phrase Proximity + Quorum WAND + HNSW Vector RRF + Graph Authority & Diversity search.
    pub fn search(
        self: *Self,
        allocator: Allocator,
        query_text: []const u8,
        options: search_mod.SearchOptions,
    ) DatabaseError!search_mod.SearchResult {
        return search_mod.searchInTxn(allocator, self, null, query_text, options);
    }

    /// Transaction-aware unified hybrid & graph-ranked search.
    pub fn searchInTxn(
        self: *Self,
        allocator: Allocator,
        txn: ?*Transaction,
        query_text: []const u8,
        options: search_mod.SearchOptions,
    ) DatabaseError!search_mod.SearchResult {
        return search_mod.searchInTxn(allocator, self, txn, query_text, options);
    }

    /// Run Global PageRank over a CSR graph snapshot.
    pub fn pageRank(
        self: *Self,
        allocator: Allocator,
        options: analytics_mod.PageRankOptions,
    ) DatabaseError![]analytics_mod.PageRankEntry {
        return analytics_mod.pageRankInTxn(allocator, self, null, options);
    }

    /// Run Global PageRank over a CSR graph snapshot within a transaction.
    pub fn pageRankInTxn(
        self: *Self,
        allocator: Allocator,
        txn: ?*Transaction,
        options: analytics_mod.PageRankOptions,
    ) DatabaseError![]analytics_mod.PageRankEntry {
        return analytics_mod.pageRankInTxn(allocator, self, txn, options);
    }

    /// Run Louvain Modularity Community Detection over a CSR graph snapshot.
    pub fn louvain(
        self: *Self,
        allocator: Allocator,
        options: analytics_mod.LouvainOptions,
    ) DatabaseError!analytics_mod.CommunityResult {
        return analytics_mod.louvainInTxn(allocator, self, null, options);
    }

    /// Run Louvain Modularity Community Detection within a transaction.
    pub fn louvainInTxn(
        self: *Self,
        allocator: Allocator,
        txn: ?*Transaction,
        options: analytics_mod.LouvainOptions,
    ) DatabaseError!analytics_mod.CommunityResult {
        return analytics_mod.louvainInTxn(allocator, self, txn, options);
    }

    /// Run Leiden Community Detection (with partition refinement) over a CSR graph snapshot.
    pub fn leiden(
        self: *Self,
        allocator: Allocator,
        options: analytics_mod.LeidenOptions,
    ) DatabaseError!analytics_mod.CommunityResult {
        return analytics_mod.leidenInTxn(allocator, self, null, options);
    }

    /// Run Leiden Community Detection within a transaction.
    pub fn leidenInTxn(
        self: *Self,
        allocator: Allocator,
        txn: ?*Transaction,
        options: analytics_mod.LeidenOptions,
    ) DatabaseError!analytics_mod.CommunityResult {
        return analytics_mod.leidenInTxn(allocator, self, txn, options);
    }

    /// Run Weakly Connected Components (WCC) over a CSR graph snapshot.
    pub fn wcc(
        self: *Self,
        allocator: Allocator,
        options: analytics_mod.WccOptions,
    ) DatabaseError![]analytics_mod.WccEntry {
        return analytics_mod.wccInTxn(allocator, self, null, options);
    }

    /// Run Weakly Connected Components (WCC) within a transaction.
    pub fn wccInTxn(
        self: *Self,
        allocator: Allocator,
        txn: ?*Transaction,
        options: analytics_mod.WccOptions,
    ) DatabaseError![]analytics_mod.WccEntry {
        return analytics_mod.wccInTxn(allocator, self, txn, options);
    }

    /// Run Degree Centrality over a CSR graph snapshot.
    pub fn degree(
        self: *Self,
        allocator: Allocator,
        options: analytics_mod.DegreeOptions,
    ) DatabaseError![]analytics_mod.DegreeEntry {
        return analytics_mod.degreeInTxn(allocator, self, null, options);
    }

    /// Run Degree Centrality within a transaction.
    pub fn degreeInTxn(
        self: *Self,
        allocator: Allocator,
        txn: ?*Transaction,
        options: analytics_mod.DegreeOptions,
    ) DatabaseError![]analytics_mod.DegreeEntry {
        return analytics_mod.degreeInTxn(allocator, self, txn, options);
    }

    /// Resolve a candidate entity surface form against existing nodes (exact, alias,
    /// length-guarded Levenshtein fuzzy, or HNSW semantic similarity) and optionally
    /// create the canonical node when no match passes threshold.
    pub fn resolveEntityInTxn(
        self: *Self,
        allocator: Allocator,
        txn: ?*Transaction,
        options: entity_resolution_mod.ResolveEntityOptions,
    ) DatabaseError!entity_resolution_mod.ResolveEntityResult {
        return entity_resolution_mod.resolveEntityInTxn(allocator, self, txn, options);
    }

    /// Incrementally index a directory of Markdown/text notes and source code
    /// into a unified LatticeDB knowledge graph (`:Document`, `:Section`, `:Symbol`).
    pub fn indexDirectory(
        self: *Self,
        allocator: Allocator,
        root_dir: []const u8,
        options: indexer_mod.IndexOptions,
    ) DatabaseError!indexer_mod.IndexStats {
        return indexer_mod.indexDirectory(allocator, self, root_dir, options);
    }

    /// A query parsed and analysed once, held for repeated execution.
    ///
    /// It pins its query-cache entry, so the parse tree stays put until
    /// releasePrepared, however full the cache gets.
    pub const PreparedQuery = struct {
        entry: *cache_mod.CacheEntry,

        /// Whether running the query could change the database.
        pub fn writes(self: PreparedQuery) bool {
            return self.entry.query.writesData();
        }
    };

    /// Parse and analyse `cypher` once, through the query cache, for a caller
    /// that will execute it (the C API's prepared queries).
    ///
    /// Null when the query cache is off or every entry is pinned, and when
    /// the query does not parse or analyse: executing the text then parses
    /// it and reports the error with its location, as before.
    pub fn prepareCached(self: *Self, cypher: []const u8) ?PreparedQuery {
        const cache = self.query_cache orelse return null;
        const normalized_cypher = normalizeCypher(cypher);
        if (cache.get(normalized_cypher)) |entry| return .{ .entry = entry };

        const outcome = self.parseQuery(normalized_cypher) catch return null;
        switch (outcome) {
            .failure => |failure| {
                var owned = failure;
                owned.deinit();
                return null;
            },
            .parsed => |parsed| {
                if (parsed.entry) |entry| return .{ .entry = entry };
                var owned = parsed;
                owned.deinit();
                return null;
            },
        }
    }

    /// Unpin a query from prepareCached.
    pub fn releasePrepared(self: *Self, prepared: PreparedQuery) void {
        _ = self;
        prepared.entry.unpin();
    }

    /// Execute a query from prepareCached without parsing it again.
    pub fn executePreparedDetailedInTxn(
        self: *Self,
        txn: ?*Transaction,
        prepared: PreparedQuery,
        params: ?*const std.StringHashMap(types.PropertyValue),
    ) QueryError!QueryDetailedResult {
        const start_ns = @import("compat").nanoTimestamp();
        _ = self.metrics.queries_prepared_total.fetchAdd(1, .monotonic);
        const writes = prepared.entry.query.writesData();
        const res = self.executeParsed(txn, prepared.entry.query, params) catch |err| {
            self.recordCompletedQuery(prepared.entry.query_text, writes, true, start_ns, null, err);
            return err;
        };
        self.recordCompletedQuery(prepared.entry.query_text, writes, true, start_ns, &res, null);
        return res;
    }

    /// Internal: Execute a query with optional parameters, using the cache when available.
    fn executeQueryDetailed(
        self: *Self,
        txn: ?*Transaction,
        cypher: []const u8,
        params: ?*const std.StringHashMap(types.PropertyValue),
    ) QueryError!QueryDetailedResult {
        const start_ns = @import("compat").nanoTimestamp();
        const normalized_cypher = normalizeCypher(cypher);

        if (self.query_cache) |cache| {
            if (cache.get(normalized_cypher)) |entry| {
                defer entry.unpin();
                const writes = entry.query.writesData();
                const res = self.executeParsed(txn, entry.query, params) catch |err| {
                    self.recordCompletedQuery(normalized_cypher, writes, true, start_ns, null, err);
                    return err;
                };
                self.recordCompletedQuery(normalized_cypher, writes, true, start_ns, &res, null);
                return res;
            }
        }

        const parse_outcome = self.parseQuery(normalized_cypher) catch |err| {
            self.recordCompletedQuery(normalized_cypher, false, false, start_ns, null, err);
            return err;
        };
        switch (parse_outcome) {
            .failure => |failure| {
                self.recordCompletedQuery(normalized_cypher, false, false, start_ns, &failure, null);
                return failure;
            },
            .parsed => |parsed| {
                var owned = parsed;
                defer owned.deinit();
                const writes = owned.query.writesData();
                const res = self.executeParsed(txn, owned.query, params) catch |err| {
                    self.recordCompletedQuery(normalized_cypher, writes, false, start_ns, null, err);
                    return err;
                };
                self.recordCompletedQuery(normalized_cypher, writes, false, start_ns, &res, null);
                return res;
            },
        }
    }

    fn recordCompletedQuery(
        self: *Self,
        cypher_text: []const u8,
        writes: bool,
        cache_hit: bool,
        start_ns: i128,
        outcome: ?*const QueryDetailedResult,
        hard_err: ?QueryError,
    ) void {
        const elapsed_ns: u64 = @intCast(@max(0, @import("compat").nanoTimestamp() - start_ns));
        _ = self.metrics.queries_total.fetchAdd(1, .monotonic);
        if (writes) {
            _ = self.metrics.queries_write_total.fetchAdd(1, .monotonic);
        } else {
            _ = self.metrics.queries_read_total.fetchAdd(1, .monotonic);
        }
        self.metrics.query_latency.recordNs(elapsed_ns);

        var failed = false;
        var rows: u64 = 0;
        var err_stage: []const u8 = "";
        if (hard_err) |e| {
            failed = true;
            err_stage = @errorName(e);
        } else if (outcome) |res| {
            switch (res.*) {
                .success => |*qr| {
                    rows = qr.rows.len;
                },
                .failure => |*f| {
                    failed = true;
                    err_stage = @tagName(f.stage);
                },
            }
        }
        if (failed) {
            _ = self.metrics.queries_failed_total.fetchAdd(1, .monotonic);
        }
        self.metrics.slow_queries.record(
            cypher_text,
            elapsed_ns,
            rows,
            cache_hit,
            writes,
            failed,
            err_stage,
        );
    }

    /// A parse tree that stays valid until deinit: a pinned cache entry, or
    /// the parser's own memory when the query could not be cached.
    const ParsedQuery = struct {
        query: *lattice.query.ast.Query,
        entry: ?*cache_mod.CacheEntry = null,
        arena: ?std.heap.ArenaAllocator = null,
        parser: ?Parser = null,

        fn deinit(self: *ParsedQuery) void {
            if (self.entry) |entry| entry.unpin();
            if (self.arena) |*arena| arena.deinit();
            if (self.parser) |*parser| parser.deinit();
        }
    };

    const ParseOutcome = union(enum) {
        parsed: ParsedQuery,
        /// A parse or semantic failure, ready to return to the caller.
        failure: QueryDetailedResult,
    };

    /// Parse and analyse a query, storing it in the query cache when there
    /// is one.
    fn parseQuery(self: *Self, normalized_cypher: []const u8) QueryError!ParseOutcome {
        if (self.query_cache) |cache| {
            // Parse with a cache-owned arena so the AST can be cached
            var cache_arena = std.heap.ArenaAllocator.init(self.allocator);

            // Copy source into arena so AST slices remain valid
            const owned_source = cache_arena.allocator().dupe(u8, normalized_cypher) catch {
                cache_arena.deinit();
                return QueryError.OutOfMemory;
            };

            var cache_parser = Parser.initWithArena(self.allocator, owned_source, cache_arena);
            const parse_result = cache_parser.parse();

            if (parse_result.query == null) {
                defer {
                    cache_parser.errors.deinit(self.allocator);
                    cache_parser.arena.deinit();
                }
                return .{ .failure = try self.makeParseFailure(parse_result) };
            }
            const ast_query = parse_result.query.?;

            var sem = SemanticAnalyzer.init(self.allocator);
            defer sem.deinit();
            const analysis = sem.analyze(ast_query);
            if (!analysis.success) {
                defer {
                    cache_parser.errors.deinit(self.allocator);
                    cache_parser.arena.deinit();
                }
                return .{ .failure = try self.makeSemanticFailure(analysis) };
            }

            // Store in cache (the cache takes the arena). The variables are
            // copied into it, so nothing points into `sem` afterwards.
            var arena_to_cache = cache_parser.arena;
            cache_parser.errors.deinit(self.allocator);
            if (cache.put(normalized_cypher, ast_query, analysis.variables, &arena_to_cache)) |entry| {
                // put leaves an empty arena behind.
                arena_to_cache.deinit();
                return .{ .parsed = .{ .query = entry.query, .entry = entry } };
            }
            // Not cached (e.g. every entry pinned): the arena lives as long
            // as this execution.
            return .{ .parsed = .{ .query = ast_query, .arena = arena_to_cache } };
        }

        // No cache: standard parse path
        var parser = Parser.init(self.allocator, normalized_cypher);
        const parse_result = parser.parse();
        if (parse_result.query == null) {
            defer parser.deinit();
            return .{ .failure = try self.makeParseFailure(parse_result) };
        }
        const ast_query = parse_result.query.?;

        var analyzer = SemanticAnalyzer.init(self.allocator);
        defer analyzer.deinit();
        const analysis = analyzer.analyze(ast_query);
        if (!analysis.success) {
            defer parser.deinit();
            return .{ .failure = try self.makeSemanticFailure(analysis) };
        }
        return .{ .parsed = .{ .query = ast_query, .parser = parser } };
    }

    /// Plan and run a parsed, analysed query.
    fn executeParsed(
        self: *Self,
        txn: ?*Transaction,
        ast_query: *lattice.query.ast.Query,
        params: ?*const std.StringHashMap(types.PropertyValue),
    ) QueryError!QueryDetailedResult {
        // Plan the query
        const storage_ctx = StorageContext{
            .node_tree = &self.node_tree,
            .label_index = &self.label_index,
            .edge_store = &self.edge_store,
            .symbol_table = &self.symbol_table,
            .hnsw_index = if (self.hnsw_index) |*hnsw| hnsw else null,
            .fts_index = if (self.fts_index) |*fts| fts else null,
            .database = self,
        };

        // Use an arena for all query execution temporaries (operator structs,
        // expression evaluation results, intermediate PropertyValues).
        // This ensures no leaks from list/map/vector conversions during evaluation.
        var query_arena = std.heap.ArenaAllocator.init(self.allocator);
        defer query_arena.deinit();
        const query_alloc = query_arena.allocator();

        var planner = QueryPlanner.init(query_alloc, storage_ctx);

        // The planner does not read the analysis; validation has already
        // happened, when the query was parsed.
        const analysis_result = semantic_mod.AnalysisResult{
            .success = true,
            .errors = &[_]semantic_mod.SemanticError{},
            .variables = &[_]VariableInfo{},
            .errors_dropped = false,
        };

        var root_op = planner.plan(ast_query, &analysis_result) catch |err| {
            return self.makePlanFailure(err, planner.planErrorDetail());
        };

        if (ast_query.mode == .explain) {
            const explained = explain_mod.explainPlan(self.allocator, query_alloc, root_op, &planner) catch {
                return QueryError.OutOfMemory;
            };
            return .{ .success = explained };
        }

        var profile_entries: std.ArrayListUnmanaged(*executor_mod.ProfileEntry) = .empty;
        if (ast_query.mode == .profile) {
            root_op = explain_mod.instrumentPlan(query_alloc, root_op, &planner, &profile_entries) catch {
                return QueryError.OutOfMemory;
            };
        }

        // A query that changes data and was not given a transaction gets one of
        // its own, committed when it succeeds and abandoned when it does not.
        //
        // Without this the mutation runs straight against the pages, which
        // leaves no write-ahead log record behind. That costs crash atomicity,
        // and it makes the write invisible to anything following the log, which
        // is how backup and replication see changes at all. Almost every write
        // arrives this way, because a bare query is what the command line and
        // every client library send.
        var auto_txn: ?Transaction = null;
        var auto_txn_committed = false;
        if (txn == null and ast_query.writesData() and !self.read_only) {
            auto_txn = self.beginTransaction(.read_write) catch |err| switch (err) {
                // Every handle that can write has transactions, log or no
                // log, so this is not reached; were it, running the query
                // directly would still beat refusing it.
                DatabaseError.TransactionsNotEnabled => null,
                DatabaseError.OutOfMemory => return QueryError.OutOfMemory,
                else => return QueryError.ExecutionError,
            };
        }
        defer {
            if (auto_txn) |*t| {
                if (!auto_txn_committed) self.abortTransaction(t) catch {};
            }
        }

        // Execute
        var exec_ctx = ExecutionContext.initWithStorage(self.allocator, &self.node_store, &self.symbol_table);
        exec_ctx.database = self;
        exec_ctx.txn = if (auto_txn) |*t| t else txn;
        exec_ctx.stable_reads = !ast_query.writesData();
        exec_ctx.vector_queries = &planner.vector_queries;
        var diagnostic: executor_mod.Diagnostic = .{};
        exec_ctx.diagnostic = &diagnostic;
        defer exec_ctx.deinit();

        var binding_iter = planner.bindings.iterator();
        while (binding_iter.next()) |entry| {
            exec_ctx.registerVariable(entry.key_ptr.*, entry.value_ptr.slot) catch {
                return QueryError.OutOfMemory;
            };
        }

        // Set bound parameters if provided
        if (params) |p| {
            var param_iter = p.iterator();
            while (param_iter.next()) |entry| {
                exec_ctx.setParameter(entry.key_ptr.*, entry.value_ptr.*) catch {
                    return QueryError.OutOfMemory;
                };
            }
        }

        var exec_result = execute(query_alloc, root_op, &exec_ctx) catch |err| {
            return self.makeExecutionFailure(err, &diagnostic);
        };

        // Built before the commit, because the rows are read back through the
        // transaction's own view of the data.
        const converted = if (ast_query.mode == .profile)
            explain_mod.buildProfileResult(self.allocator, profile_entries.items, self) catch return QueryError.OutOfMemory
        else
            try self.convertResult(&exec_result, &planner);

        if (auto_txn) |*t| {
            self.commitTransaction(t) catch |err| {
                // The rows were built for a commit that did not happen.
                var rows = converted;
                rows.deinit();
                var failed = try self.makeFailure(.execution, "Storage error: the query's changes could not be committed", @errorName(err), null);
                failed.failure.cause = if (err == DatabaseError.OutOfMemory) .out_of_memory else .storage;
                return failed;
            };
            auto_txn_committed = true;
        }

        return .{ .success = converted };
    }

    // ========================================================================
    // Observability, Slow-Query Flight Recorder & OpenMetrics/Prometheus Export
    // ========================================================================

    pub fn setSlowQueryThresholdUs(self: *Self, threshold_us: u64) void {
        self.metrics.slow_queries.setThresholdUs(threshold_us);
    }

    pub fn getSlowQueryThresholdUs(self: *const Self) u64 {
        return self.metrics.slow_queries.getThresholdUs();
    }

    pub fn clearSlowQueries(self: *Self) void {
        self.metrics.slow_queries.clear();
    }

    /// Reset cumulative metrics counters, latency histograms, and slow queries while preserving live gauges.
    pub fn resetMetrics(self: *Self) void {
        self.metrics.resetCounters();
        self.buffer_pool.resetMetrics();
        self.page_manager.resetMetrics();
        if (self.wal) |*w| w.resetMetrics();
    }

    /// Scan committed durable stream and changefeed consumer offsets and compute live sequence lag.
    pub fn collectConsumerLag(self: *Self, allocator: Allocator) DatabaseError![]metrics_mod.ConsumerLagEntry {
        const trees = self.streamTrees() orelse {
            return allocator.alloc(metrics_mod.ConsumerLagEntry, 0) catch return DatabaseError.OutOfMemory;
        };

        const RawOffset = struct {
            stream: []u8,
            consumer: []u8,
            offset: u64,
        };
        var raw: std.ArrayListUnmanaged(RawOffset) = .empty;
        errdefer {
            for (raw.items) |r| {
                allocator.free(r.stream);
                allocator.free(r.consumer);
            }
            raw.deinit(allocator);
        }

        {
            var iter = trees.offsets.range(null, null) catch return DatabaseError.IoError;
            defer iter.deinit();
            while (iter.next() catch return DatabaseError.IoError) |entry| {
                if (entry.key.len < 3 or entry.value.len != 8) continue;
                const stream_len: usize = entry.key[0];
                if (stream_len == 0 or entry.key.len < 1 + stream_len + 1) continue;
                const consumer_len: usize = entry.key[1 + stream_len];
                if (entry.key.len != 2 + stream_len + consumer_len) continue;

                const s_copy = allocator.dupe(u8, entry.key[1..][0..stream_len]) catch return DatabaseError.OutOfMemory;
                errdefer allocator.free(s_copy);
                const c_copy = allocator.dupe(u8, entry.key[2 + stream_len ..][0..consumer_len]) catch return DatabaseError.OutOfMemory;
                errdefer allocator.free(c_copy);
                const offset = std.mem.readInt(u64, entry.value[0..8], .little);

                raw.append(allocator, .{
                    .stream = s_copy,
                    .consumer = c_copy,
                    .offset = offset,
                }) catch {
                    allocator.free(c_copy);
                    allocator.free(s_copy);
                    return DatabaseError.OutOfMemory;
                };
            }
        }

        const changefeed_head = if (self.changefeedStatus()) |cf| cf.last_sequence else |_| 0;

        var out = allocator.alloc(metrics_mod.ConsumerLagEntry, raw.items.len) catch return DatabaseError.OutOfMemory;
        for (raw.items, 0..) |r, idx| {
            const head: u64 = if (std.mem.eql(u8, r.stream, stream_store_mod.changes_stream))
                changefeed_head
            else
                (self.getStreamLastSequence(r.stream) catch 0);

            out[idx] = .{
                .stream = r.stream,
                .consumer = r.consumer,
                .offset = r.offset,
                .last_sequence = head,
                .lag = head -| r.offset,
            };
        }
        raw.deinit(allocator);
        return out;
    }

    pub fn freeConsumerLag(allocator: Allocator, entries: []metrics_mod.ConsumerLagEntry) void {
        for (entries) |*e| e.deinit(allocator);
        allocator.free(entries);
    }

    fn countVectorIndexes(self: *const Self) u64 {
        const global_count: u64 = if (self.hasPersistedVectorIndex() or self.hnsw_index != null) 1 else 0;
        return global_count + @as(u64, self.scoped_vector_indexes.items.len);
    }

    /// Export all engine telemetry in standard Prometheus / OpenMetrics text exposition format (0.0.4).
    pub fn formatMetricsPrometheus(self: *Self, allocator: Allocator) DatabaseError![]u8 {
        var out: std.Io.Writer.Allocating = .init(allocator);
        errdefer out.deinit();
        const w = &out.writer;

        const uptime_sec = @as(f64, @floatFromInt(self.metrics.uptimeNs())) / 1_000_000_000.0;
        const node_count: u64 = self.nodeCount();
        const edge_count: u64 = self.edgeCount();
        const page_size: u64 = self.page_manager.getPageSize();
        const pages_total: u64 = self.page_manager.pageCount();
        const file_size: u64 = self.page_manager.file.size() catch (pages_total * page_size);
        const bp = self.buffer_pool.metricsSnapshot();
        const qcache = self.queryCacheStats();
        const cf = self.changefeedStatus() catch ChangefeedStatus{
            .retention = self.changefeed_retention,
            .oldest_sequence = null,
            .last_sequence = 0,
        };

        const consumers = try self.collectConsumerLag(allocator);
        defer Self.freeConsumerLag(allocator, consumers);

        const writeImpl = struct {
            fn run(
                writer: anytype,
                db: *Self,
                up_sec: f64,
                nodes: u64,
                edges: u64,
                pg_sz: u64,
                pg_tot: u64,
                f_sz: u64,
                bp_snap: BufferPool.MetricsSnapshot,
                qc: cache_mod.CacheStats,
                cf_stat: ChangefeedStatus,
                lags: []const metrics_mod.ConsumerLagEntry,
            ) !void {
                try writer.print(
                    "# HELP lattice_build_info LatticeDB build and format metadata.\n" ++
                        "# TYPE lattice_build_info gauge\n" ++
                        "lattice_build_info{{version=\"{s}\",format_version=\"{d}\"}} 1\n" ++
                        "# HELP lattice_uptime_seconds Time since database handle opened in seconds.\n" ++
                        "# TYPE lattice_uptime_seconds gauge\n" ++
                        "lattice_uptime_seconds {d:.3}\n" ++
                        "# HELP lattice_read_only Whether the database handle is read-only (1) or writable (0).\n" ++
                        "# TYPE lattice_read_only gauge\n" ++
                        "lattice_read_only {d}\n" ++
                        "# HELP lattice_graph_nodes Total committed nodes in the property graph.\n" ++
                        "# TYPE lattice_graph_nodes gauge\n" ++
                        "lattice_graph_nodes {d}\n" ++
                        "# HELP lattice_graph_edges Total committed relationships in the property graph.\n" ++
                        "# TYPE lattice_graph_edges gauge\n" ++
                        "lattice_graph_edges {d}\n",
                    .{
                        lattice.VERSION,
                        types.FORMAT_VERSION,
                        up_sec,
                        @as(u8, @intFromBool(db.read_only)),
                        nodes,
                        edges,
                    },
                );

                // Storage
                try writer.print(
                    "# HELP lattice_storage_page_size_bytes Configured database page size in bytes.\n" ++
                        "# TYPE lattice_storage_page_size_bytes gauge\n" ++
                        "lattice_storage_page_size_bytes {d}\n" ++
                        "# HELP lattice_storage_pages_total Total physical pages in the database file.\n" ++
                        "# TYPE lattice_storage_pages_total gauge\n" ++
                        "lattice_storage_pages_total {d}\n" ++
                        "# HELP lattice_storage_file_size_bytes Main database file size in bytes.\n" ++
                        "# TYPE lattice_storage_file_size_bytes gauge\n" ++
                        "lattice_storage_file_size_bytes {d}\n" ++
                        "# HELP lattice_storage_disk_reads_total Physical page reads from the backing VFS.\n" ++
                        "# TYPE lattice_storage_disk_reads_total counter\n" ++
                        "lattice_storage_disk_reads_total {d}\n" ++
                        "# HELP lattice_storage_disk_writes_total Physical page writes to the backing VFS.\n" ++
                        "# TYPE lattice_storage_disk_writes_total counter\n" ++
                        "lattice_storage_disk_writes_total {d}\n" ++
                        "# HELP lattice_storage_disk_syncs_total Main database fsync operations.\n" ++
                        "# TYPE lattice_storage_disk_syncs_total counter\n" ++
                        "lattice_storage_disk_syncs_total {d}\n" ++
                        "# HELP lattice_storage_pages_allocated_total Pages allocated from freelist or EOF.\n" ++
                        "# TYPE lattice_storage_pages_allocated_total counter\n" ++
                        "lattice_storage_pages_allocated_total {d}\n" ++
                        "# HELP lattice_storage_pages_freed_total Pages returned to the deferred freelist.\n" ++
                        "# TYPE lattice_storage_pages_freed_total counter\n" ++
                        "lattice_storage_pages_freed_total {d}\n",
                    .{
                        pg_sz,
                        pg_tot,
                        f_sz,
                        db.page_manager.disk_reads.load(.monotonic),
                        db.page_manager.disk_writes.load(.monotonic),
                        db.page_manager.disk_syncs.load(.monotonic),
                        db.page_manager.pages_allocated.load(.monotonic),
                        db.page_manager.pages_freed.load(.monotonic),
                    },
                );

                // Buffer Pool
                try writer.print(
                    "# HELP lattice_buffer_pool_capacity_frames Configured primary buffer pool frame capacity.\n" ++
                        "# TYPE lattice_buffer_pool_capacity_frames gauge\n" ++
                        "lattice_buffer_pool_capacity_frames {d}\n" ++
                        "# HELP lattice_buffer_pool_resident_frames Pages currently cached in the buffer pool.\n" ++
                        "# TYPE lattice_buffer_pool_resident_frames gauge\n" ++
                        "lattice_buffer_pool_resident_frames {d}\n" ++
                        "# HELP lattice_buffer_pool_pinned_frames Buffer frames currently pinned by active operations.\n" ++
                        "# TYPE lattice_buffer_pool_pinned_frames gauge\n" ++
                        "lattice_buffer_pool_pinned_frames {d}\n" ++
                        "# HELP lattice_buffer_pool_dirty_frames Unflushed dirty frames in the buffer pool.\n" ++
                        "# TYPE lattice_buffer_pool_dirty_frames gauge\n" ++
                        "lattice_buffer_pool_dirty_frames {d}\n" ++
                        "# HELP lattice_buffer_pool_overflow_frames Temporary dirty-pressure overflow frames allocated.\n" ++
                        "# TYPE lattice_buffer_pool_overflow_frames gauge\n" ++
                        "lattice_buffer_pool_overflow_frames {d}\n" ++
                        "# HELP lattice_buffer_pool_hits_total Buffer pool page cache hits.\n" ++
                        "# TYPE lattice_buffer_pool_hits_total counter\n" ++
                        "lattice_buffer_pool_hits_total {d}\n" ++
                        "# HELP lattice_buffer_pool_misses_total Buffer pool page cache misses requiring VFS reads.\n" ++
                        "# TYPE lattice_buffer_pool_misses_total counter\n" ++
                        "lattice_buffer_pool_misses_total {d}\n" ++
                        "# HELP lattice_buffer_pool_hit_ratio Buffer pool hit ratio in [0.0, 1.0].\n" ++
                        "# TYPE lattice_buffer_pool_hit_ratio gauge\n" ++
                        "lattice_buffer_pool_hit_ratio {d:.6}\n" ++
                        "# HELP lattice_buffer_pool_evictions_total Clean frames evicted by the Clock sweep.\n" ++
                        "# TYPE lattice_buffer_pool_evictions_total counter\n" ++
                        "lattice_buffer_pool_evictions_total {d}\n" ++
                        "# HELP lattice_buffer_pool_cold_recycles_total Cold rescoring frames recycled without Clock sweep.\n" ++
                        "# TYPE lattice_buffer_pool_cold_recycles_total counter\n" ++
                        "lattice_buffer_pool_cold_recycles_total {d}\n" ++
                        "# HELP lattice_buffer_pool_overflow_allocs_total Overflow frames dynamically allocated.\n" ++
                        "# TYPE lattice_buffer_pool_overflow_allocs_total counter\n" ++
                        "lattice_buffer_pool_overflow_allocs_total {d}\n" ++
                        "# HELP lattice_buffer_pool_flushes_total Atomic buffer pool flush batches.\n" ++
                        "# TYPE lattice_buffer_pool_flushes_total counter\n" ++
                        "lattice_buffer_pool_flushes_total {d}\n" ++
                        "# HELP lattice_buffer_pool_pages_flushed_total Dirty pages written across atomic flushes.\n" ++
                        "# TYPE lattice_buffer_pool_pages_flushed_total counter\n" ++
                        "lattice_buffer_pool_pages_flushed_total {d}\n",
                    .{
                        bp_snap.capacity_frames,
                        bp_snap.resident_frames,
                        bp_snap.pinned_frames,
                        bp_snap.dirty_frames,
                        bp_snap.overflow_frames,
                        bp_snap.hits_total,
                        bp_snap.misses_total,
                        bp_snap.hit_ratio,
                        bp_snap.evictions_total,
                        bp_snap.cold_recycles_total,
                        bp_snap.overflow_allocs_total,
                        bp_snap.flushes_total,
                        bp_snap.pages_flushed_total,
                    },
                );

                // WAL & Checkpoints
                const wal_enabled: u8 = if (db.wal != null) 1 else 0;
                const wal_frames: u64 = if (db.wal) |*wl| wl.header.frame_count else 0;
                const wal_durable: u64 = if (db.wal) |*wl| wl.durable_frames else 0;
                const wal_lsn: u64 = if (db.wal) |*wl| wl.getCurrentLsn() else 0;
                const wal_ckpt_lsn: u64 = if (db.wal) |*wl| wl.getCheckpointLsn() else 0;
                const wal_recs: u64 = if (db.wal) |*wl| wl.records_appended.load(.monotonic) else 0;
                const wal_flushed: u64 = if (db.wal) |*wl| wl.frames_flushed.load(.monotonic) else 0;
                const wal_bytes: u64 = if (db.wal) |*wl| wl.bytes_written.load(.monotonic) else 0;
                const wal_syncs: u64 = if (db.wal) |*wl| wl.syncs.load(.monotonic) else 0;

                try writer.print(
                    "# HELP lattice_wal_enabled Whether write-ahead logging is active (1) or disabled (0).\n" ++
                        "# TYPE lattice_wal_enabled gauge\n" ++
                        "lattice_wal_enabled {d}\n" ++
                        "# HELP lattice_wal_frames Active frames currently in the write-ahead log.\n" ++
                        "# TYPE lattice_wal_frames gauge\n" ++
                        "lattice_wal_frames {d}\n" ++
                        "# HELP lattice_wal_durable_frames Synced durable frames in the write-ahead log.\n" ++
                        "# TYPE lattice_wal_durable_frames gauge\n" ++
                        "lattice_wal_durable_frames {d}\n" ++
                        "# HELP lattice_wal_current_lsn Current log sequence number.\n" ++
                        "# TYPE lattice_wal_current_lsn gauge\n" ++
                        "lattice_wal_current_lsn {d}\n" ++
                        "# HELP lattice_wal_checkpoint_lsn LSN of the last completed checkpoint.\n" ++
                        "# TYPE lattice_wal_checkpoint_lsn gauge\n" ++
                        "lattice_wal_checkpoint_lsn {d}\n" ++
                        "# HELP lattice_wal_records_appended_total Logical records appended to the WAL.\n" ++
                        "# TYPE lattice_wal_records_appended_total counter\n" ++
                        "lattice_wal_records_appended_total {d}\n" ++
                        "# HELP lattice_wal_frames_flushed_total WAL frames written to storage.\n" ++
                        "# TYPE lattice_wal_frames_flushed_total counter\n" ++
                        "lattice_wal_frames_flushed_total {d}\n" ++
                        "# HELP lattice_wal_bytes_written_total Total bytes written to the WAL file.\n" ++
                        "# TYPE lattice_wal_bytes_written_total counter\n" ++
                        "lattice_wal_bytes_written_total {d}\n" ++
                        "# HELP lattice_wal_syncs_total WAL fsync durability barriers.\n" ++
                        "# TYPE lattice_wal_syncs_total counter\n" ++
                        "lattice_wal_syncs_total {d}\n" ++
                        "# HELP lattice_checkpoints_total Completed WAL checkpoints.\n" ++
                        "# TYPE lattice_checkpoints_total counter\n" ++
                        "lattice_checkpoints_total {d}\n" ++
                        "# HELP lattice_checkpoint_pages_flushed_total Pages flushed during checkpoints.\n" ++
                        "# TYPE lattice_checkpoint_pages_flushed_total counter\n" ++
                        "lattice_checkpoint_pages_flushed_total {d}\n" ++
                        "# HELP lattice_checkpoint_wal_truncations_total Checkpoints that truncated and reset the WAL.\n" ++
                        "# TYPE lattice_checkpoint_wal_truncations_total counter\n" ++
                        "lattice_checkpoint_wal_truncations_total {d}\n" ++
                        "# HELP lattice_backups_total Online backups completed from this handle.\n" ++
                        "# TYPE lattice_backups_total counter\n" ++
                        "lattice_backups_total {d}\n" ++
                        "# HELP lattice_forks_total Copy-on-Write forks created from this handle.\n" ++
                        "# TYPE lattice_forks_total counter\n" ++
                        "lattice_forks_total {d}\n",
                    .{
                        wal_enabled,
                        wal_frames,
                        wal_durable,
                        wal_lsn,
                        wal_ckpt_lsn,
                        wal_recs,
                        wal_flushed,
                        wal_bytes,
                        wal_syncs,
                        db.metrics.checkpoints_total.load(.monotonic),
                        db.metrics.checkpoint_pages_flushed_total.load(.monotonic),
                        db.metrics.checkpoint_wal_truncations_total.load(.monotonic),
                        db.metrics.backups_total.load(.monotonic),
                        db.metrics.forks_total.load(.monotonic),
                    },
                );

                // Transactions
                try writer.print(
                    "# HELP lattice_transactions_active_readers Currently open read-only snapshot transactions.\n" ++
                        "# TYPE lattice_transactions_active_readers gauge\n" ++
                        "lattice_transactions_active_readers {d}\n" ++
                        "# HELP lattice_transactions_active_writer Whether a read-write transaction is currently open (1 or 0).\n" ++
                        "# TYPE lattice_transactions_active_writer gauge\n" ++
                        "lattice_transactions_active_writer {d}\n" ++
                        "# HELP lattice_transactions_begun_total Transactions started by mode.\n" ++
                        "# TYPE lattice_transactions_begun_total counter\n" ++
                        "lattice_transactions_begun_total{{mode=\"read_only\"}} {d}\n" ++
                        "lattice_transactions_begun_total{{mode=\"read_write\"}} {d}\n" ++
                        "# HELP lattice_transactions_committed_total Transactions committed.\n" ++
                        "# TYPE lattice_transactions_committed_total counter\n" ++
                        "lattice_transactions_committed_total {d}\n" ++
                        "# HELP lattice_transactions_aborted_total Transactions rolled back or aborted.\n" ++
                        "# TYPE lattice_transactions_aborted_total counter\n" ++
                        "lattice_transactions_aborted_total {d}\n" ++
                        "# HELP lattice_transactions_conflicted_total Write transaction conflicts rejected.\n" ++
                        "# TYPE lattice_transactions_conflicted_total counter\n" ++
                        "lattice_transactions_conflicted_total {d}\n",
                    .{
                        db.metrics.active_readers.load(.monotonic),
                        db.metrics.active_writers.load(.monotonic),
                        db.metrics.txns_begun_read_total.load(.monotonic),
                        db.metrics.txns_begun_write_total.load(.monotonic),
                        db.metrics.txns_committed_total.load(.monotonic),
                        db.metrics.txns_aborted_total.load(.monotonic),
                        db.metrics.txns_conflicted_total.load(.monotonic),
                    },
                );

                // Queries, caches & GraphRAG retrieval
                try writer.print(
                    "# HELP lattice_queries_total Executed Cypher queries by read/write classification.\n" ++
                        "# TYPE lattice_queries_total counter\n" ++
                        "lattice_queries_total{{type=\"read\"}} {d}\n" ++
                        "lattice_queries_total{{type=\"write\"}} {d}\n" ++
                        "# HELP lattice_queries_failed_total Cypher queries that failed parsing, planning, or execution.\n" ++
                        "# TYPE lattice_queries_failed_total counter\n" ++
                        "lattice_queries_failed_total {d}\n" ++
                        "# HELP lattice_queries_prepared_total Executions via pinned prepared statements.\n" ++
                        "# TYPE lattice_queries_prepared_total counter\n" ++
                        "lattice_queries_prepared_total {d}\n" ++
                        "# HELP lattice_queries_slow_total Queries exceeding the slow-query threshold.\n" ++
                        "# TYPE lattice_queries_slow_total counter\n" ++
                        "lattice_queries_slow_total {d}\n" ++
                        "# HELP lattice_query_cache_entries Parsed AST entries currently in the query cache.\n" ++
                        "# TYPE lattice_query_cache_entries gauge\n" ++
                        "lattice_query_cache_entries {d}\n" ++
                        "# HELP lattice_query_cache_hits_total Query AST cache hits.\n" ++
                        "# TYPE lattice_query_cache_hits_total counter\n" ++
                        "lattice_query_cache_hits_total {d}\n" ++
                        "# HELP lattice_query_cache_misses_total Query AST cache misses.\n" ++
                        "# TYPE lattice_query_cache_misses_total counter\n" ++
                        "lattice_query_cache_misses_total {d}\n" ++
                        "# HELP lattice_vector_indexes Active global and scoped HNSW vector indexes.\n" ++
                        "# TYPE lattice_vector_indexes gauge\n" ++
                        "lattice_vector_indexes {d}\n" ++
                        "# HELP lattice_vector_searches_total HNSW and exact vector similarity searches executed.\n" ++
                        "# TYPE lattice_vector_searches_total counter\n" ++
                        "lattice_vector_searches_total {d}\n" ++
                        "# HELP lattice_fts_searches_total BM25 and fuzzy full-text searches executed.\n" ++
                        "# TYPE lattice_fts_searches_total counter\n" ++
                        "lattice_fts_searches_total {d}\n" ++
                        "# HELP lattice_ppr_runs_total Forward-Push Local Personalized PageRank runs.\n" ++
                        "# TYPE lattice_ppr_runs_total counter\n" ++
                        "lattice_ppr_runs_total {d}\n" ++
                        "# HELP lattice_context_retrievals_total Budgeted GraphRAG context retrievals.\n" ++
                        "# TYPE lattice_context_retrievals_total counter\n" ++
                        "lattice_context_retrievals_total {d}\n",
                    .{
                        db.metrics.queries_read_total.load(.monotonic),
                        db.metrics.queries_write_total.load(.monotonic),
                        db.metrics.queries_failed_total.load(.monotonic),
                        db.metrics.queries_prepared_total.load(.monotonic),
                        db.metrics.slow_queries.total_recorded.load(.monotonic),
                        qc.entries,
                        qc.hits,
                        qc.misses,
                        db.countVectorIndexes(),
                        db.metrics.vector_searches_total.load(.monotonic),
                        db.metrics.fts_searches_total.load(.monotonic),
                        db.metrics.ppr_runs_total.load(.monotonic),
                        db.metrics.context_retrievals_total.load(.monotonic),
                    },
                );

                // Changefeed & Stream consumer lag
                try writer.print(
                    "# HELP lattice_changefeed_last_sequence Highest committed changefeed sequence number.\n" ++
                        "# TYPE lattice_changefeed_last_sequence gauge\n" ++
                        "lattice_changefeed_last_sequence {d}\n" ++
                        "# HELP lattice_changefeed_oldest_sequence Oldest retained changefeed sequence (0 if empty).\n" ++
                        "# TYPE lattice_changefeed_oldest_sequence gauge\n" ++
                        "lattice_changefeed_oldest_sequence {d}\n",
                    .{
                        cf_stat.last_sequence,
                        cf_stat.oldest_sequence orelse 0,
                    },
                );

                if (lags.len > 0) {
                    try writer.writeAll(
                        "# HELP lattice_stream_consumer_offset Last committed sequence offset for a stream consumer.\n" ++
                            "# TYPE lattice_stream_consumer_offset gauge\n",
                    );
                    for (lags) |lag_entry| {
                        try writer.writeAll("lattice_stream_consumer_offset{stream=\"");
                        try metrics_mod.writePrometheusLabelValue(writer, lag_entry.stream);
                        try writer.writeAll("\",consumer=\"");
                        try metrics_mod.writePrometheusLabelValue(writer, lag_entry.consumer);
                        try writer.print("\"}} {d}\n", .{lag_entry.offset});
                    }

                    try writer.writeAll(
                        "# HELP lattice_stream_consumer_lag Unconsumed sequence lag (last_sequence - offset) for a stream consumer.\n" ++
                            "# TYPE lattice_stream_consumer_lag gauge\n",
                    );
                    for (lags) |lag_entry| {
                        try writer.writeAll("lattice_stream_consumer_lag{stream=\"");
                        try metrics_mod.writePrometheusLabelValue(writer, lag_entry.stream);
                        try writer.writeAll("\",consumer=\"");
                        try metrics_mod.writePrometheusLabelValue(writer, lag_entry.consumer);
                        try writer.print("\"}} {d}\n", .{lag_entry.lag});
                    }
                }

                // Latency Histograms
                const q_snap = db.metrics.query_latency.snapshot();
                try metrics_mod.writePrometheusHistogram(writer, "lattice_query_duration_seconds", "Cypher query execution latency in seconds.", &q_snap);

                const c_snap = db.metrics.commit_latency.snapshot();
                try metrics_mod.writePrometheusHistogram(writer, "lattice_commit_duration_seconds", "Transaction commit latency in seconds.", &c_snap);

                const ck_snap = db.metrics.checkpoint_latency.snapshot();
                try metrics_mod.writePrometheusHistogram(writer, "lattice_checkpoint_duration_seconds", "WAL checkpoint duration in seconds.", &ck_snap);

                const v_snap = db.metrics.vector_search_latency.snapshot();
                try metrics_mod.writePrometheusHistogram(writer, "lattice_vector_search_duration_seconds", "HNSW vector search latency in seconds.", &v_snap);

                const f_snap = db.metrics.fts_search_latency.snapshot();
                try metrics_mod.writePrometheusHistogram(writer, "lattice_fts_search_duration_seconds", "Full-text search latency in seconds.", &f_snap);

                const p_snap = db.metrics.ppr_latency.snapshot();
                try metrics_mod.writePrometheusHistogram(writer, "lattice_ppr_duration_seconds", "Forward-Push Personalized PageRank latency in seconds.", &p_snap);

                const ctx_snap = db.metrics.context_latency.snapshot();
                try metrics_mod.writePrometheusHistogram(writer, "lattice_context_retrieval_duration_seconds", "Budgeted GraphRAG context retrieval latency in seconds.", &ctx_snap);
            }
        }.run;

        writeImpl(w, self, uptime_sec, node_count, edge_count, page_size, pages_total, file_size, bp, qcache, cf, consumers) catch {
            return DatabaseError.OutOfMemory;
        };
        return out.toOwnedSlice() catch return DatabaseError.OutOfMemory;
    }

    /// Export structured JSON observability snapshot including histograms, consumer lag, and slow queries.
    pub fn formatMetricsJson(self: *Self, allocator: Allocator) DatabaseError![]u8 {
        var out: std.Io.Writer.Allocating = .init(allocator);
        errdefer out.deinit();
        const w = &out.writer;

        const uptime_ms: u64 = self.metrics.uptimeNs() / 1_000_000;
        const now_ms: i64 = @intCast(@import("compat").milliTimestamp());
        const node_count: u64 = self.nodeCount();
        const edge_count: u64 = self.edgeCount();
        const page_size: u64 = self.page_manager.getPageSize();
        const pages_total: u64 = self.page_manager.pageCount();
        const file_size: u64 = self.page_manager.file.size() catch (pages_total * page_size);
        const bp = self.buffer_pool.metricsSnapshot();
        const qcache = self.queryCacheStats();
        const cf = self.changefeedStatus() catch ChangefeedStatus{
            .retention = self.changefeed_retention,
            .oldest_sequence = null,
            .last_sequence = 0,
        };
        var policy_buf: [48]u8 = undefined;
        const policy_str = cf.retention.format(&policy_buf);

        const consumers = try self.collectConsumerLag(allocator);
        defer Self.freeConsumerLag(allocator, consumers);

        var slow_buf: [metrics_mod.MAX_SLOW_QUERIES]metrics_mod.SlowQueryEntry = undefined;
        const slow_count = self.metrics.slow_queries.snapshotNewestFirst(&slow_buf);

        const wal_enabled = self.wal != null;
        const wal_frames: u64 = if (self.wal) |*wl| wl.header.frame_count else 0;
        const wal_durable: u64 = if (self.wal) |*wl| wl.durable_frames else 0;
        const wal_lsn: u64 = if (self.wal) |*wl| wl.getCurrentLsn() else 0;
        const wal_ckpt_lsn: u64 = if (self.wal) |*wl| wl.getCheckpointLsn() else 0;
        const wal_recs: u64 = if (self.wal) |*wl| wl.records_appended.load(.monotonic) else 0;
        const wal_flushed: u64 = if (self.wal) |*wl| wl.frames_flushed.load(.monotonic) else 0;
        const wal_bytes: u64 = if (self.wal) |*wl| wl.bytes_written.load(.monotonic) else 0;
        const wal_syncs: u64 = if (self.wal) |*wl| wl.syncs.load(.monotonic) else 0;

        const q_snap = self.metrics.query_latency.snapshot();
        const c_snap = self.metrics.commit_latency.snapshot();
        const ck_snap = self.metrics.checkpoint_latency.snapshot();
        const v_snap = self.metrics.vector_search_latency.snapshot();
        const f_snap = self.metrics.fts_search_latency.snapshot();
        const p_snap = self.metrics.ppr_latency.snapshot();
        const ctx_snap = self.metrics.context_latency.snapshot();

        const writeJson = struct {
            fn run(
                writer: anytype,
                db: *Self,
                up_ms: u64,
                ts_ms: i64,
                nodes: u64,
                edges: u64,
                pg_sz: u64,
                pg_tot: u64,
                f_sz: u64,
                bp_snap: BufferPool.MetricsSnapshot,
                qc: cache_mod.CacheStats,
                cf_stat: ChangefeedStatus,
                pol: []const u8,
                lags: []const metrics_mod.ConsumerLagEntry,
                slow_slice: []const metrics_mod.SlowQueryEntry,
                w_en: bool,
                w_fr: u64,
                w_dur: u64,
                w_lsn: u64,
                w_ckpt: u64,
                w_recs: u64,
                w_fl: u64,
                w_by: u64,
                w_sy: u64,
                qs: *const metrics_mod.HistogramSnapshot,
                cs: *const metrics_mod.HistogramSnapshot,
                cks: *const metrics_mod.HistogramSnapshot,
                vs: *const metrics_mod.HistogramSnapshot,
                fs: *const metrics_mod.HistogramSnapshot,
                ps: *const metrics_mod.HistogramSnapshot,
                ctxs: *const metrics_mod.HistogramSnapshot,
            ) !void {
                try writer.print(
                    "{{\"version\":{f},\"path\":{f},\"read_only\":{},\"uptime_ms\":{d},\"timestamp_ms\":{d},",
                    .{
                        std.json.fmt(lattice.VERSION, .{}),
                        std.json.fmt(db.path, .{}),
                        db.read_only,
                        up_ms,
                        ts_ms,
                    },
                );
                try writer.print(
                    "\"graph\":{{\"nodes\":{d},\"edges\":{d}}},",
                    .{ nodes, edges },
                );
                try writer.print(
                    "\"storage\":{{\"page_size_bytes\":{d},\"pages_total\":{d},\"file_size_bytes\":{d},\"disk_reads_total\":{d},\"disk_writes_total\":{d},\"disk_syncs_total\":{d},\"pages_allocated_total\":{d},\"pages_freed_total\":{d}}},",
                    .{
                        pg_sz,
                        pg_tot,
                        f_sz,
                        db.page_manager.disk_reads.load(.monotonic),
                        db.page_manager.disk_writes.load(.monotonic),
                        db.page_manager.disk_syncs.load(.monotonic),
                        db.page_manager.pages_allocated.load(.monotonic),
                        db.page_manager.pages_freed.load(.monotonic),
                    },
                );
                try writer.print(
                    "\"buffer_pool\":{{\"capacity_frames\":{d},\"resident_frames\":{d},\"pinned_frames\":{d},\"dirty_frames\":{d},\"overflow_frames\":{d},\"hits_total\":{d},\"misses_total\":{d},\"hit_ratio\":{d:.6},\"evictions_total\":{d},\"cold_recycles_total\":{d},\"overflow_allocs_total\":{d},\"flushes_total\":{d},\"pages_flushed_total\":{d}}},",
                    .{
                        bp_snap.capacity_frames,
                        bp_snap.resident_frames,
                        bp_snap.pinned_frames,
                        bp_snap.dirty_frames,
                        bp_snap.overflow_frames,
                        bp_snap.hits_total,
                        bp_snap.misses_total,
                        bp_snap.hit_ratio,
                        bp_snap.evictions_total,
                        bp_snap.cold_recycles_total,
                        bp_snap.overflow_allocs_total,
                        bp_snap.flushes_total,
                        bp_snap.pages_flushed_total,
                    },
                );
                try writer.print(
                    "\"wal\":{{\"enabled\":{},\"frames\":{d},\"durable_frames\":{d},\"current_lsn\":{d},\"checkpoint_lsn\":{d},\"records_appended_total\":{d},\"frames_flushed_total\":{d},\"bytes_written_total\":{d},\"syncs_total\":{d},\"checkpoints_total\":{d},\"checkpoint_pages_flushed_total\":{d},\"checkpoint_wal_truncations_total\":{d},\"backups_total\":{d},\"forks_total\":{d}}},",
                    .{
                        w_en,
                        w_fr,
                        w_dur,
                        w_lsn,
                        w_ckpt,
                        w_recs,
                        w_fl,
                        w_by,
                        w_sy,
                        db.metrics.checkpoints_total.load(.monotonic),
                        db.metrics.checkpoint_pages_flushed_total.load(.monotonic),
                        db.metrics.checkpoint_wal_truncations_total.load(.monotonic),
                        db.metrics.backups_total.load(.monotonic),
                        db.metrics.forks_total.load(.monotonic),
                    },
                );
                try writer.print(
                    "\"transactions\":{{\"active_readers\":{d},\"active_writer\":{},\"begun_read_total\":{d},\"begun_write_total\":{d},\"committed_total\":{d},\"aborted_total\":{d},\"conflicted_total\":{d}}},",
                    .{
                        db.metrics.active_readers.load(.monotonic),
                        db.metrics.active_writers.load(.monotonic) > 0,
                        db.metrics.txns_begun_read_total.load(.monotonic),
                        db.metrics.txns_begun_write_total.load(.monotonic),
                        db.metrics.txns_committed_total.load(.monotonic),
                        db.metrics.txns_aborted_total.load(.monotonic),
                        db.metrics.txns_conflicted_total.load(.monotonic),
                    },
                );
                try writer.print(
                    "\"queries\":{{\"total\":{d},\"read_total\":{d},\"write_total\":{d},\"failed_total\":{d},\"prepared_total\":{d},\"slow_total\":{d},\"slow_threshold_us\":{d},\"cache_entries\":{d},\"cache_hits_total\":{d},\"cache_misses_total\":{d},\"vector_indexes\":{d},\"vector_searches_total\":{d},\"fts_searches_total\":{d},\"ppr_runs_total\":{d},\"context_retrievals_total\":{d}}},",
                    .{
                        db.metrics.queries_total.load(.monotonic),
                        db.metrics.queries_read_total.load(.monotonic),
                        db.metrics.queries_write_total.load(.monotonic),
                        db.metrics.queries_failed_total.load(.monotonic),
                        db.metrics.queries_prepared_total.load(.monotonic),
                        db.metrics.slow_queries.total_recorded.load(.monotonic),
                        db.metrics.slow_queries.getThresholdUs(),
                        qc.entries,
                        qc.hits,
                        qc.misses,
                        db.countVectorIndexes(),
                        db.metrics.vector_searches_total.load(.monotonic),
                        db.metrics.fts_searches_total.load(.monotonic),
                        db.metrics.ppr_runs_total.load(.monotonic),
                        db.metrics.context_retrievals_total.load(.monotonic),
                    },
                );

                // Latencies
                try writer.writeAll("\"latencies\":{\"query\":");
                try metrics_mod.writeHistogramJson(writer, qs);
                try writer.writeAll(",\"commit\":");
                try metrics_mod.writeHistogramJson(writer, cs);
                try writer.writeAll(",\"checkpoint\":");
                try metrics_mod.writeHistogramJson(writer, cks);
                try writer.writeAll(",\"vector_search\":");
                try metrics_mod.writeHistogramJson(writer, vs);
                try writer.writeAll(",\"fts_search\":");
                try metrics_mod.writeHistogramJson(writer, fs);
                try writer.writeAll(",\"ppr\":");
                try metrics_mod.writeHistogramJson(writer, ps);
                try writer.writeAll(",\"context_retrieval\":");
                try metrics_mod.writeHistogramJson(writer, ctxs);
                try writer.writeAll("},");

                // Streams & consumer lag
                try writer.print(
                    "\"streams\":{{\"changefeed_retention\":{f},\"changefeed_oldest_sequence\":{d},\"changefeed_last_sequence\":{d},\"consumers\":[",
                    .{
                        std.json.fmt(pol, .{}),
                        cf_stat.oldest_sequence orelse 0,
                        cf_stat.last_sequence,
                    },
                );
                for (lags, 0..) |lag_entry, i| {
                    if (i > 0) try writer.writeByte(',');
                    try writer.print(
                        "{{\"stream\":{f},\"consumer\":{f},\"offset\":{d},\"last_sequence\":{d},\"lag\":{d}}}",
                        .{
                            std.json.fmt(lag_entry.stream, .{}),
                            std.json.fmt(lag_entry.consumer, .{}),
                            lag_entry.offset,
                            lag_entry.last_sequence,
                            lag_entry.lag,
                        },
                    );
                }
                try writer.writeAll("]},");

                // Slow queries (newest first)
                try writer.writeAll("\"slow_queries\":[");
                for (slow_slice, 0..) |*sq, i| {
                    if (i > 0) try writer.writeByte(',');
                    try writer.print(
                        "{{\"id\":{d},\"timestamp_ms\":{d},\"duration_us\":{d:.3},\"rows_returned\":{d},\"cache_hit\":{},\"writes\":{},\"failed\":{},\"error_stage\":{f},\"cypher\":{f}}}",
                        .{
                            sq.id,
                            sq.timestamp_ms,
                            sq.durationUs(),
                            sq.rows_returned,
                            sq.cache_hit,
                            sq.writes,
                            sq.failed,
                            std.json.fmt(sq.errorStage(), .{}),
                            std.json.fmt(sq.cypher(), .{}),
                        },
                    );
                }
                try writer.writeAll("]}");
            }
        }.run;

        writeJson(
            w,
            self,
            uptime_ms,
            now_ms,
            node_count,
            edge_count,
            page_size,
            pages_total,
            file_size,
            bp,
            qcache,
            cf,
            policy_str,
            consumers,
            slow_buf[0..slow_count],
            wal_enabled,
            wal_frames,
            wal_durable,
            wal_lsn,
            wal_ckpt_lsn,
            wal_recs,
            wal_flushed,
            wal_bytes,
            wal_syncs,
            &q_snap,
            &c_snap,
            &ck_snap,
            &v_snap,
            &f_snap,
            &p_snap,
            &ctx_snap,
        ) catch return DatabaseError.OutOfMemory;

        return out.toOwnedSlice() catch return DatabaseError.OutOfMemory;
    }

    fn normalizeCypher(cypher: []const u8) []const u8 {
        var trimmed = std.mem.trim(u8, cypher, " \t\r\n");
        while (trimmed.len > 0 and trimmed[trimmed.len - 1] == ';') {
            trimmed = std.mem.trimEnd(u8, trimmed[0 .. trimmed.len - 1], " \t\r\n");
        }
        return trimmed;
    }

    fn makeParseFailure(self: *Self, parse_result: parser_mod.ParserResult) QueryError!QueryDetailedResult {
        if (parse_result.errors.len > 0) {
            const first = parse_result.errors[0];
            return self.makeFailure(
                .parse,
                first.message,
                null,
                .{
                    .line = first.line,
                    .column = first.column,
                    .length = first.length,
                },
            );
        }
        if (parse_result.errors_dropped) {
            return self.makeFailure(
                .parse,
                "Parse failed (errors dropped due to memory pressure)",
                null,
                null,
            );
        }
        return self.makeFailure(.parse, "Parse error: invalid Cypher syntax", null, null);
    }

    fn makeSemanticFailure(self: *Self, analysis: semantic_mod.AnalysisResult) QueryError!QueryDetailedResult {
        if (analysis.errors.len > 0) {
            const first = analysis.errors[0];
            return self.makeFailure(
                .semantic,
                first.message,
                @tagName(first.code),
                .{
                    .line = first.location.line,
                    .column = first.location.column,
                    .length = first.location.length,
                },
            );
        }
        if (analysis.errors_dropped) {
            return self.makeFailure(
                .semantic,
                "Semantic analysis failed (errors dropped due to memory pressure)",
                null,
                null,
            );
        }
        return self.makeFailure(.semantic, "Semantic error: invalid query structure", null, null);
    }

    fn makePlanFailure(self: *Self, err: anyerror, detail: ?[]const u8) QueryError!QueryDetailedResult {
        // A planner that knows why it failed says so. "Could not create execution
        // plan" is true of every plan failure and useful for none of them.
        return self.makeFailure(
            .plan,
            detail orelse "Plan error: could not create execution plan",
            @errorName(err),
            null,
        );
    }

    /// An execution failure, described by what the code that found it
    /// recorded, or by its error when nothing was recorded.
    fn makeExecutionFailure(self: *Self, err: anyerror, diagnostic: *const executor_mod.Diagnostic) QueryError!QueryDetailedResult {
        const kind = if (diagnostic.recorded) diagnostic.kind else executor_mod.diagnosticKind(err);
        const message = diagnostic.message() orelse switch (kind) {
            .storage => "Storage error: reading the database failed during the query",
            .out_of_memory => "Out of memory while running the query",
            .query => "Execution error: query failed",
        };
        const code = if (diagnostic.recorded and diagnostic.code.len > 0) diagnostic.code else @errorName(err);
        const location: ?QueryFailureLocation = if (diagnostic.location) |loc| .{
            .line = loc.line,
            .column = loc.column,
            .length = loc.length,
        } else null;
        var result = try self.makeFailure(.execution, message, code, location);
        result.failure.cause = switch (kind) {
            .query => .query,
            .storage => .storage,
            .out_of_memory => .out_of_memory,
        };
        return result;
    }

    fn makeFailure(
        self: *Self,
        stage: QueryFailureStage,
        message: []const u8,
        code: ?[]const u8,
        location: ?QueryFailureLocation,
    ) QueryError!QueryDetailedResult {
        const owned_message = self.allocator.dupe(u8, message) catch return QueryError.OutOfMemory;
        errdefer self.allocator.free(owned_message);

        var owned_code: ?[]const u8 = null;
        if (code) |c| {
            owned_code = self.allocator.dupe(u8, c) catch return QueryError.OutOfMemory;
        }

        return .{
            .failure = .{
                .allocator = self.allocator,
                .stage = stage,
                .message = owned_message,
                .code = owned_code,
                .location = location,
            },
        };
    }

    /// Convert executor result to database-friendly result format
    fn convertResult(
        self: *Self,
        exec_result: *executor_mod.QueryResult,
        planner: *QueryPlanner,
    ) QueryError!QueryResult {
        // The columns are the ones RETURN (or a standalone CALL) names. A
        // query without them, such as a bare CREATE, returns nothing: its
        // slots are working state, not results.
        const num_cols = planner.output_columns;
        var columns = self.allocator.alloc([]const u8, num_cols) catch {
            return QueryError.OutOfMemory;
        };
        // On failure, free only the names and rows built so far: the rest
        // are undefined, and freeing them crashed when memory ran out.
        var columns_named: usize = 0;
        errdefer {
            for (columns[0..columns_named]) |name| self.allocator.free(name);
            self.allocator.free(columns);
        }

        // Initialize columns with slot numbers as names (default)
        for (0..num_cols) |i| {
            columns[i] = std.fmt.allocPrint(self.allocator, "col{}", .{i}) catch {
                return QueryError.OutOfMemory;
            };
            columns_named += 1;
        }

        // Try to get actual variable names
        var binding_iter = planner.bindings.iterator();
        while (binding_iter.next()) |entry| {
            const slot = entry.value_ptr.slot;
            if (slot < num_cols and planner.output_column_names[slot] == null) {
                // Free default name and use actual variable name
                const name = self.allocator.dupe(u8, entry.key_ptr.*) catch {
                    return QueryError.OutOfMemory;
                };
                self.allocator.free(columns[slot]);
                columns[slot] = name;
            }
        }

        // Explicit aliases from RETURN take precedence over inferred binding names.
        for (0..num_cols) |i| {
            if (planner.output_column_names[i]) |name| {
                const owned = self.allocator.dupe(u8, name) catch {
                    return QueryError.OutOfMemory;
                };
                self.allocator.free(columns[i]);
                columns[i] = owned;
            }
        }

        // Convert rows
        const row_count = if (num_cols == 0) 0 else exec_result.rows.items.len;
        var rows = self.allocator.alloc(ResultRow, row_count) catch {
            return QueryError.OutOfMemory;
        };
        var rows_built: usize = 0;
        errdefer {
            for (rows[0..rows_built]) |*row| {
                row.deinit(self.allocator);
            }
            self.allocator.free(rows);
        }

        for (exec_result.rows.items[0..row_count], 0..) |exec_row, row_idx| {
            var values = self.allocator.alloc(ResultValue, num_cols) catch {
                return QueryError.OutOfMemory;
            };
            var values_built: usize = 0;
            errdefer {
                for (values[0..values_built]) |*value| value.deinit(self.allocator);
                self.allocator.free(values);
            }

            for (0..num_cols) |col_idx| {
                const slot: u8 = @intCast(col_idx);
                if (exec_row.getSlot(slot)) |slot_value| {
                    values[col_idx] = try self.slotToResultValue(slot_value);
                } else {
                    values[col_idx] = .{ .null_val = {} };
                }
                values_built += 1;
            }

            rows[row_idx] = ResultRow{ .values = values };
            rows_built += 1;
        }

        return QueryResult{
            .columns = columns,
            .rows = rows,
            .allocator = self.allocator,
        };
    }

    /// Convert a slot value to a result value
    fn slotToResultValue(self: *Self, slot: executor_mod.SlotValue) QueryError!ResultValue {
        return switch (slot) {
            .empty => .{ .null_val = {} },
            .node_ref => |id| .{ .node_id = id },
            .edge_ref => |id| .{ .edge_id = id },
            .property => |prop| try self.propertyToResultValue(prop),
            .path => |path| try self.pathToResultValue(path.*),
            .value => |value| try self.evalToResultValue(value.*),
        };
    }

    /// A list or map that holds nodes, relationships or paths, with those
    /// kept as they are rather than turned into ids.
    fn evalToResultValue(self: *Self, value: lattice.query.expression.EvalResult) QueryError!ResultValue {
        const a = self.allocator;
        return switch (value) {
            .node_ref => |id| .{ .node_id = id },
            .edge_ref => |id| .{ .edge_id = id },
            .path_val => |path| try self.pathToResultValue(path.*),
            .list_val => |list| blk: {
                const out = a.alloc(ResultValue, list.len) catch return QueryError.OutOfMemory;
                var done: usize = 0;
                errdefer {
                    for (out[0..done]) |*item| item.deinit(a);
                    a.free(out);
                }
                for (list, out) |item, *o| {
                    o.* = try self.evalToResultValue(item);
                    done += 1;
                }
                break :blk .{ .list_val = out };
            },
            .map_val => |map| blk: {
                const out = a.alloc(ResultValue.MapEntry, map.len) catch return QueryError.OutOfMemory;
                var done: usize = 0;
                errdefer {
                    for (out[0..done]) |*entry| {
                        a.free(entry.key);
                        entry.value.deinit(a);
                    }
                    a.free(out);
                }
                for (map, out) |entry, *o| {
                    const key = a.dupe(u8, entry.key) catch return QueryError.OutOfMemory;
                    o.* = .{ .key = key, .value = self.evalToResultValue(entry.value) catch |err| {
                        a.free(key);
                        return err;
                    } };
                    done += 1;
                }
                break :blk .{ .map_val = out };
            },
            else => try self.propertyToResultValue(value.toPropertyValue(a) catch return QueryError.OutOfMemory),
        };
    }

    /// A path as a result: `{nodes: [node, ...], relationships: [rel, ...]}`.
    /// The C API has no path type, so a path reaches it as this map (with
    /// the nodes and relationships as their ids).
    fn pathToResultValue(self: *Self, path: executor_mod.Path) QueryError!ResultValue {
        const a = self.allocator;
        const nodes = a.alloc(ResultValue, path.nodes.len) catch return QueryError.OutOfMemory;
        errdefer a.free(nodes);
        for (path.nodes, nodes) |id, *n| n.* = .{ .node_id = id };
        const edges = a.alloc(ResultValue, path.edges.len) catch return QueryError.OutOfMemory;
        errdefer a.free(edges);
        for (path.edges, edges) |id, *e| e.* = .{ .edge_id = id };
        const entries = a.alloc(ResultValue.MapEntry, 2) catch return QueryError.OutOfMemory;
        errdefer a.free(entries);
        const nodes_key = a.dupe(u8, "nodes") catch return QueryError.OutOfMemory;
        errdefer a.free(nodes_key);
        const edges_key = a.dupe(u8, "relationships") catch return QueryError.OutOfMemory;
        entries[0] = .{ .key = nodes_key, .value = .{ .list_val = nodes } };
        entries[1] = .{ .key = edges_key, .value = .{ .list_val = edges } };
        return .{ .map_val = entries };
    }

    /// Convert a PropertyValue to a ResultValue (recursive for lists/maps).
    /// Clones all slice data so the result is independent of the source lifetime.
    fn propertyToResultValue(self: *Self, prop: PropertyValue) QueryError!ResultValue {
        return switch (prop) {
            .null_val => .{ .null_val = {} },
            .bool_val => |b| .{ .bool_val = b },
            .int_val => |i| .{ .int_val = i },
            .float_val => |f| .{ .float_val = f },
            .string_val => |s| .{ .string_val = self.allocator.dupe(u8, s) catch return QueryError.OutOfMemory },
            .bytes_val => |b| .{ .bytes_val = self.allocator.dupe(u8, b) catch return QueryError.OutOfMemory },
            .vector_val => |v| .{ .vector_val = self.allocator.dupe(f32, v) catch return QueryError.OutOfMemory },
            .list_val => |list| blk: {
                const result_list = self.allocator.alloc(ResultValue, list.len) catch {
                    return QueryError.OutOfMemory;
                };
                // Out of memory part way: free the items already converted.
                var built: usize = 0;
                errdefer {
                    for (result_list[0..built]) |*item| item.deinit(self.allocator);
                    self.allocator.free(result_list);
                }
                for (list, 0..) |item, i| {
                    result_list[i] = try self.propertyToResultValue(item);
                    built += 1;
                }
                break :blk .{ .list_val = result_list };
            },
            .map_val => |map| blk: {
                const result_map = self.allocator.alloc(ResultValue.MapEntry, map.len) catch {
                    return QueryError.OutOfMemory;
                };
                var built: usize = 0;
                errdefer {
                    for (result_map[0..built]) |*entry| {
                        self.allocator.free(entry.key);
                        entry.value.deinit(self.allocator);
                    }
                    self.allocator.free(result_map);
                }
                for (map, 0..) |entry, i| {
                    const key = self.allocator.dupe(u8, entry.key) catch return QueryError.OutOfMemory;
                    errdefer self.allocator.free(key);
                    result_map[i] = .{ .key = key, .value = try self.propertyToResultValue(entry.value) };
                    built += 1;
                }
                break :blk .{ .map_val = result_map };
            },
            .span_val => |sp| .{ .span_val = sp },
        };
    }

    // ========================================================================
    // Content-Addressed Blobs & Spans API
    // ========================================================================

    /// Stage or deduplicate a byte sequence / UTF-8 text inside an active
    /// `read_write` transaction and return its full `Span` (`offset = 0, length = data.len`).
    pub fn putBlobChecked(
        self: *Self,
        txn: *Transaction,
        data: []const u8,
        is_text: bool,
    ) SpanOpError!types.Span {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (!txn.isActive()) return DatabaseError.TransactionNotActive;
        if (!txn.canWrite()) return DatabaseError.TransactionReadOnly;
        if (data.len > std.math.maxInt(u32)) return blobs_mod.BlobError.ValueTooLarge;
        if (is_text and !std.unicode.utf8ValidateSlice(data)) return blobs_mod.BlobError.InvalidUtf8;

        const overlay = self.txn_overlays.getPtr(txn.id) orelse return DatabaseError.TransactionNotActive;
        const hash = blobs_mod.computeBlake3(data);
        const hkey = blobs_mod.HashLookupKey{ .is_text = is_text, .hash = hash };

        if (overlay.staged_blob_by_hash.get(hkey)) |idx| {
            return .{
                .blob_id = overlay.staged_blobs.items[idx].blob_id,
                .offset = 0,
                .length = @intCast(data.len),
            };
        }

        if (try self.blob_store.lookupByHash(is_text, hash)) |existing_id| {
            return .{
                .blob_id = existing_id,
                .offset = 0,
                .length = @intCast(data.len),
            };
        }

        const new_id = self.blob_store.reserveBlobId();
        const owned = self.allocator.dupe(u8, data) catch return DatabaseError.OutOfMemory;
        errdefer self.allocator.free(owned);

        const idx = overlay.staged_blobs.items.len;
        overlay.staged_blobs.append(self.allocator, .{
            .blob_id = new_id,
            .is_text = is_text,
            .hash = hash,
            .data = owned,
        }) catch return DatabaseError.OutOfMemory;
        overlay.staged_blob_by_hash.put(self.allocator, hkey, idx) catch return DatabaseError.OutOfMemory;
        overlay.staged_blob_by_id.put(self.allocator, new_id, idx) catch return DatabaseError.OutOfMemory;

        return .{
            .blob_id = new_id,
            .offset = 0,
            .length = @intCast(data.len),
        };
    }

    pub fn putBlob(
        self: *Self,
        txn: *Transaction,
        data: []const u8,
        is_text: bool,
    ) DatabaseError!types.Span {
        return self.putBlobChecked(txn, data, is_text) catch |err| switch (err) {
            error.OutOfMemory => DatabaseError.OutOfMemory,
            error.BufferPoolFull => DatabaseError.BufferPoolFull,
            error.Corruption => DatabaseError.InvalidDatabase,
            error.NotFound => DatabaseError.NotFound,
            error.InvalidSpanRange,
            error.InvalidUtf8,
            error.Utf8BoundarySplit,
            error.NotTextBlob,
            => DatabaseError.InvalidArgument,
            error.ValueTooLarge => DatabaseError.ValueTooLarge,
            error.ActiveReadersPresent => DatabaseError.TransactionConflict,
            error.IoError => DatabaseError.IoError,
            else => |e| e,
        };
    }

    /// Derive a sub-range `Span` from `parent`, checking bounds and (for text blobs)
    /// UTF-8 codepoint boundaries at both slice endpoints.
    pub fn subspanChecked(
        self: *Self,
        txn: ?*Transaction,
        parent: types.Span,
        rel_offset: u32,
        sub_length: u32,
    ) SpanOpError!types.Span {
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (self.txn_overlays.getPtr(t.id)) |overlay| {
                if (overlay.staged_blob_by_id.get(parent.blob_id)) |idx| {
                    const sb = overlay.staged_blobs.items[idx];
                    if (@as(u64, parent.offset) + @as(u64, parent.length) > sb.data.len) {
                        return blobs_mod.BlobError.InvalidSpanRange;
                    }
                    if (@as(u64, rel_offset) + @as(u64, sub_length) > parent.length) {
                        return blobs_mod.BlobError.InvalidSpanRange;
                    }
                    const new_off: u32 = parent.offset + rel_offset;
                    if (sb.is_text) {
                        if (new_off > 0 and new_off < sb.data.len and (sb.data[new_off] & 0xC0) == 0x80) {
                            return blobs_mod.BlobError.Utf8BoundarySplit;
                        }
                        const end_off = new_off + sub_length;
                        if (sub_length > 0 and end_off < sb.data.len and (sb.data[end_off] & 0xC0) == 0x80) {
                            return blobs_mod.BlobError.Utf8BoundarySplit;
                        }
                    }
                    return .{
                        .blob_id = parent.blob_id,
                        .offset = new_off,
                        .length = sub_length,
                    };
                }
            }
        }
        return try self.blob_store.subspanCommitted(parent, rel_offset, sub_length);
    }

    pub fn subspan(
        self: *Self,
        txn: ?*Transaction,
        parent: types.Span,
        rel_offset: u32,
        sub_length: u32,
    ) DatabaseError!types.Span {
        return self.subspanChecked(txn, parent, rel_offset, sub_length) catch |err| switch (err) {
            error.OutOfMemory => DatabaseError.OutOfMemory,
            error.BufferPoolFull => DatabaseError.BufferPoolFull,
            error.Corruption => DatabaseError.InvalidDatabase,
            error.NotFound => DatabaseError.NotFound,
            error.InvalidSpanRange,
            error.InvalidUtf8,
            error.Utf8BoundarySplit,
            error.NotTextBlob,
            => DatabaseError.InvalidArgument,
            error.ValueTooLarge => DatabaseError.ValueTooLarge,
            error.ActiveReadersPresent => DatabaseError.TransactionConflict,
            error.IoError => DatabaseError.IoError,
            else => |e| e,
        };
    }

    /// Read `[rel_offset .. rel_offset + out.len)` within `span` into `out` without
    /// loading untouched chunks. Resolves staged blobs in `txn` first, then committed `BLOBS`.
    pub fn readSpanRangeChecked(
        self: *Self,
        txn: ?*Transaction,
        span: types.Span,
        rel_offset: u32,
        out: []u8,
    ) SpanOpError!blobs_mod.SpanRangeRead {
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (self.txn_overlays.getPtr(t.id)) |overlay| {
                if (overlay.staged_blob_by_id.get(span.blob_id)) |idx| {
                    const sb = overlay.staged_blobs.items[idx];
                    if (@as(u64, span.offset) + @as(u64, span.length) > sb.data.len) {
                        return blobs_mod.BlobError.InvalidSpanRange;
                    }
                    if (rel_offset > span.length) return blobs_mod.BlobError.InvalidSpanRange;
                    const avail: usize = span.length - rel_offset;
                    const to_read = @min(out.len, avail);
                    const start = @as(usize, span.offset) + @as(usize, rel_offset);
                    if (to_read > 0) {
                        @memcpy(out[0..to_read], sb.data[start..][0..to_read]);
                    }
                    return .{ .bytes_read = to_read, .is_text = sb.is_text };
                }
            }
        }
        return try self.blob_store.readCommittedRange(span, rel_offset, out);
    }

    pub fn readSpanRange(
        self: *Self,
        txn: ?*Transaction,
        span: types.Span,
        rel_offset: u32,
        out: []u8,
    ) DatabaseError!blobs_mod.SpanRangeRead {
        return self.readSpanRangeChecked(txn, span, rel_offset, out) catch |err| switch (err) {
            error.OutOfMemory => DatabaseError.OutOfMemory,
            error.BufferPoolFull => DatabaseError.BufferPoolFull,
            error.Corruption => DatabaseError.InvalidDatabase,
            error.NotFound => DatabaseError.NotFound,
            error.InvalidSpanRange,
            error.InvalidUtf8,
            error.Utf8BoundarySplit,
            error.NotTextBlob,
            => DatabaseError.InvalidArgument,
            error.ValueTooLarge => DatabaseError.ValueTooLarge,
            error.ActiveReadersPresent => DatabaseError.TransactionConflict,
            error.IoError => DatabaseError.IoError,
            else => |e| e,
        };
    }

    /// Materialize the full byte or UTF-8 string slice referenced by `span`.
    pub fn materializeSpanChecked(
        self: *Self,
        txn: ?*Transaction,
        allocator: Allocator,
        span: types.Span,
        require_utf8: bool,
    ) SpanOpError![]u8 {
        if (txn) |t| {
            if (!t.isActive()) return DatabaseError.TransactionNotActive;
            if (self.txn_overlays.getPtr(t.id)) |overlay| {
                if (overlay.staged_blob_by_id.get(span.blob_id)) |idx| {
                    const sb = overlay.staged_blobs.items[idx];
                    if (@as(u64, span.offset) + @as(u64, span.length) > sb.data.len) {
                        return blobs_mod.BlobError.InvalidSpanRange;
                    }
                    const slice = sb.data[span.offset..][0..span.length];
                    if (require_utf8 and !sb.is_text and !std.unicode.utf8ValidateSlice(slice)) {
                        return blobs_mod.BlobError.NotTextBlob;
                    }
                    return allocator.dupe(u8, slice) catch return DatabaseError.OutOfMemory;
                }
            }
        }
        return try self.blob_store.materializeCommittedSpan(allocator, span, require_utf8);
    }

    pub fn materializeSpan(
        self: *Self,
        txn: ?*Transaction,
        allocator: Allocator,
        span: types.Span,
        require_utf8: bool,
    ) DatabaseError![]u8 {
        return self.materializeSpanChecked(txn, allocator, span, require_utf8) catch |err| switch (err) {
            error.OutOfMemory => DatabaseError.OutOfMemory,
            error.BufferPoolFull => DatabaseError.BufferPoolFull,
            error.Corruption => DatabaseError.InvalidDatabase,
            error.NotFound => DatabaseError.NotFound,
            error.InvalidSpanRange,
            error.InvalidUtf8,
            error.Utf8BoundarySplit,
            error.NotTextBlob,
            => DatabaseError.InvalidArgument,
            error.ValueTooLarge => DatabaseError.ValueTooLarge,
            error.ActiveReadersPresent => DatabaseError.TransactionConflict,
            error.IoError => DatabaseError.IoError,
            else => |e| e,
        };
    }

    /// Repack fragmented (`< 50%` live) packed small-blob chunks without rewriting
    /// any graph node or edge records (`lattice blobs gc`).
    pub fn blobsGc(self: *Self) DatabaseError!blobs_mod.GcStats {
        if (self.read_only) return DatabaseError.ReadOnly;
        if (self.failed) return DatabaseError.IoError;
        if (self.txn_overlays.count() != 0) return DatabaseError.TransactionConflict;
        if (self.blob_store.tree == null) return .{};

        const locked_here = try self.acquireMainFileWriteLock(50);
        defer if (locked_here) self.page_manager.releaseCheckpointLock();

        const stats = self.blob_store.compactFragmentedChunks(0, 50, std.math.maxInt(usize)) catch |err| {
            return mapBlobError(err);
        };
        if (stats.chunks_compacted > 0 or stats.bytes_reclaimed > 0) {
            self.saveTreeRoots() catch return DatabaseError.IoError;
            if (self.wal != null) {
                try self.checkpointWal(.truncate);
            } else {
                try self.flushPages();
                self.page_manager.sync() catch return DatabaseError.IoError;
            }
        }
        return stats;
    }

    /// Recount every `Span` reference across all committed nodes and edges,
    /// verify every span's range and UTF-8 boundary invariants, and audit the
    /// `BLOBS` B+Tree (`0x01`, `0x02`, `0x03`, `0x04`) and optional `BLAKE3` digests.
    pub fn verifyBlobsIntegrity(self: *Self, verify_content_hashes: bool) DatabaseError!blobs_mod.IntegrityStats {
        if (self.active_writer_txn_id != null) return DatabaseError.TransactionConflict;

        var expected_refs = std.AutoHashMapUnmanaged(u64, u64).empty;
        defer expected_refs.deinit(self.allocator);

        const tallyValue = struct {
            fn run(
                db: *Self,
                refs: *std.AutoHashMapUnmanaged(u64, u64),
                val: PropertyValue,
            ) DatabaseError!void {
                switch (val) {
                    .span_val => |sp| {
                        const meta = (db.blob_store.getMeta(sp.blob_id) catch |err| return mapBlobError(err)) orelse {
                            return DatabaseError.InvalidDatabase;
                        };
                        if (@as(u64, sp.offset) + @as(u64, sp.length) > meta.byte_length) {
                            return DatabaseError.InvalidDatabase;
                        }
                        if (meta.isText()) {
                            _ = db.blob_store.subspanCommitted(
                                .{ .blob_id = sp.blob_id, .offset = 0, .length = meta.byte_length },
                                sp.offset,
                                sp.length,
                            ) catch return DatabaseError.InvalidDatabase;
                        }
                        const gop = refs.getOrPut(db.allocator, sp.blob_id) catch return DatabaseError.OutOfMemory;
                        if (!gop.found_existing) gop.value_ptr.* = 0;
                        gop.value_ptr.* += 1;
                    },
                    .list_val => |items| {
                        for (items) |item| try run(db, refs, item);
                    },
                    .map_val => |entries| {
                        for (entries) |entry| try run(db, refs, entry.value);
                    },
                    else => {},
                }
            }
        }.run;

        const node_ids = try self.getAllNodeIdsInTxn(null);
        defer self.allocator.free(node_ids);
        for (node_ids) |nid| {
            var state = (try self.readBaseNodeState(nid)) orelse continue;
            defer state.deinit(self.allocator);
            for (state.properties) |p| {
                try tallyValue(self, &expected_refs, p.value);
            }
        }

        var edge_iter = self.edge_store.scanRefs() catch return DatabaseError.IoError;
        defer edge_iter.deinit();
        while (edge_iter.next() catch return DatabaseError.IoError) |eref| {
            var state = (try self.readBaseEdgeState(eref.id)) orelse continue;
            defer state.deinit(self.allocator);
            for (state.properties) |p| {
                try tallyValue(self, &expected_refs, p.value);
            }
        }

        return self.blob_store.verifyIntegrity(&expected_refs, verify_content_hashes) catch |err| {
            return mapBlobError(err);
        };
    }
};

// ============================================================================
// Tests
// ============================================================================

test "database open and close" {
    const allocator = std.testing.allocator;

    // Use a temp file
    const path = "/tmp/lattice_test_db.ltdb";

    // Create new database
    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false, // Disable WAL for simpler testing
            .enable_fts = false,
        },
    });

    try std.testing.expectEqual(@as(u64, 0), db.nodeCount());
    try std.testing.expectEqual(@as(u64, 0), db.edgeCount());
    try std.testing.expect(!db.isReadOnly());

    db.close();

    // Reopen existing database
    var db2 = try Database.open(allocator, path, .{
        .create = false,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });

    // Verify tree roots were persisted
    const header = db2.page_manager.getHeader();
    try std.testing.expect(header.hasInitializedTrees());

    db2.close();

    // Cleanup
    @import("compat").fs.cwd().deleteFile(path) catch {};
}

test "database compact truncates free tail and rejects active transactions" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_database_compact_test.ltdb";
    const wal_path = "/tmp/lattice_database_compact_test.ltdb-wal";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(wal_path) catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(wal_path) catch {};
    }

    const db = try Database.open(allocator, path, .{ .create = true });
    defer db.close();

    const node_id = try db.createNode(null, &.{"Person"});
    const tail_page = try db.page_manager.allocatePage();
    try db.page_manager.freePage(tail_page);
    const size_before = try db.page_manager.file.size();

    var reader = try db.beginTransaction(.read_only);
    try std.testing.expectError(DatabaseError.TransactionConflict, db.compact());
    try db.abortTransaction(&reader);

    const stats = try db.compact();
    try std.testing.expect(stats.pages_removed >= 1);
    try std.testing.expect(stats.bytes_reclaimed >= db.page_manager.getPageSize());
    try std.testing.expect((try db.page_manager.file.size()) < size_before);
    try std.testing.expect(try db.nodeExists(node_id));
}

test "database file not found" {
    const allocator = std.testing.allocator;
    const result = Database.open(allocator, "/nonexistent/path/db.ltdb", .{});
    try std.testing.expectError(DatabaseError.FileNotFound, result);
}

test "graph crud operations" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_crud_test.ltdb";

    // Create database
    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    // Create nodes
    const alice = try db.createNode(null, &[_][]const u8{"Person"});
    const bob = try db.createNode(null, &[_][]const u8{"Person"});

    try std.testing.expect(try db.nodeExists(alice));
    try std.testing.expect(try db.nodeExists(bob));

    // Create edge
    try db.createEdge(null, alice, bob, "KNOWS");
    try std.testing.expect(db.edgeExists(alice, bob, "KNOWS"));
    try std.testing.expect(!db.edgeExists(bob, alice, "KNOWS")); // directed

    // Get nodes by label
    const people = try db.getNodesByLabel("Person");
    defer allocator.free(people);
    try std.testing.expectEqual(@as(usize, 2), people.len);

    // Delete edge
    try db.deleteEdge(null, alice, bob, "KNOWS");
    try std.testing.expect(!db.edgeExists(alice, bob, "KNOWS"));

    // Test setNodeProperty
    try db.setNodeProperty(null, alice, "name", .{ .string_val = "Alice" });
    var name_val = (try db.getNodeProperty(alice, "name")).?;
    defer name_val.deinit(allocator);
    try std.testing.expectEqualStrings("Alice", name_val.string_val);

    // Delete node
    try db.deleteNode(null, alice);
    try std.testing.expect(!(try db.nodeExists(alice)));
    try std.testing.expect(try db.nodeExists(bob));
}

test "setNodeProperty round-trips string values above the old 512-byte WAL buffer" {
    // Regression: `setNodeProperty` used to serialize the new/old values
    // into fixed `[512]u8` stack buffers and the outer WAL payload into a
    // `[2048]u8` buffer, which capped STRING/BYTES properties at ~507
    // bytes and composite payloads at ~2 KiB. Both fixed buffers are
    // now heap-allocated from `wal_payload.*Size`, so values round-trip
    // through the node store and WAL undo path up to the btree page-size
    // ceiling (a separate limitation tracked in `btree.zig`).
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_large_prop_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = true,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    const node_id = try db.createNode(null, &[_][]const u8{"Doc"});

    // Walk past the old 512 B per-property cap and the 2 KiB composite
    // WAL-payload cap. 3000 B is comfortably below the 4 KiB btree page
    // size so entries still fit in a single leaf slot.
    const sizes = [_]usize{ 64, 512, 600, 1024, 2048, 3000 };
    var buf: [3000]u8 = undefined;
    for (sizes, 0..) |sz, i| {
        // Distinct byte pattern per offset so ordering regressions fail loud.
        for (buf[0..sz], 0..) |*b, j| b.* = @truncate(j +% (i * 17));
        try db.setNodeProperty(null, node_id, "content", .{ .string_val = buf[0..sz] });

        var got = (try db.getNodeProperty(node_id, "content")).?;
        defer got.deinit(allocator);
        try std.testing.expectEqualSlices(u8, buf[0..sz], got.string_val);
    }
}

test "edge properties above 4KB round-trip with 4KB pages" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_large_edge_prop_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    const payload = try allocator.alloc(u8, 8192);
    defer allocator.free(payload);
    for (payload, 0..) |*b, i| b.* = 'a' + @as(u8, @intCast(i % 26));

    var direct_edge_id: EdgeId = undefined;
    var txn_edge_id: EdgeId = undefined;

    {
        var db = try Database.open(allocator, path, .{
            .create = true,
            .page_size = 4096,
            .config = .{
                .enable_wal = true,
                .enable_fts = false,
            },
        });
        defer db.close();

        try std.testing.expectEqual(@as(u32, 4096), db.page_manager.getPageSize());

        const direct_source = try db.createNode(null, &[_][]const u8{"Entity"});
        const direct_target = try db.createNode(null, &[_][]const u8{"Entity"});
        direct_edge_id = try db.createEdgeAndGetId(null, direct_source, direct_target, "RESOLVES_TO");
        try db.setEdgePropertyById(null, direct_edge_id, "propertiesJson", .{ .string_val = payload });

        {
            var got = (try db.getEdgePropertyById(direct_edge_id, "propertiesJson")).?;
            defer got.deinit(allocator);
            switch (got) {
                .string_val => |s| try std.testing.expectEqualSlices(u8, payload, s),
                else => return error.TestUnexpectedResult,
            }
        }

        var txn = try db.beginTransaction(.read_write);
        var committed = false;
        errdefer if (!committed) db.abortTransaction(&txn) catch {};

        const txn_source = try db.createNode(&txn, &[_][]const u8{"Entity"});
        const txn_target = try db.createNode(&txn, &[_][]const u8{"Entity"});
        txn_edge_id = try db.createEdgeAndGetId(&txn, txn_source, txn_target, "RESOLVES_TO");
        try db.setEdgePropertyById(&txn, txn_edge_id, "propertiesJson", .{ .string_val = payload });
        try db.commitTransaction(&txn);
        committed = true;

        {
            var got = (try db.getEdgePropertyById(txn_edge_id, "propertiesJson")).?;
            defer got.deinit(allocator);
            switch (got) {
                .string_val => |s| try std.testing.expectEqualSlices(u8, payload, s),
                else => return error.TestUnexpectedResult,
            }
        }

        try db.sync();
    }

    {
        var db = try Database.open(allocator, path, .{
            .create = false,
            .config = .{
                .enable_wal = true,
                .enable_fts = false,
            },
        });
        defer db.close();

        try std.testing.expectEqual(@as(u32, 4096), db.page_manager.getPageSize());

        for ([_]EdgeId{ direct_edge_id, txn_edge_id }) |edge_id| {
            var got = (try db.getEdgePropertyById(edge_id, "propertiesJson")).?;
            defer got.deinit(allocator);
            switch (got) {
                .string_val => |s| try std.testing.expectEqualSlices(u8, payload, s),
                else => return error.TestUnexpectedResult,
            }
        }
    }
}

test "sustained transactional writes preserve data with large pages" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_sustained_writes_large_page_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    defer {
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    const iterations = 128;
    var node_ids: [iterations]NodeId = undefined;
    var edge_ids: [iterations - 1]EdgeId = undefined;

    {
        var db = try Database.open(allocator, path, .{
            .create = true,
            .page_size = 32768,
            .config = .{
                .enable_wal = true,
                .enable_fts = false,
            },
        });
        defer db.close();

        try std.testing.expectEqual(@as(u32, 32768), db.page_manager.getPageSize());

        for (0..iterations) |i| {
            var txn = try db.beginTransaction(.read_write);
            var committed = false;
            errdefer if (!committed) db.abortTransaction(&txn) catch {};

            const label = if (i % 2 == 0) "Entry" else "Event";
            const labels = [_][]const u8{label};
            const node_id = try db.createNode(&txn, &labels);
            node_ids[i] = node_id;

            var payload_buf: [192]u8 = undefined;
            const payload = try std.fmt.bufPrint(
                &payload_buf,
                "node-{d}-payload-{d}",
                .{ i, i * i },
            );
            try db.setNodeProperty(&txn, node_id, "payload", .{ .string_val = payload });
            try db.setNodeProperty(&txn, node_id, "ordinal", .{ .int_val = @intCast(i) });

            if (i > 0) {
                const edge_id = try db.createEdgeAndGetId(&txn, node_ids[i - 1], node_id, "NEXT");
                edge_ids[i - 1] = edge_id;
                try db.setEdgePropertyById(&txn, edge_id, "weight", .{ .int_val = @intCast(i) });
            }

            try db.publishStream(&txn, "events", "write", .{ .int_val = @intCast(i) });
            try db.setStreamOffset(&txn, "events", "consumer", @intCast(i + 1));

            try db.commitTransaction(&txn);
            committed = true;
        }

        try db.sync();
        try std.testing.expectEqual(@as(u64, iterations), db.nodeCount());
        try std.testing.expectEqual(@as(u64, iterations - 1), db.edgeCount());
    }

    {
        var db = try Database.open(allocator, path, .{
            .create = false,
            .config = .{
                .enable_wal = true,
                .enable_fts = false,
            },
        });
        defer db.close();

        try std.testing.expectEqual(@as(u32, 32768), db.page_manager.getPageSize());
        try std.testing.expectEqual(@as(u64, iterations), db.nodeCount());
        try std.testing.expectEqual(@as(u64, iterations - 1), db.edgeCount());

        const entry_nodes = try db.getNodesByLabel("Entry");
        defer allocator.free(entry_nodes);
        try std.testing.expectEqual(@as(usize, (iterations + 1) / 2), entry_nodes.len);

        const check_indices = [_]usize{ 0, 1, 17, 63, 127 };
        for (check_indices) |idx| {
            try std.testing.expect(try db.nodeExists(node_ids[idx]));

            var ordinal = (try db.getNodeProperty(node_ids[idx], "ordinal")).?;
            defer ordinal.deinit(allocator);
            switch (ordinal) {
                .int_val => |value| try std.testing.expectEqual(@as(i64, @intCast(idx)), value),
                else => return error.TestUnexpectedResult,
            }

            if (idx > 0) {
                try std.testing.expect(db.edgeExists(node_ids[idx - 1], node_ids[idx], "NEXT"));
                var weight = (try db.getEdgePropertyById(edge_ids[idx - 1], "weight")).?;
                defer weight.deinit(allocator);
                switch (weight) {
                    .int_val => |value| try std.testing.expectEqual(@as(i64, @intCast(idx)), value),
                    else => return error.TestUnexpectedResult,
                }
            }
        }

        var batch = try db.readStream("events", 0, iterations, 0);
        defer batch.deinit();
        try std.testing.expectEqual(@as(usize, iterations), batch.records.len);
        for (batch.records, 0..) |record, i| {
            try std.testing.expectEqual(@as(u64, i + 1), record.sequence);
            try std.testing.expectEqualStrings("write", record.kind);
            switch (record.payload) {
                .int_val => |value| try std.testing.expectEqual(@as(i64, @intCast(i)), value),
                else => return error.TestUnexpectedResult,
            }
        }

        const offset = try db.getStreamOffset("events", "consumer");
        try std.testing.expectEqual(@as(?u64, iterations), offset);
    }
}

test "getNodesByLabel returns every node with the requested label for reopen indexing" {
    // Regression: nullclaw's LatticeMemory adapter needs to rebuild its
    // in-memory key→node index on database reopen so short-lived CLI
    // invocations don't silently create duplicate Entry nodes. It walks
    // every node labelled "Entry" (plus "Category", "Session", etc.)
    // via getNodesByLabel, so the API has to return all matches even
    // when they were created in earlier process lifetimes.
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_nodes_by_label_reopen_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    {
        var db = try Database.open(allocator, path, .{
            .create = true,
            .config = .{ .enable_wal = true, .enable_fts = false },
        });
        defer {
            db.close();
        }

        const ids = [_]NodeId{
            try db.createNode(null, &[_][]const u8{"Entry"}),
            try db.createNode(null, &[_][]const u8{"Entry"}),
            try db.createNode(null, &[_][]const u8{"Entry"}),
        };
        _ = ids;
        // Create an unrelated Category node so the label filter has to
        // actually discriminate, not just return every node in the store.
        _ = try db.createNode(null, &[_][]const u8{"Category"});
    }

    // Reopen the database in a fresh process-equivalent scope. If
    // getNodesByLabel only surfaced nodes from the *current* process
    // the count would be 0 and this test would fail.
    var db = try Database.open(allocator, path, .{
        .create = false,
        .config = .{ .enable_wal = true, .enable_fts = false },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    const entries = try db.getNodesByLabel("Entry");
    defer allocator.free(entries);
    try std.testing.expectEqual(@as(usize, 3), entries.len);

    const cats = try db.getNodesByLabel("Category");
    defer allocator.free(cats);
    try std.testing.expectEqual(@as(usize, 1), cats.len);

    // Unknown labels surface as an empty slice, not an error.
    const missing = try db.getNodesByLabel("Nonexistent");
    defer allocator.free(missing);
    try std.testing.expectEqual(@as(usize, 0), missing.len);
}

test "indexing multi-KiB markdown-shaped documents" {
    // Regression: `nullclaw onboard --memory latticedb` tripped a
    // `panic: integer overflow` inside the indexing path when it
    // reached AGENTS.md (9242 bytes). Reproduce the exact shape of the
    // failing flow — Database open with fts enabled, a sequence of
    // stores ranging from ~1 KiB to ~9 KiB of realistic markdown
    // tokens — and assert each call returns cleanly. The text arrives
    // as a property now rather than through a separate indexing call,
    // which is the only part of the flow that changed.
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_fts_db_large_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = true,
            .enable_fts = true,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    try db.createNodeFtsIndex("Entry", "body");

    // Scaffold a family of varied documents that together exercise the
    // per-call and cumulative FTS code paths. Vocabulary grows with
    // the doc index so posting lists keep extending.
    const sizes = [_]usize{ 1674, 9242, 861, 2112, 637, 478, 169, 1591 };

    var buf: [32768]u8 = undefined;
    var rng = std.Random.DefaultPrng.init(0x1abe1);
    const r = rng.random();

    for (sizes, 0..) |target, idx| {
        var pos: usize = 0;
        while (pos < target) {
            // Emit pseudo-markdown tokens: short punctuation-free words,
            // the occasional '#' heading marker, newlines. Vocab keeps
            // shifting with idx so later docs keep extending dictionary.
            var word_buf: [32]u8 = undefined;
            const wlen: usize = 3 + (r.int(usize) % 10);
            var j: usize = 0;
            while (j < wlen and pos < target) : (j += 1) {
                word_buf[j] = 'a' + @as(u8, @intCast((idx + j + r.int(usize)) % 26));
            }
            const remaining = target - pos;
            const take = @min(j, remaining);
            @memcpy(buf[pos..][0..take], word_buf[0..take]);
            pos += take;
            if (pos < target) {
                buf[pos] = ' ';
                pos += 1;
            }
        }

        const node_id = try db.createNode(null, &[_][]const u8{"Entry"});
        try db.setNodeProperty(null, node_id, "body", .{ .string_val = buf[0..target] });
    }
}

test "transactional commit across graph fts and vector indexes leaves no pinned pages" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_commit_pin_cleanup_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .buffer_pool_size = 4 * 1024 * 1024,
            .enable_wal = true,
            .enable_fts = true,
            .enable_vector = true,
            .vector_dimensions = 4,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    try db.createNodeFtsIndex("Entry", "body");

    var txn = try db.beginTransaction(.read_write);
    var committed = false;
    errdefer if (!committed) db.abortTransaction(&txn) catch {};

    const labels = [_][]const u8{"Entry"};
    for (0..96) |i| {
        const node_id = try db.createNode(&txn, &labels);

        var title_buf: [64]u8 = undefined;
        const title = try std.fmt.bufPrint(&title_buf, "memory record {d:04}", .{i});
        try db.setNodeProperty(&txn, node_id, "title", .{ .string_val = title });
        try db.setNodeProperty(&txn, node_id, "ordinal", .{ .int_val = @intCast(i) });

        var text_buf: [256]u8 = undefined;
        const text = try std.fmt.bufPrint(
            &text_buf,
            "lattice commit pin cleanup graph fts vector document {d:04} token_{d:04}",
            .{ i, i },
        );
        try db.setNodeProperty(&txn, node_id, "body", .{ .string_val = text });

        const base: f32 = @floatFromInt(i);
        const vector = [_]f32{ base, base + 0.25, base + 0.5, base + 0.75 };
        try db.setNodeVectorInTxn(&txn, node_id, &vector);
    }

    try db.commitTransaction(&txn);
    committed = true;

    try std.testing.expectEqual(@as(usize, 0), db.buffer_pool.getStats().pinned_frames);
}

test "setNodeProperty round-trips values larger than one btree leaf page" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_oversized_value_test.ltdb";

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    const node_id = try db.createNode(null, &[_][]const u8{"Doc"});

    var big_buf: [16384]u8 = undefined;
    @memset(&big_buf, 'x');
    try db.setNodeProperty(null, node_id, "blob", .{ .string_val = &big_buf });

    var got = (try db.getNodeProperty(node_id, "blob")).?;
    defer got.deinit(allocator);
    try std.testing.expectEqualSlices(u8, &big_buf, got.string_val);
}

test "transactional oversized node property commits without pinned frames" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_txn_oversized_node_value_test.ltdb";

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .buffer_pool_size = 4 * 1024 * 1024,
            .enable_wal = true,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    var txn = try db.beginTransaction(.read_write);
    var committed = false;
    errdefer if (!committed) db.abortTransaction(&txn) catch {};

    const node_id = try db.createNode(&txn, &[_][]const u8{"Doc"});
    try db.setNodeProperty(&txn, node_id, "qid", .{ .string_val = "lme-q-000001" });

    var large_json: [8192]u8 = undefined;
    @memset(&large_json, 'x');
    try db.setNodeProperty(&txn, node_id, "properties_json", .{ .string_val = &large_json });

    try std.testing.expectEqual(@as(usize, 0), db.buffer_pool.getStats().pinned_frames);

    try db.commitTransaction(&txn);
    committed = true;
    try std.testing.expectEqual(@as(usize, 0), db.buffer_pool.getStats().pinned_frames);

    var got = (try db.getNodeProperty(node_id, "qid")).?;
    defer got.deinit(allocator);
    try std.testing.expectEqualStrings("lme-q-000001", got.string_val);
    var got_json = (try db.getNodeProperty(node_id, "properties_json")).?;
    defer got_json.deinit(allocator);
    try std.testing.expectEqualSlices(u8, &large_json, got_json.string_val);
}

test "default 4KiB pages round-trip 100KB and 1MB string properties" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_default_page_large_string_values_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db = try Database.open(allocator, path, .{
        .create = true,
        .page_size = 4096,
        .config = .{
            .enable_wal = true,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    try std.testing.expectEqual(@as(u32, 4096), db.page_manager.getPageSize());

    const node_id = try db.createNode(null, &[_][]const u8{"Doc"});
    try db.setNodeProperty(null, node_id, "status", .{ .string_val = "small-ok" });

    const cases = [_]struct {
        name: []const u8,
        len: usize,
    }{
        .{ .name = "blob_100kb", .len = 100 * 1024 },
        .{ .name = "blob_1mb", .len = 1024 * 1024 },
    };

    for (cases) |case| {
        const payload = try allocator.alloc(u8, case.len);
        defer allocator.free(payload);
        @memset(payload, 'x');

        try db.setNodeProperty(null, node_id, case.name, .{ .string_val = payload });

        var got_status = (try db.getNodeProperty(node_id, "status")).?;
        defer got_status.deinit(allocator);
        try std.testing.expectEqualStrings("small-ok", got_status.string_val);
        var got_payload = (try db.getNodeProperty(node_id, case.name)).?;
        defer got_payload.deinit(allocator);
        try std.testing.expectEqualSlices(u8, payload, got_payload.string_val);
        try std.testing.expectEqual(@as(usize, 0), db.buffer_pool.getStats().pinned_frames);
    }
}

test "default 4KiB transactional writes round-trip 100KB and 1MB string properties without pinned frames" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_default_page_txn_large_string_values_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db = try Database.open(allocator, path, .{
        .create = true,
        .page_size = 4096,
        .config = .{
            .buffer_pool_size = 4 * 1024 * 1024,
            .enable_wal = true,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    try std.testing.expectEqual(@as(u32, 4096), db.page_manager.getPageSize());

    const cases = [_]struct {
        qid: []const u8,
        len: usize,
    }{
        .{ .qid = "lme-q-100kb", .len = 100 * 1024 },
        .{ .qid = "lme-q-1mb", .len = 1024 * 1024 },
    };

    for (cases) |case| {
        const payload = try allocator.alloc(u8, case.len);
        defer allocator.free(payload);
        @memset(payload, 'y');

        var txn = try db.beginTransaction(.read_write);
        var committed = false;
        errdefer if (!committed) db.abortTransaction(&txn) catch {};

        const node_id = try db.createNode(&txn, &[_][]const u8{"Doc"});
        try db.setNodeProperty(&txn, node_id, "qid", .{ .string_val = case.qid });
        try db.setNodeProperty(&txn, node_id, "properties_json", .{ .string_val = payload });
        try std.testing.expectEqual(@as(usize, 0), db.buffer_pool.getStats().pinned_frames);

        try db.commitTransaction(&txn);
        committed = true;
        try std.testing.expectEqual(@as(usize, 0), db.buffer_pool.getStats().pinned_frames);

        var got_qid = (try db.getNodeProperty(node_id, "qid")).?;
        defer got_qid.deinit(allocator);
        try std.testing.expectEqualStrings(case.qid, got_qid.string_val);
        var got_payload = (try db.getNodeProperty(node_id, "properties_json")).?;
        defer got_payload.deinit(allocator);
        try std.testing.expectEqualSlices(u8, payload, got_payload.string_val);
    }
}

test "transactional large property updates do not double old and new payloads" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_txn_large_property_update_no_double_payload_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db = try Database.open(allocator, path, .{
        .create = true,
        .page_size = 4096,
        .config = .{
            .buffer_pool_size = 16 * 1024 * 1024,
            .enable_wal = true,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    const node_id = try db.createNode(null, &[_][]const u8{"Doc"});
    const large_len = 33 * 1024 * 1024;

    {
        const initial = try allocator.alloc(u8, large_len);
        defer allocator.free(initial);
        @memset(initial, 'a');
        try db.setNodeProperty(null, node_id, "properties_json", .{ .string_val = initial });
    }

    {
        const replacement = try allocator.alloc(u8, large_len);
        defer allocator.free(replacement);
        @memset(replacement, 'b');

        var txn = try db.beginTransaction(.read_write);
        var committed = false;
        errdefer if (!committed) db.abortTransaction(&txn) catch {};

        try db.setNodeProperty(&txn, node_id, "properties_json", .{ .string_val = replacement });
        try db.commitTransaction(&txn);
        committed = true;
    }

    {
        var txn = try db.beginTransaction(.read_write);
        var committed = false;
        errdefer if (!committed) db.abortTransaction(&txn) catch {};

        try db.setNodeProperty(&txn, node_id, "qid", .{ .string_val = "resolved-0001" });
        try db.commitTransaction(&txn);
        committed = true;
    }

    var got_qid = (try db.getNodeProperty(node_id, "qid")).?;
    defer got_qid.deinit(allocator);
    try std.testing.expectEqualStrings("resolved-0001", got_qid.string_val);

    var got_json = (try db.getNodeProperty(node_id, "properties_json")).?;
    defer got_json.deinit(allocator);
    try std.testing.expectEqual(@as(usize, large_len), got_json.string_val.len);
    try std.testing.expectEqual(@as(u8, 'b'), got_json.string_val[0]);
    try std.testing.expectEqual(@as(u8, 'b'), got_json.string_val[large_len - 1]);
}

test "default 4KiB high-write nodes with qid and large properties_json leave no pinned frames" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_default_page_high_write_large_properties_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};

    var db = try Database.open(allocator, path, .{
        .create = true,
        .page_size = 4096,
        .config = .{
            .buffer_pool_size = 8 * 1024 * 1024,
            .enable_wal = true,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
        @import("compat").fs.cwd().deleteFile(path ++ "-wal") catch {};
    }

    const payload = try allocator.alloc(u8, 64 * 1024);
    defer allocator.free(payload);
    @memset(payload, 'p');

    var txn = try db.beginTransaction(.read_write);
    var committed = false;
    errdefer if (!committed) db.abortTransaction(&txn) catch {};

    const count = 32;
    var ids: [count]NodeId = undefined;
    var qid_buf: [32]u8 = undefined;
    for (0..count) |i| {
        const node_id = try db.createNode(&txn, &[_][]const u8{"Doc"});
        ids[i] = node_id;
        const qid = try std.fmt.bufPrint(&qid_buf, "lme-q-{d:06}", .{i});
        try db.setNodeProperty(&txn, node_id, "qid", .{ .string_val = qid });
        try db.setNodeProperty(&txn, node_id, "properties_json", .{ .string_val = payload });
    }

    try std.testing.expectEqual(@as(usize, 0), db.buffer_pool.getStats().pinned_frames);
    try db.commitTransaction(&txn);
    committed = true;
    try std.testing.expectEqual(@as(usize, 0), db.buffer_pool.getStats().pinned_frames);

    var got_qid = (try db.getNodeProperty(ids[0], "qid")).?;
    defer got_qid.deinit(allocator);
    try std.testing.expectEqualStrings("lme-q-000000", got_qid.string_val);

    var got_payload = (try db.getNodeProperty(ids[count - 1], "properties_json")).?;
    defer got_payload.deinit(allocator);
    try std.testing.expectEqualSlices(u8, payload, got_payload.string_val);
    try std.testing.expectEqual(@as(usize, 0), db.buffer_pool.getStats().pinned_frames);
}

test "query: simple MATCH RETURN" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_query_test.ltdb";

    // Create database
    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    // Create some test nodes
    const alice = try db.createNode(null, &[_][]const u8{"Person"});
    const bob = try db.createNode(null, &[_][]const u8{"Person"});
    _ = try db.createNode(null, &[_][]const u8{"Company"});

    // Query for Person nodes
    var result = try db.query("MATCH (n:Person) RETURN n");
    defer result.deinit();

    // Should find 2 Person nodes
    try std.testing.expectEqual(@as(usize, 2), result.rowCount());
    try std.testing.expectEqual(@as(usize, 1), result.columnCount());

    // Verify we got the right node IDs
    var found_alice = false;
    var found_bob = false;
    for (result.rows) |row| {
        if (row.values[0] == .node_id) {
            if (row.values[0].node_id == alice) found_alice = true;
            if (row.values[0].node_id == bob) found_bob = true;
        }
    }
    try std.testing.expect(found_alice);
    try std.testing.expect(found_bob);
}

test "query: parse error" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_query_error_test.ltdb";

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    // Invalid query syntax
    const result = db.query("MATCH (n RETURN n");
    try std.testing.expectError(QueryError.ParseError, result);
}

test "query: semantic error" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_query_semantic_test.ltdb";

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    // Reference undefined variable
    const result = db.query("MATCH (n) RETURN m");
    try std.testing.expectError(QueryError.SemanticError, result);
}

test "edge traversal" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_edge_traversal_test.ltdb";

    // Create database
    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    // Create nodes
    const alice = try db.createNode(null, &[_][]const u8{"Person"});
    const bob = try db.createNode(null, &[_][]const u8{"Person"});
    const charlie = try db.createNode(null, &[_][]const u8{"Person"});

    // Create edges: alice -[KNOWS]-> bob, alice -[LIKES]-> charlie
    try db.createEdge(null, alice, bob, "KNOWS");
    try db.createEdge(null, alice, charlie, "LIKES");

    // Test outgoing edges from alice
    const outgoing = try db.getOutgoingEdges(alice);
    defer db.freeEdgeInfos(outgoing);
    try std.testing.expectEqual(@as(usize, 2), outgoing.len);

    // Test incoming edges to charlie
    const incoming = try db.getIncomingEdges(charlie);
    defer db.freeEdgeInfos(incoming);
    try std.testing.expectEqual(@as(usize, 1), incoming.len);
    try std.testing.expectEqual(alice, incoming[0].source);
    try std.testing.expectEqual(charlie, incoming[0].target);
}

test "introspection: getAllLabels and getAllEdgeTypes" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_introspection_test.ltdb";

    // Create database
    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
        },
    });
    defer {
        db.close();
        @import("compat").fs.cwd().deleteFile(path) catch {};
    }

    // Initially no labels or edge types
    const initial_labels = try db.getAllLabels();
    defer db.freeLabelInfos(initial_labels);
    try std.testing.expectEqual(@as(usize, 0), initial_labels.len);

    const initial_types = try db.getAllEdgeTypes();
    defer db.freeEdgeTypeInfos(initial_types);
    try std.testing.expectEqual(@as(usize, 0), initial_types.len);

    // Create nodes with labels
    const alice = try db.createNode(null, &[_][]const u8{"Person"});
    const bob = try db.createNode(null, &[_][]const u8{"Person"});
    const acme = try db.createNode(null, &[_][]const u8{"Company"});

    // Create edges
    try db.createEdge(null, alice, bob, "KNOWS");
    try db.createEdge(null, alice, acme, "WORKS_AT");
    try db.createEdge(null, bob, acme, "WORKS_AT");

    // Check labels
    const labels = try db.getAllLabels();
    defer db.freeLabelInfos(labels);
    try std.testing.expectEqual(@as(usize, 2), labels.len);

    // Check individual labels (order may vary)
    var person_count: u64 = 0;
    var company_count: u64 = 0;
    for (labels) |info| {
        if (std.mem.eql(u8, info.name, "Person")) {
            person_count = info.count;
        } else if (std.mem.eql(u8, info.name, "Company")) {
            company_count = info.count;
        }
    }
    try std.testing.expectEqual(@as(u64, 2), person_count);
    try std.testing.expectEqual(@as(u64, 1), company_count);

    // Check edge types
    const edge_types = try db.getAllEdgeTypes();
    defer db.freeEdgeTypeInfos(edge_types);
    try std.testing.expectEqual(@as(usize, 2), edge_types.len);

    // Check individual edge types (order may vary)
    var knows_count: u64 = 0;
    var works_at_count: u64 = 0;
    for (edge_types) |info| {
        if (std.mem.eql(u8, info.name, "KNOWS")) {
            knows_count = info.count;
        } else if (std.mem.eql(u8, info.name, "WORKS_AT")) {
            works_at_count = info.count;
        }
    }
    try std.testing.expectEqual(@as(u64, 1), knows_count);
    try std.testing.expectEqual(@as(u64, 2), works_at_count);
}

test "vector rebuild keeps latest records and reclaims stale entries" {
    const allocator = std.testing.allocator;
    const path = "/tmp/lattice_vector_rebuild_latest_test.ltdb";
    @import("compat").fs.cwd().deleteFile(path) catch {};
    defer @import("compat").fs.cwd().deleteFile(path) catch {};

    var db = try Database.open(allocator, path, .{
        .create = true,
        .config = .{
            .enable_wal = false,
            .enable_fts = false,
            .enable_vector = true,
            .vector_dimensions = 4,
        },
    });
    defer db.close();

    const node_id = try db.createNode(null, &[_][]const u8{"Embedding"});
    const old_vector = [_]f32{ 1.0, 0.0, 0.0, 0.0 };
    const latest_vector = [_]f32{ 0.0, 0.0, 1.0, 0.0 };
    const orphan_vector = [_]f32{ 0.0, 1.0, 0.0, 0.0 };

    const vs = &(db.vector_storage.?);
    const old_location = try vs.store(node_id, &old_vector);
    const latest_location = try vs.store(node_id, &latest_vector);
    const orphan_location = try vs.store(999_999, &orphan_vector);

    const hnsw = &(db.hnsw_index.?);
    try db.rebuildHnswIndex(vs, hnsw);

    try std.testing.expectEqual(@as(u64, 1), hnsw.vector_count);
    try std.testing.expectEqual(latest_location, hnsw.getNode(node_id).?.vector_loc);
    try std.testing.expectEqual(@as(u64, 1), try vs.count());
    try std.testing.expectError(VectorStorageError.NotFound, vs.getVectorId(old_location));
    try std.testing.expectError(VectorStorageError.NotFound, vs.getVectorId(orphan_location));

    const stored = try vs.getByLocation(latest_location);
    defer vs.free(stored);
    try std.testing.expectEqualSlices(f32, &latest_vector, stored);
}
