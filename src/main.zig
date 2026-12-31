//! Lattice: Embedded Knowledge Graph Database
//!
//! A single-file knowledge graph database designed for AI/RAG applications.
//! Combines property graph storage, HNSW vector search, and BM25 full-text search.

const std = @import("std");

// Core modules
pub const core = struct {
    pub const types = @import("core/types.zig");
    pub const id_key = @import("core/id_key.zig");
    pub const metrics = @import("core/metrics.zig");
};

// Storage modules
pub const storage = struct {
    pub const vfs = @import("storage/vfs.zig");
    pub const memory_vfs = @import("storage/memory_vfs.zig");
    pub const fault_vfs = @import("storage/fault_vfs.zig");
    pub const overlay_vfs = @import("storage/overlay_vfs.zig");
    pub const encrypted_vfs = @import("storage/encrypted_vfs.zig");
    pub const page = @import("storage/page.zig");
    pub const journal = @import("storage/journal.zig");
    pub const page_manager = @import("storage/page_manager.zig");
    pub const buffer_pool = @import("storage/buffer_pool.zig");
    pub const btree = @import("storage/btree.zig");
    pub const wal = @import("storage/wal.zig");
    pub const wal_reader = @import("storage/wal_reader.zig");
    pub const replicate = @import("storage/replicate.zig");
    pub const restore = @import("storage/restore.zig");
    pub const checkpoint = @import("storage/checkpoint.zig");
    pub const recovery = @import("storage/recovery.zig");
    pub const database = @import("storage/database.zig");
    pub const overlay_lookup = @import("storage/overlay_lookup.zig");
    pub const id_key_upgrade = @import("storage/id_key_upgrade.zig");
    pub const lz4 = @import("storage/lz4.zig");
    pub const blobs = @import("storage/blobs.zig");
    pub const snapshot_delta = @import("storage/snapshot_delta.zig");
};

// Durable streams
pub const stream = struct {
    pub const payload = @import("stream/payload.zig");
    pub const store = @import("stream/store.zig");
    pub const changefeed = @import("stream/changefeed.zig");
};

// Vector search
pub const vector = struct {
    pub const hnsw = @import("vector/hnsw.zig");
    pub const storage = @import("vector/storage.zig");
    pub const catalog = @import("vector/catalog.zig");
    pub const embedding = @import("vector/embedding.zig");
    pub const distance = @import("vector/distance.zig");
    pub const hash_embed = @import("vector/hash_embed.zig");
    pub const gguf = @import("vector/gguf.zig");
    pub const apple_accel = @import("vector/apple_accel.zig");
    pub const local_embed = @import("vector/local_embed.zig");
    pub const model_registry = @import("vector/model_registry.zig");
};

// Full-text search
pub const fts = struct {
    pub const tokenizer = @import("fts/tokenizer.zig");
    pub const dictionary = @import("fts/dictionary.zig");
    pub const posting = @import("fts/posting.zig");
    pub const scorer = @import("fts/scorer.zig");
    pub const index = @import("fts/index.zig");
    pub const catalog = @import("fts/catalog.zig");
    pub const scoped_tree = @import("fts/scoped_tree.zig");
    pub const stemmer = @import("fts/stemmer.zig");
    pub const fuzzy = @import("fts/fuzzy.zig");
    pub const prefix = @import("fts/prefix.zig");
    pub const stopwords = @import("fts/stopwords.zig");
    pub const highlight = @import("fts/highlight.zig");
    pub const legacy = @import("fts/legacy.zig");
    pub const query = @import("fts/query.zig");
};

// Query system
pub const query = struct {
    pub const lexer = @import("query/lexer.zig");
    pub const parser = @import("query/parser.zig");
    pub const ast = @import("query/ast.zig");
    pub const semantic = @import("query/semantic.zig");
    pub const executor = @import("query/executor.zig");
    pub const expression = @import("query/expression.zig");
    pub const regex = @import("query/regex.zig");
    pub const planner = @import("query/planner.zig");
    pub const explain = @import("query/explain.zig");
    pub const cache = @import("query/cache.zig");

    pub const operators = struct {
        pub const scan = @import("query/operators/scan.zig");
        pub const filter = @import("query/operators/filter.zig");
        pub const project = @import("query/operators/project.zig");
        pub const expand = @import("query/operators/expand.zig");
        pub const vector = @import("query/operators/vector.zig");
        pub const fts = @import("query/operators/fts.zig");
        pub const limit = @import("query/operators/limit.zig");
        pub const mutation = @import("query/operators/mutation.zig");
        pub const unwind = @import("query/operators/unwind.zig");
    };
};

// Transaction management
pub const transaction = struct {
    pub const manager = @import("transaction/manager.zig");
    pub const wal_payload = @import("transaction/wal_payload.zig");
    pub const mvcc = @import("transaction/mvcc.zig");
};

// Concurrency primitives
pub const concurrency = struct {
    pub const locking = @import("concurrency/locking.zig");
};

// Graph storage
pub const graph = struct {
    pub const symbols = @import("graph/symbols.zig");
    pub const node = @import("graph/node.zig");
    pub const edge = @import("graph/edge.zig");
    pub const label_index = @import("graph/label_index.zig");
    pub const property_index = @import("graph/property_index.zig");
    pub const adjacency_cache = @import("graph/adjacency_cache.zig");
    pub const context = @import("graph/context.zig");
    pub const search = @import("graph/search.zig");
    pub const analytics = @import("graph/analytics.zig");
    pub const community_hierarchy = @import("graph/community_hierarchy.zig");
    pub const diff = @import("graph/diff.zig");
    pub const entity_resolution = @import("graph/entity_resolution.zig");
    pub const indexer = @import("graph/indexer.zig");
    pub const temporal_memory = @import("graph/temporal_memory.zig");
};

// Embedded CLI runner (also exported via lattice_cli_run for package CLIs; omitted on WASI reactor builds)
pub const cli = if (@import("builtin").os.tag == .wasi) struct {} else @import("cli/main.zig");

// C API - explicitly export all C API functions for shared library
pub const c_api = @import("api/c_api.zig");

// Force C API exports to be included in the library
comptime {
    _ = &c_api.lattice_open;
    _ = &c_api.lattice_open_v2;
    _ = &c_api.lattice_open_v3;
    _ = &c_api.lattice_open_v4;
    _ = &c_api.lattice_open_v5;
    _ = &c_api.lattice_open_v6;
    _ = &c_api.lattice_open_encrypted;
    _ = &c_api.lattice_open_encrypted_v6;
    _ = &c_api.lattice_close;
    _ = &c_api.lattice_begin;
    _ = &c_api.lattice_commit;
    _ = &c_api.lattice_rollback;
    _ = &c_api.lattice_node_create;
    _ = &c_api.lattice_node_add_label;
    _ = &c_api.lattice_node_remove_label;
    _ = &c_api.lattice_node_delete;
    _ = &c_api.lattice_node_set_property;
    _ = &c_api.lattice_node_get_property;
    _ = &c_api.lattice_node_get_properties;
    _ = &c_api.lattice_node_exists;
    _ = &c_api.lattice_node_get_labels;
    _ = &c_api.lattice_free_string;
    _ = &c_api.lattice_node_set_vector;
    _ = &c_api.lattice_node_get_vector;
    _ = &c_api.lattice_node_remove_vector;
    _ = &c_api.lattice_node_has_vector;
    _ = &c_api.lattice_free_vector;
    _ = &c_api.lattice_batch_insert;
    _ = &c_api.lattice_batch_insert_nodes;
    _ = &c_api.lattice_batch_insert_edges;
    _ = &c_api.lattice_node_upsert_by_key;
    _ = &c_api.lattice_edge_assert_temporal;
    _ = &c_api.lattice_forget_closure;
    _ = &c_api.lattice_vector_search_filtered;
    _ = &c_api.lattice_vector_search_filtered_txn;
    _ = &c_api.lattice_fts_search_filtered;
    _ = &c_api.lattice_fts_search_filtered_txn;
    _ = &c_api.lattice_node_fts_index_create_with_options;
    _ = &c_api.lattice_edge_fts_index_create_with_options;
    _ = &c_api.lattice_node_vector_index_create_with_options;
    _ = &c_api.lattice_blob_put;
    _ = &c_api.lattice_span_read;
    _ = &c_api.lattice_blobs_gc;
    _ = &c_api.lattice_edge_create;
    _ = &c_api.lattice_edge_delete;
    _ = &c_api.lattice_edge_set_property;
    _ = &c_api.lattice_edge_get_property;
    _ = &c_api.lattice_edge_get_properties;
    _ = &c_api.lattice_edge_remove_property;
    _ = &c_api.lattice_edge_get_outgoing;
    _ = &c_api.lattice_edge_get_incoming;
    _ = &c_api.lattice_edge_get_outgoing_by_type;
    _ = &c_api.lattice_edge_get_incoming_by_type;
    _ = &c_api.lattice_edge_scan;
    _ = &c_api.lattice_edge_result_count;
    _ = &c_api.lattice_edge_result_get_id;
    _ = &c_api.lattice_edge_result_get;
    _ = &c_api.lattice_edge_result_free;
    _ = &c_api.lattice_query_prepare;
    _ = &c_api.lattice_query_bind;
    _ = &c_api.lattice_query_bind_vector;
    _ = &c_api.lattice_query_execute;
    _ = &c_api.lattice_query_free;
    _ = &c_api.lattice_result_next;
    _ = &c_api.lattice_result_column_count;
    _ = &c_api.lattice_result_column_name;
    _ = &c_api.lattice_result_get;
    _ = &c_api.lattice_result_free;
    _ = &c_api.lattice_query_cache_clear;
    _ = &c_api.lattice_query_cache_stats;
    _ = &c_api.lattice_version;
    _ = &c_api.lattice_error_message;
    _ = &c_api.lattice_hash_embed;
    _ = &c_api.lattice_hash_embed_free;
    _ = &c_api.lattice_local_embed;
    _ = &c_api.lattice_local_embed_batch;
    _ = &c_api.lattice_local_embed_info;
    _ = &c_api.lattice_local_rerank;
    _ = &c_api.lattice_embedding_client_create;
    _ = &c_api.lattice_embedding_client_embed;
    _ = &c_api.lattice_embedding_client_free;
    _ = &c_api.lattice_stream_publish;
    _ = &c_api.lattice_stream_publish_get_sequence;
    _ = &c_api.lattice_stream_read;
    _ = &c_api.lattice_stream_batch_count;
    _ = &c_api.lattice_stream_batch_get;
    _ = &c_api.lattice_stream_batch_free;
    _ = &c_api.lattice_stream_get_offset;
    _ = &c_api.lattice_stream_get_last_sequence;
    _ = &c_api.lattice_changefeed_status;
    _ = &c_api.lattice_changefeed_trim;
    _ = &c_api.lattice_stream_set_offset;
    _ = &c_api.lattice_stream_trim;
    _ = &c_api.lattice_database_backup;
    _ = &c_api.lattice_database_fork;
    _ = &c_api.lattice_database_diff_json;
    _ = &c_api.lattice_database_merge_fork;
    _ = &c_api.lattice_database_metrics_json;
    _ = &c_api.lattice_database_metrics_prometheus;
    _ = &c_api.lattice_database_metrics_reset;
    _ = &c_api.lattice_database_set_slow_query_threshold_us;
    _ = &c_api.lattice_database_clear_slow_queries;
    _ = &c_api.lattice_graph_ppr;
    _ = &c_api.lattice_graph_ppr_txn;
    _ = &c_api.lattice_ppr_result_count;
    _ = &c_api.lattice_ppr_result_get;
    _ = &c_api.lattice_ppr_result_free;
    _ = &c_api.lattice_retrieve_context;
    _ = &c_api.lattice_retrieve_context_txn;
    _ = &c_api.lattice_retrieve_context_v2;
    _ = &c_api.lattice_retrieve_context_txn_v2;
    _ = &c_api.lattice_retrieve_context_v3;
    _ = &c_api.lattice_retrieve_context_txn_v3;
    _ = &c_api.lattice_retrieve_context_v4;
    _ = &c_api.lattice_retrieve_context_txn_v4;
    _ = &c_api.lattice_resolve_entity;
    _ = &c_api.lattice_index_directory;
    _ = &c_api.lattice_refresh_hierarchy;
    _ = &c_api.lattice_set_community_summary;
    _ = &c_api.lattice_set_community_summary_txn;
    _ = &c_api.lattice_database_snapshot_manifest;
    _ = &c_api.lattice_database_snapshot_diff;
    _ = &c_api.lattice_snapshot_manifest_bytes;
    _ = &c_api.lattice_snapshot_diff_bytes;
    _ = &c_api.lattice_snapshot_apply_bytes;
    _ = &c_api.lattice_snapshot_inspect_delta;
    _ = &c_api.lattice_context_result_node_count;
    _ = &c_api.lattice_context_result_get_node;
    _ = &c_api.lattice_context_result_edge_count;
    _ = &c_api.lattice_context_result_get_edge;
    _ = &c_api.lattice_context_result_text;
    _ = &c_api.lattice_context_result_json;
    _ = &c_api.lattice_context_result_stats;
    _ = &c_api.lattice_context_result_free;
    _ = &c_api.lattice_cli_run;
    _ = &c_api.lattice_wasm_alloc;
    _ = &c_api.lattice_wasm_free;
    _ = &c_api.lattice_wasm_open_memory;
    _ = &c_api.lattice_wasm_deserialize;
    _ = &c_api.lattice_wasm_serialize;
    _ = &c_api.lattice_wasm_query_json;
    _ = &c_api.lattice_wasm_graph_json;
    _ = &c_api.lattice_wasm_retrieve_context_json;
    _ = &c_api.lattice_wasm_fork;
    _ = &c_api.lattice_wasm_diff_json;
    _ = &c_api.lattice_wasm_merge_json;
}

// Re-export common types & high-level Zig client surface at top level (`@import("lattice")`)
pub const Database = storage.database.Database;
pub const DatabaseConfig = storage.database.DatabaseConfig;
pub const OpenOptions = storage.database.OpenOptions;
pub const MEMORY_PATH = storage.database.MEMORY_PATH;
pub const DatabaseError = storage.database.DatabaseError;
pub const SpanOpError = storage.database.SpanOpError;
pub const QueryError = storage.database.QueryError;
pub const QueryResult = storage.database.QueryResult;
pub const QueryDetailedResult = storage.database.QueryDetailedResult;
pub const QueryFailure = storage.database.QueryFailure;
pub const QueryFailureStage = storage.database.QueryFailureStage;
pub const QueryFailureLocation = storage.database.QueryFailureLocation;
pub const ResultRow = storage.database.ResultRow;
pub const ResultValue = storage.database.ResultValue;
pub const BackupStats = storage.database.BackupStats;
pub const CompactStats = storage.database.CompactStats;
pub const EdgeRef = storage.database.EdgeRef;
pub const NodeVectorIndexConfig = Database.NodeVectorIndexConfig;
pub const VectorSearchResult = storage.database.VectorSearchResult;
pub const VectorMetric = storage.database.VectorMetric;
pub const VectorQuantization = storage.database.VectorQuantization;
pub const VectorFilter = storage.database.VectorFilter;
pub const FtsIndexOptions = storage.database.FtsIndexOptions;
pub const FtsSearchResult = storage.database.FtsSearchResult;

pub const NodeId = core.types.NodeId;
pub const EdgeId = core.types.EdgeId;
pub const PageId = core.types.PageId;
pub const PropertyValue = core.types.PropertyValue;
pub const Span = core.types.Span;
pub const BlobsGcStats = storage.blobs.GcStats;
pub const BlobsIntegrityStats = storage.blobs.IntegrityStats;
pub const SpanRangeRead = storage.blobs.SpanRangeRead;

pub const ContextOptions = graph.context.ContextOptions;
pub const ContextResult = graph.context.ContextResult;
pub const PprSeed = graph.context.PprSeed;
pub const PprOptions = graph.context.PprOptions;
pub const PprNode = graph.context.PprNode;
pub const GraphDiff = graph.diff.GraphDiff;
pub const MergeStats = graph.diff.MergeStats;
pub const EntityMatchKind = graph.entity_resolution.EntityMatchKind;
pub const ResolveEntityOptions = graph.entity_resolution.ResolveEntityOptions;
pub const ResolveEntityResult = graph.entity_resolution.ResolveEntityResult;
pub const AssertTemporalEdgeOptions = graph.temporal_memory.AssertTemporalEdgeOptions;
pub const AssertTemporalEdgeResult = graph.temporal_memory.AssertTemporalEdgeResult;
pub const ForgetMode = graph.temporal_memory.ForgetMode;
pub const ForgetClosureOptions = graph.temporal_memory.ForgetClosureOptions;
pub const ForgetClosureStats = graph.temporal_memory.ForgetClosureStats;
pub const local_embed = vector.local_embed;
pub const snapshot_delta = storage.snapshot_delta;

pub const PageType = storage.page.PageType;
pub const PageHeader = storage.page.PageHeader;
pub const FileHeader = storage.page.FileHeader;

pub const Vfs = storage.vfs.Vfs;
pub const VfsFile = storage.vfs.File;
pub const OpenFlags = storage.vfs.OpenFlags;
pub const PosixVfs = storage.vfs.PosixVfs;
pub const encrypted_vfs = storage.encrypted_vfs;
pub const EncryptedVfs = storage.encrypted_vfs.EncryptedVfs;

pub const PageManager = storage.page_manager.PageManager;
pub const BufferPool = storage.buffer_pool.BufferPool;
pub const BufferFrame = storage.buffer_pool.BufferFrame;

pub const BTree = storage.btree.BTree;
pub const BTreeError = storage.btree.BTreeError;
pub const BTreeIterator = storage.btree.BTree.Iterator;
pub const BTreeEntry = storage.btree.Entry;

pub const WalManager = storage.wal.WalManager;
pub const WalError = storage.wal.WalError;
pub const WalRecordType = storage.wal.WalRecordType;

pub const StreamRecord = stream.store.Record;
pub const StreamBatch = stream.store.Batch;

pub const Checkpointer = storage.checkpoint.Checkpointer;
pub const CheckpointMode = storage.checkpoint.CheckpointMode;
pub const CheckpointError = storage.checkpoint.CheckpointError;
pub const CheckpointStats = storage.checkpoint.CheckpointStats;

pub const RecoveryManager = storage.recovery.RecoveryManager;
pub const RecoveryError = storage.recovery.RecoveryError;
pub const RecoveryStats = storage.recovery.RecoveryStats;
pub const recoverDatabase = storage.recovery.recoverDatabase;

pub const Transaction = transaction.manager.Transaction;
pub const TxnManager = transaction.manager.TxnManager;
pub const TxnState = transaction.manager.TxnState;
pub const TxnMode = transaction.manager.TxnMode;
pub const TxnError = transaction.manager.TxnError;
pub const IsolationLevel = transaction.manager.IsolationLevel;

pub const Snapshot = transaction.mvcc.Snapshot;
pub const VersionInfo = transaction.mvcc.VersionInfo;
pub const VersionChain = transaction.mvcc.VersionChain;
pub const isVisible = transaction.mvcc.isVisible;
pub const canGarbageCollect = transaction.mvcc.canGarbageCollect;

pub const HnswConfig = vector.hnsw.HnswConfig;
pub const HnswIndex = vector.hnsw.HnswIndex;
pub const HnswError = vector.hnsw.HnswError;
pub const SearchResult = vector.hnsw.SearchResult;
pub const DistanceMetric = vector.hnsw.DistanceMetric;
pub const VectorStorage = vector.storage.VectorStorage;
pub const VectorStorageError = vector.storage.VectorStorageError;

pub const EmbeddingClient = vector.embedding.EmbeddingClient;
pub const EmbeddingConfig = vector.embedding.Config;
pub const EmbeddingError = vector.embedding.EmbeddingError;
pub const EmbeddingApiFormat = vector.embedding.ApiFormat;

pub const HashEmbedConfig = vector.hash_embed.HashEmbedConfig;
pub const HashEmbedError = vector.hash_embed.HashEmbedError;
pub const hashEmbed = vector.hash_embed.hashEmbed;

pub const SymbolTable = graph.symbols.SymbolTable;
pub const SymbolId = graph.symbols.SymbolId;
pub const SymbolError = graph.symbols.SymbolError;

pub const NodeStore = graph.node.NodeStore;
pub const Node = graph.node.Node;
pub const NodeError = graph.node.NodeError;

pub const EdgeStore = graph.edge.EdgeStore;
pub const Edge = graph.edge.Edge;
pub const EdgeError = graph.edge.EdgeError;
pub const EdgeKey = graph.edge.EdgeKey;
pub const Direction = graph.edge.Direction;
pub const EdgeIterator = graph.edge.EdgeStore.EdgeIterator;

pub const LabelIndex = graph.label_index.LabelIndex;
pub const LabelKey = graph.label_index.LabelKey;
pub const LabelIndexError = graph.label_index.LabelIndexError;
pub const LabelNodeIterator = graph.label_index.LabelIndex.NodeIterator;

pub const AdjacencyCache = graph.adjacency_cache.AdjacencyCache;
pub const CachedEdge = graph.adjacency_cache.CachedEdge;
pub const analytics = graph.analytics;

// Full-text search re-exports
pub const FtsIndex = fts.index.FtsIndex;
pub const FtsConfig = fts.index.FtsConfig;
pub const FtsError = fts.index.FtsError;
pub const FtsStats = fts.index.FtsStats;
pub const Tokenizer = fts.tokenizer.Tokenizer;
pub const TokenizerConfig = fts.tokenizer.TokenizerConfig;
pub const ScoredDoc = fts.scorer.ScoredDoc;
pub const Bm25Config = fts.scorer.Bm25Config;
pub const HighlightConfig = fts.highlight.HighlightConfig;
pub const HighlightResult = fts.highlight.HighlightResult;
pub const HighlightError = fts.highlight.HighlightError;
pub const Snippet = fts.highlight.Snippet;

// Semantic analyzer re-exports
pub const SemanticAnalyzer = query.semantic.SemanticAnalyzer;
pub const SemanticError = query.semantic.SemanticError;
pub const AnalysisResult = query.semantic.AnalysisResult;
pub const VariableInfo = query.semantic.VariableInfo;
pub const VariableKind = query.semantic.VariableKind;

// Query cache re-exports
pub const QueryCache = query.cache.QueryCache;
pub const CacheEntry = query.cache.CacheEntry;
pub const CacheStats = query.cache.CacheStats;

// Version information (keep in sync with build.zig)
pub const VERSION = "0.25.0";
pub const VERSION_MAJOR = 0;
pub const VERSION_MINOR = 25;
pub const VERSION_PATCH = 0;

test {
    // Run tests from all modules
    std.testing.refAllDecls(@This());
    // Nothing in the library reaches these VFS modules' tests through the
    // modules it uses.
    _ = storage.fault_vfs;
    _ = storage.overlay_vfs;
    _ = storage.encrypted_vfs;
}
